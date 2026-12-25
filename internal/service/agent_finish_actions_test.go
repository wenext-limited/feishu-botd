package service

import (
	"context"
	"errors"
	"testing"

	"feishu-botd/internal/feishu"
)

const removeTwoActions = `[{"action":"delete_elements","params":{"element_ids":["agent_action_1","agent_action_2"]}}]`

func finishWithActions(t *testing.T, backend *fakeAgentBackend, actions []AgentResponseAction, remove bool) (*Service, FinishAgentResponseInput, AgentResponseReceipt) {
	t.Helper()
	svc := newAgentTestService(backend)
	_, _ = seedAgentDelivery(t, svc, "agent", "evt_remove", false)
	start := startAgentResponse(t, svc, "agent", "evt_remove", AgentResponseContent{Markdown: "Working", Actions: actions})
	in := FinishAgentResponseInput{
		Provider: "agent", ResponseID: start.ResponseID, OperationID: "finish-remove", ExpectedRevision: 1,
		Outcome: AgentResponseOutcomeCompleted, Markdown: "Done", Summary: "Done", RemoveActions: remove,
	}
	finished, apiErr := svc.FinishAgentResponse(context.Background(), in)
	if apiErr != nil {
		t.Fatalf("finish: %v", apiErr)
	}
	if finished.Revision != 2 || finished.Phase != AgentResponsePhaseCompleted {
		t.Fatalf("finish receipt = %#v", finished)
	}
	return svc, in, finished
}

func stopAndRetry() []AgentResponseAction {
	return []AgentResponseAction{{ActionID: "stop", Label: "Stop"}, {ActionID: "retry", Label: "Retry"}}
}

func TestAgentFinishRemovesActionsAfterTheCardIsFinal(t *testing.T) {
	backend := newFakeAgentBackend()
	svc, in, _ := finishWithActions(t, backend, stopAndRetry(), true)
	if len(backend.batchUpdates) != 1 || len(backend.settingsUpdates) != 1 {
		t.Fatalf("calls: batch=%d settings=%d", len(backend.batchUpdates), len(backend.settingsUpdates))
	}
	removal := backend.batchUpdates[0]
	if removal.ActionsJSON != removeTwoActions {
		t.Fatalf("removal = %s", removal.ActionsJSON)
	}
	if removal.Sequence <= backend.settingsUpdates[0].Sequence {
		t.Fatalf("removal sequence %d is not after settings %d", removal.Sequence, backend.settingsUpdates[0].Sequence)
	}

	replay, apiErr := svc.FinishAgentResponse(context.Background(), in)
	if apiErr != nil || !replay.Duplicate || len(backend.batchUpdates) != 1 {
		t.Fatalf("replay = %#v, %v, batch calls=%d", replay, apiErr, len(backend.batchUpdates))
	}
	in.RemoveActions = false
	if _, apiErr := svc.FinishAgentResponse(context.Background(), in); apiErr == nil || apiErr.Code != "operation_conflict" {
		t.Fatalf("changed replay = %v", apiErr)
	}
}

func TestAgentFinishKeepsActionsUnlessAskedAndSkipsCardsWithoutAny(t *testing.T) {
	kept := newFakeAgentBackend()
	finishWithActions(t, kept, stopAndRetry(), false)
	none := newFakeAgentBackend()
	finishWithActions(t, none, nil, true)
	if len(kept.batchUpdates) != 0 || len(none.batchUpdates) != 0 {
		t.Fatalf("unexpected removals: kept=%d none=%d", len(kept.batchUpdates), len(none.batchUpdates))
	}
}

func TestAgentFinishRetriesActionRemovalWithTheSameIdentity(t *testing.T) {
	for name, transient := range map[string]error{
		"card in use": &feishu.DynamicCardAPIError{HTTPStatus: 400, Code: 200810},
		"transport":   errors.New("connection reset"),
	} {
		t.Run(name, func(t *testing.T) {
			backend := newFakeAgentBackend()
			backend.batchErrs = []error{transient}
			finishWithActions(t, backend, stopAndRetry(), true)
			if len(backend.batchUpdates) != 2 || backend.batchUpdates[0] != backend.batchUpdates[1] {
				t.Fatalf("removal attempts = %#v", backend.batchUpdates)
			}
		})
	}
}

func TestAgentFinishSucceedsWhenActionRemovalFails(t *testing.T) {
	for name, test := range map[string]struct {
		err      error
		attempts int
	}{
		"rejected":     {&feishu.DynamicCardAPIError{HTTPStatus: 400, Code: 300313}, 1},
		"always fails": {errors.New("connection reset"), agentActionRemovalAttempts},
	} {
		t.Run(name, func(t *testing.T) {
			backend := newFakeAgentBackend()
			backend.batchErr = test.err
			svc, _, finished := finishWithActions(t, backend, stopAndRetry(), true)
			if len(backend.batchUpdates) != test.attempts {
				t.Fatalf("removal attempts = %d, want %d", len(backend.batchUpdates), test.attempts)
			}
			failed := backend.batchUpdates[0].Sequence

			// The card stays replaceable, and never reuses the spent sequence.
			backend.batchErr = nil
			if _, apiErr := svc.ReplaceAgentResponse(context.Background(), ReplaceAgentResponseInput{
				Provider: "agent", ResponseID: finished.ResponseID, OperationID: "replace-after",
				ExpectedRevision: finished.Revision, Markdown: "Newer",
			}); apiErr != nil {
				t.Fatalf("replace after failed removal: %v", apiErr)
			}
			if got := backend.batchUpdates[len(backend.batchUpdates)-1].Sequence; got <= failed {
				t.Fatalf("replacement sequence %d, want more than %d", got, failed)
			}
		})
	}
}
