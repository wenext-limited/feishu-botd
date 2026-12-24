package service

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/feishu"
)

type fileOnlyBackend struct {
	*fakeAgentBackend
	request feishu.AttachedContextRequest
}

func (b *fileOnlyBackend) LookupAttachedContext(_ context.Context, in feishu.AttachedContextRequest) (feishu.AttachedContext, error) {
	b.request = in
	return feishu.AttachedContext{Status: feishu.AttachedContextFound}, nil
}

func newFileOnlyTest(t *testing.T) (*Service, *fileOnlyBackend) {
	t.Helper()
	granted := config.AgentProviderConfig{
		AllowFileOnlyMessages: true, AllowUnmatchedMessages: true, AllowAttachedContext: true, AllowAttachedFiles: true,
	}
	reader := granted
	reader.AllowFileOnlyMessages = false
	backend := &fileOnlyBackend{fakeAgentBackend: newFakeAgentBackend()}
	return NewService(config.Config{
		AppID: "cli_test", AppSecret: "secret", Channels: map[string]string{"ops": "oc_ops"},
		DedupeTTL: 2 * time.Hour, SendTimeout: time.Second,
		AgentProviders: map[string]config.AgentProviderConfig{"ibot": granted, "reader": reader},
	}, backend, dedupe.NewMemoryStore(time.Hour), slog.Default()), backend
}

func directFile() CommandInput {
	return CommandInput{
		DeliveryID: "evt_file", ConversationID: "conv", ChatAlias: "direct", ChatID: "oc_dm", SenderID: "ou_1",
		HumanSender: true, AttachmentOnly: true,
		Metadata: map[string]string{"chat_type": "p2p", "message_id": "om_file", "create_time": "1754380800123"},
	}
}

func TestDirectFileReachesOnlyAGrantedProvider(t *testing.T) {
	svc, backend := newFileOnlyTest(t)
	ibot := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
	reader := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "reader", IncludeUnmatchedMessages: true})
	legacy, apiErr := svc.SubscribeInternalCommandsForApps(context.Background(), CommandSubscribeOptions{Provider: "script", Commands: []string{"ask"}})
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	defer legacy.Close()

	mustDispatchAgentPrompt(t, svc, directFile())
	event := receiveAgentEvent(t, ibot)
	message := event.Message
	if message == nil || !message.AttachmentOnly || message.Text != "" || message.Command != "" || message.CommandText != "" ||
		message.Addressing != AgentAddressingDirect || event.SenderKind != AgentSenderKindPerson {
		t.Fatalf("event = %#v message = %#v", event, message)
	}
	assertNoAgentEvent(t, reader)
	select {
	case got := <-legacy.C:
		t.Fatalf("a legacy command received the file: %#v", got)
	default:
	}

	// The delivery opens the file it was triggered by, and can be answered.
	if _, apiErr := svc.GetAgentAttachedContext(context.Background(), AgentAttachedContextInput{Provider: "ibot", DeliveryID: event.DeliveryID}); apiErr != nil {
		t.Fatal(apiErr)
	}
	if backend.request.TriggerMessageID != "om_file" || !backend.request.AllowFiles {
		t.Fatalf("lookup = %#v", backend.request)
	}
	startAgentResponse(t, svc, "ibot", event.DeliveryID, AgentResponseContent{Markdown: "What should I do with it?"})

	// An ordinary text is unmarked, and still reaches a granted provider.
	text := directFile()
	text.DeliveryID, text.Metadata = "evt_text", map[string]string{"chat_type": "p2p", "message_id": "om_text"}
	text.AttachmentOnly, text.Command, text.Prompt = false, "summarize", "summarize it"
	mustDispatchAgentPrompt(t, svc, text)
	if got := receiveAgentEvent(t, ibot).Message; got.AttachmentOnly || got.Text != "summarize it" {
		t.Fatalf("text = %#v", got)
	}
}

func TestAttachmentOnlyIsRefusedOutsideAPersonsDirectMessage(t *testing.T) {
	for name, change := range map[string]func(*CommandInput){
		"group": func(in *CommandInput) { in.ChatAlias, in.Metadata["chat_type"] = "ops", "group" },
		"bot":   func(in *CommandInput) { in.HumanSender = false },
	} {
		svc, _ := newFileOnlyTest(t)
		sub := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
		in := directFile()
		change(&in)
		if _, apiErr := svc.DispatchCommand(context.Background(), in); apiErr != nil {
			t.Fatalf("%s: %v", name, apiErr)
		}
		assertNoAgentEvent(t, sub)
	}
}

func TestAttachmentOnlyNeedsTheUnmatchedSubscription(t *testing.T) {
	svc, _ := newFileOnlyTest(t)
	sub := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", Commands: []string{"ask"}})
	mustDispatchAgentPrompt(t, svc, directFile())
	assertNoAgentEvent(t, sub)
}
