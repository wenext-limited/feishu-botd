package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/notify"
)

type fakeFileBackend struct {
	*fakeAgentBackend

	mu         sync.Mutex
	uploads    []string
	sends      []feishu.FileSendRequest
	uploadErrs []error
	sendErrs   []error
	// uploading, when set, is closed as an upload starts; it then waits for
	// finishUpload.
	uploading    chan struct{}
	finishUpload chan struct{}
}

func popError(errs *[]error) error {
	if len(*errs) == 0 {
		return nil
	}
	err := (*errs)[0]
	*errs = (*errs)[1:]
	return err
}

func (f *fakeFileBackend) UploadFile(ctx context.Context, name string, data []byte) (string, error) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) < 30*time.Second {
		return "", errors.New("the upload did not get its own longer deadline")
	}
	if f.uploading != nil {
		close(f.uploading)
		<-f.finishUpload
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads = append(f.uploads, name+":"+string(data))
	if err := popError(&f.uploadErrs); err != nil {
		return "", err
	}
	return "file_key", nil
}

func (f *fakeFileBackend) SendFile(_ context.Context, req feishu.FileSendRequest) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sends = append(f.sends, req)
	if err := popError(&f.sendErrs); err != nil {
		return "", err
	}
	return "om_file", nil
}

func newFileTest(t *testing.T) (*Service, *fakeFileBackend) {
	t.Helper()
	backend := &fakeFileBackend{fakeAgentBackend: newFakeAgentBackend()}
	backend.messageID = "om_card"
	svc := NewService(config.Config{
		AppID: "cli_test", AppSecret: "secret",
		Channels:  map[string]string{"ops": "oc_ops"},
		Commands:  config.CommandConfig{AllowUnconfiguredGroupChats: true},
		DedupeTTL: 2 * time.Hour, SendTimeout: time.Second,
		AgentProviders: map[string]config.AgentProviderConfig{
			"ibot": {AllowFileSend: true}, "other": {AllowFileSend: true}, "ungranted": {},
		},
	}, backend, dedupe.NewMemoryStore(time.Hour), slog.Default())
	return svc, backend
}

func fileTestPrompt(id string, change func(*CommandInput)) CommandInput {
	in := CommandInput{
		DeliveryID: id, Command: "ask", Prompt: "ask", ConversationID: "conv", ChatAlias: "ops",
		ChatID: "oc_ops", SenderID: "ou_sender", Metadata: map[string]string{"chat_type": "group", "message_id": "om_" + id},
	}
	if change != nil {
		change(&in)
	}
	return in
}

func directPrompt(in *CommandInput) {
	in.ChatAlias, in.ChatID = "direct", "oc_dm"
	in.Metadata["chat_type"] = "p2p"
}

func startFileResponse(t *testing.T, svc *Service, provider string, in CommandInput) string {
	t.Helper()
	sub := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: provider, IncludeUnmatchedMessages: true})
	defer sub.Close()
	mustDispatchAgentPrompt(t, svc, in)
	_ = receiveAgentEvent(t, sub)
	return startAgentResponse(t, svc, provider, in.DeliveryID, AgentResponseContent{Markdown: "working"}).ResponseID
}

func sendTestFile(svc *Service, responseID, operationID, name, data string) (AgentFollowUpReceipt, *notify.APIError) {
	return svc.SendAgentFile(context.Background(), SendAgentFileInput{
		Provider: "ibot", ResponseID: responseID, OperationID: operationID, FileName: name, Data: []byte(data),
	})
}

func wantCode(t *testing.T, apiErr *notify.APIError, code string, retryable bool) {
	t.Helper()
	if apiErr == nil || apiErr.Code != code || apiErr.Retryable != retryable {
		t.Fatalf("error = %#v, want %s retryable=%t", apiErr, code, retryable)
	}
}

func TestSendAgentFileLandsBesideTheAnswer(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		cardThread string
		change     func(*CommandInput)
		want       feishu.FileSendRequest
	}{
		{name: "direct message", change: directPrompt, want: feishu.FileSendRequest{ChatID: "oc_dm"}},
		{name: "direct thread from the card", cardThread: "omt_1", change: directPrompt, want: feishu.FileSendRequest{ReplyToMessageID: "om_card"}},
		{name: "direct thread from the prompt", change: func(in *CommandInput) {
			directPrompt(in)
			in.Metadata["thread_id"] = "omt_1"
		}, want: feishu.FileSendRequest{ReplyToMessageID: "om_card"}},
		{name: "group", want: feishu.FileSendRequest{ReplyToMessageID: "om_card"}},
		{name: "unconfigured group", change: func(in *CommandInput) {
			in.ChatAlias, in.ChatID, in.UnconfiguredGroup = "opaque", "oc_other", true
		}, want: feishu.FileSendRequest{ReplyToMessageID: "om_card"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			svc, backend := newFileTest(t)
			backend.threadID = testCase.cardThread
			responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", testCase.change))
			receipt, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
			if apiErr != nil {
				t.Fatal(apiErr)
			}
			if !strings.HasPrefix(receipt.FollowUpID, "file_") || receipt.MessageRef == "" || receipt.Duplicate {
				t.Fatalf("receipt = %#v", receipt)
			}
			got := backend.sends[0]
			if got.DedupeKey != receipt.FollowUpID || got.FileKey != "file_key" {
				t.Fatalf("send = %#v", got)
			}
			got.DedupeKey, got.FileKey = "", ""
			if got != testCase.want || backend.uploads[0] != "a.txt:hello" {
				t.Fatalf("send = %#v uploads = %q, want %#v", got, backend.uploads, testCase.want)
			}
		})
	}
}

// Every top-level message in a group shares one conversation route, so a later
// question must not pull the first answer's file toward it.
func TestSendAgentFileIgnoresALaterQuestionInTheSameConversation(t *testing.T) {
	svc, backend := newFileTest(t)
	first := startFileResponse(t, svc, "ibot", fileTestPrompt("evt_1", nil))
	backend.messageID = "om_second_card"
	startFileResponse(t, svc, "ibot", fileTestPrompt("evt_2", nil))
	if _, apiErr := sendTestFile(svc, first, "op", "a.txt", "hello"); apiErr != nil {
		t.Fatal(apiErr)
	}
	if got := backend.sends[0].ReplyToMessageID; got != "om_card" {
		t.Fatalf("file replied to %q, want the first answer's card", got)
	}
}

// A Start whose card was already sent skips the block that resolves the chat.
func TestSendAgentFileKnowsTheDirectChatAfterAStartRetry(t *testing.T) {
	svc, backend := newFileTest(t)
	sub := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
	mustDispatchAgentPrompt(t, svc, fileTestPrompt("evt", directPrompt))
	_ = receiveAgentEvent(t, sub)
	svc.agentBroker.mu.Lock()
	delivery := svc.agentBroker.deliveries["evt"]
	svc.agentBroker.mu.Unlock()
	delivery.mu.Lock()
	delivery.messageID = "om_card"
	delivery.mu.Unlock()
	responseID := startAgentResponse(t, svc, "ibot", "evt", AgentResponseContent{Markdown: "working"}).ResponseID
	if len(backend.sentCards) != 0 {
		t.Fatal("the fixture did not reproduce the skipped card send")
	}
	if _, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello"); apiErr != nil {
		t.Fatal(apiErr)
	}
	if got := backend.sends[0].ChatID; got != "oc_dm" {
		t.Fatalf("chat = %q", got)
	}
}

func TestSendAgentFileWorksAfterFinishWithoutTouchingTheCard(t *testing.T) {
	svc, _ := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	if _, apiErr := sendTestFile(svc, responseID, "op-1", "a.txt", "hello"); apiErr != nil {
		t.Fatal(apiErr)
	}
	// Revision 1 still being current shows the file did not advance the card.
	if _, apiErr := svc.FinishAgentResponse(context.Background(), FinishAgentResponseInput{
		Provider: "ibot", ResponseID: responseID, OperationID: "op-1", ExpectedRevision: 1,
		Outcome: AgentResponseOutcomeCompleted, Markdown: "done",
	}); apiErr != nil {
		t.Fatal(apiErr)
	}
	if _, apiErr := sendTestFile(svc, responseID, "op-2", "b.txt", "hello"); apiErr != nil {
		t.Fatal(apiErr)
	}
}

func TestSendAgentFileDoesNotBlockCardUpdatesWhileUploading(t *testing.T) {
	svc, backend := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	backend.uploading, backend.finishUpload = make(chan struct{}), make(chan struct{})
	done := make(chan *notify.APIError, 1)
	go func() {
		_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
		done <- apiErr
	}()
	<-backend.uploading
	_, inFlight := sendTestFile(svc, responseID, "op", "a.txt", "hello")
	_, update := svc.UpdateAgentResponse(context.Background(), UpdateAgentResponseInput{
		Provider: "ibot", ResponseID: responseID, OperationID: "up", ExpectedRevision: 1, Markdown: "working more",
	})
	close(backend.finishUpload)
	if update != nil {
		t.Fatalf("update during upload: %v", update)
	}
	wantCode(t, inFlight, "operation_in_flight", true)
	if apiErr := <-done; apiErr != nil {
		t.Fatal(apiErr)
	}
}

func TestSendAgentFileReplaysAndRejectsReuse(t *testing.T) {
	svc, backend := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	first, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	again, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
	if apiErr != nil || !again.Duplicate || again.FollowUpID != first.FollowUpID || again.MessageRef != first.MessageRef {
		t.Fatalf("replay = %#v, %v", again, apiErr)
	}
	_, apiErr = sendTestFile(svc, responseID, "op", "a.txt", "other bytes")
	wantCode(t, apiErr, "operation_conflict", false)
	_, apiErr = sendTestFile(svc, responseID, "op", "b.txt", "hello")
	wantCode(t, apiErr, "operation_conflict", false)
	if len(backend.uploads) != 1 || len(backend.sends) != 1 {
		t.Fatalf("uploads=%d sends=%d", len(backend.uploads), len(backend.sends))
	}
}

func TestSendAgentFileUploadFailureSendsNothingAndFreesTheOperation(t *testing.T) {
	svc, backend := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	backend.uploadErrs = []error{
		errors.New("reset"),
		&feishu.MessageSendError{Class: "api_rejected", HTTPStatus: 400, Code: 234006},
	}
	_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
	wantCode(t, apiErr, "file_upload_failed", true)
	_, apiErr = sendTestFile(svc, responseID, "op", "a.txt", "hello")
	wantCode(t, apiErr, "file_upload_failed", false)
	if len(backend.sends) != 0 {
		t.Fatal("a failed upload was sent")
	}
	if _, apiErr = sendTestFile(svc, responseID, "op", "b.txt", "corrected"); apiErr != nil {
		t.Fatal(apiErr)
	}
}

func TestSendAgentFileSendFailures(t *testing.T) {
	rejected := &feishu.MessageSendError{Class: "api_rejected", HTTPStatus: 400, Code: 230002}
	t.Run("an unclear send retries with the same identity and no second upload", func(t *testing.T) {
		svc, backend := newFileTest(t)
		responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
		backend.sendErrs = []error{context.DeadlineExceeded}
		_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
		wantCode(t, apiErr, "feishu_unavailable", true)
		if _, apiErr = sendTestFile(svc, responseID, "op", "a.txt", "hello"); apiErr != nil {
			t.Fatal(apiErr)
		}
		if len(backend.uploads) != 1 || len(backend.sends) != 2 || backend.sends[0] != backend.sends[1] {
			t.Fatalf("uploads=%d sends=%#v", len(backend.uploads), backend.sends)
		}
	})
	t.Run("a clean rejection was not sent", func(t *testing.T) {
		svc, backend := newFileTest(t)
		responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
		backend.sendErrs = []error{rejected}
		_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
		wantCode(t, apiErr, "feishu_rejected", false)
	})
	t.Run("a rejection after an unclear send stays unknown", func(t *testing.T) {
		svc, backend := newFileTest(t)
		responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
		backend.sendErrs = []error{context.DeadlineExceeded, rejected}
		_, _ = sendTestFile(svc, responseID, "op", "a.txt", "hello")
		_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
		wantCode(t, apiErr, "send_state_unknown", false)
	})
	t.Run("an unclear send is never repeated past the dedupe window", func(t *testing.T) {
		svc, backend := newFileTest(t)
		responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
		backend.sendErrs = []error{context.DeadlineExceeded}
		_, _ = sendTestFile(svc, responseID, "op", "a.txt", "hello")
		ledger := &svc.agentBroker.lookupResponse("ibot", responseID).files
		ledger.mu.Lock()
		ledger.operations["op"].ambiguousAt = time.Now().Add(-time.Hour)
		ledger.mu.Unlock()
		_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "hello")
		wantCode(t, apiErr, "send_retry_expired", false)
		if len(backend.sends) != 1 {
			t.Fatalf("sends = %d", len(backend.sends))
		}
	})
}

func TestSendAgentFileAuthorizationAndLimits(t *testing.T) {
	svc, backend := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	send := func(provider, response, name string, data []byte) *notify.APIError {
		_, apiErr := svc.SendAgentFile(context.Background(), SendAgentFileInput{
			Provider: provider, ResponseID: response, OperationID: "op", FileName: name, Data: data,
		})
		return apiErr
	}
	ok := []byte("x")
	wantCode(t, send("ungranted", responseID, "a.txt", ok), "provider_scope_denied", false)
	wantCode(t, send("other", responseID, "a.txt", ok), "unknown_response", false)
	wantCode(t, send("ibot", "missing", "a.txt", ok), "unknown_response", false)
	wantCode(t, send("ibot", responseID, "a.txt", nil), "invalid_file", false)
	wantCode(t, send("ibot", responseID, "a.txt", make([]byte, MaxAgentFileBytes+1)), "invalid_file", false)
	for _, name := range []string{"", "  ", ".", "..", "a/b", `a\b`, "a\nb", "a\x00", "a\u202egpj.exe", "\xff", strings.Repeat("a", 257)} {
		wantCode(t, send("ibot", responseID, name, ok), "invalid_file", false)
	}
	if len(backend.uploads) != 0 {
		t.Fatal("a refused file reached Feishu")
	}
	if apiErr := send("ibot", responseID, "崩溃 日志.log", make([]byte, MaxAgentFileBytes)); apiErr != nil {
		t.Fatalf("a file at the limit was refused: %v", apiErr)
	}
	for i := 1; i < maxResponseFiles; i++ {
		if _, apiErr := sendTestFile(svc, responseID, strings.Repeat("o", i+3), "a.txt", "x"); apiErr != nil {
			t.Fatal(apiErr)
		}
	}
	_, apiErr := sendTestFile(svc, responseID, "one-too-many", "a.txt", "x")
	wantCode(t, apiErr, "too_many_files", false)
}

func TestSendAgentFileStopsWhenTheChannelAliasIsRemoved(t *testing.T) {
	svc, backend := newFileTest(t)
	responseID := startFileResponse(t, svc, "ibot", fileTestPrompt("evt", nil))
	delete(svc.cfg().Channels, "ops")
	_, apiErr := sendTestFile(svc, responseID, "op", "a.txt", "x")
	wantCode(t, apiErr, "unknown_response", false)
	if len(backend.uploads) != 0 {
		t.Fatal("a file was uploaded for a removed channel")
	}
}
