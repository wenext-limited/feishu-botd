package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/directpost"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/ownership"
)

// dmStep scripts one Feishu call. err alone is a failed call that delivered
// nothing; deliver with err is a send Feishu accepted whose answer was lost.
type dmStep struct {
	err     error
	deliver bool
}

// fakeDMFeishu models the part of Feishu a direct post depends on: a message
// UUID (seeded by Source+DedupeKey) is delivered at most once, and a repeat
// of the same UUID returns the message already delivered.
type fakeDMFeishu struct {
	*fakePostBackend

	mu        sync.Mutex
	script    []dmStep
	calls     []feishu.PostMessageRequest
	delivered map[string]string
	next      int
}

func newFakeDMFeishu() *fakeDMFeishu {
	return &fakeDMFeishu{fakePostBackend: newFakePostBackend(), delivered: make(map[string]string)}
}

func (f *fakeDMFeishu) PostMessage(_ context.Context, req feishu.PostMessageRequest) (feishu.PostedMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	step := dmStep{}
	if len(f.script) > 0 {
		step, f.script = f.script[0], f.script[1:]
	}
	if step.err != nil && !step.deliver {
		return feishu.PostedMessage{}, step.err
	}
	uuid := req.Content.Source + "\x00" + req.Content.DedupeKey
	messageID, ok := f.delivered[uuid]
	if !ok {
		f.next++
		messageID = fmt.Sprintf("om_dm_%d", f.next)
		f.delivered[uuid] = messageID
	}
	if step.err != nil {
		return feishu.PostedMessage{}, step.err
	}
	return feishu.PostedMessage{MessageIDs: []string{messageID}, ChatID: "oc_p2p_alice"}, nil
}

func (f *fakeDMFeishu) snapshot() (calls []feishu.PostMessageRequest, delivered int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]feishu.PostMessageRequest(nil), f.calls...), len(f.delivered)
}

func (f *fakeDMFeishu) setScript(steps ...dmStep) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.script = steps
}

var (
	errDMTransport = &feishu.MessageSendError{Operation: "message_create", Class: "transport", Retryable: true}
	errDMServer    = &feishu.MessageSendError{Operation: "message_create", Class: "api_rejected", HTTPStatus: 500, Code: 1, Retryable: false}
	errDMRejected  = &feishu.MessageSendError{Operation: "message_create", Class: "api_rejected", HTTPStatus: 400, Code: 230013}
	errDMRateLimit = &feishu.MessageSendError{Operation: "message_create", Class: "api_rejected", HTTPStatus: 429, Code: 99991400, Retryable: true}
	// The sender's own retries passed through an attempt with no answer
	// before Feishu rate-limited or rejected the last one.
	errDMRateLimitAfterLoss = &feishu.MessageSendError{Operation: "message_create", Class: "api_rejected", HTTPStatus: 429, Code: 99991400, Retryable: true, EarlierAttemptUncertain: true}
	errDMRejectedAfterLoss  = &feishu.MessageSendError{Operation: "message_create", Class: "api_rejected", HTTPStatus: 400, Code: 230013, EarlierAttemptUncertain: true}
)

// directConfig has two apps. approvals may send direct messages through
// support only, and has no proactive grant; commons is proactive but has no
// direct grant; ibot takes unmatched messages.
func directConfig() config.Config {
	cfg := commonsConfig()
	support := cfg.Apps["support"]
	support.Commands.BotOpenID = "ou_bot"
	cfg.Apps["support"] = support
	cfg.Apps["other"] = config.AppConfig{AppID: "app2", AppSecret: "secret2", Commands: config.CommandConfig{Enabled: true}}
	cfg.AgentProviders["approvals"] = config.AgentProviderConfig{
		AllowUnmatchedMessages: true, AllowMessageReactions: true,
		AllowDirectPosts: true, DirectMessageApp: "support",
	}
	return cfg
}

type directHarness struct {
	t      *testing.T
	dir    string
	feishu *fakeDMFeishu
	other  *fakeDMFeishu
	owners *fakeOwnerStore
	svc    *Service
}

func newDirectHarness(t *testing.T) *directHarness {
	t.Helper()
	h := &directHarness{t: t, dir: t.TempDir(), feishu: newFakeDMFeishu(), other: newFakeDMFeishu(),
		owners: &fakeOwnerStore{owners: make(map[string]ownership.Owner)}}
	h.restart()
	return h
}

// restart builds a fresh service over the same state dir, Feishu and
// ownership store: everything in-process is lost, the ledger is reloaded.
func (h *directHarness) restart() {
	h.t.Helper()
	store, err := directpost.Open(h.dir, 7*24*time.Hour)
	if err != nil {
		h.t.Fatalf("open direct post store: %v", err)
	}
	h.svc = NewMultiAppService(directConfig(), map[string]feishu.Sender{"support": h.feishu, "other": h.other}, dedupe.NewMemoryStore(time.Hour), nil)
	h.svc.SetAgentOwnershipStore(h.owners)
	h.svc.SetDirectPostStore(store)
}

func directInput(operationID string) PostAgentMessageInput {
	return PostAgentMessageInput{
		Provider:     "approvals",
		OperationID:  operationID,
		DirectUserID: "ou_alice",
		Markdown:     "**审批**：请确认发布 v1.2",
		Summary:      "待你审批",
	}
}

func (h *directHarness) post(in PostAgentMessageInput) (AgentPostReceipt, string) {
	h.t.Helper()
	receipt, apiErr := h.svc.PostAgentMessage(context.Background(), in)
	if apiErr != nil {
		return receipt, apiErr.Code
	}
	return receipt, ""
}

func TestDirectPostSendsOneOwnedMessageByOpenID(t *testing.T) {
	h := newDirectHarness(t)
	receipt, code := h.post(directInput("approve-1"))
	if code != "" {
		t.Fatalf("direct post error = %s", code)
	}
	calls, delivered := h.feishu.snapshot()
	if len(calls) != 1 || delivered != 1 {
		t.Fatalf("calls=%d delivered=%d, want 1/1", len(calls), delivered)
	}
	call := calls[0]
	if call.ReceiveOpenID != "ou_alice" || call.ChatID != "" || call.ReplyToMessageID != "" || call.ReplyInThread ||
		call.Content.MentionUserID != "" || call.Content.Source != agentDirectPostSource || call.Content.DedupeKey == "" {
		t.Fatalf("direct send request = %#v", call)
	}
	if receipt.MessageRef != feishu.MessageRefForApp("support", "om_dm_1") || receipt.ThreadRef != "" || receipt.Duplicate {
		t.Fatalf("receipt = %#v", receipt)
	}
	if owner := h.owners.owners[receipt.MessageRef]; owner.Provider != "approvals" {
		t.Fatalf("owner = %#v, want approvals", owner)
	}
	if other, _ := h.other.snapshot(); len(other) != 0 {
		t.Fatal("direct post used an app other than direct_message_app")
	}
}

func TestDirectPostReplaysAcrossRestartWithoutResending(t *testing.T) {
	h := newDirectHarness(t)
	first, code := h.post(directInput("approve-1"))
	if code != "" {
		t.Fatalf("first post = %s", code)
	}
	again, code := h.post(directInput("approve-1"))
	if code != "" || !again.Duplicate || again.MessageRef != first.MessageRef {
		t.Fatalf("in-process replay = %#v %s", again, code)
	}
	h.restart()
	replayed, code := h.post(directInput("approve-1"))
	if code != "" || !replayed.Duplicate || replayed.MessageRef != first.MessageRef {
		t.Fatalf("post-restart replay = %#v %s", replayed, code)
	}
	if calls, delivered := h.feishu.snapshot(); len(calls) != 1 || delivered != 1 {
		t.Fatalf("calls=%d delivered=%d, want exactly one send", len(calls), delivered)
	}
	changed := directInput("approve-1")
	changed.Markdown = "different approval"
	if _, code := h.post(changed); code != "operation_conflict" {
		t.Fatalf("changed content after restart = %s, want operation_conflict", code)
	}
}

// failingOwnerStore fails a set number of Puts, as a full disk would.
type failingOwnerStore struct {
	*fakeOwnerStore
	failures int
}

func (s *failingOwnerStore) Put(messageRef, provider string, now time.Time) error {
	if s.failures > 0 {
		s.failures--
		return errors.New("disk full")
	}
	return s.fakeOwnerStore.Put(messageRef, provider, now)
}

func TestDirectPostSentButNotOwnedIsRepairedBySameOperationRetry(t *testing.T) {
	h := newDirectHarness(t)
	failing := &failingOwnerStore{fakeOwnerStore: h.owners, failures: 1}
	h.svc.SetAgentOwnershipStore(failing)

	if _, code := h.post(directInput("approve-1")); code != "ownership_store_unavailable" {
		t.Fatalf("ownership failure = %s, want ownership_store_unavailable", code)
	}
	// The daemon dies here: the message exists in Feishu, nothing owns it.
	h.restart()
	receipt, code := h.post(directInput("approve-1"))
	if code != "" || receipt.Duplicate {
		t.Fatalf("retry after restart = %#v %s", receipt, code)
	}
	calls, delivered := h.feishu.snapshot()
	if delivered != 1 || len(calls) != 2 || calls[0].Content.DedupeKey != calls[1].Content.DedupeKey {
		t.Fatalf("calls=%d delivered=%d; retry must reuse the UUID seed and deliver nothing new", len(calls), delivered)
	}
	if receipt.MessageRef != feishu.MessageRefForApp("support", "om_dm_1") || h.owners.owners[receipt.MessageRef].Provider != "approvals" {
		t.Fatalf("repaired receipt/owner = %#v %#v", receipt, h.owners.owners[receipt.MessageRef])
	}
}

func TestDirectPostAcceptedButAnswerLostRetriesToTheSameMessage(t *testing.T) {
	h := newDirectHarness(t)
	h.feishu.setScript(dmStep{err: errDMTransport, deliver: true})
	_, code := h.post(directInput("approve-1"))
	if code != "feishu_unavailable" {
		t.Fatalf("lost answer = %s, want retryable feishu_unavailable", code)
	}
	h.restart()
	receipt, code := h.post(directInput("approve-1"))
	if code != "" {
		t.Fatalf("retry = %s", code)
	}
	if _, delivered := h.feishu.snapshot(); delivered != 1 {
		t.Fatalf("delivered = %d, want 1", delivered)
	}
	if receipt.MessageRef != feishu.MessageRefForApp("support", "om_dm_1") {
		t.Fatalf("receipt = %#v", receipt)
	}
}

func TestDirectPostNeverResendsAfterTheSafeWindow(t *testing.T) {
	h := newDirectHarness(t)
	h.feishu.setScript(dmStep{err: errDMTransport})
	if _, code := h.post(directInput("approve-1")); code != "feishu_unavailable" {
		t.Fatalf("ambiguous failure = %s", code)
	}
	// Age the recorded intent past Feishu's one-hour UUID dedupe window.
	store, err := directpost.Open(h.dir, 7*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	record, found, err := store.Get("approvals", "approve-1", time.Now())
	if err != nil || !found || record.State != directpost.Attempting {
		t.Fatalf("recorded intent = %#v found=%v err=%v", record, found, err)
	}
	record.FirstAttempt = time.Now().Add(-2 * time.Hour)
	if err := store.Put("approvals", "approve-1", record, time.Now()); err != nil {
		t.Fatal(err)
	}
	h.restart()
	if _, code := h.post(directInput("approve-1")); code != "send_retry_expired" {
		t.Fatalf("expired retry = %s, want send_retry_expired", code)
	}
	if _, code := h.post(directInput("approve-1")); code != "send_retry_expired" {
		t.Fatalf("second expired retry = %s, want send_retry_expired", code)
	}
	if calls, _ := h.feishu.snapshot(); len(calls) != 1 {
		t.Fatalf("Feishu calls = %d; an expired operation must never be sent again", len(calls))
	}
	if _, code := h.post(directInput("approve-2")); code != "" {
		t.Fatalf("a new operation is unaffected: %s", code)
	}
}

func TestDirectPostOutcomeClasses(t *testing.T) {
	tests := []struct {
		name       string
		steps      []dmStep
		wantCode   string
		retryable  bool
		wantRecord bool
	}{
		{"definitive rejection releases", []dmStep{{err: errDMRejected}}, "direct_message_rejected", false, false},
		{"rate limit releases and retries", []dmStep{{err: errDMRateLimit}}, "feishu_unavailable", true, false},
		{"transport is uncertain and pinned", []dmStep{{err: errDMTransport}}, "feishu_unavailable", true, true},
		{"non-retryable server error is unknown", []dmStep{{err: errDMServer}}, "send_state_unknown", false, true},
		{"rate limit behind a lost inner attempt is pinned", []dmStep{{err: errDMRateLimitAfterLoss}}, "feishu_unavailable", true, true},
		{"rejection behind a lost inner attempt is unknown", []dmStep{{err: errDMRejectedAfterLoss}}, "send_state_unknown", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newDirectHarness(t)
			h.feishu.setScript(tt.steps...)
			_, apiErr := h.svc.PostAgentMessage(context.Background(), directInput("approve-1"))
			if apiErr == nil || apiErr.Code != tt.wantCode || apiErr.Retryable != tt.retryable {
				t.Fatalf("error = %#v, want %s retryable=%v", apiErr, tt.wantCode, tt.retryable)
			}
			store, _ := directpost.Open(h.dir, time.Hour)
			if _, found, _ := store.Get("approvals", "approve-1", time.Now()); found != tt.wantRecord {
				t.Fatalf("ledger record kept = %v, want %v", found, tt.wantRecord)
			}
			changed := directInput("approve-1")
			changed.Markdown = "corrected"
			_, code := h.post(changed)
			if tt.wantRecord && code != "operation_conflict" {
				t.Fatalf("content change after an uncertain attempt = %s, want operation_conflict", code)
			}
			if !tt.wantRecord && code != "" {
				t.Fatalf("a definitively unsent operation id must be reusable, got %s", code)
			}
		})
	}
}

func TestDirectPostRejectionAfterAnUncertainAttemptStaysUnknown(t *testing.T) {
	h := newDirectHarness(t)
	h.feishu.setScript(dmStep{err: errDMTransport}, dmStep{err: errDMRejected})
	if _, code := h.post(directInput("approve-1")); code != "feishu_unavailable" {
		t.Fatalf("first = %s", code)
	}
	if _, code := h.post(directInput("approve-1")); code != "send_state_unknown" {
		t.Fatalf("rejection after an uncertain attempt = %s, want send_state_unknown", code)
	}
}

// failingDirectStore refuses to record anything.
type failingDirectStore struct{ directPostStore }

func (failingDirectStore) Get(string, string, time.Time) (directpost.Record, bool, error) {
	return directpost.Record{}, false, nil
}

func (failingDirectStore) Put(string, string, directpost.Record, time.Time) error {
	return errors.New("read-only file system")
}

func TestDirectPostSendsNothingWhenTheIntentCannotBeRecorded(t *testing.T) {
	h := newDirectHarness(t)
	h.svc.SetDirectPostStore(failingDirectStore{})
	_, apiErr := h.svc.PostAgentMessage(context.Background(), directInput("approve-1"))
	if apiErr == nil || apiErr.Code != "direct_post_store_unavailable" || !apiErr.Retryable {
		t.Fatalf("error = %#v", apiErr)
	}
	if calls, _ := h.feishu.snapshot(); len(calls) != 0 {
		t.Fatal("Feishu was called before the intent was durable")
	}
}

func TestDirectPostInFlightOperationIsRefused(t *testing.T) {
	h := newDirectHarness(t)
	key := directpost.Key("approvals", "approve-1")
	if !h.svc.directPostClaims.claim(key) {
		t.Fatal("claim")
	}
	_, apiErr := h.svc.PostAgentMessage(context.Background(), directInput("approve-1"))
	if apiErr == nil || apiErr.Code != "operation_in_flight" || !apiErr.Retryable {
		t.Fatalf("error = %#v", apiErr)
	}
	h.svc.directPostClaims.release(key)
	if _, code := h.post(directInput("approve-1")); code != "" {
		t.Fatalf("after release = %s", code)
	}
}

func TestDirectPostValidationSendsNothing(t *testing.T) {
	long := strings.Repeat(strings.Repeat("approval detail ", 60)+"\n\n", 6)
	tests := []struct {
		name   string
		mutate func(*PostAgentMessageInput)
		code   string
	}{
		{"email", func(in *PostAgentMessageInput) { in.DirectUserID = "alice@example.com" }, "invalid_user_id"},
		{"union id", func(in *PostAgentMessageInput) { in.DirectUserID = "on_abc" }, "invalid_user_id"},
		{"user id", func(in *PostAgentMessageInput) { in.DirectUserID = "a1b2c3" }, "invalid_user_id"},
		{"bare prefix", func(in *PostAgentMessageInput) { in.DirectUserID = "ou_" }, "invalid_user_id"},
		{"odd characters", func(in *PostAgentMessageInput) { in.DirectUserID = "ou_a/../b" }, "invalid_user_id"},
		{"the bot itself", func(in *PostAgentMessageInput) { in.DirectUserID = "ou_bot" }, "invalid_user_id"},
		{"thread", func(in *PostAgentMessageInput) { in.ReplyInThread = true }, "direct_target_option"},
		{"mention", func(in *PostAgentMessageInput) { in.MentionUserID = "ou_alice" }, "direct_target_option"},
		{"two targets", func(in *PostAgentMessageInput) { in.ChatAlias = "refund-backend" }, "invalid_target"},
		{"splits into parts", func(in *PostAgentMessageInput) { in.Markdown = long }, "content_too_large"},
		{"no grant", func(in *PostAgentMessageInput) { in.Provider = "commons" }, "provider_scope_denied"},
		{"unknown provider", func(in *PostAgentMessageInput) { in.Provider = "nobody" }, "provider_scope_denied"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newDirectHarness(t)
			in := directInput("approve-1")
			tt.mutate(&in)
			if _, code := h.post(in); code != tt.code {
				t.Fatalf("code = %s, want %s", code, tt.code)
			}
			if calls, _ := h.feishu.snapshot(); len(calls) != 0 {
				t.Fatal("Feishu was called for a refused request")
			}
			store, _ := directpost.Open(h.dir, time.Hour)
			if _, found, _ := store.Get(in.Provider, "approve-1", time.Now()); found {
				t.Fatal("a refused request left a ledger record")
			}
		})
	}
}

func TestDirectPostIsUnsupportedWithoutItsAppOrLedger(t *testing.T) {
	h := newDirectHarness(t)
	h.svc.SetDirectPostStore(nil)
	if _, code := h.post(directInput("approve-1")); code != "direct_posts_unsupported" {
		t.Fatalf("no ledger = %s", code)
	}

	h = newDirectHarness(t)
	cfg := directConfig()
	provider := cfg.AgentProviders["approvals"]
	provider.AllowedApps, provider.AllowedAppsConfigured = []string{"other"}, true
	cfg.AgentProviders["approvals"] = provider
	h.svc.cfgRef.Store(&cfg)
	if _, code := h.post(directInput("approve-1")); code != "direct_posts_unsupported" {
		t.Fatalf("direct_message_app no longer allowed = %s", code)
	}

	h = newDirectHarness(t)
	h.svc.backendsMu.Lock()
	delete(h.svc.backends, "support")
	h.svc.backendsMu.Unlock()
	if _, code := h.post(directInput("approve-1")); code != "direct_posts_unsupported" {
		t.Fatalf("no backend = %s", code)
	}
	if calls, _ := h.feishu.snapshot(); len(calls) != 0 {
		t.Fatal("Feishu was called")
	}
}

func TestDirectPostGrantIsIndependentOfProactiveMessages(t *testing.T) {
	h := newDirectHarness(t)
	if h.svc.cfg().ProviderAllowsProactiveMessages("approvals") {
		t.Fatal("fixture: approvals must not hold allow_proactive_messages")
	}
	if _, code := h.post(directInput("approve-1")); code != "" {
		t.Fatalf("direct post without the proactive grant = %s", code)
	}
	group := postInput("group-1")
	group.Provider = "approvals"
	if _, code := h.post(group); code != "provider_scope_denied" {
		t.Fatalf("direct grant must not unlock group posts: %s", code)
	}
}

func TestDirectPostReplyAndReactionRouteOnlyToTheOwnerFromTheSameApp(t *testing.T) {
	h := newDirectHarness(t)
	approvals := mustSubscribeAgent(t, h.svc, AgentSubscribeOptions{Provider: "approvals", IncludeUnmatchedMessages: true, IncludeMessageReactions: true})
	ibot := mustSubscribeAgent(t, h.svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
	receipt, code := h.post(directInput("approve-1"))
	if code != "" {
		t.Fatal(code)
	}

	dmReply := func(app, deliveryID string) CommandInput {
		return CommandInput{
			AppAlias: app, DeliveryID: deliveryID, Prompt: "同意", ConversationID: "conv_dm_" + app,
			ChatAlias: "direct", ChatID: "oc_p2p_alice", SenderID: "ou_alice", HumanSender: true,
			Metadata: map[string]string{"chat_type": "p2p", "message_id": "om_reply_" + deliveryID, "parent_id": "om_dm_1"},
		}
	}
	mustDispatchAgentPrompt(t, h.svc, dmReply("support", "d1"))
	event := receiveAgentEvent(t, approvals)
	if event.ChatAlias != "direct" || event.Message == nil || event.Message.ReplyToMessageRef != receipt.MessageRef {
		t.Fatalf("owner reply event = %#v", event)
	}
	select {
	case leaked := <-ibot.C:
		t.Fatalf("an owned DM reply reached another provider: %#v", leaked)
	case <-time.After(50 * time.Millisecond):
	}

	// The same Feishu message id arriving through another app is a different
	// message: it is not a reply to the approval.
	mustDispatchAgentPrompt(t, h.svc, dmReply("other", "d2"))
	for _, sub := range []*AgentSubscription{approvals, ibot} {
		select {
		case got := <-sub.C:
			if got.Message != nil && got.Message.ReplyToMessageRef != "" {
				t.Fatalf("cross-app message carried a reply ref: %#v", got.Message)
			}
		case <-time.After(50 * time.Millisecond):
		}
	}

	react := func(app, deliveryID string) {
		t.Helper()
		if apiErr := h.svc.DispatchAgentMessageReaction(context.Background(), AgentMessageReactionInput{
			AppAlias: app, DeliveryID: deliveryID, MessageRef: feishu.MessageRefForApp(app, "om_dm_1"),
			SenderID: "ou_alice", ReactionType: "THUMBSUP", Operation: MessageReactionAdded,
		}); apiErr != nil {
			t.Fatalf("dispatch reaction: %v", apiErr)
		}
	}
	react("support", "r1")
	select {
	case got := <-approvals.C:
		if got.MessageReaction == nil || got.MessageReaction.MessageRef != receipt.MessageRef {
			t.Fatalf("owner reaction = %#v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("owner did not receive the reaction")
	}
	react("other", "r2")
	select {
	case got := <-approvals.C:
		t.Fatalf("a reaction from another app reached the owner: %#v", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestDirectPostRefIsNotAnotherProvidersReplyTarget(t *testing.T) {
	h := newDirectHarness(t)
	receipt, code := h.post(directInput("approve-1"))
	if code != "" {
		t.Fatal(code)
	}
	for _, provider := range []string{"commons", "approvals"} {
		in := postInput("reply-" + provider)
		in.Provider, in.ChatAlias, in.ReplyToMessageRef = provider, "", receipt.MessageRef
		_, code := h.post(in)
		if code != "unknown_message" && code != "provider_scope_denied" {
			t.Fatalf("%s replying to a direct ref = %s, want a refusal", provider, code)
		}
	}
	if calls, _ := h.feishu.snapshot(); len(calls) != 1 {
		t.Fatalf("Feishu calls = %d, want only the original send", len(calls))
	}
}

func TestDirectPostWindowIsMeasuredFromTheRecordedIntent(t *testing.T) {
	first := time.Now()
	if directRetryWindowExhausted(first.Add(10*time.Minute), time.Second, first) {
		t.Fatal("window closed after ten minutes")
	}
	// A record reloaded after a restart carries only wall time.
	if !directRetryWindowExhausted(first.Add(2*time.Hour), time.Second, first.Round(0)) {
		t.Fatal("window still open two wall-clock hours after the intent")
	}
	if !directRetryWindowExhausted(first.Add(time.Hour-time.Second), time.Second, first) {
		t.Fatal("an attempt that could end past the hour must not start")
	}
}
