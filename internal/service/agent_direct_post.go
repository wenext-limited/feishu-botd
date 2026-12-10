package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"feishu-botd/internal/directpost"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/notify"
)

// agentDirectPostSource names the direct-post path in the outbound message
// UUID seed. The seed is derived from provider, operation id and content, so
// every retry of one operation, across restarts too, reuses the UUID Feishu
// deduplicates for one hour.
const agentDirectPostSource = "agent_direct_post"

const maxDirectUserIDBytes = 128

// directPostStore is the durable ledger PostAgentMessage's direct target
// records every send in before calling Feishu.
type directPostStore interface {
	Get(provider, operationID string, now time.Time) (directpost.Record, bool, error)
	Put(provider, operationID string, rec directpost.Record, now time.Time) error
	Delete(provider, operationID string) error
}

// SetDirectPostStore installs the durable direct-send ledger. Without it a
// direct post is refused as direct_posts_unsupported: botd will not send an
// approval it could not later prove it already sent.
func (s *Service) SetDirectPostStore(store directPostStore) {
	s.directPosts = store
}

// directPostClaims serializes attempts of one operation inside this process.
// The durable record says what happened before; this says what is happening
// now.
type directPostClaims struct {
	mu   sync.Mutex
	held map[string]struct{}
}

func (c *directPostClaims) claim(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held == nil {
		c.held = make(map[string]struct{})
	}
	if _, busy := c.held[key]; busy {
		return false
	}
	c.held[key] = struct{}{}
	return true
}

func (c *directPostClaims) release(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.held, key)
}

// postDirectMessage sends one new root direct message to an open_id of the
// provider's direct_message_app. The caller has validated the common fields
// and that no other target or thread/mention option is set.
//
// Every outcome is one of three kinds, and the error codes keep them apart:
// definitely not sent (bad input, no grant, unsupported, Feishu definitively
// rejected the only attempt, the ledger could not record the intent),
// unknown (feishu_unavailable, ownership_store_unavailable or
// operation_in_flight, retry with the same operation_id; send_state_unknown
// or send_retry_expired, never resend), and sent (success, duplicate on a
// replay). operation_conflict means the operation id was already attempted,
// so its message may exist: it is never a reason to resend under a new id.
func (s *Service) postDirectMessage(ctx context.Context, provider, operationID, userID, markdown, summary string) (AgentPostReceipt, *notify.APIError) {
	if !validDirectUserID(userID) {
		return AgentPostReceipt{}, notify.BadRequest("invalid_user_id", "direct_user_id must be an open_id (ou_...)")
	}
	cfg := s.cfg()
	if !cfg.ProviderAllowsDirectPosts(provider) {
		return AgentPostReceipt{}, providerScopeDenied()
	}
	appAlias, ok := cfg.ProviderDirectMessageApp(provider)
	if !ok {
		return AgentPostReceipt{}, directPostsUnsupported()
	}
	if bot := strings.TrimSpace(cfg.Apps[appAlias].Commands.BotOpenID); bot != "" && bot == userID {
		return AgentPostReceipt{}, notify.BadRequest("invalid_user_id", "direct_user_id must name a person, not the bot")
	}
	backend, ok := s.backendForApp(appAlias)
	if !ok || backend.poster == nil || s.directPosts == nil {
		return AgentPostReceipt{}, directPostsUnsupported()
	}

	fingerprint := hashJSON(struct {
		Target   string
		App      string
		UserID   string
		Markdown string
		Summary  string
	}{"direct", appAlias, userID, markdown, summary})
	content := notify.Request{
		Source:    agentDirectPostSource,
		DedupeKey: hashJSON([3]string{provider, operationID, fingerprint}),
		Title:     summary,
		Markdown:  markdown,
	}
	// One approval is one reply anchor: content that would split into
	// several Feishu messages is refused before anything is recorded or sent.
	parts, err := feishu.OrdinaryMessagePartCount(content)
	if err != nil {
		return AgentPostReceipt{}, notify.BadRequest("invalid_content", "markdown cannot be rendered as a message")
	}
	if parts != 1 {
		return AgentPostReceipt{}, notify.BadRequest("content_too_large", "a direct message must fit one Feishu message")
	}

	claimKey := directpost.Key(provider, operationID)
	if !s.directPostClaims.claim(claimKey) {
		return AgentPostReceipt{}, notify.NewAPIError(409, "operation_in_flight", "another attempt for this message is in flight", true)
	}
	defer s.directPostClaims.release(claimKey)

	now := time.Now()
	record, found, err := s.directPosts.Get(provider, operationID, now)
	if err != nil {
		return AgentPostReceipt{}, directPostStoreUnavailable()
	}
	if found {
		if record.Fingerprint != fingerprint || record.AppAlias != appAlias {
			return AgentPostReceipt{}, notify.NewAPIError(409, "operation_conflict", "operation id reused with different content", false)
		}
		if record.State == directpost.Complete {
			// Ownership is idempotent; refresh it in case the first attempt
			// recorded the send but crashed before ownership was durable.
			if s.agentOwners != nil {
				if err := s.agentOwners.Put(record.MessageRef, provider, now); err != nil {
					return AgentPostReceipt{}, ownershipStoreUnavailable()
				}
			}
			return AgentPostReceipt{MessageRef: record.MessageRef, ThreadRef: record.ThreadRef, Duplicate: true}, nil
		}
		// An earlier attempt may have delivered the message. Retrying is safe
		// only while the whole attempt still fits Feishu's UUID dedupe window,
		// anchored at the first recorded intent, which is never later than the
		// first real send.
		if directRetryWindowExhausted(now, cfg.SendTimeout, record.FirstAttempt) {
			return AgentPostReceipt{}, closedAgentSendError("send_retry_expired")
		}
	} else {
		record = directpost.Record{
			Fingerprint:  fingerprint,
			AppAlias:     appAlias,
			State:        directpost.Attempting,
			FirstAttempt: now,
		}
		// The intent must be durable before Feishu can possibly see the send.
		if err := s.directPosts.Put(provider, operationID, record, now); err != nil {
			return AgentPostReceipt{}, directPostStoreUnavailable()
		}
	}
	firstAttempt := !found

	sendCtx, cancel := context.WithTimeout(ctx, cfg.SendTimeout)
	defer cancel()
	posted, err := backend.poster.PostMessage(sendCtx, feishu.PostMessageRequest{
		ReceiveOpenID: userID,
		Content:       content,
	})
	correlation := hashJSON([2]string{provider, operationID})
	if err != nil {
		s.logFeishuFailure("agent direct post", "post", correlation, err)
		switch {
		case len(posted.MessageIDs) > 0:
			// Cannot happen for one part; if it does, something was delivered
			// and the operation is pinned exactly as an ambiguous failure.
			return AgentPostReceipt{}, closedAgentSendError("send_state_unknown")
		case directSendMayHaveDelivered(err):
			// The record stays Attempting: only the same content may retry,
			// and only inside the window. This includes a definitive final
			// error behind which the sender's own retries hid an uncertain
			// earlier attempt.
			if isRetryableMessageFailure(err) {
				return AgentPostReceipt{}, notify.NewAPIError(502, "feishu_unavailable", "Feishu direct message outcome is unknown; retry with the same operation_id", true)
			}
			return AgentPostReceipt{}, closedAgentSendError("send_state_unknown")
		case !firstAttempt:
			// Feishu answered this attempt, but an earlier one may still have
			// delivered the message. Keep the record pinned.
			if isRetryableMessageFailure(err) {
				return AgentPostReceipt{}, notify.NewAPIError(502, "feishu_unavailable", "Feishu temporarily refused the direct message", true)
			}
			return AgentPostReceipt{}, closedAgentSendError("send_state_unknown")
		default:
			// Feishu definitively answered the only attempt: nothing was sent.
			if err := s.directPosts.Delete(provider, operationID); err != nil {
				s.logger.Warn("direct post ledger release failed", "correlation", opaqueLogCorrelationID("direct-post", correlation))
			}
			if isRetryableMessageFailure(err) {
				return AgentPostReceipt{}, notify.NewAPIError(502, "feishu_unavailable", "Feishu temporarily refused the direct message", true)
			}
			return AgentPostReceipt{}, notify.NewAPIError(412, "direct_message_rejected", "Feishu rejected the direct message recipient", false)
		}
	}
	if len(posted.MessageIDs) != 1 {
		return AgentPostReceipt{}, closedAgentSendError("send_state_unknown")
	}

	messageRef := feishu.MessageRefForApp(appAlias, posted.MessageIDs[0])
	threadRef := feishu.ThreadRefForApp(appAlias, posted.ThreadID)
	// Ownership is what routes a reply or reaction back to this provider. If
	// it cannot be recorded the send is still pinned as Attempting, and a
	// retry inside the window gets the same message back from Feishu and
	// records it then.
	if s.agentOwners != nil {
		if err := s.agentOwners.Put(messageRef, provider, time.Now()); err != nil {
			return AgentPostReceipt{}, ownershipStoreUnavailable()
		}
	}
	record.State, record.MessageRef, record.ThreadRef = directpost.Complete, messageRef, threadRef
	if err := s.directPosts.Put(provider, operationID, record, time.Now()); err != nil {
		// The message is sent and owned. A retry inside the window still
		// replays it through Feishu's dedupe; after the window it is refused
		// rather than sent again.
		s.logger.Warn("direct post ledger completion failed", "correlation", opaqueLogCorrelationID("direct-post", correlation))
	}
	return AgentPostReceipt{MessageRef: messageRef, ThreadRef: threadRef}, nil
}

// directSendMayHaveDelivered reports whether a failed direct send may still
// have created the message: the final answer was missing or a server error,
// or the sender's internal retries passed through such an attempt first.
func directSendMayHaveDelivered(err error) bool {
	if isAmbiguousMessageFailure(err) {
		return true
	}
	var sendErr *feishu.MessageSendError
	return errors.As(err, &sendErr) && sendErr.EarlierAttemptUncertain
}

// directRetryWindowExhausted measures the time since the first recorded
// intent on both the monotonic and the wall clock and closes the window when
// either says it has passed: the monotonic clock stops while the host sleeps,
// and Feishu's dedupe window runs on wall time.
func directRetryWindowExhausted(now time.Time, sendTimeout time.Duration, firstAttempt time.Time) bool {
	return messageRetryWindowExhausted(now, sendTimeout, firstAttempt) ||
		messageRetryWindowExhausted(now.Round(0), sendTimeout, firstAttempt.Round(0))
}

// validDirectUserID accepts an open_id: the ou_ prefix and a conservative
// identifier alphabet. Emails, union_ids and user_ids are refused.
func validDirectUserID(userID string) bool {
	if !strings.HasPrefix(userID, "ou_") || len(userID) <= len("ou_") || len(userID) > maxDirectUserIDBytes {
		return false
	}
	for _, r := range userID {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func directPostsUnsupported() *notify.APIError {
	return notify.NotImplemented("direct_posts_unsupported", "direct messages are not available for this provider")
}

func directPostStoreUnavailable() *notify.APIError {
	return notify.NewAPIError(503, "direct_post_store_unavailable", "could not record the direct message attempt; nothing was sent", true)
}

func ownershipStoreUnavailable() *notify.APIError {
	return notify.NewAPIError(503, "ownership_store_unavailable", "could not persist message ownership", true)
}
