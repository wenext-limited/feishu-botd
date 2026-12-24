package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"feishu-botd/internal/feishu"
	"feishu-botd/internal/notify"
)

const (
	// MaxAgentFileBytes is the per-file ceiling, the same as for a file botd
	// carries inbound. Feishu itself accepts 30 MB.
	MaxAgentFileBytes = 5 * 1024 * 1024
	// maxResponseFiles bounds how many files one answer can post. Like the
	// image limit it is a refusal, not an eviction.
	maxResponseFiles     = 16
	maxAgentFileNameSize = 256
)

// SendAgentFileInput is one complete file whose size and digest the transport
// has already checked against its header.
type SendAgentFileInput struct {
	Provider    string
	ResponseID  string
	OperationID string
	FileName    string
	Data        []byte
}

// agentFileLedger remembers the files sent beside one response. It has its own
// lock because an upload is slow and must not hold up the card's own updates.
type agentFileLedger struct {
	mu         sync.Mutex
	operations map[string]*agentFileOperation
}

type agentFileOperation struct {
	fingerprint string
	fileID      string
	// fileKey is kept once uploaded, so a retried send does not upload again.
	fileKey    string
	messageRef string
	pending    bool
	complete   bool
	// ambiguousAt is the first send whose outcome Feishu never confirmed. It
	// starts the clock on the one-hour message-UUID deduplication window.
	ambiguousAt time.Time
}

// ValidateAgentFileName accepts a display name, never a path.
func ValidateAgentFileName(name string) *notify.APIError {
	switch {
	case strings.TrimSpace(name) == "", name == ".", name == "..":
		return notify.BadRequest("invalid_file", "file_name is required")
	case len(name) > maxAgentFileNameSize:
		return notify.BadRequest("invalid_file", "file_name is too long")
	case !utf8.ValidString(name), strings.ContainsAny(name, `/\`),
		strings.IndexFunc(name, func(r rune) bool {
			// Bidirectional controls can make "gpj.exe" display as "exe.jpg".
			return unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r)
		}) >= 0:
		return notify.BadRequest("invalid_file", "file_name must be a plain base name")
	}
	return nil
}

// SendAgentFile posts one file beside an answer this provider started. The
// upload and the send are reported apart: file_upload_failed means nothing
// reached a chat, while a send failure follows the follow-up retry rules.
func (s *Service) SendAgentFile(ctx context.Context, in SendAgentFileInput) (AgentFollowUpReceipt, *notify.APIError) {
	provider, responseID, operationID, apiErr := validateAgentIdentity(in.Provider, in.ResponseID, in.OperationID)
	if apiErr != nil {
		return AgentFollowUpReceipt{}, apiErr
	}
	if apiErr := ValidateAgentFileName(in.FileName); apiErr != nil {
		return AgentFollowUpReceipt{}, apiErr
	}
	if len(in.Data) == 0 || len(in.Data) > MaxAgentFileBytes {
		return AgentFollowUpReceipt{}, notify.BadRequest("invalid_file", "file must be between 1 byte and 5 MiB")
	}
	if !s.cfg().ProviderAllowsFileSend(provider) {
		return AgentFollowUpReceipt{}, notify.NewAPIError(403, "provider_scope_denied", "provider capability is not allowed", false)
	}
	response := s.agentBroker.lookupResponse(provider, responseID)
	if response == nil || !s.appAllowed(provider, response.appAlias) {
		return AgentFollowUpReceipt{}, unknownFileResponseError()
	}
	chatID, replyTo, ok := s.fileTarget(response)
	if !ok {
		return AgentFollowUpReceipt{}, unknownFileResponseError()
	}
	backend, ok := s.backendForApp(response.appAlias)
	if !ok || backend.files == nil {
		return AgentFollowUpReceipt{}, notify.NewAPIError(501, "file_send_unsupported", "this app cannot send files", false)
	}

	digest := sha256.Sum256(in.Data)
	fingerprint := hashJSON([2]string{in.FileName, hex.EncodeToString(digest[:])})
	op, replay, apiErr := response.files.begin(operationID, fingerprint, time.Now(), s.cfg().SendTimeout)
	if apiErr != nil {
		return AgentFollowUpReceipt{}, apiErr
	}
	if replay {
		return AgentFollowUpReceipt{FollowUpID: op.fileID, Duplicate: true, MessageRef: op.messageRef}, nil
	}

	fileKey := op.fileKey
	if fileKey == "" {
		uploadCtx, cancel := context.WithTimeout(ctx, feishu.FileUploadTimeout)
		var err error
		fileKey, err = backend.files.UploadFile(uploadCtx, in.FileName, in.Data)
		cancel()
		if err != nil {
			s.logFeishuFailure("agent file upload", "file", op.fileID, err)
			response.files.release(operationID)
			if isRetryableMessageFailure(err) {
				return AgentFollowUpReceipt{}, notify.NewAPIError(502, "file_upload_failed", "Feishu file upload failed; nothing was sent", true)
			}
			return AgentFollowUpReceipt{}, notify.NewAPIError(412, "file_upload_failed", "Feishu refused the file upload; nothing was sent", false)
		}
		response.files.uploaded(operationID, fileKey)
	}

	sendCtx, cancel := context.WithTimeout(ctx, s.cfg().SendTimeout)
	defer cancel()
	messageID, err := backend.files.SendFile(sendCtx, feishu.FileSendRequest{
		ChatID: chatID, ReplyToMessageID: replyTo, FileKey: fileKey, DedupeKey: op.fileID,
	})
	if err != nil {
		s.logFeishuFailure("agent file send", "file", op.fileID, err)
		if response.files.abort(operationID, err, time.Now()) && !isRetryableMessageFailure(err) {
			return AgentFollowUpReceipt{}, closedAgentSendError("send_state_unknown")
		}
		return AgentFollowUpReceipt{}, agentMessageCallError(err, "Feishu file send failed")
	}

	messageRef := feishu.MessageRefForApp(response.appAlias, messageID)
	response.files.commit(operationID, messageRef)
	// The file is already visible, so nothing below may turn into an error: a
	// provider would report a file as unsent that the person can see.
	if s.agentOwners != nil && messageRef != "" {
		if err := s.agentOwners.Put(messageRef, provider, time.Now()); err != nil {
			s.logger.Warn("agent file ownership retention failed",
				"correlation", opaqueLogCorrelationID("file", op.fileID),
			)
		}
	}
	s.rememberAuthoredMessageSoftly(authoredMessage{
		provider: provider, appAlias: response.appAlias, chatAlias: response.chatAlias,
		unconfiguredGroup: response.unconfiguredGroup, chatID: response.chatID, messageID: messageID,
	}, "file", op.fileID)
	return AgentFollowUpReceipt{FollowUpID: op.fileID, MessageRef: messageRef}, nil
}

// fileTarget puts a file where the answer is: an ordinary message in a direct
// message, and a reply to the card in a group or in a direct-message thread.
// It never uses the conversation route, which every top-level message in a
// group shares and overwrites. ok is false once the chat's alias is gone.
func (s *Service) fileTarget(response *agentResponse) (chatID, replyTo string, ok bool) {
	chatID = s.followUpChatID(response.appAlias, response.chatAlias, response.chatID, response.unconfiguredGroup)
	if chatID == "" {
		return "", "", false
	}
	if response.chatAlias == "direct" && !response.inThread {
		return chatID, "", true
	}
	return "", response.messageID, response.messageID != ""
}

func unknownFileResponseError() *notify.APIError {
	return notify.NewAPIError(404, "unknown_response", "unknown response", false)
}

// begin claims an operation id. It returns a copy, so the caller never reads
// the ledger's entry without the lock.
func (l *agentFileLedger) begin(operationID, fingerprint string, now time.Time, sendTimeout time.Duration) (agentFileOperation, bool, *notify.APIError) {
	l.mu.Lock()
	defer l.mu.Unlock()
	op, exists := l.operations[operationID]
	if exists {
		switch {
		case op.fingerprint != fingerprint:
			return agentFileOperation{}, false, notify.NewAPIError(409, "operation_conflict", "operation id reused with a different file", false)
		case op.complete:
			return *op, true, nil
		case op.pending:
			return agentFileOperation{}, false, notify.NewAPIError(409, "operation_in_flight", "another attempt for this file is in flight", true)
		case messageRetryWindowExhausted(now, sendTimeout, op.ambiguousAt):
			return agentFileOperation{}, false, closedAgentSendError("send_retry_expired")
		}
	} else {
		if len(l.operations) >= maxResponseFiles {
			return agentFileOperation{}, false, notify.NewAPIError(429, "too_many_files", "this response has sent too many files", false)
		}
		fileID, err := randomOpaqueID("file_")
		if err != nil {
			return agentFileOperation{}, false, notify.NewAPIError(500, "internal", "could not create file handle", true)
		}
		if l.operations == nil {
			l.operations = make(map[string]*agentFileOperation, 1)
		}
		op = &agentFileOperation{fingerprint: fingerprint, fileID: fileID}
		l.operations[operationID] = op
	}
	op.pending = true
	return *op, false, nil
}

func (l *agentFileLedger) uploaded(operationID, fileKey string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.operations[operationID].fileKey = fileKey
}

// release forgets an operation that never reached the send step.
func (l *agentFileLedger) release(operationID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.operations, operationID)
}

func (l *agentFileLedger) commit(operationID, messageRef string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	op := l.operations[operationID]
	op.pending, op.complete, op.messageRef = false, true, messageRef
}

// abort records a failed send and reports whether any attempt so far may have
// delivered the file. The rules are abortFollowUp's.
func (l *agentFileLedger) abort(operationID string, err error, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	op := l.operations[operationID]
	op.pending = false
	if isAmbiguousMessageFailure(err) {
		if op.ambiguousAt.IsZero() {
			op.ambiguousAt = now
		}
	} else if !isRetryableMessageFailure(err) && op.ambiguousAt.IsZero() {
		delete(l.operations, operationID)
	}
	return !op.ambiguousAt.IsZero()
}
