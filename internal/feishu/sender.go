package feishu

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	"github.com/larksuite/oapi-sdk-go/v3/channel/outbound"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"feishu-botd/internal/notify"
)

type Sender interface {
	Ready(ctx context.Context) error
	Send(ctx context.Context, chatID string, req notify.Request) (string, error)
}

// MessageSendError is the privacy-safe error returned by ordinary outbound
// messages. It deliberately excludes Feishu's response message and the raw
// transport error because either can echo request URLs, routing identifiers,
// card JSON, or user content.
type MessageSendError struct {
	Operation  string
	Class      string
	HTTPStatus int
	Code       int
	RequestID  string
	Retryable  bool
	// EarlierAttemptUncertain reports that the send retried internally and
	// an earlier attempt of this same call ended without a definitive
	// answer, so the message may exist even though this error is a
	// definitive rejection.
	EarlierAttemptUncertain bool

	cause error
}

func (e *MessageSendError) Error() string {
	message := fmt.Sprintf("feishu %s failed: class=%s", e.Operation, e.Class)
	if e.HTTPStatus != 0 {
		message += fmt.Sprintf(" http_status=%d", e.HTTPStatus)
	}
	if e.Code != 0 {
		message += fmt.Sprintf(" code=%d", e.Code)
	}
	if e.RequestID != "" {
		message += " request_id=" + e.RequestID
	}
	return message
}

func (e *MessageSendError) Unwrap() error { return e.cause }

const (
	ordinaryMarkdownChunkLimit = 3500
	ordinarySendMaxAttempts    = 3
	ordinarySendRetryBase      = 500 * time.Millisecond
)

type ordinaryMessagePart struct {
	messageType  string
	content      string
	fallbackText string
}

type ordinaryPost struct {
	ZhCn ordinaryPostLanguage `json:"zh_cn"`
}

type ordinaryPostLanguage struct {
	Title   string                  `json:"title,omitempty"`
	Content [][]ordinaryPostElement `json:"content"`
}

type ordinaryPostElement struct {
	Tag      string `json:"tag"`
	Text     string `json:"text,omitempty"`
	UserID   string `json:"user_id,omitempty"`
	UserName string `json:"user_name,omitempty"`
	ImageKey string `json:"image_key,omitempty"`
}

type ChannelSender struct {
	appID          string
	appSecret      string
	client         *lark.Client
	cardAPI        cardKitCardAPI
	cardReplaceAPI cardKitCardReplaceAPI
	pinAPI         pinAPI
	chatAPI        chatAPI
	chatMembersAPI chatMembersAPI
	elementAPI     cardKitElementAPI

	announcementAPI         chatAnnouncementAPI
	announcementBlockAPI    chatAnnouncementBlockAPI
	announcementChildrenAPI chatAnnouncementChildrenAPI
	// Announcement edits retry Feishu's rate limit on their own schedule.
	announcementMaxAttempts int
	announcementRetryBase   time.Duration

	messageAPI      cardKitMessageAPI
	reactionAPI     reactionAPI
	contactUserAPI  contactUserAPI
	imageAPI        imageAPI
	fileAPI         fileAPI
	attachedContext AttachedContextLookup

	// contactNameCache memoizes DisplayName lookups; see its doc comment in
	// contact.go for why an unbounded, un-expiring cache is the right call.
	contactNameCache sync.Map

	retryMaxAttempts int
	retryBase        time.Duration

	mu             sync.Mutex
	readyUntil     time.Time
	lastReadyError error
}

func NewChannelSender(appID, appSecret string, logger *slog.Logger) *ChannelSender {
	if logger == nil {
		logger = slog.Default()
	}
	client := lark.NewClient(
		appID,
		appSecret,
		lark.WithReqTimeout(15*time.Second),
		lark.WithLogger(safeSDKLogger{logger: logger}),
	)
	// The SDK fixes one HTTP timeout per client, and a file upload needs longer
	// than the ordinary calls above.
	uploadClient := lark.NewClient(
		appID,
		appSecret,
		lark.WithReqTimeout(FileUploadTimeout),
		lark.WithLogger(safeSDKLogger{logger: logger}),
	)
	return &ChannelSender{
		appID:          appID,
		appSecret:      appSecret,
		client:         client,
		cardAPI:        client.Cardkit.V1.Card,
		cardReplaceAPI: client.Cardkit.V1.Card,
		pinAPI:         client.Im.V1.Pin,
		chatAPI:        client.Im.V1.Chat,
		chatMembersAPI: client.Im.V1.ChatMembers,

		announcementAPI:         client.Docx.V1.ChatAnnouncement,
		announcementBlockAPI:    client.Docx.V1.ChatAnnouncementBlock,
		announcementChildrenAPI: client.Docx.V1.ChatAnnouncementBlockChildren,
		elementAPI:              client.Cardkit.V1.CardElement,
		messageAPI:              client.Im.V1.Message,
		reactionAPI:             client.Im.V1.MessageReaction,
		contactUserAPI:          client.Contact.V3.User,
		imageAPI:                client.Im.V1.Image,
		fileAPI:                 uploadClient.Im.V1.File,
		attachedContext:         newSDKAttachedContextLookup(client.Im.V1.Message, client.Im.V1.MessageResource),
	}
}

// LookupAttachedContext lazily reads a topic snapshot using this sender's app
// credentials. Service-layer delivery authorization happens before this method
// receives any daemon-private thread or message identity.
func (s *ChannelSender) LookupAttachedContext(ctx context.Context, in AttachedContextRequest) (AttachedContext, error) {
	if s == nil || s.attachedContext == nil {
		return attachedContextWithIssue(AttachedContextUnreadable, AttachedContextIssueHistoryUnreadable), nil
	}
	return s.attachedContext.LookupAttachedContext(ctx, in)
}

func (s *ChannelSender) Ready(ctx context.Context) error {
	now := time.Now()
	s.mu.Lock()
	if now.Before(s.readyUntil) {
		err := s.lastReadyError
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()

	resp, err := s.client.GetTenantAccessTokenBySelfBuiltApp(ctx, &larkcore.SelfBuiltTenantAccessTokenReq{AppID: s.appID, AppSecret: s.appSecret})
	if err == nil && (resp == nil || !resp.Success() || resp.TenantAccessToken == "") {
		if resp == nil {
			err = fmt.Errorf("tenant token response was empty")
		} else {
			err = fmt.Errorf("tenant token rejected: code=%d", resp.Code)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastReadyError = err
	if err == nil {
		s.readyUntil = now.Add(5 * time.Minute)
	} else {
		s.readyUntil = now.Add(30 * time.Second)
	}
	return err
}

func (s *ChannelSender) Send(ctx context.Context, chatID string, req notify.Request) (string, error) {
	if s.messageAPI == nil {
		return "", &MessageSendError{Operation: "message_send", Class: "not_configured"}
	}
	chatID = strings.TrimSpace(chatID)
	if chatID == "" {
		return "", &MessageSendError{Operation: "message_send", Class: "invalid_destination"}
	}
	parts, err := ordinaryMessageParts(req)
	if err != nil {
		return "", err
	}
	uuidSeed, err := ordinaryMessageUUIDSeed(req)
	if err != nil {
		return "", err
	}

	replyTo := strings.TrimSpace(req.ReplyToMessageID)
	// A user_email target names its recipient in the request itself, and the
	// caller passes the same email as the receive id. A reply always lands in
	// the replied-to message's chat, so it cannot carry a user target.
	receiveIDType := larkim.CreateMessageV1ReceiveIDTypeChatId
	if email := strings.TrimSpace(req.Target.UserEmail); email != "" {
		if email != chatID || replyTo != "" {
			return "", &MessageSendError{Operation: "message_send", Class: "invalid_destination"}
		}
		receiveIDType = larkim.CreateMessageV1ReceiveIDTypeEmail
	}
	firstMessageID := ""
	for index, part := range parts {
		messageID, sendErr := s.sendOrdinaryPart(ctx, receiveIDType, chatID, replyTo, ordinaryMessageUUID(uuidSeed, index), part)
		if sendErr != nil {
			return "", sendErr
		}
		if firstMessageID == "" {
			firstMessageID = messageID
		}
	}
	if firstMessageID == "" {
		return "", &MessageSendError{Operation: "message_send", Class: "invalid_response"}
	}
	return firstMessageID, nil
}

func ordinaryMessageParts(req notify.Request) ([]ordinaryMessagePart, *MessageSendError) {
	if req.CardJSON != "" {
		return []ordinaryMessagePart{{messageType: larkim.MsgTypeInteractive, content: req.CardJSON}}, nil
	}
	if req.Markdown == "" {
		return nil, &MessageSendError{Operation: "message_encode", Class: "missing_content"}
	}

	chunks := outbound.SplitWithCodeFences(req.Markdown, ordinaryMarkdownChunkLimit)
	parts := make([]ordinaryMessagePart, 0, len(chunks))
	mentionUserID := strings.TrimSpace(req.MentionUserID)
	for index, chunk := range chunks {
		elements := postElementsForMarkdown(chunk)
		fallbackText := fallbackTextForPost(chunk)
		if index == 0 && mentionUserID != "" {
			mention := ordinaryPostElement{Tag: "at", UserID: mentionUserID}
			if inline, ok := inlineMentionText(chunk); ok {
				elements = []ordinaryPostElement{mention, inline}
			} else {
				elements = append([]ordinaryPostElement{mention}, elements...)
			}
			fallbackText = "@" + mentionUserID + " " + fallbackText
		}
		content, err := json.Marshal(ordinaryPost{ZhCn: ordinaryPostLanguage{
			Title:   req.Title,
			Content: [][]ordinaryPostElement{elements},
		}})
		if err != nil {
			return nil, &MessageSendError{Operation: "message_encode", Class: "encode_failed"}
		}
		parts = append(parts, ordinaryMessagePart{
			messageType:  larkim.MsgTypePost,
			content:      string(content),
			fallbackText: fallbackText,
		})
	}
	if len(parts) == 0 {
		return nil, &MessageSendError{Operation: "message_encode", Class: "missing_content"}
	}
	return parts, nil
}

func (s *ChannelSender) sendOrdinaryPart(ctx context.Context, receiveIDType, chatID, replyTo, uuid string, part ordinaryMessagePart) (string, *MessageSendError) {
	messageID, sendErr := s.sendOrdinaryCall(ctx, receiveIDType, chatID, replyTo, uuid, part.messageType, part.content)
	if sendErr != nil && part.fallbackText != "" && isMessageFormatError(sendErr.Code) {
		content, err := json.Marshal(map[string]string{"text": part.fallbackText})
		if err != nil {
			return "", &MessageSendError{Operation: "message_encode", Class: "encode_failed"}
		}
		return s.sendOrdinaryCall(ctx, receiveIDType, chatID, replyTo, uuid, larkim.MsgTypeText, string(content))
	}
	return messageID, sendErr
}

func (s *ChannelSender) sendOrdinaryCall(ctx context.Context, receiveIDType, chatID, replyTo, uuid, messageType, content string) (string, *MessageSendError) {
	if replyTo != "" {
		return s.retryOrdinaryMessage(ctx, "message_reply", func() (string, *MessageSendError) {
			body := larkim.NewReplyMessageReqBodyBuilder().
				MsgType(messageType).
				Content(content).
				Uuid(uuid).
				Build()
			req := larkim.NewReplyMessageReqBuilder().
				MessageId(replyTo).
				Body(body).
				Build()
			req.Body = body
			resp, err := s.messageAPI.Reply(ctx, req)
			if err != nil {
				return "", messageTransportError("message_reply", err)
			}
			if resp == nil {
				return "", &MessageSendError{Operation: "message_reply", Class: "invalid_response"}
			}
			if !resp.Success() {
				return "", messageResponseError("message_reply", resp.ApiResp, resp.Code)
			}
			if resp.Data == nil || resp.Data.MessageId == nil || strings.TrimSpace(*resp.Data.MessageId) == "" {
				return "", &MessageSendError{Operation: "message_reply", Class: "invalid_response"}
			}
			return strings.TrimSpace(*resp.Data.MessageId), nil
		})
	}

	return s.retryOrdinaryMessage(ctx, "message_create", func() (string, *MessageSendError) {
		body := larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(chatID).
			MsgType(messageType).
			Content(content).
			Uuid(uuid).
			Build()
		req := larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDType).
			Body(body).
			Build()
		req.Body = body
		resp, err := s.messageAPI.Create(ctx, req)
		if err != nil {
			return "", messageTransportError("message_create", err)
		}
		if resp == nil {
			return "", &MessageSendError{Operation: "message_create", Class: "invalid_response"}
		}
		if !resp.Success() {
			return "", messageResponseError("message_create", resp.ApiResp, resp.Code)
		}
		if resp.Data == nil || resp.Data.MessageId == nil || strings.TrimSpace(*resp.Data.MessageId) == "" {
			return "", &MessageSendError{Operation: "message_create", Class: "invalid_response"}
		}
		return strings.TrimSpace(*resp.Data.MessageId), nil
	})
}

func (s *ChannelSender) retryOrdinaryMessage(ctx context.Context, operation string, call func() (string, *MessageSendError)) (string, *MessageSendError) {
	maxAttempts := s.retryMaxAttempts
	if maxAttempts <= 0 || maxAttempts > ordinarySendMaxAttempts {
		maxAttempts = ordinarySendMaxAttempts
	}
	baseDelay := s.retryBase
	if baseDelay <= 0 || baseDelay > time.Minute {
		baseDelay = ordinarySendRetryBase
	}
	// Three short attempts finish far inside Feishu's one-hour IM UUID
	// deduplication horizon. Every attempt reuses the request body and UUID.
	// Only the last attempt's error is returned, so whether any earlier one
	// may have delivered the message is carried on it.
	uncertain := false
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		messageID, err := call()
		if err != nil && uncertain {
			err.EarlierAttemptUncertain = true
		}
		if err == nil || !err.Retryable || attempt == maxAttempts {
			return messageID, err
		}
		if err.Class != "api_rejected" || err.HTTPStatus >= 500 {
			uncertain = true
		}
		delay := baseDelay
		for i := 1; i < attempt; i++ {
			delay *= 3
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			err := messageTransportError(operation, ctx.Err())
			err.EarlierAttemptUncertain = uncertain
			return "", err
		case <-timer.C:
		}
	}
	return "", &MessageSendError{Operation: operation, Class: "transport", Retryable: true, EarlierAttemptUncertain: uncertain}
}

func messageTransportError(operation string, err error) *MessageSendError {
	switch {
	case errors.Is(err, context.Canceled):
		return &MessageSendError{Operation: operation, Class: "context_canceled", cause: context.Canceled}
	case errors.Is(err, context.DeadlineExceeded):
		return &MessageSendError{Operation: operation, Class: "deadline_exceeded", cause: context.DeadlineExceeded}
	default:
		return &MessageSendError{Operation: operation, Class: "transport", Retryable: true}
	}
}

func messageResponseError(operation string, apiResp *larkcore.ApiResp, code int) *MessageSendError {
	err := &MessageSendError{Operation: operation, Class: "api_rejected", Code: code}
	if apiResp != nil {
		err.HTTPStatus = apiResp.StatusCode
		err.RequestID = apiResp.RequestId()
	}
	err.Retryable = code == 230020 || err.HTTPStatus == 429 || err.HTTPStatus >= 500
	return err
}

func ordinaryMessageUUIDSeed(req notify.Request) ([]byte, *MessageSendError) {
	if source := strings.TrimSpace(req.Source); source != "" {
		if dedupeKey := strings.TrimSpace(req.DedupeKey); dedupeKey != "" {
			return []byte("dedupe\x00" + source + "\x00" + dedupeKey), nil
		}
	}
	seed := make([]byte, 32)
	if _, err := rand.Read(seed); err != nil {
		return nil, &MessageSendError{Operation: "message_uuid", Class: "generation_failed"}
	}
	return seed, nil
}

func ordinaryMessageUUID(seed []byte, part int) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte("feishu-botd/ordinary-message/v1\x00"))
	_, _ = hash.Write(seed)
	_, _ = fmt.Fprintf(hash, "\x00%d", part)
	// 7-byte prefix + 20 digest bytes encoded as hex = 47 characters, below
	// Feishu's 50-character IM UUID limit.
	return "notify_" + fmt.Sprintf("%x", hash.Sum(nil)[:20])
}

func isMessageFormatError(code int) bool { return code == 230001 }

// markdownImage is one `![alt](key)` occurrence. Feishu cards already render
// that form from an image_key; ordinary post messages do not, so a later
// message that embeds a key as markdown would otherwise print the filename.
var markdownImage = regexp.MustCompile(`!\[([^\]]*)\]\(([^)]+)\)`)

func postElementsForMarkdown(chunk string) []ordinaryPostElement {
	matches := markdownImage.FindAllStringSubmatchIndex(chunk, -1)
	if len(matches) == 0 {
		return []ordinaryPostElement{{Tag: "md", Text: chunk}}
	}
	elements := make([]ordinaryPostElement, 0, len(matches)*2+1)
	cursor := 0
	for _, loc := range matches {
		if loc[0] > cursor {
			if text := chunk[cursor:loc[0]]; strings.TrimSpace(text) != "" {
				elements = append(elements, ordinaryPostElement{Tag: "md", Text: text})
			}
		}
		key := strings.TrimSpace(chunk[loc[4]:loc[5]])
		if key != "" {
			elements = append(elements, ordinaryPostElement{Tag: "img", ImageKey: key})
		}
		cursor = loc[1]
	}
	if cursor < len(chunk) {
		if text := chunk[cursor:]; strings.TrimSpace(text) != "" {
			elements = append(elements, ordinaryPostElement{Tag: "md", Text: text})
		}
	}
	if len(elements) == 0 {
		return []ordinaryPostElement{{Tag: "md", Text: chunk}}
	}
	return elements
}

func fallbackTextForPost(chunk string) string {
	return strings.TrimSpace(markdownImage.ReplaceAllString(chunk, ""))
}

// inlineMentionText keeps a native at element and an ordinary one-line body
// in the same rendered line. Feishu renders an md element as block content
// even when it follows at in the same post row, so use text only when doing so
// cannot discard Markdown semantics. Rich or multiline bodies retain md.
func inlineMentionText(markdown string) (ordinaryPostElement, bool) {
	text := strings.TrimSpace(markdown)
	if text == "" || strings.ContainsAny(text, "\r\n\\`*_{}[]()#+-.!|>~<>") {
		return ordinaryPostElement{}, false
	}
	return ordinaryPostElement{Tag: "text", Text: " " + text}, true
}
