package feishu

import (
	"context"
	"encoding/json"
	"strings"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"feishu-botd/internal/notify"
)

// MessagePoster posts one ordinary message that no inbound delivery
// triggered, and reports the identity of every Feishu message it created.
// Sender.Send keeps only the first message id because a notification or a
// follow-up never needs more; a proactive post does, because every part it
// splits into becomes an agent-owned reply target.
type MessagePoster interface {
	PostMessage(ctx context.Context, req PostMessageRequest) (PostedMessage, error)
}

// PostMessageRequest carries daemon-private routing ids. Exactly one of
// ChatID (a new root message) or ReplyToMessageID (a reply) is used; a reply
// wins when both are present.
type PostMessageRequest struct {
	ChatID string
	// ReceiveOpenID, when set, sends a new root direct message to that
	// open_id of this app (receive_id_type=open_id) instead of to ChatID. It
	// cannot be combined with ChatID or ReplyToMessageID.
	ReceiveOpenID    string
	ReplyToMessageID string
	// ReplyInThread asks Feishu to answer inside a thread, opening one on the
	// target when it has none. In a topic group Feishu already does so.
	ReplyInThread bool
	// Content is rendered exactly as an ordinary send: Title, Markdown, and an
	// optional native MentionUserID. Source plus DedupeKey seed the Feishu
	// message UUID, so a retry of the same post cannot be delivered twice.
	Content notify.Request
}

// PostedMessage holds daemon-private Feishu ids. MessageIDs is never empty on
// success and lists every part in order; ThreadID is the thread holding the
// first part, empty when Feishu reported none. When a later part fails,
// PostMessage returns the parts Feishu already accepted beside the error, so
// the caller can still own them.
type PostedMessage struct {
	MessageIDs []string
	ThreadID   string
	// ChatID is the chat Feishu reported for the first part of a new root
	// message; for a direct send it is the p2p chat. Empty for replies.
	ChatID string
}

// OrdinaryMessagePartCount reports how many Feishu messages content renders
// to, without sending anything, so a caller that must not split can refuse
// before any I/O.
func OrdinaryMessagePartCount(content notify.Request) (int, error) {
	parts, err := ordinaryMessageParts(content)
	if err != nil {
		return 0, err
	}
	return len(parts), nil
}

func (s *ChannelSender) PostMessage(ctx context.Context, req PostMessageRequest) (PostedMessage, error) {
	if s.messageAPI == nil {
		return PostedMessage{}, &MessageSendError{Operation: "message_post", Class: "not_configured"}
	}
	chatID := strings.TrimSpace(req.ChatID)
	replyTo := strings.TrimSpace(req.ReplyToMessageID)
	openID := strings.TrimSpace(req.ReceiveOpenID)
	receiveIDType := larkim.CreateMessageV1ReceiveIDTypeChatId
	if openID != "" {
		if chatID != "" || replyTo != "" || req.ReplyInThread {
			return PostedMessage{}, &MessageSendError{Operation: "message_post", Class: "invalid_destination"}
		}
		chatID, receiveIDType = openID, larkim.CreateMessageV1ReceiveIDTypeOpenId
	}
	if chatID == "" && replyTo == "" {
		return PostedMessage{}, &MessageSendError{Operation: "message_post", Class: "invalid_destination"}
	}
	parts, err := ordinaryMessageParts(req.Content)
	if err != nil {
		return PostedMessage{}, err
	}
	uuidSeed, err := ordinaryMessageUUIDSeed(req.Content)
	if err != nil {
		return PostedMessage{}, err
	}

	posted := PostedMessage{MessageIDs: make([]string, 0, len(parts))}
	for index, part := range parts {
		sent, sendErr := s.postOrdinaryPart(ctx, receiveIDType, chatID, replyTo, req.ReplyInThread, ordinaryMessageUUID(uuidSeed, index), part)
		if sendErr != nil {
			return posted, sendErr
		}
		posted.MessageIDs = append(posted.MessageIDs, sent.messageID)
		if index == 0 {
			posted.ThreadID, posted.ChatID = sent.threadID, sent.chatID
		}
	}
	return posted, nil
}

// postOrdinaryPart mirrors sendOrdinaryPart, including the plain-text fallback
// for a post Feishu refuses to render, while also reporting the thread id.
// postedPart is one accepted part: its message id, the thread Feishu reported
// and, for a new root message, the chat it landed in.
type postedPart struct {
	messageID string
	threadID  string
	chatID    string
}

func (s *ChannelSender) postOrdinaryPart(ctx context.Context, receiveIDType, chatID, replyTo string, inThread bool, uuid string, part ordinaryMessagePart) (postedPart, *MessageSendError) {
	sent, sendErr := s.postOrdinaryCall(ctx, receiveIDType, chatID, replyTo, inThread, uuid, part.messageType, part.content)
	if sendErr != nil && part.fallbackText != "" && isMessageFormatError(sendErr.Code) {
		content, err := json.Marshal(map[string]string{"text": part.fallbackText})
		if err != nil {
			return postedPart{}, &MessageSendError{Operation: "message_encode", Class: "encode_failed"}
		}
		return s.postOrdinaryCall(ctx, receiveIDType, chatID, replyTo, inThread, uuid, larkim.MsgTypeText, string(content))
	}
	return sent, sendErr
}

func (s *ChannelSender) postOrdinaryCall(ctx context.Context, receiveIDType, chatID, replyTo string, inThread bool, uuid, messageType, content string) (postedPart, *MessageSendError) {
	threadID, rootChatID := "", ""
	if replyTo != "" {
		messageID, err := s.retryOrdinaryMessage(ctx, "message_reply", func() (string, *MessageSendError) {
			builder := larkim.NewReplyMessageReqBodyBuilder().
				MsgType(messageType).
				Content(content).
				Uuid(uuid)
			if inThread {
				builder = builder.ReplyInThread(true)
			}
			body := builder.Build()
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
			threadID = deref(resp.Data.ThreadId)
			return strings.TrimSpace(*resp.Data.MessageId), nil
		})
		return postedPart{messageID: messageID, threadID: threadID}, err
	}

	messageID, err := s.retryOrdinaryMessage(ctx, "message_create", func() (string, *MessageSendError) {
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
		threadID, rootChatID = deref(resp.Data.ThreadId), strings.TrimSpace(deref(resp.Data.ChatId))
		return strings.TrimSpace(*resp.Data.MessageId), nil
	})
	return postedPart{messageID: messageID, threadID: threadID, chatID: rootChatID}, err
}
