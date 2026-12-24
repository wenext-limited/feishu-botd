package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// FileUploadTimeout bounds one file upload. Ordinary Feishu calls keep their
// own, shorter timeout.
const FileUploadTimeout = 60 * time.Second

// FileSender uploads a file and posts it as a message. The two steps are
// separate so a caller can tell "nothing was sent" from "the send outcome is
// unknown". It is an optional capability discovered by type assertion.
type FileSender interface {
	// UploadFile returns the Feishu file key. Nothing is visible in any chat.
	UploadFile(ctx context.Context, fileName string, data []byte) (string, error)
	// SendFile posts an uploaded file and returns the message id.
	SendFile(ctx context.Context, req FileSendRequest) (string, error)
}

type FileSendRequest struct {
	// Exactly one of ChatID (ordinary message) or ReplyToMessageID is set.
	ChatID           string
	ReplyToMessageID string
	FileKey          string
	// DedupeKey seeds the message UUID: Feishu posts at most one message per
	// UUID within an hour, so a retry must reuse it.
	DedupeKey string
}

type fileAPI interface {
	Create(context.Context, *larkim.CreateFileReq, ...larkcore.RequestOptionFunc) (*larkim.CreateFileResp, error)
}

// feishuFileType picks the icon and preview Feishu gives the file. Audio and
// video stay "stream": Feishu's opus and mp4 types belong to playable message
// types, not to a file message.
func feishuFileType(fileName string) string {
	switch strings.ToLower(path.Ext(fileName)) {
	case ".pdf":
		return larkim.CreateFileFileTypePdf
	case ".doc", ".docx":
		return larkim.CreateFileFileTypeDoc
	case ".xls", ".xlsx":
		return larkim.CreateFileFileTypeXls
	case ".ppt", ".pptx":
		return larkim.CreateFileFileTypePpt
	default:
		return larkim.CreateFileFileTypeStream
	}
}

func (s *ChannelSender) UploadFile(ctx context.Context, fileName string, data []byte) (string, error) {
	if s == nil || s.fileAPI == nil {
		return "", fmt.Errorf("feishu file upload is not configured")
	}
	body := larkim.NewCreateFileReqBodyBuilder().
		FileType(feishuFileType(fileName)).
		FileName(fileName).
		File(bytes.NewReader(data)).
		Build()
	req := larkim.NewCreateFileReqBuilder().Body(body).Build()
	req.Body = body

	resp, err := s.fileAPI.Create(ctx, req)
	if err != nil {
		return "", messageTransportError("file_upload", err)
	}
	if resp == nil {
		return "", &MessageSendError{Operation: "file_upload", Class: "invalid_response"}
	}
	if !resp.Success() {
		return "", messageResponseError("file_upload", resp.ApiResp, resp.Code)
	}
	if resp.Data == nil || strings.TrimSpace(deref(resp.Data.FileKey)) == "" {
		return "", &MessageSendError{Operation: "file_upload", Class: "invalid_response"}
	}
	return strings.TrimSpace(*resp.Data.FileKey), nil
}

func (s *ChannelSender) SendFile(ctx context.Context, in FileSendRequest) (string, error) {
	if s == nil || s.messageAPI == nil {
		return "", &MessageSendError{Operation: "file_send", Class: "not_configured"}
	}
	chatID, replyTo := strings.TrimSpace(in.ChatID), strings.TrimSpace(in.ReplyToMessageID)
	if (chatID == "") == (replyTo == "") || in.FileKey == "" || in.DedupeKey == "" {
		return "", &MessageSendError{Operation: "file_send", Class: "invalid_destination"}
	}
	content, err := json.Marshal(map[string]string{"file_key": in.FileKey})
	if err != nil {
		return "", &MessageSendError{Operation: "file_send", Class: "encode_failed"}
	}
	uuid := ordinaryMessageUUID([]byte("agent-file\x00"+in.DedupeKey), 0)
	messageID, sendErr := s.sendOrdinaryCall(ctx, larkim.CreateMessageV1ReceiveIDTypeChatId, chatID, replyTo, uuid, larkim.MsgTypeFile, string(content))
	if sendErr != nil {
		return "", sendErr
	}
	return messageID, nil
}
