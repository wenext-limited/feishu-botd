package feishu

import (
	"context"
	"log/slog"
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func directFileEvent(change func(*larkim.P2MessageReceiveV1Data)) *larkim.P2MessageReceiveV1 {
	event := rawMessageEvent("evt_file", "om_file", "oc_dm", "file", fileMessageContent("file_k", "crash.pdf"))
	event.Event.Message.ChatType = ptr("p2p")
	event.Event.Sender.SenderType = ptr("user")
	if change != nil {
		change(event.Event)
	}
	return event
}

func TestDirectFileBecomesAnAttachmentOnlyEvent(t *testing.T) {
	receiver := NewCommandReceiver(CommandReceiverConfig{AppAlias: "ios"}, nil, slog.Default())
	got, ok := receiver.CommandFromEvent(directFileEvent(nil))
	if !ok {
		t.Fatal("a file sent alone in a direct message was dropped")
	}
	if !got.AttachmentOnly || !got.HumanSender || got.Prompt != "" || got.Command != "" || got.Text != "" {
		t.Fatalf("command = %#v", got)
	}
	if got.ChatAlias != "direct" || got.ChatID != "oc_dm" || got.SenderID != "ou_sender" || got.DeliveryID == "" ||
		got.Metadata["message_id"] != "om_file" || got.Metadata["chat_type"] != "p2p" {
		t.Fatalf("routing = %#v", got)
	}
	// It must share the conversation of the person's text in the same chat.
	text := directFileEvent(func(d *larkim.P2MessageReceiveV1Data) {
		d.Message.MessageType, d.Message.Content = ptr("text"), ptr(`{"text":"what is this?"}`)
	})
	question, ok := receiver.CommandFromEvent(text)
	if !ok || question.AttachmentOnly || question.ConversationID != got.ConversationID {
		t.Fatalf("question = %#v", question)
	}
}

func TestOtherFileAndMediaMessagesStayDropped(t *testing.T) {
	receiver := NewCommandReceiver(CommandReceiverConfig{
		AppAlias: "ios", AllowUnconfiguredGroupChats: true, AllowedBotSenderOpenIDs: []string{"ou_sender"},
	}, nil, slog.Default())
	for name, change := range map[string]func(*larkim.P2MessageReceiveV1Data){
		"group": func(d *larkim.P2MessageReceiveV1Data) { d.Message.ChatType = ptr("group") },
		"group thread": func(d *larkim.P2MessageReceiveV1Data) {
			d.Message.ChatType, d.Message.ThreadId = ptr("group"), ptr("omt")
		},
		"allowlisted bot": func(d *larkim.P2MessageReceiveV1Data) { d.Sender.SenderType = ptr("app") },
		"untyped sender":  func(d *larkim.P2MessageReceiveV1Data) { d.Sender.SenderType = nil },
		"no chat":         func(d *larkim.P2MessageReceiveV1Data) { d.Message.ChatId = nil },
		"image":           func(d *larkim.P2MessageReceiveV1Data) { d.Message.MessageType = ptr("image") },
		"video":           func(d *larkim.P2MessageReceiveV1Data) { d.Message.MessageType = ptr("media") },
		"audio":           func(d *larkim.P2MessageReceiveV1Data) { d.Message.MessageType = ptr("audio") },
	} {
		if got, ok := receiver.CommandFromEvent(directFileEvent(change)); ok {
			t.Fatalf("%s: admitted %#v", name, got)
		}
	}
}

// The lookup botd runs for an attachment_only event, whose trigger is the file.
func TestAttachedContextReturnsADirectFilesOwnBytes(t *testing.T) {
	event, ok := NewCommandReceiver(CommandReceiverConfig{}, nil, slog.Default()).CommandFromEvent(directFileEvent(nil))
	if !ok {
		t.Fatal("file dropped")
	}
	history := &fakeThreadMessageAPI{responses: []*larkim.ListMessageResp{listMessageResponse(false, "",
		threadMessage("om_file", "file", fileMessageContent("file_k", "crash.pdf"), "2000", "ou_sender", "user"),
	)}}
	resources := &orderedFakeMessageResourceAPI{data: [][]byte{[]byte("%PDF-1.7 body")}}
	got, err := newSDKAttachedContextLookup(history, resources).LookupAttachedContext(context.Background(), AttachedContextRequest{
		TriggerMessageID: event.Metadata["message_id"], TriggerCreateTime: event.Metadata["create_time"],
		ThreadID: event.Metadata["thread_id"], ChatID: event.ChatID, AllowFiles: true,
	})
	if err != nil || got.Status != AttachedContextFound || len(got.Messages) != 1 || len(got.Messages[0].Files) != 1 {
		t.Fatalf("context = %#v, %v", got, err)
	}
	if file := got.Messages[0].Files[0]; string(file.Data) != "%PDF-1.7 body" || file.FileName != "crash.pdf" || file.MediaType != "application/pdf" {
		t.Fatalf("file = %#v", file)
	}
}
