package main

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/notify"
	"feishu-botd/internal/service"
)

type handlerReceiver struct {
	fakeLiveReceiver
	handler feishu.CommandHandler
}

func (r *handlerReceiver) SetCommandHandler(handler feishu.CommandHandler) { r.handler = handler }

type silentSender struct{}

func (silentSender) Send(context.Context, string, notify.Request) (string, error) { return "om", nil }
func (silentSender) Ready(context.Context) error                                  { return nil }

// The receiver and the service each test the marker; this covers the copy
// between them.
func TestInstalledHandlerKeepsTheAttachmentOnlyMarker(t *testing.T) {
	svc := service.NewService(config.Config{
		AppID: "cli", AppSecret: "secret", DedupeTTL: 2 * time.Hour, SendTimeout: time.Second,
		AgentProviders: map[string]config.AgentProviderConfig{"ibot": {
			AllowFileOnlyMessages: true, AllowUnmatchedMessages: true, AllowAttachedContext: true, AllowAttachedFiles: true,
		}},
	}, silentSender{}, dedupe.NewMemoryStore(time.Hour), slog.Default())
	sub, apiErr := svc.SubscribeAgentEvents(context.Background(), service.AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	defer sub.Close()

	receiver := &handlerReceiver{}
	(&appManager{svc: svc}).installHandlers(config.DefaultAppAlias, receiver, config.AppConfig{Commands: config.CommandConfig{Enabled: true}})
	if err := receiver.handler(context.Background(), feishu.InboundCommand{
		AppAlias: config.DefaultAppAlias, DeliveryID: "evt", ChatAlias: "direct", ChatID: "oc_dm", ConversationID: "conv",
		SenderID: "ou_1", HumanSender: true, AttachmentOnly: true,
		Metadata: map[string]string{"chat_type": "p2p", "message_id": "om_file"},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-sub.C:
		if event.Message == nil || !event.Message.AttachmentOnly {
			t.Fatalf("event = %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("the file never reached the provider")
	}
}
