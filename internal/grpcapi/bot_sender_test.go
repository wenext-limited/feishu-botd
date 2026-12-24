package grpcapi

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "feishu-botd/gen/feishubotd/v1"
	"feishu-botd/internal/config"
	"feishu-botd/internal/service"
)

func TestGRPCBotMessageSubscriptionRequiresTheGrant(t *testing.T) {
	// Each subscription is ended by cancelling it, never by a deadline: gRPC
	// sends a deadline to the server too, and whichever side notices it first
	// decides whether the client sees DeadlineExceeded or a clean EOF.
	subscribe := func(provider config.AgentProviderConfig) <-chan error {
		conn, _ := startDirectPostServer(t, provider)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		ended := make(chan error, 1)
		go func() {
			stream, err := pb.NewCommandServiceClient(conn).SubscribeAgentEvents(ctx, &pb.SubscribeAgentEventsRequest{
				Provider: "fixture-agent", IncludeUnmatchedMessages: true, IncludeBotMessages: true,
			})
			if err == nil {
				_, err = stream.Recv()
			}
			ended <- err
		}()
		return ended
	}
	select {
	case err := <-subscribe(config.AgentProviderConfig{AllowUnmatchedMessages: true}):
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("ungranted bot subscription = %v, want PermissionDenied", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ungranted bot subscription stayed open, want PermissionDenied")
	}
	// With the grant the stream opens and simply waits for events.
	select {
	case err := <-subscribe(config.AgentProviderConfig{AllowUnmatchedMessages: true, AllowBotMessages: true}):
		t.Fatalf("granted bot subscription = %v, want an open stream", err)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestAgentEventToProtoCarriesSenderKindAndBotMentions(t *testing.T) {
	out := agentEventToProto(service.AgentEvent{
		DeliveryID: "delivery", SenderID: "ou_speaker", SenderKind: service.AgentSenderKindBot,
		Message: &service.AgentMessage{
			Text:        "@_user_2 ping",
			BotMentions: []service.AgentBotMention{{Key: "@_user_2", UserID: "ou_ibot", Name: "iBot"}},
		},
	}).GetEvent()
	if out.GetSenderKind() != pb.SenderKind_SENDER_KIND_BOT || out.GetSenderId() != "ou_speaker" {
		t.Fatalf("envelope = %v", out)
	}
	mentions := out.GetMessage().GetBotMentions()
	if len(mentions) != 1 || mentions[0].GetKey() != "@_user_2" || mentions[0].GetUserId() != "ou_ibot" || mentions[0].GetName() != "iBot" {
		t.Fatalf("bot mentions = %v", mentions)
	}
	for kind, want := range map[service.AgentSenderKind]pb.SenderKind{
		service.AgentSenderKindPerson:      pb.SenderKind_SENDER_KIND_PERSON,
		service.AgentSenderKindUnspecified: pb.SenderKind_SENDER_KIND_UNSPECIFIED,
	} {
		if got := agentEventToProto(service.AgentEvent{SenderKind: kind}).GetEvent().GetSenderKind(); got != want {
			t.Fatalf("kind %v = %v, want %v", kind, got, want)
		}
	}
}
