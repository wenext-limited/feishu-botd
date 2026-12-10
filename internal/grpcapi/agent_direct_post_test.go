package grpcapi

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "feishu-botd/gen/feishubotd/v1"
	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/directpost"
	"feishu-botd/internal/service"
)

func startDirectPostServer(t *testing.T, provider config.AgentProviderConfig) (*grpc.ClientConn, *fakePostingSender) {
	t.Helper()
	cfg := testConfig()
	provider.AuthToken = fixtureAgentToken
	cfg.AgentProviders = map[string]config.AgentProviderConfig{"fixture-agent": provider}
	sender := &fakePostingSender{fakeAgentSender: &fakeAgentSender{fakeSender: fakeSender{messageID: "om_fixture"}}}
	svc := service.NewService(cfg, sender, dedupe.NewMemoryStore(time.Hour), slog.Default())
	store, err := directpost.Open(t.TempDir(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	svc.SetDirectPostStore(store)
	srv := NewServer(cfg, svc, slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	socketPath := tempSocket(t)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServeUnix(ctx, socketPath) }()
	t.Cleanup(func() {
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
	})
	conn := dial(t, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}, grpc.WithPerRPCCredentials(testBearerCredentials{token: fixtureAgentToken}))
	waitHealthy(t, conn, errCh)
	return conn, sender
}

func directRequest() *pb.PostAgentMessageRequest {
	return &pb.PostAgentMessageRequest{
		Provider: "fixture-agent", OperationId: "approve-1",
		Target:   &pb.PostAgentMessageRequest_DirectUserId{DirectUserId: "ou_alice"},
		Markdown: "请审批",
	}
}

func TestGRPCDirectPostNeedsItsOwnGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// A proactive provider cannot send direct messages.
	conn, sender := startDirectPostServer(t, config.AgentProviderConfig{
		AllowUnmatchedMessages: true, AllowProactiveMessages: true, ProactiveChatAliases: []string{"ops"},
	})
	_, err := pb.NewCommandServiceClient(conn).PostAgentMessage(ctx, directRequest())
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("proactive-only direct post = %v, want PermissionDenied", err)
	}
	if len(sender.posts) != 0 {
		t.Fatal("a denied direct post reached Feishu")
	}

	// A direct-only provider reaches the service for a direct target, and is
	// still denied every group target.
	conn, _ = startDirectPostServer(t, config.AgentProviderConfig{
		AllowUnmatchedMessages: true, AllowDirectPosts: true, DirectMessageApp: config.DefaultAppAlias,
	})
	client := pb.NewCommandServiceClient(conn)
	_, err = client.PostAgentMessage(ctx, directRequest())
	if code := status.Code(err); code == codes.PermissionDenied || code == codes.Unauthenticated {
		t.Fatalf("direct grant holder was refused at the gate: %v", err)
	}
	_, err = client.PostAgentMessage(ctx, &pb.PostAgentMessageRequest{
		Provider: "fixture-agent", OperationId: "group-1",
		Target: &pb.PostAgentMessageRequest_ChatAlias{ChatAlias: "ops"}, Markdown: "hi",
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("direct-only group post = %v, want PermissionDenied", err)
	}
}
