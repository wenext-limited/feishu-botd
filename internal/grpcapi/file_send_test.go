package grpcapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "feishu-botd/gen/feishubotd/v1"
	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/service"
)

type fileAgentSender struct {
	*fakeAgentSender
	fileMu  sync.Mutex
	uploads [][]byte
	sends   []feishu.FileSendRequest
}

func (f *fileAgentSender) UploadFile(_ context.Context, _ string, data []byte) (string, error) {
	f.fileMu.Lock()
	defer f.fileMu.Unlock()
	f.uploads = append(f.uploads, append([]byte(nil), data...))
	return "file_key", nil
}

func (f *fileAgentSender) SendFile(_ context.Context, req feishu.FileSendRequest) (string, error) {
	f.fileMu.Lock()
	defer f.fileMu.Unlock()
	f.sends = append(f.sends, req)
	return "om_file", nil
}

func (f *fileAgentSender) uploaded() [][]byte {
	f.fileMu.Lock()
	defer f.fileMu.Unlock()
	return append([][]byte(nil), f.uploads...)
}

// startFileServer returns a client that holds one started response.
func startFileServer(t *testing.T, sender feishu.Sender, allow bool) (pb.CommandServiceClient, string) {
	t.Helper()
	cfg := testConfig()
	cfg.AgentProviders = map[string]config.AgentProviderConfig{"fixture-agent": {
		AuthToken: fixtureAgentToken, AllowUnmatchedMessages: true, AllowFileSend: allow,
		// Neighbouring outbound grants must not open this RPC.
		AllowImageUpload: true, AllowFollowUpMessages: true,
	}}
	svc := service.NewService(cfg, sender, dedupe.NewMemoryStore(time.Hour), slog.Default())
	srv := NewServer(cfg, svc, slog.Default())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	socketPath := tempSocket(t)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServeUnix(ctx, socketPath) }()
	t.Cleanup(func() {
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
	})
	conn := dial(t, func(dialCtx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(dialCtx, "unix", socketPath)
	}, grpc.WithPerRPCCredentials(testBearerCredentials{token: fixtureAgentToken}))
	waitHealthy(t, conn, errCh)
	client := pb.NewCommandServiceClient(conn)

	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()
	sub, err := client.SubscribeAgentEvents(subCtx, &pb.SubscribeAgentEventsRequest{Provider: "fixture-agent", IncludeUnmatchedMessages: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = dispatchAndReceiveAgentEvent(t, svc, sub, service.CommandInput{
		DeliveryID: "delivery_file", Command: "log", Prompt: "send the log", ConversationID: "conv", ChatAlias: "ops",
		SenderID: "ou_1", Metadata: map[string]string{"chat_type": "group", "message_id": "om_prompt"},
	})
	started, err := client.StartAgentResponse(ctx, &pb.StartAgentResponseRequest{
		Provider: "fixture-agent", DeliveryId: "delivery_file", OperationId: "start",
		Content: &pb.AgentResponseContent{Markdown: "working"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return client, started.GetResponse().GetResponseId()
}

func fileHeader(responseID, operationID string, data []byte) *pb.SendAgentFileHeader {
	digest := sha256.Sum256(data)
	return &pb.SendAgentFileHeader{
		Provider: "fixture-agent", ResponseId: responseID, OperationId: operationID,
		FileName: "app.log", ByteSize: uint64(len(data)), Sha256: digest[:],
	}
}

func headerFrame(header *pb.SendAgentFileHeader) *pb.SendAgentFileRequest {
	return &pb.SendAgentFileRequest{Frame: &pb.SendAgentFileRequest_Header{Header: header}}
}

func chunkFrames(data []byte, size int) []*pb.SendAgentFileRequest {
	var frames []*pb.SendAgentFileRequest
	for len(data) > 0 {
		n := min(size, len(data))
		frames = append(frames, &pb.SendAgentFileRequest{Frame: &pb.SendAgentFileRequest_Chunk{Chunk: &pb.SendAgentFileChunk{Data: data[:n]}}})
		data = data[n:]
	}
	return frames
}

func streamFile(t *testing.T, client pb.CommandServiceClient, frames ...*pb.SendAgentFileRequest) (*pb.SendAgentFileResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := client.SendAgentFile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range frames {
		if stream.Send(frame) != nil {
			break // refused early; CloseAndRecv carries the reason
		}
	}
	return stream.CloseAndRecv()
}

func fileErrorCode(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if botdErr, ok := detail.(*pb.BotdError); ok {
			return botdErr.GetCode()
		}
	}
	return ""
}

func TestSendAgentFileStreamsAWholeFileAtTheLimitAndReplays(t *testing.T) {
	sender := &fileAgentSender{fakeAgentSender: &fakeAgentSender{}}
	client, responseID := startFileServer(t, sender, true)
	data := bytes.Repeat([]byte("0123456789abcdef"), service.MaxAgentFileBytes/16)
	frames := append([]*pb.SendAgentFileRequest{headerFrame(fileHeader(responseID, "op", data))}, chunkFrames(data, 64*1024)...)

	first, err := streamFile(t, client, frames...)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetFile().GetFollowUpId() == "" || first.GetFile().GetMessageRef() == "" || first.GetFile().GetDuplicate() {
		t.Fatalf("receipt = %v", first)
	}
	again, err := streamFile(t, client, frames...)
	if err != nil || !again.GetFile().GetDuplicate() || again.GetFile().GetMessageRef() != first.GetFile().GetMessageRef() {
		t.Fatalf("replay = %v, %v", again, err)
	}
	if got := sender.uploaded(); len(got) != 1 || !bytes.Equal(got[0], data) {
		t.Fatalf("uploads = %d", len(got))
	}
}

func TestSendAgentFileRefusesABadStreamBeforeFeishu(t *testing.T) {
	sender := &fileAgentSender{fakeAgentSender: &fakeAgentSender{}}
	client, responseID := startFileServer(t, sender, true)
	data := []byte("hello, file")
	header := func(change func(*pb.SendAgentFileHeader)) *pb.SendAgentFileRequest {
		h := fileHeader(responseID, "op", data)
		if change != nil {
			change(h)
		}
		return headerFrame(h)
	}
	chunks := chunkFrames(data, 4)
	big := bytes.Repeat([]byte("x"), 64*1024+1)
	for _, testCase := range []struct {
		name   string
		code   string
		frames []*pb.SendAgentFileRequest
	}{
		{"empty stream", "invalid_frame", nil},
		{"chunk first", "invalid_frame", chunks},
		{"second header", "invalid_frame", []*pb.SendAgentFileRequest{header(nil), header(nil)}},
		{"oversized chunk", "invalid_frame", append([]*pb.SendAgentFileRequest{headerFrame(fileHeader(responseID, "op", big))}, chunkFrames(big, len(big))...)},
		{"truncated", "invalid_file", append([]*pb.SendAgentFileRequest{header(nil)}, chunks[:1]...)},
		{"longer than declared", "invalid_file", append([]*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.ByteSize-- })}, chunks...)},
		{"wrong digest", "invalid_file", append([]*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.Sha256 = make([]byte, 32) })}, chunks...)},
		{"hex digest", "invalid_file", []*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.Sha256 = make([]byte, 64) })}},
		{"declared too large", "invalid_file", []*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.ByteSize = service.MaxAgentFileBytes + 1 })}},
		{"declared empty", "invalid_file", []*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.ByteSize = 0 })}},
		{"path as name", "invalid_file", []*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.FileName = "../app.log" })}},
		{"another provider", "provider_identity_mismatch", []*pb.SendAgentFileRequest{header(func(h *pb.SendAgentFileHeader) { h.Provider = "someone-else" })}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := streamFile(t, client, testCase.frames...)
			if got := fileErrorCode(err); got != testCase.code {
				t.Fatalf("code = %q (%v), want %q", got, err, testCase.code)
			}
		})
	}
	if got := sender.uploaded(); len(got) != 0 {
		t.Fatalf("%d refused files reached Feishu", len(got))
	}
}

func TestSendAgentFileNeedsItsOwnGrantAndACapableApp(t *testing.T) {
	data := []byte("hello")
	sender := &fileAgentSender{fakeAgentSender: &fakeAgentSender{}}
	client, responseID := startFileServer(t, sender, false)
	_, err := streamFile(t, client, append([]*pb.SendAgentFileRequest{headerFrame(fileHeader(responseID, "op", data))}, chunkFrames(data, 64)...)...)
	if status.Code(err) != codes.PermissionDenied || fileErrorCode(err) != "provider_scope_denied" || len(sender.uploaded()) != 0 {
		t.Fatalf("ungranted send = %v", err)
	}
	client, responseID = startFileServer(t, &fakeAgentSender{}, true)
	_, err = streamFile(t, client, append([]*pb.SendAgentFileRequest{headerFrame(fileHeader(responseID, "op", data))}, chunkFrames(data, 64)...)...)
	if fileErrorCode(err) != "file_send_unsupported" {
		t.Fatalf("incapable app = %v", err)
	}
}
