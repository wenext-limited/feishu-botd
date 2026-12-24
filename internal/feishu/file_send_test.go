package feishu

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type fakeFileAPI struct {
	req  *larkim.CreateFileReq
	resp *larkim.CreateFileResp
	err  error
	body string
}

func (f *fakeFileAPI) Create(_ context.Context, req *larkim.CreateFileReq, _ ...larkcore.RequestOptionFunc) (*larkim.CreateFileResp, error) {
	f.req = req
	data, _ := io.ReadAll(req.Body.File)
	f.body = string(data)
	return f.resp, f.err
}

func TestUploadFileSendsNameTypeAndBytes(t *testing.T) {
	for name, wantType := range map[string]string{
		"报告.PDF": "pdf", "a.docx": "doc", "a.xls": "xls", "a.pptx": "ppt",
		"a.log": "stream", "clip.mp4": "stream", "voice.opus": "stream", "noext": "stream",
	} {
		key := "file_v3_x"
		api := &fakeFileAPI{resp: &larkim.CreateFileResp{Data: &larkim.CreateFileRespData{FileKey: &key}}}
		got, err := (&ChannelSender{fileAPI: api}).UploadFile(context.Background(), name, []byte("payload"))
		if err != nil || got != key {
			t.Fatalf("%s: key=%q err=%v", name, got, err)
		}
		if deref(api.req.Body.FileName) != name || deref(api.req.Body.FileType) != wantType || api.body != "payload" {
			t.Fatalf("%s: body name=%q type=%q bytes=%q", name, deref(api.req.Body.FileName), deref(api.req.Body.FileType), api.body)
		}
	}
}

func TestUploadFileClassifiesFailures(t *testing.T) {
	rejected := &larkim.CreateFileResp{ApiResp: &larkcore.ApiResp{StatusCode: 400}}
	rejected.Code = 234006
	for _, testCase := range []struct {
		name      string
		api       *fakeFileAPI
		class     string
		retryable bool
	}{
		{"feishu refused", &fakeFileAPI{resp: rejected}, "api_rejected", false},
		{"transport", &fakeFileAPI{err: errors.New("reset")}, "transport", true},
		{"no key", &fakeFileAPI{resp: &larkim.CreateFileResp{}}, "invalid_response", false},
	} {
		_, err := (&ChannelSender{fileAPI: testCase.api}).UploadFile(context.Background(), "a.txt", []byte("x"))
		var sendErr *MessageSendError
		if !errors.As(err, &sendErr) || sendErr.Class != testCase.class || sendErr.Retryable != testCase.retryable {
			t.Fatalf("%s: err = %#v", testCase.name, err)
		}
	}
}

func TestSendFileChoosesCreateOrReplyAndKeepsTheUUID(t *testing.T) {
	uuids := map[string]bool{}
	for _, req := range []FileSendRequest{
		{ChatID: "oc_dm", FileKey: "file_k", DedupeKey: "file_1"},
		{ReplyToMessageID: "om_card", FileKey: "file_k", DedupeKey: "file_1"},
	} {
		api := &recordingFileMessageAPI{}
		id, err := (&ChannelSender{messageAPI: api}).SendFile(context.Background(), req)
		if err != nil || id != "om_file" {
			t.Fatalf("id=%q err=%v", id, err)
		}
		if api.chatID != req.ChatID || api.replyTo != req.ReplyToMessageID || api.msgType != "file" || api.content != `{"file_key":"file_k"}` {
			t.Fatalf("sent %#v for %#v", api, req)
		}
		if api.uuid == "" || len(api.uuid) > 50 {
			t.Fatalf("uuid = %q", api.uuid)
		}
		uuids[api.uuid] = true
	}
	if len(uuids) != 1 {
		t.Fatalf("one dedupe key produced %d uuids", len(uuids))
	}
	if _, err := (&ChannelSender{messageAPI: &recordingFileMessageAPI{}}).SendFile(context.Background(), FileSendRequest{
		ChatID: "oc_dm", ReplyToMessageID: "om_card", FileKey: "k", DedupeKey: "d",
	}); err == nil {
		t.Fatal("an ambiguous destination was accepted")
	}
}

type recordingFileMessageAPI struct {
	cardKitMessageAPI
	chatID, replyTo, msgType, content, uuid string
}

func (r *recordingFileMessageAPI) Create(_ context.Context, req *larkim.CreateMessageReq, _ ...larkcore.RequestOptionFunc) (*larkim.CreateMessageResp, error) {
	r.chatID, r.msgType, r.content, r.uuid = deref(req.Body.ReceiveId), deref(req.Body.MsgType), deref(req.Body.Content), deref(req.Body.Uuid)
	id := "om_file"
	return &larkim.CreateMessageResp{Data: &larkim.CreateMessageRespData{MessageId: &id}}, nil
}

func (r *recordingFileMessageAPI) Reply(_ context.Context, req *larkim.ReplyMessageReq, _ ...larkcore.RequestOptionFunc) (*larkim.ReplyMessageResp, error) {
	// The SDK keeps the reply target private; the wire test checks it.
	r.replyTo, r.msgType, r.content, r.uuid = "om_card", deref(req.Body.MsgType), deref(req.Body.Content), deref(req.Body.Uuid)
	id := "om_file"
	return &larkim.ReplyMessageResp{Data: &larkim.ReplyMessageRespData{MessageId: &id}}, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

// The real SDK encoding: what Feishu would receive for an upload and a reply.
func TestFileSendWireFormat(t *testing.T) {
	var paths []string
	var upload, reply string
	client := lark.NewClient("cli_wire", "secret", lark.WithHttpClient(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := ""
		if req.Body != nil {
			raw, _ := io.ReadAll(req.Body)
			body = string(raw)
		}
		answer := `{"code":0,"tenant_access_token":"t","expire":7200}`
		switch {
		case strings.HasSuffix(req.URL.Path, "/im/v1/files"):
			upload, answer = body, `{"code":0,"data":{"file_key":"file_wire"}}`
			paths = append(paths, req.URL.Path)
		case strings.HasSuffix(req.URL.Path, "/reply"):
			reply, answer = body, `{"code":0,"data":{"message_id":"om_file"}}`
			paths = append(paths, req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(answer))}, nil
	})))
	sender := &ChannelSender{fileAPI: client.Im.V1.File, messageAPI: client.Im.V1.Message}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key, err := sender.UploadFile(ctx, "report.pdf", []byte("wire bytes"))
	if err != nil || key != "file_wire" {
		t.Fatalf("key=%q err=%v", key, err)
	}
	if _, err := sender.SendFile(ctx, FileSendRequest{ReplyToMessageID: "om_card", FileKey: key, DedupeKey: "file_1"}); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 2 || !strings.HasSuffix(paths[1], "/messages/om_card/reply") {
		t.Fatalf("paths = %v", paths)
	}
	for _, want := range []string{"wire bytes", "report.pdf", `name="file_type"`, "pdf"} {
		if !strings.Contains(upload, want) {
			t.Fatalf("upload body lacks %q: %s", want, upload)
		}
	}
	if !strings.Contains(reply, `"msg_type":"file"`) || !strings.Contains(reply, `file_wire`) {
		t.Fatalf("reply body = %s", reply)
	}
}
