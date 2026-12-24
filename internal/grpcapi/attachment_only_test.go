package grpcapi

import (
	"testing"

	"feishu-botd/internal/service"
)

func TestAgentEventToProtoCarriesAttachmentOnly(t *testing.T) {
	for _, want := range []bool{true, false} {
		got := agentEventToProto(service.AgentEvent{Message: &service.AgentMessage{AttachmentOnly: want}}).GetEvent().GetMessage()
		if got.GetAttachmentOnly() != want {
			t.Fatalf("attachment_only = %t, want %t", got.GetAttachmentOnly(), want)
		}
	}
}
