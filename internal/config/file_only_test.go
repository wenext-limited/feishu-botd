package config

import (
	"strings"
	"testing"
)

func TestAllowFileOnlyMessagesNeedsEveryReadGrant(t *testing.T) {
	// The fixture already grants allow_unmatched_messages.
	all := `,"allow_file_only_messages":true,"allow_attached_context":true,"allow_attached_files":true`
	for _, testCase := range []struct {
		name  string
		entry string
		want  bool
	}{
		{"absent means denied", `,"allow_attached_context":true,"allow_attached_files":true`, false},
		{"without attached context", strings.Replace(all, `"allow_attached_context":true`, `"allow_attached_context":false`, 1), false},
		{"without attached files", strings.Replace(all, `"allow_attached_files":true`, `"allow_attached_files":false`, 1), false},
		{"all granted", all, true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := writeImageUploadProviderConfig(t, testCase.entry)
			if got := cfg.ProviderAllowsFileOnlyMessages("fixture-agent"); got != testCase.want {
				t.Fatalf("ProviderAllowsFileOnlyMessages = %t, want %t", got, testCase.want)
			}
			if got := cfg.AnyProviderAllowsFileOnlyMessages(DefaultAppAlias); got != testCase.want {
				t.Fatalf("AnyProviderAllowsFileOnlyMessages = %t, want %t", got, testCase.want)
			}
		})
	}
	cfg := writeImageUploadProviderConfig(t, all)
	provider := cfg.AgentProviders["fixture-agent"]
	provider.AllowUnmatchedMessages = false
	cfg.AgentProviders["fixture-agent"] = provider
	if cfg.ProviderAllowsFileOnlyMessages("fixture-agent") {
		t.Fatal("granted without allow_unmatched_messages")
	}
}
