package config

import "testing"

func TestAllowFileSendIsAnIndependentGrant(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		entry string
		want  bool
	}{
		{name: "absent means denied"},
		{name: "explicitly disabled", entry: `,"allow_file_send":false`},
		{name: "neighbouring grants do not imply it", entry: `,"allow_image_upload":true,"allow_follow_up_messages":true,"allow_attached_context":true,"allow_attached_files":true`},
		{name: "granted explicitly", entry: `,"allow_file_send":true`, want: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := writeImageUploadProviderConfig(t, testCase.entry)
			if got := cfg.ProviderAllowsFileSend("fixture-agent"); got != testCase.want {
				t.Fatalf("ProviderAllowsFileSend = %t, want %t", got, testCase.want)
			}
			if cfg.ProviderAllowsFileSend("someone-else") {
				t.Fatal("an unconfigured provider was granted file send")
			}
		})
	}
	provider := writeImageUploadProviderConfig(t, `,"allow_file_send":true`).AgentProviders["fixture-agent"]
	if provider.AllowImageUpload || provider.AllowFollowUpMessages || provider.AllowAttachedFiles {
		t.Fatalf("unrequested grants leaked: %#v", provider)
	}
}
