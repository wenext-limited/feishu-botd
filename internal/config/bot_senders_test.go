package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func loadBotSenderConfig(t *testing.T, supportCommands, providerEntry string) (Config, error) {
	t.Helper()
	clearConfigEnv(t)
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "agent-token")
	if err := os.WriteFile(tokenPath, []byte("fixture-agent-token-0123456789abcdef0123456789\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "feishu-botd.json")
	configJSON := `{
  "feishu": {"app_id":"app_fixture","app_secret":"secret_fixture"},
  "apps": {"support": {"app_id":"app_support","app_secret":"secret_support",
    "commands": {"enabled":true` + supportCommands + `}, "channels": {"support-room":"oc_support"}}},
  "listeners": {"grpc_socket":"/tmp/feishu-botd.fixture.sock"},
  "commands": {"enabled":true},
  "channels": {"ops":"oc_ops"},
  "agent_providers": {"commons": {"auth_token_file":"` + tokenPath + `"` + providerEntry + `}}
}`
	if err := os.WriteFile(configPath, []byte(configJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FEISHU_BOTD_CONFIG", configPath)
	return LoadFromEnv()
}

func TestBotSenderAllowlistAndGrantLoad(t *testing.T) {
	cfg, err := loadBotSenderConfig(t,
		`,"bot_open_id":"ou_self","allowed_bot_sender_open_ids":[" ou_speaker ","ou_speaker","ou_Other"]`,
		`,"allow_unmatched_messages":true,"allow_bot_messages":true`)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := cfg.Apps["support"].Commands.AllowedBotSenderOpenIDs; !reflect.DeepEqual(got, []string{"ou_speaker", "ou_Other"}) {
		t.Fatalf("allowlist = %#v", got)
	}
	if !cfg.ProviderAllowsBotMessages("commons") {
		t.Fatal("grant not loaded")
	}

	plain, err := loadBotSenderConfig(t, ``, `,"allow_unmatched_messages":true`)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if plain.ProviderAllowsBotMessages("commons") || len(plain.Apps["support"].Commands.AllowedBotSenderOpenIDs) != 0 {
		t.Fatal("bot messages must default to off")
	}
}

func TestBotSenderAllowlistRejectsUnsafeShapes(t *testing.T) {
	for name, tc := range map[string]struct{ commands, want string }{
		"no bot_open_id":  {`,"allowed_bot_sender_open_ids":["ou_speaker"]`, "requires commands.bot_open_id"},
		"own bot listed":  {`,"bot_open_id":"ou_self","allowed_bot_sender_open_ids":["ou_self"]`, "own bot"},
		"app id not open": {`,"bot_open_id":"ou_self","allowed_bot_sender_open_ids":["cli_speaker"]`, "must be open_ids"},
		"bad characters":  {`,"bot_open_id":"ou_self","allowed_bot_sender_open_ids":["ou_a b"]`, "must be open_ids"},
		"bare ou_ prefix": {`,"bot_open_id":"ou_self","allowed_bot_sender_open_ids":["ou_"]`, "must be open_ids"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := loadBotSenderConfig(t, tc.commands, `,"allow_unmatched_messages":true`)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}
