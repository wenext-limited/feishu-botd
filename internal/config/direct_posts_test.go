package config

import (
	"strings"
	"testing"
)

const directPostState = `,"state_dir":"/var/lib/feishu-botd"`

func TestDirectPostsGrantLoadsAndStaysIndependent(t *testing.T) {
	cfg, err := loadChatGrantConfig(t, `,"allow_direct_posts":true,"direct_message_app":" support "`, directPostState)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.ProviderAllowsDirectPosts("commons") {
		t.Fatal("grant not loaded")
	}
	if app, ok := cfg.ProviderDirectMessageApp("commons"); !ok || app != "support" {
		t.Fatalf("direct app = %q %v", app, ok)
	}
	if cfg.ProviderAllowsProactiveMessages("commons") {
		t.Fatal("allow_direct_posts implied allow_proactive_messages")
	}

	plain, err := loadChatGrantConfig(t, `,"allow_proactive_messages":true,"proactive_chat_aliases":["ops"]`, directPostState)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if plain.ProviderAllowsDirectPosts("commons") {
		t.Fatal("allow_direct_posts must default to off, including for proactive providers")
	}
	if _, ok := plain.ProviderDirectMessageApp("commons"); ok {
		t.Fatal("no direct app without the grant")
	}
	if (Config{}).ProviderAllowsDirectPosts("nobody") {
		t.Fatal("unknown provider allowed")
	}
}

func TestDirectPostsGrantRejectsInconsistentShapes(t *testing.T) {
	for _, tc := range []struct {
		name, entry, topLevel, want string
	}{
		{"needs state", `,"allow_direct_posts":true,"direct_message_app":"support"`, ``, "allow_direct_posts requires state_dir"},
		{"needs app", `,"allow_direct_posts":true`, directPostState, "allow_direct_posts requires direct_message_app"},
		{"unknown app", `,"allow_direct_posts":true,"direct_message_app":"nowhere"`, directPostState, `direct_message_app "nowhere" is not a configured app`},
		{"app outside allowed_apps", `,"allowed_apps":["default"],"allow_direct_posts":true,"direct_message_app":"support"`, directPostState, "not in its allowed_apps"},
		{"app without grant", `,"direct_message_app":"support"`, directPostState, "direct_message_app requires allow_direct_posts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadChatGrantConfig(t, tc.entry, tc.topLevel)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}
