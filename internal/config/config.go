package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"feishu-botd/internal/chatgrant"
)

const (
	// DefaultAppAlias is reserved for the legacy top-level feishu, commands, and
	// channels configuration. Keeping that app's identity stable preserves every
	// existing environment override and daemon-derived conversation id.
	DefaultAppAlias                 = "default"
	defaultDedupeTTL                = 6 * time.Hour
	defaultSendTimeout              = 15 * time.Second
	defaultScriptExecTimeoutSeconds = 120
	minimumBearerTokenBytes         = 32

	// UnconfiguredGroupAliasPrefix starts the stable opaque alias botd derives
	// for a group admitted by allow_unconfigured_group_chats. The suffix is a
	// 64-character lowercase hex digest; the raw chat id never appears in it.
	UnconfiguredGroupAliasPrefix = "unconfigured-group-"
)

// AppConfig is one Feishu application's private runtime configuration.
// AppID and AppSecret must never be serialized, logged, or sent to providers.
type AppConfig struct {
	AppID     string
	AppSecret string
	Commands  CommandConfig
	Channels  map[string]string
}

// ChannelRoute resolves one globally unique public channel alias to the Feishu
// application and raw chat id that own it. ChatID remains daemon-private.
type ChannelRoute struct {
	AppAlias string
	ChatID   string
}

type Config struct {
	// AppID, AppSecret, Commands, and Channels are retained as compatibility
	// projections for legacy callers and tests. New runtime code should use
	// EffectiveApps and ResolveChannel. Channels is the global alias-to-chat
	// projection; AppID/AppSecret/Commands describe only the default app.
	AppID          string
	AppSecret      string
	SocketPath     string
	BindAddr       string
	GRPCSocketPath string
	GRPCBindAddr   string
	StateDir       string
	AuthToken      string
	AgentProviders map[string]AgentProviderConfig
	AllowLANBind   bool
	Commands       CommandConfig
	Channels       map[string]string
	Apps           map[string]AppConfig
	ChannelRoutes  map[string]ChannelRoute
	DefaultChannel string
	Services       map[string]ServiceConfig
	DirectMessages DirectMessagesConfig
	DedupeTTL      time.Duration
	SendTimeout    time.Duration
	// RuntimeChats holds the chats providers created or adopted at runtime.
	// It is shared by every copy of the Config; nil holds none.
	RuntimeChats *chatgrant.Registry
	// SourceFiles lists every file this Config was read from: the config
	// file and each bearer-token file. A reload watcher hashes them to see
	// that the configuration on disk has changed.
	SourceFiles []string
}

// AgentProviderConfig binds one agent (and, when configured, legacy command)
// provider identity to a credential.
// AuthToken is loaded from the provider's configured token file and must never
// be serialized or logged.
type AgentProviderConfig struct {
	AuthToken               string
	AllowedCommands         []string
	AllowUnmatchedMessages  bool
	AllowCardActions        bool
	AllowAttachedContext    bool
	AllowFollowUpMessages   bool
	AllowConversationLeases bool
	AllowMessageReactions   bool
	AllowLegacyCommands     bool
	// AllowImageUpload permits the provider to spend the bot's identity and
	// upload quota putting images into Feishu. It is separate from every other
	// grant because it writes a durable tenant-side object from
	// provider-supplied bytes.
	AllowImageUpload bool
	// AllowFileSend permits the provider to send a file of any type beside an
	// answer it started, as a visible message. botd does not inspect the
	// bytes, so the provider decides what may leave its host.
	AllowFileSend bool
	// AllowAttachedVideo permits the provider to receive downloaded, bounded
	// video bytes in the attached-context snapshot (ADR-0126), instead of the
	// default "[unsupported video file]" placeholder. Unlike every other
	// grant here, it is not independently sufficient: it only takes effect
	// when AllowAttachedContext is also set, because video carry rides the
	// same sensitive lazy-read RPC. See ProviderAllowsAttachedVideo.
	AllowAttachedVideo bool
	// AllowAttachedFiles permits the provider to receive downloaded, bounded
	// bytes of Feishu file messages (msg_type "file": a PDF, log, archive...)
	// in the attached-context snapshot (ADR-0127), instead of the default
	// "[unsupported file: name]" placeholder. Like AllowAttachedVideo it only
	// takes effect together with AllowAttachedContext. See
	// ProviderAllowsAttachedFiles.
	AllowAttachedFiles bool
	// AllowFileOnlyMessages permits the provider to receive a file a person
	// sends alone in a direct message, as an event marked attachment_only with
	// no text. It takes effect only with the grants needed to hear such a
	// message and read the file; see ProviderAllowsFileOnlyMessages.
	AllowFileOnlyMessages bool
	// AllowAgentReactions permits the provider to place its own native Feishu
	// reaction on the triggering message via AddAgentReaction — typically its
	// model choosing to react mid-run. Separate from AllowMessageReactions
	// (that grant is about *receiving* thumbsup/thumbsdown verdicts, not
	// placing arbitrary emoji) and from WorkingReactionEmoji (that one is
	// daemon-chosen and auto-removed; this one is provider-chosen and stays).
	AllowAgentReactions bool
	// AllowCoTProgress permits the provider to drive the native Feishu
	// chain-of-thought progress surface with typed timeline steps. It is a
	// separate capability from the collapsible-panel timeline every provider
	// already has, because the underlying API needs its own tenant permission.
	AllowCoTProgress bool
	// AllowAmbientMessages permits the provider to observe every human text
	// message in the group chats named by AmbientChatAliases, whether or not it
	// addresses the bot. It is the broadest read grant botd has: it also gives
	// the provider the identities of people mentioned in its deliveries. It is
	// inert without at least one alias, and config loading rejects that shape.
	AllowAmbientMessages bool
	AmbientChatAliases   []string
	// AllowProactiveMessages permits PostAgentMessage: speaking in a chat with
	// no inbound delivery to answer. Like follow-ups it lets the agent speak
	// unprompted, but it is not bounded by a conversation the provider was
	// spoken to in, only by ProactiveChatAliases, so it is a separate grant.
	AllowProactiveMessages bool
	ProactiveChatAliases   []string
	// AllowDirectPosts permits PostAgentMessage's direct_user_id target: a
	// new root direct message to one person of DirectMessageApp, by open_id.
	// It is independent of AllowProactiveMessages (neither implies the
	// other), and every direct send is recorded under state_dir before
	// Feishu is called, so it requires state_dir and DirectMessageApp.
	AllowDirectPosts bool
	// DirectMessageApp is the one app alias whose open_ids direct_user_id
	// names. An open_id is only meaningful inside one app and the wire handle
	// carries no app, so configuration pins it. It must be an app the
	// provider may access.
	DirectMessageApp string
	// AllowPins permits PinAgentMessage: pinning a message the provider
	// authored to its chat's pin list, which every member sees at the top of
	// the chat. It addresses messages through the same retained routes as
	// PostAgentMessage, so it requires AllowProactiveMessages.
	AllowPins bool
	// AllowAnnouncements permits SetAgentChatAnnouncementSection: keeping one
	// section of a granted chat's announcement (群公告), which every member
	// sees. It applies only to chats the provider created or adopted at
	// runtime, so it requires AllowCreateChats or AllowAdoptChats, and the
	// section's state lives under state_dir.
	AllowAnnouncements bool
	// AllowCreateChats permits CreateAgentChat, InviteAgentChatMembers, and
	// RenameAgentChat: creating group chats with the bot as owner. A chat the
	// provider creates is granted to it at runtime (RuntimeChats), as if it
	// were named in AmbientChatAliases and ProactiveChatAliases, so it
	// requires both of those grants and a state dir to keep the grants in.
	AllowCreateChats bool
	// AllowAdoptChats permits adopting and releasing runtime group chat grants.
	// Like creation, adoption requires ambient/proactive access and state_dir.
	AllowAdoptChats bool
	// AllowSenderEmail permits the provider to receive the sender's company
	// email address on every inbound message (InboundAgentMessage.sender_email),
	// resolved by the daemon through the Contact API. It is personal data, so
	// omission always denies, and a provider without it never causes a lookup.
	AllowSenderEmail bool
	// AllowSenderIdentity shares authenticated app/tenant/IDs, without a Contact lookup.
	AllowSenderIdentity bool
	// AllowBotMessages permits the provider to receive group mentions of, and
	// replies to, its messages from the bots an app lists in
	// commands.allowed_bot_sender_open_ids, and the bot mentions of every
	// message it receives. The subscription must opt in too
	// (include_bot_messages). Omission always denies; no bot message is ever
	// ambient, direct, a legacy command, or given a sender email or identity.
	AllowBotMessages bool
	// WorkingReactionEmoji, when non-empty, is the Feishu emoji key (e.g.
	// "OnIt") the daemon places on the triggering message for the duration of
	// a response and removes once it closes. Entirely daemon-driven — the
	// provider does not request or control it per response. Empty disables
	// the behavior for this provider.
	WorkingReactionEmoji string
	// WorkingReactionOverrides maps a sender's Feishu display name to a
	// working reaction emoji that takes precedence over WorkingReactionEmoji
	// for messages from that sender specifically. Resolving a name from the
	// triggering message's sender id requires a live Contact API call — see
	// feishu.ContactUsers — because Feishu's message-receive event carries
	// only an id, never a name. Empty or absent skips that call entirely.
	WorkingReactionOverrides map[string]string
	// AllowedAppsConfigured distinguishes an absent allowed_apps field (all
	// configured apps) from an explicitly empty list (no apps).
	AllowedApps           []string
	AllowedAppsConfigured bool
}

type CommandConfig struct {
	Enabled                     bool     `json:"enabled"`
	AllowUnconfiguredGroupChats bool     `json:"allow_unconfigured_group_chats"`
	BotOpenID                   string   `json:"bot_open_id"`
	BotUserID                   string   `json:"bot_user_id"`
	BotUnionID                  string   `json:"bot_union_id"`
	BotNames                    []string `json:"bot_names"`
	// AllowedBotSenderOpenIDs are the other bots, by open_id as this app sees
	// them, whose group mentions and replies botd accepts. Every other
	// non-human sender is dropped at ingress, and this app's own bot always
	// is. An open_id is scoped to one app, so the list is per app. Non-empty
	// requires bot_open_id, so the app can recognize itself.
	AllowedBotSenderOpenIDs []string         `json:"allowed_bot_sender_open_ids"`
	Scripts                 ScriptExecConfig `json:"scripts"`
}

// ScriptExecConfig enables running a local script for a registered inbound
// command. Command is the trigger word (e.g. "ops"); the action word that
// follows it resolves to "<Dir>/<Command>-<action>.sh". Only chats in
// AllowedChats may trigger execution.
type ScriptExecConfig struct {
	Enabled        bool     `json:"enabled"`
	Command        string   `json:"command"`
	Dir            string   `json:"dir"`
	AllowedChats   []string `json:"allowed_chats"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

type ServiceConfig struct {
	DefaultChannel string `json:"default_channel"`
}

// DirectMessagesConfig gates NotificationService.SendMessage's user_email
// target: a direct message to a person resolved by Feishu from their email.
// The notification bearer is shared by every caller and identifies none, so
// the gate is the recipient's domain plus the caller-declared source. An
// absent block (no domains) refuses every user_email target.
type DirectMessagesConfig struct {
	// App is the alias of the app whose bot sends the DM; "" means default.
	App string `json:"app"`
	// AllowedEmailDomains are exact recipient domains, e.g. "example.com".
	AllowedEmailDomains []string `json:"allowed_email_domains"`
	// AllowedSources are the SendMessage source values allowed to DM.
	AllowedSources []string `json:"allowed_sources"`
}

// Enabled reports whether any user_email target can be accepted.
func (d DirectMessagesConfig) Enabled() bool {
	return len(d.AllowedEmailDomains) > 0 && len(d.AllowedSources) > 0
}

// AppAlias is the sending app, defaulting to the default app.
func (d DirectMessagesConfig) AppAlias() string {
	if alias := strings.TrimSpace(d.App); alias != "" {
		return alias
	}
	return DefaultAppAlias
}

// AllowsSource reports whether source may send user_email targets.
func (d DirectMessagesConfig) AllowsSource(source string) bool {
	source = strings.TrimSpace(source)
	for _, allowed := range d.AllowedSources {
		if source != "" && allowed == source {
			return true
		}
	}
	return false
}

// AllowsEmail reports whether a normalized (lowercase) email's domain is
// allowed. Only an exact domain matches: a subdomain is a different domain.
func (d DirectMessagesConfig) AllowsEmail(email string) bool {
	at := strings.LastIndexByte(email, '@')
	if at <= 0 || at == len(email)-1 {
		return false
	}
	domain := email[at+1:]
	for _, allowed := range d.AllowedEmailDomains {
		if allowed == domain {
			return true
		}
	}
	return false
}

func normalizeDirectMessages(in DirectMessagesConfig) (DirectMessagesConfig, error) {
	out := DirectMessagesConfig{App: strings.TrimSpace(in.App)}
	seen := map[string]bool{}
	for _, raw := range in.AllowedEmailDomains {
		domain := strings.ToLower(strings.TrimSpace(raw))
		if domain == "" || strings.ContainsAny(domain, "@ \t*") || !strings.Contains(domain, ".") {
			return DirectMessagesConfig{}, fmt.Errorf("direct_messages.allowed_email_domains: %q is not a bare domain like example.com", raw)
		}
		if !seen[domain] {
			seen[domain] = true
			out.AllowedEmailDomains = append(out.AllowedEmailDomains, domain)
		}
	}
	seenSources := map[string]bool{}
	for _, raw := range in.AllowedSources {
		source := strings.TrimSpace(raw)
		if source == "" || len(source) > 64 {
			return DirectMessagesConfig{}, fmt.Errorf("direct_messages.allowed_sources: %q is not a valid source", raw)
		}
		if !seenSources[source] {
			seenSources[source] = true
			out.AllowedSources = append(out.AllowedSources, source)
		}
	}
	hasDomains, hasSources := len(out.AllowedEmailDomains) > 0, len(out.AllowedSources) > 0
	if hasDomains != hasSources || (out.App != "" && !hasDomains) {
		return DirectMessagesConfig{}, errors.New("direct_messages needs both allowed_email_domains and allowed_sources")
	}
	return out, nil
}

func validateDirectMessages(cfg Config) error {
	if !cfg.DirectMessages.Enabled() {
		return nil
	}
	alias := cfg.DirectMessages.AppAlias()
	if _, ok := cfg.EffectiveApps()[alias]; !ok {
		return fmt.Errorf("direct_messages.app %q is not a configured app", alias)
	}
	return nil
}

// EffectiveApps returns a defensive copy of the canonical app registry. The
// legacy fallback keeps programmatic Config literals written before multi-app
// support working unchanged.
func (c Config) EffectiveApps() map[string]AppConfig {
	apps := cloneApps(c.Apps)
	if _, exists := apps[DefaultAppAlias]; !exists && (strings.TrimSpace(c.AppID) != "" || strings.TrimSpace(c.AppSecret) != "") {
		channels := make(map[string]string)
		if c.ChannelRoutes != nil {
			for alias, route := range c.ChannelRoutes {
				if route.AppAlias == DefaultAppAlias {
					channels[alias] = route.ChatID
				}
			}
		} else {
			channels = cloneStringMap(c.Channels)
		}
		apps[DefaultAppAlias] = AppConfig{
			AppID:     strings.TrimSpace(c.AppID),
			AppSecret: strings.TrimSpace(c.AppSecret),
			Commands:  cloneCommandConfig(c.Commands),
			Channels:  channels,
		}
	}
	return apps
}

// ResolveChannel maps one public alias to its private app/chat route. The
// fallback preserves direct Config literals that predate ChannelRoutes.
func (c Config) ResolveChannel(alias string) (appAlias, chatID string, ok bool) {
	alias = normalizeChannelName(alias)
	if alias == "" {
		return "", "", false
	}
	if route, exists := c.ChannelRoutes[alias]; exists {
		appAlias = strings.TrimSpace(route.AppAlias)
		if appAlias == "" {
			appAlias = DefaultAppAlias
		}
		chatID = strings.TrimSpace(route.ChatID)
		return appAlias, chatID, chatID != ""
	}
	if grant, granted := c.RuntimeChats.ByAlias(alias); granted {
		return grant.AppAlias, grant.ChatID, true
	}
	if c.ChannelRoutes != nil {
		return "", "", false
	}
	chatID = strings.TrimSpace(c.Channels[alias])
	if chatID == "" {
		return "", "", false
	}
	return DefaultAppAlias, chatID, true
}

// AppAliases returns all configured application aliases in deterministic order.
func (c Config) AppAliases() []string {
	apps := c.EffectiveApps()
	aliases := make([]string, 0, len(apps))
	for alias := range apps {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	return aliases
}

// AllowsUnconfiguredGroupChats reports whether an app admits group-message
// candidates whose raw chat id has no static channel alias. Mentioned messages
// route normally; unmentioned replies still require agent-parent ownership.
// This policy affects inbound agent routing only; configured outbound
// notification routes remain unchanged.
func (c Config) AllowsUnconfiguredGroupChats(appAlias string) bool {
	appAlias = strings.TrimSpace(appAlias)
	if appAlias == "" {
		appAlias = DefaultAppAlias
	}
	if app, ok := c.Apps[appAlias]; ok {
		return app.Commands.AllowUnconfiguredGroupChats
	}
	return appAlias == DefaultAppAlias && c.Commands.AllowUnconfiguredGroupChats
}

// ProviderAllowsApp reports whether a configured provider may observe or mutate
// state owned by appAlias. An absent provider entry is unrestricted so internal
// in-process subscribers and legacy unscoped deployments retain their behavior.
func (c Config) ProviderAllowsApp(provider, appAlias string) bool {
	provider = strings.TrimSpace(provider)
	appAlias = strings.TrimSpace(appAlias)
	if appAlias == "" {
		appAlias = DefaultAppAlias
	}
	providerCfg, configured := c.AgentProviders[provider]
	if !configured || (!providerCfg.AllowedAppsConfigured && providerCfg.AllowedApps == nil) {
		return true
	}
	for _, allowed := range providerCfg.AllowedApps {
		if allowed == appAlias {
			return true
		}
	}
	return false
}

// ProviderAllowsDirectPosts is PostAgentMessage's direct_user_id grant.
// Omission always denies; it is independent of allow_proactive_messages.
func (c Config) ProviderAllowsDirectPosts(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowDirectPosts
}

// ProviderDirectMessageApp returns the app whose open_ids the provider's
// direct posts name, when the grant is on and that app is still configured
// and allowed to the provider.
func (c Config) ProviderDirectMessageApp(provider string) (string, bool) {
	provider = strings.TrimSpace(provider)
	providerCfg, configured := c.AgentProviders[provider]
	if !configured || !providerCfg.AllowDirectPosts || providerCfg.DirectMessageApp == "" {
		return "", false
	}
	if _, ok := c.Apps[providerCfg.DirectMessageApp]; !ok || !c.ProviderAllowsApp(provider, providerCfg.DirectMessageApp) {
		return "", false
	}
	return providerCfg.DirectMessageApp, true
}

// ProviderAllowsAttachedContext is an explicit sensitive-read grant. Unlike
// app visibility, omission always denies topic history and message resources.
func (c Config) ProviderAllowsAttachedContext(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAttachedContext
}

// ProviderAllowsSenderIdentity explicitly shares authenticated sender IDs.
// Omission denies; the grant does not permit a Contact lookup or other reads.
func (c Config) ProviderAllowsSenderIdentity(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowSenderIdentity
}

// ProviderAllowsBotMessages is the explicit grant for allowlisted bot
// senders and bot mentions. Omission always denies.
func (c Config) ProviderAllowsBotMessages(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowBotMessages
}

// ProviderAllowsSenderEmail is an explicit personal-data grant: the sender's
// company email address rides on every inbound message the provider receives.
// Omission always denies.
func (c Config) ProviderAllowsSenderEmail(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowSenderEmail
}

// AnyProviderAllowsSenderEmail reports whether some provider that may see
// appAlias holds the sender-email grant, so the daemon looks an address up
// only when someone could receive it.
func (c Config) AnyProviderAllowsSenderEmail(appAlias string) bool {
	for provider, providerCfg := range c.AgentProviders {
		if providerCfg.AllowSenderEmail && c.ProviderAllowsApp(provider, appAlias) {
			return true
		}
	}
	return false
}

// ProviderAllowsAttachedVideo is a sensitive-read grant layered on top of
// ProviderAllowsAttachedContext (ADR-0126): omission always denies, and so
// does allow_attached_video=true without allow_attached_context=true.
func (c Config) ProviderAllowsAttachedVideo(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAttachedContext && providerCfg.AllowAttachedVideo
}

// ProviderAllowsAttachedFiles is a sensitive-read grant layered on top of
// ProviderAllowsAttachedContext (ADR-0127): omission always denies, and so
// does allow_attached_files=true without allow_attached_context=true.
func (c Config) ProviderAllowsAttachedFiles(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAttachedContext && providerCfg.AllowAttachedFiles
}

// ProviderAllowsFileOnlyMessages reports whether a file sent alone in a direct
// message may reach the provider. Without the read grants the event would name
// a file the provider can never open, so all of them are required.
func (c Config) ProviderAllowsFileOnlyMessages(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowFileOnlyMessages &&
		providerCfg.AllowUnmatchedMessages && c.ProviderAllowsAttachedFiles(provider)
}

// AnyProviderAllowsFileOnlyMessages reports whether some provider that may see
// appAlias could receive such an event; otherwise ingress drops the file at once.
func (c Config) AnyProviderAllowsFileOnlyMessages(appAlias string) bool {
	for provider := range c.AgentProviders {
		if c.ProviderAllowsFileOnlyMessages(provider) && c.ProviderAllowsApp(provider, appAlias) {
			return true
		}
	}
	return false
}

// ProviderAllowsImageUpload is an explicit outbound-write grant. Omission
// always denies, so an existing provider gains nothing by upgrading the daemon.
func (c Config) ProviderAllowsImageUpload(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowImageUpload
}

// ProviderAllowsFileSend is an explicit outbound-write grant, separate from
// image upload and follow-ups. Omission always denies.
func (c Config) ProviderAllowsFileSend(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowFileSend
}

// ProviderAllowsAgentReactions is an explicit outbound-write grant, like
// ProviderAllowsImageUpload. Omission always denies.
func (c Config) ProviderAllowsAgentReactions(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAgentReactions
}

// ProviderAllowsAmbientMessages reports whether the provider holds the ambient
// grant at all. Such a provider already observes every member of its granted
// chats, so botd also renders mention identities into its deliveries.
func (c Config) ProviderAllowsAmbientMessages(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAmbientMessages
}

// ProviderAllowsAmbientChat is the per-chat ambient check. Omission always
// denies, and the alias must be one the operator named for this provider.
func (c Config) ProviderAllowsAmbientChat(provider, chatAlias string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAmbientMessages &&
		(containsChatAlias(providerCfg.AmbientChatAliases, chatAlias) ||
			c.providerAllowsRuntimeChat(provider, chatAlias))
}

// ProviderAllowsProactiveMessages reports whether the provider may call
// PostAgentMessage at all. Which chats it may speak in is ProviderAllowsProactiveChat.
func (c Config) ProviderAllowsProactiveMessages(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowProactiveMessages
}

// ProviderAllowsPins reports whether the provider may call PinAgentMessage.
func (c Config) ProviderAllowsPins(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowPins
}

// ProviderAllowsAnnouncements reports whether the provider may call
// SetAgentChatAnnouncementSection.
func (c Config) ProviderAllowsAnnouncements(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAnnouncements
}

// ProviderAllowsRuntimeChat reports whether provider holds a live runtime
// grant (created or adopted) for chatAlias, with the flag that grant kind
// needs still on.
func (c Config) ProviderAllowsRuntimeChat(provider, chatAlias string) bool {
	return c.providerAllowsRuntimeChat(provider, chatAlias)
}

// ProviderAllowsProactiveChat is the per-chat proactive check, applied to a
// new root message's alias and to the chat a reply target lives in.
func (c Config) ProviderAllowsProactiveChat(provider, chatAlias string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowProactiveMessages &&
		(containsChatAlias(providerCfg.ProactiveChatAliases, chatAlias) ||
			c.providerAllowsRuntimeChat(provider, chatAlias))
}

// ProviderAllowsCreateChats reports whether the provider may call
// CreateAgentChat, InviteAgentChatMembers, and RenameAgentChat.
func (c Config) ProviderAllowsCreateChats(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowCreateChats
}

// ProviderAllowsAdoptChats reports whether the provider may adopt or release chats.
func (c Config) ProviderAllowsAdoptChats(provider string) bool {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	return configured && providerCfg.AllowAdoptChats
}

func (c Config) providerAllowsRuntimeChat(provider, alias string) bool {
	providerCfg := c.AgentProviders[strings.TrimSpace(provider)]
	grant, ok := c.RuntimeChats.ByProviderAlias(provider, normalizeChannelName(alias))
	return ok && (grant.Kind == chatgrant.Created && providerCfg.AllowCreateChats ||
		grant.Kind == chatgrant.Adopted && providerCfg.AllowAdoptChats)
}

// ProactiveProvidersForChat returns, in deterministic order, every provider
// that may speak proactively in chatAlias of appAlias. Inbound group route
// retention also considers adoption-enabled recipients, even if this list is empty.
func (c Config) ProactiveProvidersForChat(appAlias, chatAlias string) []string {
	providers := make([]string, 0)
	for provider := range c.AgentProviders {
		if c.ProviderAllowsProactiveChat(provider, chatAlias) && c.ProviderAllowsApp(provider, appAlias) {
			providers = append(providers, provider)
		}
	}
	sort.Strings(providers)
	return providers
}

// AmbientChatEnabled reports whether any provider allowed to see appAlias is
// ambient-granted for chatAlias. The receiver admits an unmentioned, non-reply
// group message as an ambient candidate only when this is true, so a
// deployment without ambient grants keeps discarding those messages at ingress.
func (c Config) AmbientChatEnabled(appAlias, chatAlias string) bool {
	for provider := range c.AgentProviders {
		if c.ProviderAllowsAmbientChat(provider, chatAlias) && c.ProviderAllowsApp(provider, appAlias) {
			return true
		}
	}
	return false
}

// AnyProviderAllowsProactiveMessages reports whether botd needs to retain
// private reply routes at all.
func (c Config) AnyProviderAllowsProactiveMessages() bool {
	for _, providerCfg := range c.AgentProviders {
		if providerCfg.AllowProactiveMessages {
			return true
		}
	}
	return false
}

// IsUnconfiguredGroupAlias reports whether alias has the exact shape of the
// opaque alias botd derives for an allowed unconfigured group.
func IsUnconfiguredGroupAlias(alias string) bool {
	digest, ok := strings.CutPrefix(alias, UnconfiguredGroupAliasPrefix)
	if !ok || len(digest) != 64 {
		return false
	}
	for index := 0; index < len(digest); index++ {
		char := digest[index]
		if !(char >= '0' && char <= '9' || char >= 'a' && char <= 'f') {
			return false
		}
	}
	return true
}

func containsChatAlias(aliases []string, chatAlias string) bool {
	chatAlias = normalizeChannelName(chatAlias)
	if chatAlias == "" {
		return false
	}
	for _, alias := range aliases {
		if alias == chatAlias {
			return true
		}
	}
	return false
}

// AgentWorkingReaction returns the configured emoji key for this provider, or
// "" if the behavior is not enabled. Unlike the Allow* grants above this is a
// daemon-driven behavior default, not a provider capability, so callers do
// not need a request-time signal to read it.
func (c Config) AgentWorkingReaction(provider string) string {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	if !configured {
		return ""
	}
	return strings.TrimSpace(providerCfg.WorkingReactionEmoji)
}

// AgentWorkingReactionOverrides returns a defensive copy of this provider's
// display-name-to-emoji overrides, or nil if none are configured. Callers use
// an empty result to skip the Contact API lookup entirely.
func (c Config) AgentWorkingReactionOverrides(provider string) map[string]string {
	providerCfg, configured := c.AgentProviders[strings.TrimSpace(provider)]
	if !configured || len(providerCfg.WorkingReactionOverrides) == 0 {
		return nil
	}
	return cloneStringMap(providerCfg.WorkingReactionOverrides)
}

func LoadFromEnv() (Config, error) {
	fileCfg, err := loadFileConfig(strings.TrimSpace(os.Getenv("FEISHU_BOTD_CONFIG")))
	if err != nil {
		return Config{}, err
	}

	var sourceFiles []string
	if path := strings.TrimSpace(os.Getenv("FEISHU_BOTD_CONFIG")); path != "" {
		sourceFiles = append(sourceFiles, path)
	}
	legacyCommands := commandConfigFromEnv(fileCfg.Commands)
	legacyChannels := mergeStringMaps(fileCfg.Channels, loadChannels(os.Environ()))
	cfg := Config{
		AppID:          firstNonEmpty(os.Getenv("FEISHU_APP_ID"), fileCfg.AppID),
		AppSecret:      firstNonEmpty(os.Getenv("FEISHU_APP_SECRET"), fileCfg.AppSecret),
		SocketPath:     firstNonEmpty(os.Getenv("FEISHU_BOTD_SOCKET"), fileCfg.SocketPath),
		BindAddr:       firstNonEmpty(os.Getenv("FEISHU_BOTD_BIND"), fileCfg.BindAddr),
		GRPCSocketPath: firstNonEmpty(os.Getenv("FEISHU_BOTD_GRPC_SOCKET"), fileCfg.GRPCSocketPath),
		GRPCBindAddr:   firstNonEmpty(os.Getenv("FEISHU_BOTD_GRPC_BIND"), fileCfg.GRPCBindAddr),
		StateDir:       firstNonEmpty(os.Getenv("FEISHU_BOTD_STATE_DIR"), fileCfg.StateDir),
		AgentProviders: make(map[string]AgentProviderConfig),
		AllowLANBind:   boolFromEnvDefault("FEISHU_BOTD_ALLOW_NON_LOOPBACK_BIND", fileCfg.AllowLANBind),
		Commands:       legacyCommands,
		Apps:           cloneApps(fileCfg.Apps),
		DefaultChannel: firstNonEmpty(os.Getenv("FEISHU_BOTD_DEFAULT_CHANNEL"), fileCfg.DefaultChannel),
		Services:       fileCfg.Services,
		DirectMessages: fileCfg.DirectMessages,
		DedupeTTL:      durationFromEnv("FEISHU_BOTD_DEDUPE_TTL_SECONDS", fileCfg.DedupeTTL),
		SendTimeout:    durationFromEnv("FEISHU_BOTD_SEND_TIMEOUT_SECONDS", fileCfg.SendTimeout),
	}

	hasLegacyCredentials := cfg.AppID != "" || cfg.AppSecret != ""
	switch {
	case hasLegacyCredentials:
		if cfg.AppID == "" {
			return Config{}, errors.New("FEISHU_APP_ID or config feishu.app_id is required")
		}
		if cfg.AppSecret == "" {
			return Config{}, errors.New("FEISHU_APP_SECRET or config feishu.app_secret is required")
		}
		cfg.Apps[DefaultAppAlias] = AppConfig{
			AppID:     cfg.AppID,
			AppSecret: cfg.AppSecret,
			Commands:  cloneCommandConfig(legacyCommands),
			Channels:  cloneStringMap(legacyChannels),
		}
	case len(cfg.Apps) == 0:
		return Config{}, errors.New("FEISHU_APP_ID or config feishu.app_id is required")
	case hasLegacyAppSettings(legacyCommands, legacyChannels):
		return Config{}, errors.New("legacy commands or channels require FEISHU_APP_ID and FEISHU_APP_SECRET or config feishu credentials")
	}
	if err := validateApps(cfg.Apps); err != nil {
		return Config{}, err
	}
	channels, routes, err := buildChannelRoutes(cfg.Apps)
	if err != nil {
		return Config{}, err
	}
	cfg.Channels = channels
	cfg.ChannelRoutes = routes
	if cfg.SocketPath == "" && cfg.BindAddr == "" && cfg.GRPCSocketPath == "" && cfg.GRPCBindAddr == "" {
		return Config{}, errors.New("at least one listener is required: set FEISHU_BOTD_SOCKET, FEISHU_BOTD_BIND, FEISHU_BOTD_GRPC_SOCKET, FEISHU_BOTD_GRPC_BIND, or config listeners")
	}
	if err := validateRouting(cfg); err != nil {
		return Config{}, err
	}
	if err := validateDirectMessages(cfg); err != nil {
		return Config{}, err
	}
	for provider, providerCfg := range fileCfg.AgentProviders {
		token, err := readTokenFile(providerCfg.AuthTokenFile)
		if err != nil {
			return Config{}, fmt.Errorf("load provider %q token: %w", provider, err)
		}
		sourceFiles = append(sourceFiles, providerCfg.AuthTokenFile)
		allowedApps := []string(nil)
		allowedAppsConfigured := providerCfg.AllowedApps.Set
		if allowedAppsConfigured {
			allowedApps = append([]string{}, providerCfg.AllowedApps.Values...)
		}
		cfg.AgentProviders[provider] = AgentProviderConfig{
			AuthToken:                token,
			AllowedCommands:          append([]string(nil), providerCfg.AllowedCommands...),
			AllowUnmatchedMessages:   providerCfg.AllowUnmatchedMessages,
			AllowCardActions:         providerCfg.AllowCardActions,
			AllowAttachedContext:     providerCfg.AllowAttachedContext,
			AllowFollowUpMessages:    providerCfg.AllowFollowUpMessages,
			AllowConversationLeases:  providerCfg.AllowConversationLeases,
			AllowMessageReactions:    providerCfg.AllowMessageReactions,
			AllowLegacyCommands:      providerCfg.AllowLegacyCommands,
			AllowImageUpload:         providerCfg.AllowImageUpload,
			AllowFileSend:            providerCfg.AllowFileSend,
			AllowAttachedVideo:       providerCfg.AllowAttachedVideo,
			AllowAttachedFiles:       providerCfg.AllowAttachedFiles,
			AllowFileOnlyMessages:    providerCfg.AllowFileOnlyMessages,
			AllowAgentReactions:      providerCfg.AllowAgentReactions,
			AllowCoTProgress:         providerCfg.AllowCoTProgress,
			AllowAmbientMessages:     providerCfg.AllowAmbientMessages,
			AmbientChatAliases:       cloneStrings(providerCfg.AmbientChatAliases),
			AllowProactiveMessages:   providerCfg.AllowProactiveMessages,
			ProactiveChatAliases:     cloneStrings(providerCfg.ProactiveChatAliases),
			AllowDirectPosts:         providerCfg.AllowDirectPosts,
			DirectMessageApp:         strings.TrimSpace(providerCfg.DirectMessageApp),
			AllowPins:                providerCfg.AllowPins,
			AllowAnnouncements:       providerCfg.AllowAnnouncements,
			AllowCreateChats:         providerCfg.AllowCreateChats,
			AllowAdoptChats:          providerCfg.AllowAdoptChats,
			AllowSenderEmail:         providerCfg.AllowSenderEmail,
			AllowBotMessages:         providerCfg.AllowBotMessages,
			AllowSenderIdentity:      providerCfg.AllowSenderIdentity,
			WorkingReactionEmoji:     providerCfg.WorkingReactionEmoji,
			WorkingReactionOverrides: providerCfg.WorkingReactionSenderOverrides,
			AllowedApps:              allowedApps,
			AllowedAppsConfigured:    allowedAppsConfigured,
		}
	}
	if err := validateAgentProviderApps(cfg.AgentProviders, cfg.Apps); err != nil {
		return Config{}, err
	}
	if err := validateAgentProviderChatGrants(cfg); err != nil {
		return Config{}, err
	}
	for provider, providerCfg := range cfg.AgentProviders {
		if providerCfg.AllowConversationLeases && (!providerCfg.AllowFollowUpMessages || cfg.StateDir == "") {
			return Config{}, fmt.Errorf("provider %q allow_conversation_leases requires allow_follow_up_messages and state_dir", provider)
		}
		if providerCfg.AllowMessageReactions && cfg.StateDir == "" {
			return Config{}, fmt.Errorf("provider %q allow_message_reactions requires state_dir or FEISHU_BOTD_STATE_DIR", provider)
		}
		// A posted message is useful only if a reply to it routes back, and
		// that ownership record lives under state_dir, as do the reply routes
		// that make a delivered message_ref a later reply target.
		if providerCfg.AllowProactiveMessages && cfg.StateDir == "" {
			return Config{}, fmt.Errorf("provider %q allow_proactive_messages requires state_dir or FEISHU_BOTD_STATE_DIR", provider)
		}
		// A direct send is recorded under state_dir before Feishu is called,
		// and its open_id is only meaningful inside one configured app.
		if providerCfg.AllowDirectPosts {
			if cfg.StateDir == "" {
				return Config{}, fmt.Errorf("provider %q allow_direct_posts requires state_dir or FEISHU_BOTD_STATE_DIR", provider)
			}
			if providerCfg.DirectMessageApp == "" {
				return Config{}, fmt.Errorf("provider %q allow_direct_posts requires direct_message_app", provider)
			}
			if _, ok := cfg.Apps[providerCfg.DirectMessageApp]; !ok {
				return Config{}, fmt.Errorf("provider %q direct_message_app %q is not a configured app", provider, providerCfg.DirectMessageApp)
			}
			if !cfg.ProviderAllowsApp(provider, providerCfg.DirectMessageApp) {
				return Config{}, fmt.Errorf("provider %q direct_message_app %q is not in its allowed_apps", provider, providerCfg.DirectMessageApp)
			}
		} else if providerCfg.DirectMessageApp != "" {
			return Config{}, fmt.Errorf("provider %q direct_message_app requires allow_direct_posts", provider)
		}
		// A pin names a message through the reply-route journal, which only
		// a proactive provider's messages are retained in.
		if providerCfg.AllowPins && !providerCfg.AllowProactiveMessages {
			return Config{}, fmt.Errorf("provider %q allow_pins requires allow_proactive_messages", provider)
		}
		// An announcement section is kept only in chats granted at runtime,
		// and which block is the provider's is remembered under state_dir.
		if providerCfg.AllowAnnouncements &&
			(!providerCfg.AllowCreateChats && !providerCfg.AllowAdoptChats || cfg.StateDir == "") {
			return Config{}, fmt.Errorf("provider %q allow_announcements requires allow_create_chats or allow_adopt_chats, and state_dir", provider)
		}
		// A created chat is granted for ambient and proactive messages, and
		// the grant is kept under state_dir.
		if providerCfg.AllowCreateChats &&
			(!providerCfg.AllowProactiveMessages || !providerCfg.AllowAmbientMessages || cfg.StateDir == "") {
			return Config{}, fmt.Errorf("provider %q allow_create_chats requires allow_ambient_messages, allow_proactive_messages, and state_dir", provider)
		}
		if providerCfg.AllowAdoptChats &&
			(!providerCfg.AllowProactiveMessages || !providerCfg.AllowAmbientMessages || cfg.StateDir == "") {
			return Config{}, fmt.Errorf("provider %q allow_adopt_chats requires allow_ambient_messages, allow_proactive_messages, and state_dir", provider)
		}
	}
	if err := validateRuntimeChatAliasPrefix(cfg); err != nil {
		return Config{}, err
	}
	if err := validateAgentProviderTokens(cfg.AgentProviders, ""); err != nil {
		return Config{}, err
	}
	if len(cfg.AgentProviders) > 0 && cfg.DedupeTTL < time.Hour+cfg.SendTimeout {
		return Config{}, fmt.Errorf("dedupe TTL must be at least one hour plus send timeout when agent_providers is configured")
	}

	// The HTTP and gRPC TCP listeners share a single bearer token. Load it once
	// when either TCP listener is enabled. HTTP can explicitly opt into a LAN
	// bind; plaintext gRPC is always loopback-only.
	hasTCPListener := cfg.BindAddr != "" || cfg.GRPCBindAddr != ""
	if hasTCPListener {
		if cfg.BindAddr != "" {
			if err := validateTCPBind("FEISHU_BOTD_BIND", cfg.BindAddr, cfg.AllowLANBind); err != nil {
				return Config{}, err
			}
		}
		if cfg.GRPCBindAddr != "" {
			if err := validatePlaintextGRPCBind("FEISHU_BOTD_GRPC_BIND", cfg.GRPCBindAddr); err != nil {
				return Config{}, err
			}
		}
	}
	tokenFile := firstNonEmpty(os.Getenv("FEISHU_BOTD_AUTH_TOKEN_FILE"), fileCfg.AuthTokenFile)
	if hasTCPListener && tokenFile == "" {
		return Config{}, errors.New("FEISHU_BOTD_AUTH_TOKEN_FILE or config listeners.auth_token_file is required when a TCP listener is set")
	}
	// A scoped Unix deployment may optionally authorize general outbound HTTP
	// and gRPC callers with the same token-file setting. If omitted, those
	// routes/RPCs fail closed while provider and health interfaces remain
	// available.
	if tokenFile != "" && (hasTCPListener || len(cfg.AgentProviders) > 0) {
		token, err := readTokenFile(tokenFile)
		if err != nil {
			return Config{}, err
		}
		if len(token) < minimumBearerTokenBytes {
			return Config{}, fmt.Errorf("general bearer token must be at least %d bytes", minimumBearerTokenBytes)
		}
		cfg.AuthToken = token
		sourceFiles = append(sourceFiles, tokenFile)
	}
	if err := validateAgentProviderTokens(cfg.AgentProviders, cfg.AuthToken); err != nil {
		return Config{}, err
	}
	cfg.SourceFiles = sortedUnique(sourceFiles)
	return cfg, nil
}

type fileConfig struct {
	AppID          string
	AppSecret      string
	SocketPath     string
	BindAddr       string
	GRPCSocketPath string
	GRPCBindAddr   string
	StateDir       string
	AuthTokenFile  string
	AgentProviders map[string]fileAgentProviderConfig
	AllowLANBind   bool
	Commands       CommandConfig
	Channels       map[string]string
	Apps           map[string]AppConfig
	DefaultChannel string
	Services       map[string]ServiceConfig
	DirectMessages DirectMessagesConfig
	DedupeTTL      time.Duration
	SendTimeout    time.Duration
}

type configFile struct {
	Feishu             fileFeishuConfig                   `json:"feishu"`
	Apps               map[string]fileAppConfig           `json:"apps"`
	Listeners          fileListenersConfig                `json:"listeners"`
	Commands           CommandConfig                      `json:"commands"`
	Channels           map[string]string                  `json:"channels"`
	DefaultChannel     string                             `json:"default_channel"`
	Services           map[string]ServiceConfig           `json:"services"`
	DirectMessages     DirectMessagesConfig               `json:"direct_messages"`
	AgentProviders     map[string]fileAgentProviderConfig `json:"agent_providers"`
	StateDir           string                             `json:"state_dir"`
	DedupeTTLSeconds   int                                `json:"dedupe_ttl_seconds"`
	SendTimeoutSeconds int                                `json:"send_timeout_seconds"`
}

type fileAgentProviderConfig struct {
	AuthTokenFile           string             `json:"auth_token_file"`
	AllowedCommands         []string           `json:"allowed_commands"`
	AllowedApps             optionalStringList `json:"allowed_apps"`
	AllowUnmatchedMessages  bool               `json:"allow_unmatched_messages"`
	AllowCardActions        bool               `json:"allow_card_actions"`
	AllowAttachedContext    bool               `json:"allow_attached_context"`
	AllowFollowUpMessages   bool               `json:"allow_follow_up_messages"`
	AllowConversationLeases bool               `json:"allow_conversation_leases"`
	AllowMessageReactions   bool               `json:"allow_message_reactions"`
	AllowLegacyCommands     bool               `json:"allow_legacy_commands"`
	AllowImageUpload        bool               `json:"allow_image_upload"`
	AllowFileSend           bool               `json:"allow_file_send"`
	AllowAttachedVideo      bool               `json:"allow_attached_video"`
	AllowAttachedFiles      bool               `json:"allow_attached_files"`
	AllowFileOnlyMessages   bool               `json:"allow_file_only_messages"`
	AllowAgentReactions     bool               `json:"allow_agent_reactions"`
	AllowCoTProgress        bool               `json:"allow_cot_progress"`
	AllowAmbientMessages    bool               `json:"allow_ambient_messages"`
	AmbientChatAliases      []string           `json:"ambient_chat_aliases"`
	AllowProactiveMessages  bool               `json:"allow_proactive_messages"`
	ProactiveChatAliases    []string           `json:"proactive_chat_aliases"`
	AllowDirectPosts        bool               `json:"allow_direct_posts"`
	DirectMessageApp        string             `json:"direct_message_app"`
	AllowPins               bool               `json:"allow_pins"`
	AllowAnnouncements      bool               `json:"allow_announcements"`
	AllowCreateChats        bool               `json:"allow_create_chats"`
	AllowAdoptChats         bool               `json:"allow_adopt_chats"`
	AllowSenderEmail        bool               `json:"allow_sender_email"`
	AllowBotMessages        bool               `json:"allow_bot_messages"`
	AllowSenderIdentity     bool               `json:"allow_sender_identity"`
	WorkingReactionEmoji    string             `json:"working_reaction_emoji"`
	// WorkingReactionSenderOverrides maps a sender's Feishu display name to a
	// working reaction emoji, resolved via a live Contact API call — see
	// AgentProviderConfig.WorkingReactionOverrides.
	WorkingReactionSenderOverrides map[string]string `json:"working_reaction_sender_overrides"`
}

// optionalStringList preserves the security-relevant distinction between an
// omitted allowlist and an explicitly empty one. JSON null is rejected because
// treating it as omission would silently widen provider authority.
type optionalStringList struct {
	Values []string
	Set    bool
}

func (o *optionalStringList) UnmarshalJSON(data []byte) error {
	o.Set = true
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("allowed_apps must be an array, not null")
	}
	var values []string
	if err := json.Unmarshal(data, &values); err != nil {
		return err
	}
	o.Values = values
	return nil
}

type fileAppConfig struct {
	AppID     string            `json:"app_id"`
	AppSecret string            `json:"app_secret"`
	Commands  CommandConfig     `json:"commands"`
	Channels  map[string]string `json:"channels"`
}

type fileFeishuConfig struct {
	AppID     string `json:"app_id"`
	AppSecret string `json:"app_secret"`
}

type fileListenersConfig struct {
	HTTPSocket           string `json:"http_socket"`
	HTTPBind             string `json:"http_bind"`
	GRPCSocket           string `json:"grpc_socket"`
	GRPCBind             string `json:"grpc_bind"`
	AuthTokenFile        string `json:"auth_token_file"`
	AllowNonLoopbackBind bool   `json:"allow_non_loopback_bind"`
}

func loadFileConfig(path string) (fileConfig, error) {
	cfg := fileConfig{
		Channels:    map[string]string{},
		Apps:        map[string]AppConfig{},
		Services:    map[string]ServiceConfig{},
		DedupeTTL:   defaultDedupeTTL,
		SendTimeout: defaultSendTimeout,
	}
	if path == "" {
		return cfg, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fileConfig{}, fmt.Errorf("read FEISHU_BOTD_CONFIG: %w", err)
	}
	var raw configFile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return fileConfig{}, fmt.Errorf("parse FEISHU_BOTD_CONFIG: %w", err)
	}
	cfg.AppID = strings.TrimSpace(raw.Feishu.AppID)
	cfg.AppSecret = strings.TrimSpace(raw.Feishu.AppSecret)
	cfg.SocketPath = strings.TrimSpace(raw.Listeners.HTTPSocket)
	cfg.BindAddr = strings.TrimSpace(raw.Listeners.HTTPBind)
	cfg.GRPCSocketPath = strings.TrimSpace(raw.Listeners.GRPCSocket)
	cfg.GRPCBindAddr = strings.TrimSpace(raw.Listeners.GRPCBind)
	cfg.AuthTokenFile = strings.TrimSpace(raw.Listeners.AuthTokenFile)
	cfg.StateDir = strings.TrimSpace(raw.StateDir)
	agentProviders, err := normalizeAgentProviderConfigs(raw.AgentProviders)
	if err != nil {
		return fileConfig{}, err
	}
	cfg.AgentProviders = agentProviders
	apps, err := normalizeFileApps(raw.Apps)
	if err != nil {
		return fileConfig{}, err
	}
	cfg.Apps = apps
	cfg.AllowLANBind = raw.Listeners.AllowNonLoopbackBind
	cfg.Commands = normalizeCommandConfig(raw.Commands)
	channels, err := normalizeChannelsStrict(raw.Channels, "legacy default app")
	if err != nil {
		return fileConfig{}, err
	}
	cfg.Channels = channels
	cfg.DefaultChannel = normalizeChannelName(raw.DefaultChannel)
	cfg.Services = normalizeServices(raw.Services)
	directMessages, err := normalizeDirectMessages(raw.DirectMessages)
	if err != nil {
		return fileConfig{}, err
	}
	cfg.DirectMessages = directMessages
	if raw.DedupeTTLSeconds > 0 {
		cfg.DedupeTTL = time.Duration(raw.DedupeTTLSeconds) * time.Second
	}
	if raw.SendTimeoutSeconds > 0 {
		cfg.SendTimeout = time.Duration(raw.SendTimeoutSeconds) * time.Second
	}
	return cfg, nil
}

func commandConfigFromEnv(base CommandConfig) CommandConfig {
	cfg := normalizeCommandConfig(base)
	cfg.Enabled = boolFromEnvDefault("FEISHU_BOTD_COMMANDS_ENABLED", cfg.Enabled)
	cfg.AllowUnconfiguredGroupChats = boolFromEnvDefault(
		"FEISHU_BOTD_ALLOW_UNCONFIGURED_GROUP_CHATS",
		cfg.AllowUnconfiguredGroupChats,
	)
	cfg.BotOpenID = firstNonEmpty(os.Getenv("FEISHU_BOTD_BOT_OPEN_ID"), cfg.BotOpenID)
	cfg.BotUserID = firstNonEmpty(os.Getenv("FEISHU_BOTD_BOT_USER_ID"), cfg.BotUserID)
	cfg.BotUnionID = firstNonEmpty(os.Getenv("FEISHU_BOTD_BOT_UNION_ID"), cfg.BotUnionID)
	if raw := strings.TrimSpace(os.Getenv("FEISHU_BOTD_BOT_NAMES")); raw != "" {
		cfg.BotNames = splitList(raw)
	}
	cfg.Scripts.Enabled = boolFromEnvDefault("FEISHU_BOTD_SCRIPTS_ENABLED", cfg.Scripts.Enabled)
	cfg.Scripts.Command = firstNonEmpty(os.Getenv("FEISHU_BOTD_SCRIPTS_COMMAND"), cfg.Scripts.Command)
	cfg.Scripts.Dir = firstNonEmpty(os.Getenv("FEISHU_BOTD_SCRIPTS_DIR"), cfg.Scripts.Dir)
	if raw := strings.TrimSpace(os.Getenv("FEISHU_BOTD_SCRIPTS_ALLOWED_CHATS")); raw != "" {
		cfg.Scripts.AllowedChats = splitList(raw)
	}
	if raw := strings.TrimSpace(os.Getenv("FEISHU_BOTD_SCRIPTS_TIMEOUT_SECONDS")); raw != "" {
		if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
			cfg.Scripts.TimeoutSeconds = seconds
		}
	}
	return normalizeCommandConfig(cfg)
}

func normalizeCommandConfig(in CommandConfig) CommandConfig {
	return CommandConfig{
		Enabled:                     in.Enabled,
		AllowUnconfiguredGroupChats: in.AllowUnconfiguredGroupChats,
		BotOpenID:                   strings.TrimSpace(in.BotOpenID),
		BotUserID:                   strings.TrimSpace(in.BotUserID),
		BotUnionID:                  strings.TrimSpace(in.BotUnionID),
		BotNames:                    normalizeList(in.BotNames),
		AllowedBotSenderOpenIDs:     normalizeOpenIDList(in.AllowedBotSenderOpenIDs),
		Scripts:                     normalizeScriptExecConfig(in.Scripts),
	}
}

func cloneCommandConfig(in CommandConfig) CommandConfig {
	return CommandConfig{
		Enabled:                     in.Enabled,
		AllowUnconfiguredGroupChats: in.AllowUnconfiguredGroupChats,
		BotOpenID:                   in.BotOpenID,
		BotUserID:                   in.BotUserID,
		BotUnionID:                  in.BotUnionID,
		BotNames:                    cloneStrings(in.BotNames),
		AllowedBotSenderOpenIDs:     cloneStrings(in.AllowedBotSenderOpenIDs),
		Scripts: ScriptExecConfig{
			Enabled:        in.Scripts.Enabled,
			Command:        in.Scripts.Command,
			Dir:            in.Scripts.Dir,
			AllowedChats:   cloneStrings(in.Scripts.AllowedChats),
			TimeoutSeconds: in.Scripts.TimeoutSeconds,
		},
	}
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	return append(make([]string, 0, len(in)), in...)
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneApps(in map[string]AppConfig) map[string]AppConfig {
	out := make(map[string]AppConfig, len(in)+1)
	for alias, app := range in {
		out[alias] = AppConfig{
			AppID:     app.AppID,
			AppSecret: app.AppSecret,
			Commands:  cloneCommandConfig(app.Commands),
			Channels:  cloneStringMap(app.Channels),
		}
	}
	return out
}

func normalizeFileApps(in map[string]fileAppConfig) (map[string]AppConfig, error) {
	out := make(map[string]AppConfig, len(in))
	rawAliases := make([]string, 0, len(in))
	for rawAlias := range in {
		rawAliases = append(rawAliases, rawAlias)
	}
	sort.Strings(rawAliases)
	for _, rawAlias := range rawAliases {
		app := in[rawAlias]
		alias := strings.TrimSpace(rawAlias)
		if alias == "" {
			return nil, errors.New("apps contains an empty app alias")
		}
		if len(alias) > 64 {
			return nil, fmt.Errorf("app alias %q exceeds 64 bytes", alias)
		}
		if !validAppAlias(alias) {
			return nil, fmt.Errorf("app alias %q must match [A-Za-z0-9][A-Za-z0-9._-]*", alias)
		}
		if strings.EqualFold(alias, DefaultAppAlias) {
			return nil, fmt.Errorf("apps.%s is reserved for the legacy top-level app", DefaultAppAlias)
		}
		if _, duplicate := out[alias]; duplicate {
			return nil, fmt.Errorf("app alias %q is configured more than once after trimming", alias)
		}
		channels, err := normalizeChannelsStrict(app.Channels, fmt.Sprintf("app %q", alias))
		if err != nil {
			return nil, err
		}
		out[alias] = AppConfig{
			AppID:     strings.TrimSpace(app.AppID),
			AppSecret: strings.TrimSpace(app.AppSecret),
			Commands:  normalizeCommandConfig(app.Commands),
			Channels:  channels,
		}
	}
	return out, nil
}

func validAppAlias(alias string) bool {
	for index := 0; index < len(alias); index++ {
		char := alias[index]
		alphaNumeric := char >= 'a' && char <= 'z' ||
			char >= 'A' && char <= 'Z' ||
			char >= '0' && char <= '9'
		if alphaNumeric {
			continue
		}
		if index > 0 && (char == '.' || char == '_' || char == '-') {
			continue
		}
		return false
	}
	return alias != ""
}

func normalizeChannelsStrict(in map[string]string, owner string) (map[string]string, error) {
	out := make(map[string]string, len(in))
	rawAliases := make([]string, 0, len(in))
	for rawAlias := range in {
		rawAliases = append(rawAliases, rawAlias)
	}
	sort.Strings(rawAliases)
	for _, rawAlias := range rawAliases {
		alias := normalizeChannelName(rawAlias)
		chatID := strings.TrimSpace(in[rawAlias])
		if alias == "" || chatID == "" {
			continue
		}
		if _, duplicate := out[alias]; duplicate {
			return nil, fmt.Errorf("%s configures channel alias %q more than once after normalization", owner, alias)
		}
		out[alias] = chatID
	}
	return out, nil
}

func normalizeScriptExecConfig(in ScriptExecConfig) ScriptExecConfig {
	timeout := in.TimeoutSeconds
	if timeout <= 0 {
		timeout = defaultScriptExecTimeoutSeconds
	}
	return ScriptExecConfig{
		Enabled:        in.Enabled,
		Command:        strings.ToLower(strings.TrimSpace(in.Command)),
		Dir:            strings.TrimSpace(in.Dir),
		AllowedChats:   normalizeChannelNames(in.AllowedChats),
		TimeoutSeconds: timeout,
	}
}

func normalizeChannelNames(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, value := range in {
		name := normalizeChannelName(value)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

func splitList(raw string) []string {
	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		values = append(values, part)
	}
	return values
}

func normalizeList(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, value := range in {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
	}
	return out
}

func loadChannels(environ []string) map[string]string {
	channels := make(map[string]string)
	for _, entry := range environ {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(key, "FEISHU_BOTD_CHANNELS_") {
			continue
		}
		name := normalizeChannelName(strings.TrimPrefix(key, "FEISHU_BOTD_CHANNELS_"))
		value = strings.TrimSpace(value)
		if name != "" && value != "" {
			channels[name] = value
		}
	}
	if raw := strings.TrimSpace(os.Getenv("FEISHU_BOTD_CHANNELS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			name, value, ok := strings.Cut(part, "=")
			if !ok {
				continue
			}
			name = normalizeChannelName(name)
			value = strings.TrimSpace(value)
			if name != "" && value != "" {
				channels[name] = value
			}
		}
	}
	return channels
}

func normalizeChannels(in map[string]string) map[string]string {
	channels := make(map[string]string)
	for name, value := range in {
		name = normalizeChannelName(name)
		value = strings.TrimSpace(value)
		if name != "" && value != "" {
			channels[name] = value
		}
	}
	return channels
}

func normalizeServices(in map[string]ServiceConfig) map[string]ServiceConfig {
	services := make(map[string]ServiceConfig)
	for source, svc := range in {
		source = strings.TrimSpace(source)
		channel := normalizeChannelName(svc.DefaultChannel)
		if source != "" && channel != "" {
			services[source] = ServiceConfig{DefaultChannel: channel}
		}
	}
	return services
}

// NormalizeChannelAlias applies the one channel-alias normalization botd uses
// everywhere, so a provider-supplied alias compares equal to a configured one.
func NormalizeChannelAlias(name string) string {
	return normalizeChannelName(name)
}

func normalizeChannelName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.ToLower(strings.ReplaceAll(name, "_", "-"))
	return name
}

func mergeStringMaps(base, override map[string]string) map[string]string {
	merged := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range override {
		merged[k] = v
	}
	return merged
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func hasLegacyAppSettings(commands CommandConfig, channels map[string]string) bool {
	return len(channels) > 0 ||
		commands.Enabled ||
		commands.AllowUnconfiguredGroupChats ||
		commands.BotOpenID != "" ||
		commands.BotUserID != "" ||
		commands.BotUnionID != "" ||
		len(commands.BotNames) > 0 ||
		len(commands.AllowedBotSenderOpenIDs) > 0 ||
		commands.Scripts.Enabled ||
		commands.Scripts.Command != "" ||
		commands.Scripts.Dir != "" ||
		len(commands.Scripts.AllowedChats) > 0
}

func validateApps(apps map[string]AppConfig) error {
	aliases := make([]string, 0, len(apps))
	for alias := range apps {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)

	appIDOwners := make(map[string]string, len(apps))
	for _, alias := range aliases {
		app := apps[alias]
		if strings.TrimSpace(app.AppID) == "" {
			if alias == DefaultAppAlias {
				return errors.New("FEISHU_APP_ID or config feishu.app_id is required")
			}
			return fmt.Errorf("app %q app_id is required", alias)
		}
		if strings.TrimSpace(app.AppSecret) == "" {
			if alias == DefaultAppAlias {
				return errors.New("FEISHU_APP_SECRET or config feishu.app_secret is required")
			}
			return fmt.Errorf("app %q app_secret is required", alias)
		}
		if other, duplicate := appIDOwners[app.AppID]; duplicate {
			return fmt.Errorf("apps %q and %q must use distinct app_id values", other, alias)
		}
		appIDOwners[app.AppID] = alias
		// A direct-message-only agent has no static chat id to configure.
		if len(app.Channels) == 0 && !app.Commands.Enabled {
			if alias == DefaultAppAlias {
				return errors.New("at least one channel mapping is required unless commands are enabled for direct messages")
			}
			return fmt.Errorf("app %q requires at least one channel mapping unless commands are enabled for direct messages", alias)
		}
		if err := validateAppScripts(alias, app); err != nil {
			return err
		}
		if err := validateAllowedBotSenders(alias, app.Commands); err != nil {
			return err
		}
	}
	return nil
}

// validateAllowedBotSenders keeps the bot allowlist to exact open_ids, and
// requires the app's own bot_open_id so ingress can always drop itself.
func validateAllowedBotSenders(alias string, commands CommandConfig) error {
	if len(commands.AllowedBotSenderOpenIDs) == 0 {
		return nil
	}
	if commands.BotOpenID == "" {
		return fmt.Errorf("app %q commands.allowed_bot_sender_open_ids requires commands.bot_open_id", alias)
	}
	for _, openID := range commands.AllowedBotSenderOpenIDs {
		if !validOpenID(openID) {
			return fmt.Errorf("app %q commands.allowed_bot_sender_open_ids entries must be open_ids (ou_...)", alias)
		}
		if openID == commands.BotOpenID {
			return fmt.Errorf("app %q commands.allowed_bot_sender_open_ids must not list the app's own bot", alias)
		}
	}
	return nil
}

// validOpenID accepts an ou_ open_id in a conservative identifier alphabet.
func validOpenID(value string) bool {
	if !strings.HasPrefix(value, "ou_") || len(value) <= len("ou_") || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// normalizeOpenIDList trims and de-duplicates exactly: open_ids are
// case-sensitive.
func normalizeOpenIDList(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, value := range in {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildChannelRoutes(apps map[string]AppConfig) (map[string]string, map[string]ChannelRoute, error) {
	channels := make(map[string]string)
	routes := make(map[string]ChannelRoute)
	aliases := make([]string, 0, len(apps))
	for alias := range apps {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for _, appAlias := range aliases {
		app := apps[appAlias]
		channelAliases := make([]string, 0, len(app.Channels))
		for channelAlias := range app.Channels {
			channelAliases = append(channelAliases, channelAlias)
		}
		sort.Strings(channelAliases)
		for _, channelAlias := range channelAliases {
			if existing, duplicate := routes[channelAlias]; duplicate {
				return nil, nil, fmt.Errorf(
					"channel alias %q is configured by both app %q and app %q",
					channelAlias, existing.AppAlias, appAlias,
				)
			}
			chatID := app.Channels[channelAlias]
			channels[channelAlias] = chatID
			routes[channelAlias] = ChannelRoute{AppAlias: appAlias, ChatID: chatID}
		}
	}
	return channels, routes, nil
}

func validateRouting(cfg Config) error {
	if cfg.DefaultChannel != "" {
		if _, ok := cfg.Channels[cfg.DefaultChannel]; !ok {
			return fmt.Errorf("default channel %q is not configured", cfg.DefaultChannel)
		}
	}
	for source, svc := range cfg.Services {
		if svc.DefaultChannel == "" {
			return fmt.Errorf("service %q default_channel is required", source)
		}
		if _, ok := cfg.Channels[svc.DefaultChannel]; !ok {
			return fmt.Errorf("service %q default channel %q is not configured", source, svc.DefaultChannel)
		}
	}
	return nil
}

func validateScripts(cfg Config) error {
	return validateAppScripts(DefaultAppAlias, AppConfig{
		AppID:     cfg.AppID,
		AppSecret: cfg.AppSecret,
		Commands:  cfg.Commands,
		Channels:  cfg.Channels,
	})
}

func validateAppScripts(appAlias string, app AppConfig) error {
	s := app.Commands.Scripts
	if !s.Enabled {
		return nil
	}
	prefix := "commands"
	if appAlias != DefaultAppAlias {
		prefix = fmt.Sprintf("apps.%s.commands", appAlias)
	}
	if !app.Commands.Enabled {
		return fmt.Errorf("%s.scripts.enabled requires %s.enabled to be true", prefix, prefix)
	}
	if s.Command == "" {
		return fmt.Errorf("%s.scripts.command is required when %s.scripts.enabled is true", prefix, prefix)
	}
	if s.Dir == "" {
		return fmt.Errorf("%s.scripts.dir is required when %s.scripts.enabled is true", prefix, prefix)
	}
	info, err := os.Stat(s.Dir)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%s.scripts.dir %q must be an existing directory", prefix, s.Dir)
	}
	if len(s.AllowedChats) == 0 {
		return fmt.Errorf("%s.scripts.allowed_chats must include at least one configured channel", prefix)
	}
	for _, chat := range s.AllowedChats {
		if _, ok := app.Channels[chat]; !ok {
			return fmt.Errorf("%s.scripts.allowed_chats entry %q is not a configured channel for app %q", prefix, chat, appAlias)
		}
	}
	return nil
}

func durationFromEnv(name string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 {
		return fallback
	}
	return time.Duration(seconds) * time.Second
}

func boolFromEnv(name string) bool {
	return boolFromEnvDefault(name, false)
}

func boolFromEnvDefault(name string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	if raw == "" {
		return fallback
	}
	return raw == "1" || raw == "true" || raw == "yes" || raw == "on"
}

func validateLoopbackBind(name, addr string) error {
	return validateTCPBind(name, addr, false)
}

// validatePlaintextGRPCBind keeps user prompts, agent output, and bearer
// credentials off non-loopback plaintext links. Cross-host deployments must
// terminate an authenticated encrypted transport before this loopback listener.
func validatePlaintextGRPCBind(name, addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s must be host:port: %w", name, err)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%s is plaintext and must bind to loopback; use a Unix socket or terminate authenticated TLS before a loopback listener", name)
	}
	return nil
}

func validateTCPBind(name, addr string, allowNonLoopback bool) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s must be host:port: %w", name, err)
	}
	if allowNonLoopback {
		return nil
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%s must bind to loopback unless FEISHU_BOTD_ALLOW_NON_LOOPBACK_BIND=true", name)
	}
	return nil
}

func readTokenFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	line := strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
	if line == "" {
		return "", errors.New("token file is empty")
	}
	for _, r := range line {
		if !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || strings.ContainsRune("._~+/=-", r)) {
			return "", errors.New("token file contains an invalid bearer token")
		}
	}
	return line, nil
}

func normalizeAgentProviderConfigs(in map[string]fileAgentProviderConfig) (map[string]fileAgentProviderConfig, error) {
	out := make(map[string]fileAgentProviderConfig, len(in))
	for rawProvider, providerCfg := range in {
		provider := strings.TrimSpace(rawProvider)
		if provider == "" {
			return nil, errors.New("agent_providers contains an empty provider name")
		}
		if len(provider) > 64 {
			return nil, fmt.Errorf("provider %q exceeds 64 bytes", provider)
		}
		if _, duplicate := out[provider]; duplicate {
			return nil, fmt.Errorf("provider %q is configured more than once after trimming", provider)
		}
		tokenFile := strings.TrimSpace(providerCfg.AuthTokenFile)
		if tokenFile == "" {
			return nil, fmt.Errorf("provider %q auth_token_file is required", provider)
		}
		commands, err := normalizeProviderCommands(providerCfg.AllowedCommands)
		if err != nil {
			return nil, fmt.Errorf("provider %q: %w", provider, err)
		}
		allowedApps := optionalStringList{}
		if providerCfg.AllowedApps.Set {
			apps, err := normalizeProviderApps(providerCfg.AllowedApps.Values)
			if err != nil {
				return nil, fmt.Errorf("provider %q: %w", provider, err)
			}
			allowedApps = optionalStringList{Values: apps, Set: true}
		}
		reactionOverrides, err := normalizeProviderWorkingReactionOverrides(providerCfg.WorkingReactionSenderOverrides)
		if err != nil {
			return nil, fmt.Errorf("provider %q: %w", provider, err)
		}
		ambientChats, err := normalizeProviderChatAliases("ambient_chat_aliases", providerCfg.AmbientChatAliases)
		if err != nil {
			return nil, fmt.Errorf("provider %q: %w", provider, err)
		}
		proactiveChats, err := normalizeProviderChatAliases("proactive_chat_aliases", providerCfg.ProactiveChatAliases)
		if err != nil {
			return nil, fmt.Errorf("provider %q: %w", provider, err)
		}
		out[provider] = fileAgentProviderConfig{
			AuthTokenFile:                  tokenFile,
			AllowedCommands:                commands,
			AllowedApps:                    allowedApps,
			AllowUnmatchedMessages:         providerCfg.AllowUnmatchedMessages,
			AllowCardActions:               providerCfg.AllowCardActions,
			AllowAttachedContext:           providerCfg.AllowAttachedContext,
			AllowFollowUpMessages:          providerCfg.AllowFollowUpMessages,
			AllowConversationLeases:        providerCfg.AllowConversationLeases,
			AllowMessageReactions:          providerCfg.AllowMessageReactions,
			AllowLegacyCommands:            providerCfg.AllowLegacyCommands,
			AllowImageUpload:               providerCfg.AllowImageUpload,
			AllowFileSend:                  providerCfg.AllowFileSend,
			AllowAttachedVideo:             providerCfg.AllowAttachedVideo,
			AllowAttachedFiles:             providerCfg.AllowAttachedFiles,
			AllowFileOnlyMessages:          providerCfg.AllowFileOnlyMessages,
			AllowAgentReactions:            providerCfg.AllowAgentReactions,
			AllowCoTProgress:               providerCfg.AllowCoTProgress,
			AllowAmbientMessages:           providerCfg.AllowAmbientMessages,
			AmbientChatAliases:             ambientChats,
			AllowProactiveMessages:         providerCfg.AllowProactiveMessages,
			ProactiveChatAliases:           proactiveChats,
			AllowDirectPosts:               providerCfg.AllowDirectPosts,
			DirectMessageApp:               strings.TrimSpace(providerCfg.DirectMessageApp),
			AllowPins:                      providerCfg.AllowPins,
			AllowAnnouncements:             providerCfg.AllowAnnouncements,
			AllowCreateChats:               providerCfg.AllowCreateChats,
			AllowAdoptChats:                providerCfg.AllowAdoptChats,
			AllowSenderEmail:               providerCfg.AllowSenderEmail,
			AllowBotMessages:               providerCfg.AllowBotMessages,
			AllowSenderIdentity:            providerCfg.AllowSenderIdentity,
			WorkingReactionEmoji:           providerCfg.WorkingReactionEmoji,
			WorkingReactionSenderOverrides: reactionOverrides,
		}
	}
	return out, nil
}

// normalizeProviderWorkingReactionOverrides trims and validates one
// provider's display-name-to-emoji map. An absent or empty map is not an
// error — it just means the provider never pays for the Contact API lookup.
func normalizeProviderWorkingReactionOverrides(in map[string]string) (map[string]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(in))
	for rawName, rawEmoji := range in {
		name := strings.TrimSpace(rawName)
		if name == "" {
			return nil, errors.New("working_reaction_sender_overrides contains an empty sender name")
		}
		if len(name) > 128 {
			return nil, fmt.Errorf("working_reaction_sender_overrides name %q exceeds 128 bytes", name)
		}
		emoji := strings.TrimSpace(rawEmoji)
		if emoji == "" {
			return nil, fmt.Errorf("working_reaction_sender_overrides entry %q has an empty emoji", name)
		}
		if len(emoji) > 64 {
			return nil, fmt.Errorf("working_reaction_sender_overrides entry %q emoji exceeds 64 bytes", name)
		}
		out[name] = emoji
	}
	return out, nil
}

// normalizeProviderChatAliases applies the channel-alias normalization used
// everywhere else, so a grant matches the alias ingress reports. Whether each
// alias resolves is checked once the channel directory exists.
func normalizeProviderChatAliases(field string, in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		alias := normalizeChannelName(raw)
		if alias == "" {
			return nil, fmt.Errorf("%s contains an empty chat alias", field)
		}
		if len(alias) > 160 {
			return nil, fmt.Errorf("%s entry exceeds 160 bytes", field)
		}
		if _, duplicate := seen[alias]; duplicate {
			continue
		}
		seen[alias] = struct{}{}
		out = append(out, alias)
	}
	return out, nil
}

// validateAgentProviderChatGrants keeps the two chat-scoped grants honest: a
// flag without aliases grants nothing and an alias list without its flag
// grants nothing, so both shapes are operator mistakes rather than defaults.
// Every alias must be a group botd can actually resolve for that provider.
func validateAgentProviderChatGrants(cfg Config) error {
	names := make([]string, 0, len(cfg.AgentProviders))
	for provider := range cfg.AgentProviders {
		names = append(names, provider)
	}
	sort.Strings(names)
	for _, provider := range names {
		providerCfg := cfg.AgentProviders[provider]
		for _, grant := range []struct {
			flag, field string
			allowed     bool
			aliases     []string
		}{
			{"allow_ambient_messages", "ambient_chat_aliases", providerCfg.AllowAmbientMessages, providerCfg.AmbientChatAliases},
			{"allow_proactive_messages", "proactive_chat_aliases", providerCfg.AllowProactiveMessages, providerCfg.ProactiveChatAliases},
		} {
			switch {
			case grant.allowed && len(grant.aliases) == 0 && (providerCfg.AllowCreateChats || providerCfg.AllowAdoptChats):
				// The chats it creates or adopts are its grant.
			case grant.allowed && len(grant.aliases) == 0:
				return fmt.Errorf("provider %q %s requires at least one %s entry", provider, grant.flag, grant.field)
			case !grant.allowed && len(grant.aliases) > 0:
				return fmt.Errorf("provider %q %s requires %s", provider, grant.field, grant.flag)
			}
			for _, alias := range grant.aliases {
				if err := validateProviderChatAlias(cfg, provider, grant.field, alias); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// validateRuntimeChatAliasPrefix keeps configured channel names out of the
// runtime-grant alias space, so a created chat's alias cannot shadow one.
func validateRuntimeChatAliasPrefix(cfg Config) error {
	names := make([]string, 0, len(cfg.Channels)+len(cfg.ChannelRoutes))
	for alias := range cfg.Channels {
		names = append(names, alias)
	}
	for alias := range cfg.ChannelRoutes {
		names = append(names, alias)
	}
	sort.Strings(names)
	for _, alias := range names {
		if chatgrant.IsAlias(normalizeChannelName(alias)) {
			return fmt.Errorf("channel alias %q uses the reserved prefix %q", alias, chatgrant.AliasPrefix)
		}
	}
	return nil
}

func validateProviderChatAlias(cfg Config, provider, field, alias string) error {
	if alias == "direct" {
		return fmt.Errorf("provider %q %s cannot name %q; the grant covers group chats only", provider, field, alias)
	}
	if IsUnconfiguredGroupAlias(alias) {
		for appAlias := range cfg.Apps {
			if cfg.AllowsUnconfiguredGroupChats(appAlias) && cfg.ProviderAllowsApp(provider, appAlias) {
				return nil
			}
		}
		return fmt.Errorf("provider %q %s entry %q is an unconfigured-group alias, but no app it may access sets allow_unconfigured_group_chats", provider, field, alias)
	}
	appAlias, _, ok := cfg.ResolveChannel(alias)
	if !ok {
		return fmt.Errorf("provider %q %s references unknown channel alias %q", provider, field, alias)
	}
	if !cfg.ProviderAllowsApp(provider, appAlias) {
		return fmt.Errorf("provider %q %s references channel alias %q owned by app %q outside its allowed_apps", provider, field, alias, appAlias)
	}
	return nil
}

func normalizeProviderApps(in []string) ([]string, error) {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, rawAlias := range in {
		alias := strings.TrimSpace(rawAlias)
		if alias == "" {
			return nil, errors.New("allowed_apps contains an empty app alias")
		}
		if len(alias) > 64 {
			return nil, errors.New("allowed_apps entry exceeds 64 bytes")
		}
		if _, duplicate := seen[alias]; duplicate {
			continue
		}
		seen[alias] = struct{}{}
		out = append(out, alias)
	}
	return out, nil
}

func normalizeProviderCommands(in []string) ([]string, error) {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, command := range in {
		command = strings.ToLower(strings.TrimLeft(strings.TrimSpace(command), "/"))
		if command == "" {
			continue
		}
		if len(command) > 64 {
			return nil, errors.New("allowed_commands entry exceeds 64 bytes")
		}
		if _, duplicate := seen[command]; duplicate {
			continue
		}
		seen[command] = struct{}{}
		out = append(out, command)
	}
	return out, nil
}

func validateAgentProviderApps(providers map[string]AgentProviderConfig, apps map[string]AppConfig) error {
	names := make([]string, 0, len(providers))
	for provider := range providers {
		names = append(names, provider)
	}
	sort.Strings(names)
	for _, provider := range names {
		providerCfg := providers[provider]
		if !providerCfg.AllowedAppsConfigured {
			continue
		}
		for _, alias := range providerCfg.AllowedApps {
			if _, exists := apps[alias]; !exists {
				return fmt.Errorf("provider %q allowed_apps references unknown app alias %q", provider, alias)
			}
		}
	}
	return nil
}

func validateAgentProviderTokens(providers map[string]AgentProviderConfig, generalToken string) error {
	owners := make(map[string]string, len(providers))
	for provider, providerCfg := range providers {
		token := strings.TrimSpace(providerCfg.AuthToken)
		if token == "" {
			return fmt.Errorf("provider %q has an empty auth token", provider)
		}
		if len(token) < minimumBearerTokenBytes {
			return fmt.Errorf("provider %q auth token must be at least %d bytes", provider, minimumBearerTokenBytes)
		}
		if other, duplicate := owners[token]; duplicate {
			return fmt.Errorf("providers %q and %q must use distinct auth tokens", other, provider)
		}
		owners[token] = provider
		if generalToken != "" && token == generalToken {
			return fmt.Errorf("provider %q token must differ from the general bearer token", provider)
		}
	}
	return nil
}
