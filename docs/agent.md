# Building a Feishu agent

`feishu-botd` can be the Feishu-facing runtime for a local agent. One daemon can
own several Feishu apps, each with independent credentials, bot identity,
sender, and long connection. The daemon owns app selection, chat routing,
CardKit entities, and callback acknowledgement. The agent process sees only the
unchanged protobuf contract over local gRPC:

```text
Feishu message -> feishu-botd -> SubscribeAgentEvents -> agent
Feishu card    <- feishu-botd <- Start / Update / Finish <- agent
Feishu action  -> feishu-botd -> SubscribeAgentEvents -> agent
Feishu reaction -> feishu-botd -> SubscribeAgentEvents -> agent
```

Raw chat IDs, message IDs, card IDs, callback tokens, app credentials, and
tenant keys never cross the provider boundary. App aliases are public and may
appear in provider-safe metadata; `app_id` and `app_secret` values are not
exposed to providers or logs. Treat `sender_id`, message text, form values, and
action payloads as user data and avoid logging them by default.

## Configure the Feishu apps

For every app served by this process, use an enterprise custom app in the
[Feishu developer console](https://open.feishu.cn/app) (long-connection
delivery does not support store apps):

1. Add the bot capability.
2. Grant `im:message:send_as_bot` and `cardkit:card:write`. For a provider granted
   `allow_image_upload` or `allow_file_send`, also grant `im:resource` or the
   narrower `im:resource:upload`.
3. For direct messages, grant `im:message.p2p_msg:readonly`. For group mentions,
   grant `im:message.group_at_msg:readonly`. To let a user invoke the agent by
   replying to one of its group messages **without mentioning it again**, also
   grant Feishu's sensitive all-group-user-message scope
   `im:message.group_msg`. botd still discards every unmentioned message except
   a reply whose parent resolves to an unexpired agent-message owner, or a
   human message in a chat a provider holds `allow_ambient_messages` for.
   The same sensitive scope is required when `allow_attached_context` lets a
   provider lazily read a topic's group-message history, and for any ambient
   grant: without it Feishu never delivers the unaddressed messages ambient
   observation exists to see.
4. Under **Events and Callbacks**, choose long-connection delivery and subscribe
   to the `im.message.receive_v1` event.
5. To receive button callbacks, also subscribe to the
   `card.action.trigger` callback using long-connection delivery.
6. To receive native reactions attached to agent answers, grant the message
   reaction read permission and subscribe to both
   `im.message.reaction.created_v1` and `im.message.reaction.deleted_v1`.
   To expose the current group title, grant the permission required by
   `GET /open-apis/im/v1/chats/:chat_id`; title lookup is fail-soft.
   To hand a provider granted `allow_sender_email` the sender's address, grant
   `contact:user.employee:readonly` (it covers `enterprise_email`) and
   `contact:user.email:readonly` (it covers `email`), and make sure the app's
   contact visibility range (通讯录权限范围) includes the people who message the
   bot. The lookup is fail-soft too: without them the address is empty.
   For a provider granted `allow_announcements`, grant
   `im:chat.announcement:read` and `im:chat.announcement:write_only`
   (see [Chat announcements](#chat-announcements)).
7. Publish a new app version, make the bot available to the intended users, and
   add it to every group in which it should answer.

The callback subscription has no additional permission scope. Feishu requires
callback acknowledgement within three seconds; `feishu-botd` acknowledges the
callback itself and delivers a normalized event to the agent asynchronously.

Useful primary references:

- [Receive message event](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1/message/events/receive)
- [Card action callback](https://open.feishu.cn/document/uAjLw4CM/ukzMukzMukzM/feishu-cards/card-callback-communication)
- [CardKit streaming updates](https://open.feishu.cn/document/cardkit-v1/streaming-updates-openapi-overview)
- [Create a CardKit entity](https://open.feishu.cn/document/cardkit-v1/card/create)
- [Receive events over a long connection](https://open.feishu.cn/document/server-docs/event-subscription-guide/event-subscription-configure-/request-url-configuration-case)

## Configure and run the daemon

Enable inbound commands for the app and configure a Unix gRPC listener. Static
channels are optional for a direct-message-only agent. By default, group
messages are accepted only from chat IDs that have a globally unique configured
alias. An app can explicitly opt into mentioned messages from unconfigured
groups as described under Message routing below.

Generate one provider credential. Keep the token file outside version control
and make it readable only by the daemon and that provider process:

```sh
umask 077
openssl rand -base64 32 > /run/secrets/feishu-botd-example-agent-token
```

```json
{
  "feishu": {
    "app_id": "REPLACE_WITH_APP_ID",
    "app_secret": "REPLACE_WITH_APP_SECRET"
  },
  "listeners": {
    "grpc_socket": "/run/feishu-botd/feishu-botd.grpc.sock"
  },
  "state_dir": "/var/lib/feishu-botd",
  "agent_providers": {
    "example-agent": {
      "auth_token_file": "/run/secrets/feishu-botd-example-agent-token",
      "allowed_apps": ["default"],
      "allowed_commands": [],
      "allow_unmatched_messages": true,
      "allow_card_actions": true,
      "allow_attached_context": false,
      "allow_attached_video": false,
      "allow_attached_files": false,
      "allow_file_only_messages": false,
      "allow_follow_up_messages": false,
      "allow_message_reactions": true,
      "allow_image_upload": false,
      "allow_file_send": false,
      "allow_sender_email": false,
      "allow_legacy_commands": false,
      "allow_ambient_messages": false,
      "allow_proactive_messages": false,
      "allow_pins": false,
      "allow_create_chats": false,
      "allow_adopt_chats": false,
      "allow_announcements": false
    }
  },
  "commands": {
    "enabled": true,
    "allow_unconfigured_group_chats": false,
    "bot_open_id": "REPLACE_WITH_BOT_OPEN_ID",
    "bot_names": ["Example Agent"]
  },
  "channels": {
    "support": "REPLACE_WITH_SUPPORT_CHAT_ID"
  }
}
```

This is the unchanged legacy single-app shape. It becomes the reserved app
alias `default`. To serve more apps, add a top-level `apps` map whose entries
contain their own `app_id`, `app_secret`, `commands`, and `channels`; see the
full coexistence example in
[`config/feishu-botd.example.json`](../config/feishu-botd.example.json).
The top-level `feishu`, `commands`, and `channels` blocks may coexist with
`apps`, but `apps.default` is reserved and rejected. Existing Feishu credential,
command, script, and channel environment variables affect only `default`; named
apps come from JSON.

Channel aliases are global, not per-provider or per-request. They are trimmed,
lowercased, and have `_` replaced with `-`; each normalized alias must occur
exactly once across all apps. That gives a bare alias one unambiguous internal
route to an app and chat. Duplicate app ids and duplicate channel aliases fail
startup. Per-app bot ids and names are used only for mentions received by that
app.

The process constructs one sender and one long-connection receiver for every
configured app, including apps with inbound commands disabled. Before opening
HTTP or gRPC listeners, it checks every credential set, starts every receiver,
and waits for every long connection to reach its first connected state. A bad
credential or initial connection failure therefore fails the whole daemon
rather than leaving a partially serving app set.

After startup, readiness keeps the aggregate `feishu_auth` check and adds
`feishu_auth.<alias>` plus `feishu_connection.<alias>` for every app.
Connection values are `starting`, `connected`, `reconnecting`, `disconnected`,
or `unavailable`; any value other than `connected` makes the daemon unready.
The check names contain only public aliases, never credential or SDK error
text. `/healthz` and standard gRPC health remain static liveness.

Keep the real config outside version control, restrict its permissions, and run
the daemon with `FEISHU_BOTD_CONFIG` pointing to it. An agent does not need the
Feishu app ID, app secret, general notification bearer, or raw routing IDs.
Each configured provider token must contain at least 32 bytes, be unique, and
differ from the general bearer token.

The runnable Go example subscribes to unmatched messages and card actions,
then streams cumulative echo snapshots:

```sh
go run ./examples/agent \
  -socket /run/feishu-botd/feishu-botd.grpc.sock \
  -provider example-agent \
  -token-file /run/secrets/feishu-botd-example-agent-token
```

`FEISHU_BOTD_GRPC_SOCKET`, `FEISHU_BOTD_AGENT_PROVIDER`, and
`FEISHU_BOTD_AGENT_AUTH_TOKEN_FILE` are equivalent to the three flags. The
example reads the credential from a file; do not pass a raw token on the command
line or place one in source. Replace `buildAnswer` in
[`examples/agent/main.go`](../examples/agent/main.go) with a model call for a
real agent. Keep model/API credentials in the agent process, never in card
content or action payloads.

This example is deliberately a minimal lifecycle demonstration, not a
production reliability template. It logs only that an action arrived; it does
not start a new response from an action. It also omits stream reconnection,
exact-operation retries, and best-effort failure finalization. Production
agents must implement the retry and `FinishAgentResponse` rules below.

Provider authentication is mandatory for all agent RPCs on both Unix sockets
and loopback TCP. The request's `provider` must match the identity bound to the
bearer credential; a general notification bearer cannot subscribe, claim a
delivery, or mutate an agent response. With `agent_providers` configured, a
Unix peer also needs the distinct general bearer to call outbound
`NotificationService` RPCs or the HTTP shim's `POST /v1/notify` and
`POST /v1/message` routes. Set `listeners.auth_token_file` (or
`FEISHU_BOTD_AUTH_TOKEN_FILE`) only for callers that need that authority; when
it is omitted, those outbound interfaces fail closed while provider and health
interfaces remain available. The legacy Unix local-trust behavior remains only
when no provider map is configured. Plaintext gRPC TCP is never served on a
non-loopback address. For a cross-host agent, use a shared Unix socket where
appropriate or an authenticated encrypted tunnel/TLS proxy that terminates
onto the daemon's loopback listener.

`allowed_apps` is an optional provider allowlist of public app aliases. An
absent field preserves the existing permissive behavior and allows every app;
an explicit `[]` allows none. `null` and unknown aliases fail strict config
loading. The daemon filters disallowed apps before event fan-out, then resolves
each opaque delivery, response, or conversation handle and checks its owning app
again for every mutation. A denied foreign-app handle returns the same
`unknown_delivery`, `unknown_response`, or `unknown_conversation` response as an
unknown handle, so the allowlist cannot be used to enumerate another app's
state.

## Message routing

`SubscribeAgentEvents` has two independent message selectors:

- `commands` selects normalized first-word commands. Exact command subscribers
  win over unmatched subscribers.
- `include_unmatched_messages` is the natural conversational mode. It receives
  direct messages, group mentions for which there is no exact command
  subscriber, and ownership-proven replies to agent-authored group messages.

A third, independent selector, `include_ambient_messages`, observes every human
message in granted group chats whether or not anyone addressed the bot; see
[Ambient observation and proactive posts](#ambient-observation-and-proactive-posts).

An existing legacy `Subscribe` consumer takes precedence when it successfully
receives the same group command. Multiple providers matching the same agent
message receive their own copy, but the first valid `StartAgentResponse`
attempt claims the response even if its Feishu call later fails. Use
non-overlapping command ownership, or run one unmatched agent provider, to
avoid races.

The first successful ingress route is sticky for the dedupe lifetime. A Feishu
retry does not switch from a legacy consumer to an agent, from one selector to
another, or from an agent back to legacy after subscriber churn.

Each provider can request only the selectors authorized in its config:
`allowed_commands`, `allow_unmatched_messages`, `allow_card_actions`,
`allow_message_reactions`, and `allow_ambient_messages`.
`allow_legacy_commands` separately permits legacy `Subscribe`/`Respond`, using
the same `allowed_commands` allowlist, and `allow_follow_up_messages` separately
permits the follow-up send described below. `allow_attached_context` separately
permits the sensitive topic-history and message-resource read described below;
it defaults to false and is not implied by unmatched-message access.
`allow_attached_video` layers on top of `allow_attached_context` (ADR-0126):
it additionally permits downloaded, bounded video bytes in that same
snapshot instead of the `[unsupported video file]` placeholder. It defaults
to false and is inert without `allow_attached_context` also set — it is not
an independent grant.
`allow_attached_files` layers on top of `allow_attached_context` the same way
(ADR-0127): it additionally permits downloaded, bounded bytes of Feishu file
messages (a shared PDF, log, archive…) instead of the
`[unsupported file: <name>]` placeholder. It defaults to false, is inert
without `allow_attached_context`, and neither media grant implies the other.
`allow_file_only_messages` additionally delivers a
[file sent alone](#files-sent-alone-in-a-direct-message) in a direct message.
It defaults to false and is inert without `allow_unmatched_messages`,
`allow_attached_context`, and `allow_attached_files`.
`allow_image_upload` separately permits the outbound image upload described
below, and likewise defaults to false: it writes a durable tenant-side object
from bytes the provider supplied.
`allow_file_send` separately permits [outbound files](#outbound-files), and
likewise defaults to false.
`allow_sender_email` separately permits `sender_email`, described below; it
defaults to false because the address is personal data. Requests
outside this scope fail before broker registration. Event selection also
considers `allowed_apps`: a disallowed exact-command subscriber cannot suppress
an allowed unmatched subscriber. Grant only the minimum selectors needed;
unmatched-message access
includes direct-message prompts. Card actions are additionally restricted to
the provider that owns the response.

Routing differs by chat type:

| Chat type | Accepted input | Public route |
| --- | --- | --- |
| Direct (`p2p`) | Any non-empty text; no mention required | `chat_alias = "direct"` |
| Configured group / topic group | Text that mentions this app's bot; with `im:message.group_msg`, an unmentioned reply to an agent-owned message | Configured alias |
| Unconfigured group / topic group | Mentioned text when this app sets `commands.allow_unconfigured_group_chats = true`; with the same setting and scope, an unmentioned reply to an agent-owned message | Stable opaque alias |
| Any group in a provider's `ambient_chat_aliases` | With `im:message.group_msg`, every human text message, addressed or not, as an `AMBIENT` observation to that provider only (unconfigured groups also need `allow_unconfigured_group_chats`) | Configured or opaque alias |

Mention-based group routing also requires a configured bot identity
(`bot_open_id`, `bot_user_id`, `bot_union_id`, or a bot name). Strong Feishu IDs
are authoritative: when one is configured, a same-named mention with a
different ID is rejected. Direct-message and ownership-proven reply routing do
not require a mention identity.

`allow_unconfigured_group_chats` is per app and defaults to `false`. When it is
enabled, messages must either mention that app's configured bot identity or be
an ownership-proven reply to its agent output; merely adding the bot to a group
is not enough. Until a runtime chat grant exists, these unconfigured routes are
agent-only and cannot trigger legacy command subscribers or local scripts.
They also do not populate the static channel directory used by outbound
notification APIs. The daemon retains the
raw chat id privately so the agent can start a response and send authorized
conversation follow-ups; providers see only opaque delivery, conversation, and
chat-alias values. This setting grants every member of every invited group that
can mention or reply to the bot access to the agent, so deployments with corpus
or user-level authorization requirements should keep explicit channel aliases
instead.

`InboundAgentMessage.text` is the complete mention-stripped prompt and preserves
newlines. `command` is the optional normalized first word and `command_text` is
its optional remainder. This derived view is emitted only when the command fits
64 bytes and the remainder fits 8,000 bytes; otherwise both fields are empty and
the complete prompt still routes through `include_unmatched_messages` up to its
independent 32 KiB limit. `conversation_id` is a stable, opaque hash of the chat
and optional thread; raw routing IDs are retained only inside the daemon. The
reserved `default` app keeps the pre-multi-app conversation-id derivation
byte-for-byte so durable provider state continues to resolve. Only additional
apps are namespaced into the derivation.

For a Feishu reply whose parent is proven to be authored by the receiving
provider, `reply_to_message_ref` is the app-scoped opaque identity of that
exact parent message. It is empty for a non-reply and for a reply to an
unowned message, including an ordinary human-authored topic parent.

Every message event also carries `message_ref` (this message's own identity,
in the same space as response and reaction refs), `thread_ref` (the opaque
Feishu thread, empty outside one), `thread_root_message_ref` (the ref of the
thread's root — bot- or human-authored — so a reply to a reply still names the
root it hangs off; empty outside a thread and on the root), and `addressing`:
`DIRECT`, `MENTION`, `REPLY`, or `AMBIENT`. A provider holding
`allow_ambient_messages` also gets `mentions` (people, not bots, in order, as
`user_id` plus display `name`) and a `text` that renders those people as
`@<name>`; every other provider keeps the historical text exactly. Group
messages also carry the current, trimmed `conversation_title` when the bounded
five-minute lookup succeeds. The title is user-controlled context, not an
authorization value; direct messages and failed lookups carry an empty title.

A provider granted `allow_sender_identity` receives the additive
`InboundAgentMessage.sender_identity` envelope (field 12). It contains the
receiving `app_id` from daemon configuration, the authenticated **sender's**
`tenant_key`, `sender_type` (`user`), and the available `union_id`, `open_id`
and `user_id` from that event. It never uses the event header's tenant,
mentions, quoted text or command metadata as sender evidence. Omission of the
grant denies sharing it, including on an existing subscription after reload.

This grant is independent of `allow_sender_email` and needs no Contact API
lookup. A provider may send a supported scoped ID directly in Dial's original
`On-Behalf-Of` request once its operator has configured the source relationship
in Dial. IDs are not interchangeable across apps, tenants or provider
namespaces. Missing or invalid sender evidence remains absent; botd does not
infer a name or email. Routing `sender_id` is unchanged. Keep identity values
out of logs; neither grant widens app/chat access or any write capability.

A provider granted `allow_sender_email` also receives `sender_email`: the
sender's `enterprise_email`, or `email` when that is empty, read through
`GET /open-apis/contact/v3/users/:user_id` by open_id. This is the order dial
uses when a person signs in with Feishu, so a provider can name the person to
dial with it. Every other provider receives an empty string, and botd makes no
Contact call unless some provider that may see the app holds the grant. The
lookup is bounded to three seconds and cached per sender (an hour for an
address, ten minutes for none or a failure). It never blocks or fails a
message: a missing scope, a failed lookup, or a user with no address leaves it
empty, and botd logs that once, without the address or the sender's id, until
the next successful lookup. Treat the value as personal data and keep it out
of logs.

An unmentioned group reply is only an ingress candidate. botd hashes its parent
id, resolves the existing 24-hour ownership record, checks the provider's app
allowlist, and delivers only to subscriptions belonging to the provider that
authored the parent. Unknown, expired, owner-store-disabled, and app-disallowed
parents are acknowledged and discarded; they never fall back to another agent,
legacy command subscriber, or local script. Mentioned replies use the same owner
pin when one exists, so a first-word command cannot steal another provider's
conversation. A configured `state_dir` is required to retain these ownership
records and support mentionless replies.

When `include_message_reactions = true`, the stream also receives native
approve and reject reactions attached to messages authored by that same
provider: `THUMBSUP`, `OK`, `DONE`, `YES`, `JIAYI`, `CHECKMARK`, `CHECK`,
`WHITE_CHECK_MARK`, `THUMBSDOWN`, `NO`, `CROSS`, `CROSSMARK`, `WRONG`, and `X`,
matched case-insensitively and delivered in Feishu's own spelling (for
example `ThumbsDown`, `CheckMark`); every other emoji is dropped. A consumer
should ignore reaction types it does not interpret. Each event carries an opaque `message_ref`, the reacting
`sender_id`, and `ADDED` or `REMOVED`; removal retracts the prior reaction and
does not assert its opposite. Unknown messages are not broadcast. This selector
requires `allow_message_reactions = true` and a configured `state_dir` so owner
routing survives restart. Ownership expires after 24 hours.

`InboundAgentEvent.metadata` may contain the provider-safe keys `chat_type`,
`message_type`, and `app_alias`; daemon ingress supplies the source
`app_alias`. The alias is informational: old clients may ignore the additive
map entry, and no request or routing decision requires a provider to echo it.
Legacy `InboundCommand.metadata` remains limited to `chat_type` and
`message_type`. Raw event, message, thread, root, parent, card, and chat ids are
still omitted from both public streams.

## Messages from other bots

By default botd drops every group message Feishu attributes to an app or bot
(`sender_type` other than `user`) and every message carrying this app's own
bot identity, before any consumer sees it. A sender with no type at all keeps
its historical path but is marked `SENDER_KIND_UNSPECIFIED`, never a person.
To let another bot address a provider — for example a Speaker bot answering
in a topic another agent owns — both sides opt in:

```json
"apps": {
  "support": {
    "commands": {
      "bot_open_id": "ou_this_apps_bot",
      "allowed_bot_sender_open_ids": ["ou_speaker_as_seen_by_support"]
    }
  }
},
"agent_providers": {
  "ibot": { "allow_unmatched_messages": true, "allow_bot_messages": true }
}
```

`commands.allowed_bot_sender_open_ids` is per app because an open_id is
scoped to the app that sees it: list each bot by the open_id this app
receives for it (an admin can read it from `mentions[].id.open_id` of an
event in which someone mentions that bot). A non-empty list requires
`bot_open_id`, and the app's own bot can never be listed or admitted. An
allowlisted bot is heard only in groups, and only when it mentions this app's
bot or replies to a message a provider owns, and only by subscriptions whose
`commands` or `include_unmatched_messages` would match it; never in a direct
chat, never as an ambient observation, never by legacy command subscribers or
local scripts.
It gets no `sender_email` (no Contact lookup runs) and no `sender_identity`.
Each bot may trigger at most 20 deliveries per chat per minute (a Feishu
redelivery or a message nobody received does not count); the rest are
dropped, so two bots mentioning each other cannot loop through botd without
bound. A bot's reaction is never forwarded.

A provider receives a bot's messages only with `allow_bot_messages` and a
subscription that sets `include_bot_messages`; an owned reply from a bot
reaches its owner only if the owner opted in, and nobody else. Every message
event carries `InboundAgentEvent.sender_kind`: `SENDER_KIND_PERSON`,
`SENDER_KIND_BOT` (then `sender_id` is the bot's open_id), or
`SENDER_KIND_UNSPECIFIED`, which a provider must not treat as a person.

A provider granted `allow_bot_messages` also gets
`InboundAgentMessage.bot_mentions` on every message it receives, from people
too: each other bot the message mentions, with its placeholder `key` (as the
raw text carries it, e.g. `@_user_2`), its open_id as `user_id`, and its
display `name`. That is what lets an agent asked "can you @Speaker?" mention
that bot back natively. `mentions` keeps listing only people, and this app's
own bot is left out of `bot_mentions` when the app configures its bot
identity (`bot_open_id`, `bot_user_id`, `bot_union_id`, or `bot_names`).

Upgrading changes three things for existing deployments: a bot whose
messages were forwarded before (for example an unmentioned reply in a topic
another agent owns) is dropped until it is allowlisted and the receiving
provider opts in; a reaction Feishu attributes to an app is dropped; and only
a sender Feishu types as `user` gets a `sender_email` lookup, so an untyped
sender no longer does.

## Ambient observation and proactive posts

Some providers are not chat agents but shared logs: they record what people say
in a group and post into it on their own schedule, for example mirroring a
question one coding agent asked another into a Feishu thread so humans can
follow and answer it. Two grants serve that shape, both off by default and both
scoped to named group aliases:

```json
"agent_providers": {
  "commons": {
    "auth_token_file": "/run/secrets/feishu-botd-commons-token",
    "allowed_apps": ["default"],
    "allow_unmatched_messages": true,
    "allow_message_reactions": true,
    "allow_ambient_messages": true,
    "ambient_chat_aliases": ["refund-backend"],
    "allow_proactive_messages": true,
    "proactive_chat_aliases": ["refund-backend"]
  }
}
```

`allow_ambient_messages` with `ambient_chat_aliases` lets the provider
subscribe with `include_ambient_messages = true` and receive every human text
message in those groups as `addressing = AMBIENT`, mentioned or not. Messages
Feishu attributes to an app are never ambient. An ambient event is an
observation: its `delivery_id` cannot start a response, read attached context,
or upload an image (`unknown_delivery`), and its conversation earns no
follow-up scope. A message that is also addressed to the provider — a mention
routed to it, a reply to its own message, or a legacy command it took — arrives
once, as that addressed variant; any other ambient-granted provider still gets its ambient copy. This
grant sees every member of the chat, so the provider also receives mention
identities (`@<name>` in `text`, and `mentions`) on all its deliveries.
Requires `im:message.group_msg`.

`allow_proactive_messages` with `proactive_chat_aliases` enables
`PostAgentMessage`: a new root message into one of those aliases, or a reply —
optionally `reply_in_thread` — to a `message_ref` the provider received in one
of those chats or authored there (a response card, follow-up, or earlier post).
Every posted message is owned by the provider, so an unmentioned reply to it
routes back as `REPLY`, exactly like a reply to a response card, and the
reply's `thread_root_message_ref` ties even a reply-to-a-reply back to the root
the provider posted. Each `operation_id` is idempotent: a retry returns the
first post's refs with `duplicate = true`; reuse with different content or a
different target is `operation_conflict`. Unknown or unauthorized refs return
`unknown_message`, and chats outside the grant `unknown_channel`.

Both lists accept configured channel aliases (normalized like every alias) or
the exact opaque `unconfigured-group-…` alias botd reports for an allowed
unconfigured group; `direct` is rejected, as is an alias owned by an app
outside `allowed_apps`, a flag without aliases, and aliases without their flag.
`allow_proactive_messages` requires `state_dir`, because both post ownership
and reply routes live there. Reply routes are retained for seven days in
`agent-message-routes.jsonl`, with raw Feishu ids sealed under a key derived
from the app secret, so refs survive a restart; post ownership keeps the
24-hour window every agent message has. A daemon without these grants writes
nothing new and routes exactly as before.

## Approval direct messages

`allow_direct_posts` with `direct_message_app` enables `PostAgentMessage`'s
`direct_user_id` target: one new root direct message to one person, named by
their `ou_` open_id in that app. It exists for approval prompts, where the
provider must know that a person was asked exactly once.

```json
"agent_providers": {
  "approvals": {
    "allowed_apps": ["support"],
    "allow_unmatched_messages": true,
    "allow_message_reactions": true,
    "allow_direct_posts": true,
    "direct_message_app": "support"
  }
}
```

The grant is independent of `allow_proactive_messages`: neither implies the
other, a direct-only provider is refused every group target, and a
proactive-only provider is refused `direct_user_id`. An open_id means
something only inside one app and the request carries no app, so
`direct_message_app` pins it; it must be a configured app in the provider's
`allowed_apps`. Both settings require `state_dir`. The recipient must be an
open_id (`invalid_user_id` for an email, union_id, or user_id, and for the
app's own bot when its `bot_open_id` is configured), `reply_in_thread` and `mention_user_id` must be unset
(`direct_target_option`), and the body must fit one Feishu message
(`content_too_large`), so one approval is always one reply anchor.

The sent message is owned by the provider for the usual 24 hours: a person's
reply to it arrives as a `DIRECT` event with `reply_to_message_ref` set to
the sent message's ref (subscribe with `include_unmatched_messages`, which
needs `allow_unmatched_messages`, to receive free-text answers), and a 👍 / 👎
reaction on it as a reaction event (with `allow_message_reactions`), both
only to this provider and only from `direct_message_app`. Its `message_ref` is not a
`reply_to_message_ref` target for any later post (`unknown_message`); a
follow-up is a new direct post.

Every direct send is recorded durably in `agent-direct-posts.json` under
`state_dir` before Feishu is called, and the record outlives a restart for
seven days. The file holds only digests of provider and operation id, a
content fingerprint, the app alias, timestamps, and the refs of a completed
send. Outcomes fall into three classes the error codes keep apart:

| Outcome | Codes | Provider action |
| --- | --- | --- |
| Sent | success; `duplicate = true` on a replay | Done; the same refs come back on every retry |
| Definitely not sent | `invalid_user_id`, `direct_target_option`, `content_too_large`, `provider_scope_denied`, `direct_posts_unsupported`, `direct_message_rejected` (Feishu definitively refused the only attempt), `direct_post_store_unavailable` (the intent could not be recorded) | Fix the request or give up; nothing reached the person |
| Unknown | retryable `feishu_unavailable`, `operation_in_flight`, `ownership_store_unavailable`; final `send_state_unknown`, `send_retry_expired` | Retry the identical request with the same `operation_id` while retryable; never resend under a new id after a final unknown |
| Already attempted | `operation_conflict` (the id was used with other content, or the provider's `direct_message_app` changed since) | The first attempt's message may exist; never resend it under a new id |

A retry reuses the first attempt's Feishu message UUID, which Feishu
deduplicates for one hour, so it can only return the message the first
attempt may already have delivered. botd anchors that window at the recorded
intent, before the first send, and once a retry could fall outside it answers
`send_retry_expired` instead of sending again, across restarts too. A
definitive rejection is trusted only when no attempt behind it — including
the sender's own short internal retries — could have delivered the message.
Records are kept for seven days, so an operation id must not be retried after
that; a provider treats the final codes as final long before. A corrupt or
unreadable ledger stops the daemon from starting rather than forgetting what
it sent.

## Proactive task cards and pins

A provider that mirrors work into a group usually wants one message per task
that it keeps current — a root card whose title, state, checklist, and links
change as the task moves — and a pinned summary of what is waiting on people.
`PostAgentMessage` posts are ordinary messages and cannot change, so three
more RPCs serve that shape:

```json
"agent_providers": {
  "commons": {
    "allow_proactive_messages": true,
    "proactive_chat_aliases": ["agent-group"],
    "allow_pins": true
  }
}
```

`PostAgentCard` takes exactly `PostAgentMessage`'s targets, grants, and
idempotency rules — a `chat_alias` root, or a `reply_to_message_ref` with
optional `reply_in_thread`, inside `proactive_chat_aliases` (opaque
`unconfigured-group-…` aliases included) — but typed content instead of a
message body. botd renders it as a Card JSON 2.0 CardKit entity:

| Field | Rendering |
| --- | --- |
| `title` (required, 200 bytes) | Plain-text header title |
| `state` | Header colour and tag: `PROCESSING` 进行中 (blue), `ACTIVE` 已回答 (green), `SUSPENDED` 等人处理 (orange), `ARCHIVED` 已归档 (grey); `UNSPECIFIED` shows no tag |
| `markdown` | Card body, rendered like a response answer; images only from an `image_key` |
| `steps {label, done}` (≤ 50) | A plain-text checklist, ✅ done and ⬜ open, one single-line label each |
| `links {label, url}` (≤ 10) | Link buttons; `url` must be an absolute `https` URL without credentials |
| `summary` (200 bytes) | Notification and chat-list preview; the title when empty |

Labels and the title are plain text, so they never render as markup; the
whole card shares the daemon's 30 KiB budget. The response is the same
`message_ref` / `thread_ref` / `duplicate` as `PostAgentMessage`, and the card
is owned by the provider like a post: an unmentioned human reply to it, or in
its thread, routes back as `REPLY`, and its ref is a reply target for later
posts and cards. Operation ids live in their own key space, separate from
`PostAgentMessage`'s. A retry reuses the CardKit entity and the message UUID
of the first attempt, so an ambiguous send cannot produce two cards.

`UpdateAgentCard` takes that `message_ref`, an `operation_id`, and the
complete new content, and replaces the whole card: a field left empty is
removed. Only a card this provider posted with `PostAgentCard` qualifies; any
other ref — unknown, another provider's, a plain post, a received message, or
a card whose chat left the grant — is `unknown_message`, and no Feishu id is
ever returned. Updates to one card run one at a time in arrival order. When
several are queued, the ones a newer update is waiting behind are skipped and
answer `superseded = true` (the card already shows newer content, and a replay
of that operation stays superseded); a provider that sends complete snapshots
in order can therefore stream state changes without pacing them itself. The
same `operation_id` and content replays as `duplicate = true`; different
content is `operation_conflict`. botd keeps the CardKit card id and the card's
sequence number sealed beside the card's route in
`agent-message-routes.jsonl`, and reserves each update's sequence durably
before calling Feishu, so updates continue across a restart and a crash can
only skip a sequence, never reuse one. A failed update releases its operation
id — reapplying a full snapshot is harmless — and a retryable failure is
`feishu_unavailable`. CardKit entities expire 14 days after creation; an
update to an expired or missing entity is non-retryable `card_expired`
(`FAILED_PRECONDITION`), and the provider should post a new card. Each update
refreshes the card's seven-day route; a card left without an update for seven
days becomes `unknown_message`. Operation receipts are in memory, so after a restart a
replay of an old operation id reapplies its content.

`PinAgentMessage` pins a message the provider authored — a posted card or
post, a response card, or a follow-up botd retained a route for — to the
chat's pin list, which every member sees at the top of the chat. It requires
`allow_pins`, which requires `allow_proactive_messages` because the pin is
addressed through the same retained routes. Feishu answers a repeated pin with
the existing pin, so the call needs no `operation_id`. A received message or
any other ref is `unknown_message`. Feishu needs one of
`im:message.pins:write_only` (the narrow scope), `im:message`, or
`im:message:send_as_bot`; agent apps already hold the last. When Feishu still
refuses — a missing scope, or a group set so only owners and admins may pin —
botd returns non-retryable `pin_permission_denied` (`FAILED_PRECONDITION`) so
the provider can fall back, for example to a plain post; a per-message pin
rate limit is retryable `feishu_unavailable`. This is the chat's message pin
list, not the group announcement or top notice.

CardKit allows 1000 card mutations per minute and 50 per second per app, the
pin API 1000 per minute and 50 per second with at most 5 per second on one
message. botd serializes each card's updates but does not pace across cards.

## Group chats a provider creates

A provider that keeps one group per unit of work — the Commons Steward makes
an `[Agents] <feature>` group for each feature's agent traffic — can have botd
create the group instead of asking an operator to make it by hand and add its
alias to `channels`, `ambient_chat_aliases`, and `proactive_chat_aliases`:

```json
"agent_providers": {
  "commons": {
    "allow_ambient_messages": true,
    "allow_proactive_messages": true,
    "allow_create_chats": true
  }
}
```

`CreateAgentChat` takes `provider`, `operation_id`, a `name`, an optional
`description`, and up to 50 `member_open_ids` (`ou_…`). botd creates a private
group chat with the bot as owner, adds the members (one id Feishu cannot add
does not fail the call: it is returned in `invalid_open_ids`), and returns the
chat's `chat_alias`, `agent-chat-<digest>`. From then on that chat is the
provider's as if an operator had configured it: it is in the provider's
ambient and proactive allowlists, `PostAgentMessage` / `PostAgentCard` accept
its alias, and @-mentions, replies, and ambient messages there are delivered
with that alias even when `allow_unconfigured_group_chats` is false. Only the
creating provider gets the grant. With `allow_create_chats` the static alias
lists may be empty.

The grant is kept in `state_dir/agent-chat-grants.json` (mode 0600, rewritten
atomically) with the operation id and a digest of the request, so a retry of
the same operation — even after a restart — returns the same alias with
`duplicate = true` and adds the members again; the same id with a different
name, description, or members is `operation_conflict`. botd also passes
Feishu a create `uuid` derived from the operation, so an ambiguous first
attempt retried within Feishu's window finds its chat.

`InviteAgentChatMembers` adds members to a chat the provider created, and
`RenameAgentChat` renames one (Commons renames an archived feature's group
`[Archived] <feature>`). Any other alias, including another provider's chat or
a configured one, is `unknown_chat`.

Feishu needs `im:chat` or the narrower `im:chat:create` to create,
`im:chat.members:write_only` (or `im:chat`) to add members, and
`im:chat:update` (or `im:chat`) to rename. A refusal for a missing scope or
bot ability is non-retryable `chat_permission_denied` (`FAILED_PRECONDITION`).
To revoke a runtime grant, use `ReleaseAgentChat` with `allow_adopt_chats`.
See [ADR 0001](adr/0001-runtime-chat-grants.md).

## Adopt an existing group and release a grant

A provider can grant itself a group the bot already belongs to, after someone
binds it from a message in that group. Enable the separate, default-off
`allow_adopt_chats` flag, which requires `allow_ambient_messages`,
`allow_proactive_messages`, and `state_dir`, just like chat creation. The static
ambient/proactive alias lists may be empty when adoption is enabled:

```json
"state_dir": "/var/lib/feishu-botd",
"agent_providers": {
  "commons": {
    "allow_ambient_messages": true,
    "allow_proactive_messages": true,
    "allow_adopt_chats": true
  }
}
```

The initial mention in an unconfigured group still requires that app's existing
`commands.allow_unconfigured_group_chats`. Adoption does not change that ingress
policy. `AdoptAgentChat(provider, message_ref)` accepts a message delivered to
that provider from the group: an inbound command, an unmentioned reply to its
answer (including a later “对”), or an ambient observation. It need not be the
original `/bind`. botd resolves the ref through the encrypted delivered-message
route journal, verifies the provider and app scope and the bot's current
membership for a new grant, then grants the chat. The response preserves the
`chat_alias` carried by that message, including an `unconfigured-group-…` alias,
unless the same app/chat is now statically configured under another alias. In
that case botd returns the static alias with `already_granted = true`, logs a
warning, and adds no runtime grant, even when an older adopted grant exists.
An unknown, expired, other-provider, non-group, or bot-authored message ref is
`unknown_chat` (`NOT_FOUND`). Routes last seven days; a failed journal write or
an app-secret rotation can also make a ref unavailable. Use a fresh delivered
message in that case.

The membership check uses Feishu's
[`is_in_chat` endpoint](https://open.feishu.cn/document/server-docs/group/chat-member/is_in_chat)
with the app's tenant token. Grant the app `im:chat.members:read` (view chat
members) for new adoptions. Missing permission is `chat_permission_denied`
(`FAILED_PRECONDITION`); a bot that has left the group is `unknown_chat`.

A statically configured chat or one already granted to this provider returns
`already_granted = true` before any Feishu membership call, so repeated adoption
needs no membership-read scope or Feishu round trip. Static adoption is a no-op
and leaves the existing provider ACLs intact. `already_granted` for a static
chat does not promise ambient or proactive access: the operator must include
its static alias in this provider's `ambient_chat_aliases` and
`proactive_chat_aliases`. botd logs a warning if either permission is missing.
An existing created grant keeps its creation and management rights. New adopted
grants are persisted in `agent-chat-grants.json` with
`kind: "adopted"`; created grants use `kind: "created"`. The registry always
writes version 2 and still loads version 1. Older binaries fail explicitly with
`agent-chat-grants.json has version 2, want 1`. To roll back, stop botd, back up
`state_dir/agent-chat-grants.json`, remove every `"kind":"adopted"` entry from
the `grants` array, and set the top-level `version` to `1`. Preserve mode 0600,
then start the older binary. Adopted access is revoked; created grants and their
operation records remain. Older records without `kind` load as created.
Grants are scoped by provider and alias; two providers may independently adopt
the same chat without sharing or overwriting permissions.
The file contains raw chat ids and keeps mode 0600 as before.

An adopted grant resolves like a configured channel across restarts and config
reloads. Its ambient and proactive access needs no static aliases or app-wide
unconfigured-group flag, and root posts do not depend on the short-lived message
route. The corresponding provider flag must remain enabled for runtime ambient
and proactive access: `allow_adopt_chats` for adopted grants and
`allow_create_chats` for created grants.

An adopted chat is no longer agent-only. For addressed messages, matching
first-word command subscribers take precedence over the agent's unmatched-message
subscription; legacy command subscribers run before agent prompt subscribers.
Owned-message replies remain pinned to the authoring provider, and ambient
observation is independent of which subscriber answers.

Removing a provider from config does not delete its saved grants. They persist
until removed by hand: stop botd, back up `agent-chat-grants.json`, and delete
that provider's entries from the `grants` array. Re-adding the same provider name
can restore access to retained grants when its corresponding capability is
enabled.

`ReleaseAgentChat(provider, chat_alias)` removes only that provider's runtime
grant, created or adopted, and returns `released = true` when it removed one.
Repeated release, an unknown alias, another provider's alias, or a static chat
with no runtime grant returns `released = false`. Static config and independent
static permissions remain intact; the bot does not leave or delete the Feishu
chat. Without another runtime grant or static channel, the group is unconfigured
again, and mentions require the app-wide unconfigured-group flag. The released
provider loses runtime ambient and proactive access.

Releasing a created grant also removes its creation operation record, ending
botd's `CreateAgentChat` idempotency for that `operation_id`. A retry with that
id is a fresh create attempt rather than a cached duplicate, subject to Feishu's
create UUID window. Later `RenameAgentChat` and `InviteAgentChatMembers` calls
return `unknown_chat`;
re-adopting the chat creates only an adopted grant and does not restore management
rights. Both adoption and release return `PERMISSION_DENIED` when
`allow_adopt_chats` is off. Failure to persist either mutation returns
`grant_store_unavailable` (`INTERNAL`) and leaves the previous grants intact.

## Chat announcements

A provider can keep one section of a granted chat's announcement (群公告) up
to date — the Commons Steward keeps a feature's status and links there —
without touching anything people wrote around it. Enable the default-off
`allow_announcements` flag. It applies only to chats granted at runtime, so
it requires `allow_create_chats` or `allow_adopt_chats` (and with them
`state_dir`):

```json
"state_dir": "/var/lib/feishu-botd",
"agent_providers": {
  "commons": {
    "allow_ambient_messages": true,
    "allow_proactive_messages": true,
    "allow_adopt_chats": true,
    "allow_announcements": true
  }
}
```

Grant the app `im:chat.announcement:read` and
`im:chat.announcement:write_only`. The bot must be in the chat and allowed to
edit its announcement; in a group set so that only owners and admins edit
the announcement, make the bot an admin.

`SetAgentChatAnnouncementSection(provider, chat_alias, operation_id, title,
markdown)` writes a heading (heading3) with `title`, followed by the blocks
rendered from `markdown`: paragraphs, `- ` / `* ` bullets, `**bold**`,
`` `code` `` and `[label](https://…)` links; anything else stays plain text.
The section runs to the next heading of any level, so people can add their
own headed sections before or after it. The first call appends the section
at the end of the announcement; later calls replace its content in place.
botd remembers which heading it created in
`state_dir/agent-chat-announcements.json`. If someone deletes that heading,
botd takes the first heading3 with the same title, or appends a new section.
Changing `title` renames the section in place. Editing through the API posts
no message in the chat.

A repeated `operation_id` with the same content succeeds without calling
Feishu, even after a restart; with different content it is
`operation_conflict`. A legacy (non-docx) announcement is
`announcement_unsupported`, and a missing scope or edit right is
`announcement_forbidden`; both are `FAILED_PRECONDITION` and will not
succeed on retry. Feishu allows 3 edits per second per announcement; botd
retries its rate limit with backoff and then returns `UNAVAILABLE`, as for
timeouts and server errors. Retry those with the same `operation_id`. See
[the IPC contract](ipc.md#agent-chat-announcements).

## Lazy attached topic context

An agent that receives a guide-only prompt can call the server-streaming
`GetAgentAttachedContext` RPC with its `provider` and the exact `delivery_id`.
botd rejects the call unless that provider has `allow_attached_context = true`,
received that delivery, is allowed to access its app, and calls within the
10-minute context-capability lifetime. There is no conversation-latest or
cross-delivery fallback. Ordinary self-contained questions should not call the
RPC, so they incur no history or image reads.

The first stream frame is a typed header: `FOUND`, `MISSING`, or `UNREADABLE`,
oldest-first normalized messages, snapshot-local `participant-N` labels,
image descriptors, typed issues, and a truncation flag. Image bytes then arrive
as at-most-64-KiB chunks in descriptor order. The snapshot stops at the exact
triggering event: its guide text and all later messages are excluded, while an
image in the trigger's rich content is retained. A delivery with no topic
thread still downloads those trigger images — a group or DM that flattened
them to `[image]` in the prompt has nowhere else to get the bytes. If botd cannot find that exact
boundary within its bounded scan, it returns `UNREADABLE`; it never guesses.

A direct message (`p2p`, no topic thread) that quotes an earlier message —
for example a reply to a notification the bot sent — also carries that one
quoted message, oldest-first before the trigger, and nothing else from the
chat. botd reads it by its exact id and includes it only when Feishu reports
it in the same chat as both the inbound delivery and the trigger, not
recalled, not the trigger itself, and not newer than the trigger; any failed
proof silently omits it, and a read the bot is refused adds
`HISTORY_UNREADABLE` (an otherwise empty snapshot is then `UNREADABLE` rather
than `MISSING`). Group quote replies keep the thread-or-trigger-only
behavior. The quoted message is untrusted reference data like any other
snapshot row and never becomes `reply_to_message_ref` unless the provider owns
it.

Server-owned limits are 64 prior messages, 64 KiB normalized text, eight
images, 5 MiB per image, and 16 MiB total image payload bytes. A separate
256-message scan limit protects exact-boundary discovery. Every limit and every
partial image/message failure produces a typed issue. Content the daemon
cannot carry degrades to an inline text placeholder at its position in the
snapshot rather than disappearing behind the counter alone: without
`allow_attached_video`, a video message or a post's embedded video becomes
`[unsupported video file]` (counted as `VIDEO_OMITTED`; see "Attached video"
below for the granted case), a file message becomes
`[unsupported file: <name>]` (counted as `FILE_OMITTED`; see "Attached files"
below), and audio/sticker/other kinds become typed
`[unsupported …]` rows (counted as `UNSUPPORTED_MESSAGE`) — so a topic whose
only content is a video still resolves `FOUND` and the provider can address
the question around it. Interactive cards — including agents' own CardKit
answers — are read as text: botd lists topic history with
`card_msg_content_type=raw_card_content` and flattens the rendered card
(prose, inline code, links, code blocks and tables; card images are not
carried, mentions become `@participant`). Without the raw form, Feishu returns
schema-2.0 cards as a fixed "upgrade your client" stub, which botd discards; a
card with no readable text still becomes `[unsupported message]`. MIME types are detected from bytes and allowlisted
rather than trusted from message metadata. Provider-visible output contains no
Feishu message id, thread id, image key, or stable participant id.

Topic history uses Feishu message history with `container_id_type=thread` and
therefore requires the sensitive `im:message.group_msg` permission for group
content. Image download uses the exact private `message_id` + `image_key` pair
with resource type `image`; the bot must remain in the same conversation.

## Attached video

With `allow_attached_video = true` (ADR-0126), the same snapshot also carries
video bytes: a standalone video message downloads with no placeholder text (the
whole message was the video), and a post's embedded video keeps an inline
`[video]` token at its position so the surrounding prose still refers to it.
Without the grant, both degrade to the pre-existing `[unsupported video file]`
placeholder and `VIDEO_OMITTED` — byte-for-byte unchanged. The grant is inert
without `allow_attached_context` also set.

Each accepted video appears in its message's `videos` field as a descriptor
(`video_index`, server-detected `media_type`, `byte_size`, Feishu-declared
`duration_ms` and `file_name`) and streams as `video_chunk` frames — the same
at-most-64-KiB, monotonic-`offset`, `final`-terminated framing as image
chunks. Video chunks for every video follow all image chunks in the stream,
in `video_index` order. Only an accepted video gets a descriptor; a declined
or failed one keeps its message's placeholder text and a typed issue instead.

The type is detected strictly from magic bytes, never from the Feishu-declared
file name: an `ftyp` box naming an allowlisted brand (`isom`, `iso2`, `iso4`,
`iso5`, `iso6`, `mp41`, `mp42`, `avc1`, `hvc1`, `hev1`, `M4V `, `M4A `, `dash`)
is `video/mp4`; brand `qt  ` is `video/quicktime`; an EBML header (`1A 45 DF
A3`) is `video/webm`. Anything else is `VIDEO_TYPE_UNSUPPORTED`. Download uses
the same `GetMessageResource` call as images, with resource type `file` (the
Feishu SDK covers files, audio, and video under that one type).

Server-owned video limits are two videos per snapshot (`VIDEO_LIMIT`), 64 MiB
per video (`VIDEO_TOO_LARGE`), 96 MiB total video payload bytes
(`VIDEO_LIMIT`), and 600,000 ms (10 minutes) of Feishu-declared duration
(`VIDEO_TOO_LONG`, checked before any download is attempted). A declared file
name is silently truncated to 256 bytes with no issue. A download or
transport failure is `VIDEO_UNREADABLE`. Every one of these failures keeps the
message's placeholder text and records its issue — a video never fails the
snapshot itself.

## Attached files

With `allow_attached_files = true` (ADR-0127), the same snapshot also carries
the bytes of Feishu file messages (`msg_type` `file`): a granted file message
downloads with no text (the whole message was the file), exactly as an
accepted standalone video does. Without the grant the message keeps its
`[unsupported file: <name>]` placeholder and counts as `FILE_OMITTED`; nothing
is downloaded. The grant is inert without `allow_attached_context` also set.
Feishu rich-text (post) messages have no element for a non-media file, so only
standalone file messages are carried.

Each accepted file appears in its message's `files` field as a descriptor
(`file_index`, `media_type`, `byte_size`, Feishu-declared `file_name`) and
streams as `file_chunk` frames with the same at-most-64-KiB, monotonic-`offset`,
`final`-terminated framing. File chunks follow every video chunk, in
`file_index` order. A zero-byte file still gets exactly one empty `final`
frame. Only an accepted file gets a descriptor; a declined or failed one keeps
its message's placeholder text and a typed issue instead.

Any file type is carried. The daemon never parses or opens the bytes; the
`media_type` is a label: a specific byte sniff wins (`application/pdf`,
`application/zip`, `image/png`…); a generic sniff (`text/plain`,
`application/octet-stream`) defers to the declared name's extension; text
with no known extension stays `text/plain`; anything else is
`application/octet-stream`. Parameters such as `; charset=utf-8` are dropped.
The file name is user content, not a path: it is trimmed, truncated to 256
bytes on a UTF-8 boundary with no issue, may be empty, and is never logged.
Download uses the same `GetMessageResource` call as video, with resource type
`file`.

Server-owned file limits, separate from the image and video budgets, are four
files per snapshot (`FILE_LIMIT`, checked before download), 5 MiB per file
(`FILE_TOO_LARGE`; reading stops at the bound), and 10 MiB total file payload
bytes (`TOTAL_FILE_LIMIT`). A download or transport failure is
`FILE_UNREADABLE`. Every one of these keeps the message's placeholder text and
records its issue — a file never fails the snapshot.

### Files sent alone in a direct message

A Feishu file message has no text, so by default it triggers nothing: the file
is readable only when a later text message quotes it or shares its thread. With
`allow_file_only_messages`, a file a person sends in a direct message arrives as
its own event through `include_unmatched_messages`, with `attachment_only =
true` and empty `text`, `command`, and `command_text`. The event does not name
the file. Call `GetAgentAttachedContext` with its `delivery_id` **on receipt**,
because that access expires after 10 minutes; the triggering message's own file
is in the snapshot, under the limits above.

Each file message is one event, so three files are three events, and a file
followed by a question is two. Files in groups, files from bots, and messages
holding only an image, video, or audio still trigger nothing. Legacy commands
and local scripts never see these events.

## Outbound images

A card renders an image only from a Feishu `image_key`. There is no URL form:
a link to a picture on the provider's own network is not something Feishu's
renderer can fetch, and a public URL is not accepted either. So a provider that
wants a picture in its answer uploads the bytes and embeds the key it gets back.

`UploadAgentImage` is client-streaming and mirrors `GetAgentAttachedContext` in
the opposite direction. The first frame is a header carrying `provider`,
`operation_id`, and exactly one of `delivery_id` or `conversation_id`; every
later frame is an at-most-64-KiB chunk. botd requires `allow_image_upload =
true` and that the provider is allowed to access the app that will render the
key. A live inbound delivery is the card path. A conversation is the later-
message path, authorized the same way `SendAgentFollowUp` is: the provider must
have received an agent event in that conversation inside the dedupe TTL. The
scope is not incidental: an `image_key` is tenant- and app-scoped, so the
upload has to happen under the app that will render it.

The response carries `image_key` and the `media_type` botd detected. Embed the
key in `AgentResponseContent.markdown` as `![alt](image_key)`, on any Start,
Update, Finish, or Replace snapshot. A follow-up that carries the same form is
rewritten into a native post `img` element — ordinary Feishu posts do not
render markdown images, so leaving the key as `![alt](key)` would print a
filename. The key is stable, so once a snapshot contains it every later
cumulative snapshot can repeat it unchanged.

botd sniffs the media type from the bytes and accepts only `image/png`,
`image/jpeg`, `image/gif`, and `image/webp`. A declared type is never consulted,
so the endpoint cannot be used to push a non-image out under the bot's identity.
Server-owned limits are 5 MiB per image, 64 KiB per frame, and 16 images per
delivery or conversation grant — the last is a refusal rather than an eviction,
so a key a provider already holds is never quietly re-minted.

`operation_id` is idempotent the way the response RPCs are: replaying it returns
the first upload's key with `duplicate = true` instead of spending a second one,
and reusing it for different bytes is an `operation_conflict`.

## Outbound files

`SendAgentFile` posts one file of any type beside an answer. The provider names
the answer by its `response_id`, and botd picks the target from what it stored
at Start:

| Where the answer is | How the file appears |
| --- | --- |
| Direct message, outside a thread | An ordinary file message |
| Direct message, in a thread | A reply to the card, in that thread |
| Group | A reply to the card |

It works from Start until botd forgets the response (the dedupe TTL, or a
restart), before or after Finish. It never changes the card's revision and does
not wait for card updates. A file has no caption or mention.

Limits are 1 byte to 5 MiB per file and 16 files per response. `file_name` is a
display name of at most 256 bytes: no path separators, control characters, or
bidirectional controls. botd never inspects the content, so **the provider
decides what may leave its host**.

Uploading and sending are separate steps. `file_upload_failed` means the first
one failed and nothing was sent; `retryable` says whether the same file may
succeed later. After the upload, failures follow the
[follow-up](#terminal-replacement-and-follow-up-sends) retry rules: the same `operation_id` with the same
name and bytes reuses one Feishu message UUID, so it cannot post twice, and
does not upload again. [ipc.md](ipc.md#agent-file-sends) lists which errors
mean the file was not sent.

## Progressive response lifecycle

The agent response RPCs form a strict state machine:

| RPC | Input identity | Result |
| --- | --- | --- |
| `StartAgentResponse` | `provider`, inbound `delivery_id`, `operation_id` | Creates and replies with one CardKit 2.0 entity; successful revision is `1` |
| `UpdateAgentResponse` | `provider`, opaque `response_id`, `operation_id`, current `expected_revision` | Replaces the markdown element with a cumulative snapshot and increments the revision |
| `FinishAgentResponse` | Same identity plus outcome, final markdown, and optional summary | Applies final content if needed, disables streaming mode, and increments the revision once |

The provider must carry the returned `response_id` and `revision` forward. Send
the complete accumulated markdown on every update—never a token delta. Feishu's
typewriter behavior depends on the previous text being a prefix of the next
snapshot. Update and Finish also carry the optional timeline fields described
in [the run timeline panel](#the-run-timeline-panel).

Set `reply_in_thread` on Start to keep a group's main timeline to the
question: the card goes into a thread under the triggering message, and the
Start response's `thread_ref` names it. When the card opened that thread, every
later message in it reaches the provider as an unmentioned reply, so people can
carry on there without mentioning the bot again. Direct messages ignore it.

Every mutation needs a provider-generated `operation_id`. On an ambiguous
transport failure, retry the same semantic request with the same ID. A
completed retry returns `duplicate = true`; update and finish retries return
their recorded operation receipt, while a start retry returns the response
handle's current state. Reusing an ID with different fields returns
`operation_conflict`. A new operation whose `expected_revision` does not equal
the latest receipt returns `revision_conflict`. Only one operation may be in
flight for a response, and a finished response rejects later updates.

Transport failures, HTTP 5xx, Feishu IM code `230020`, CardKit codes `200810`
and `300120`, and HTTP 429 return retryable `feishu_unavailable`. Retry the
byte-equivalent semantic request with the same `operation_id`; Start also
reuses the same Feishu message UUID. HTTP 429, `230020`, and `200810` are
definitive temporary rejections (`200810` means a card interaction is in
progress). Transport failures, HTTP 5xx, and `300120` are ambiguous because the
platform may have committed the operation before the error was observed.

A definitive non-retryable business rejection on the first attempt returns
`feishu_rejected` and releases the uncommitted delivery or operation, allowing
a corrected request with a new operation ID at the unchanged revision. A
definitive rejection after an ambiguous attempt cannot prove whether that
earlier attempt committed. botd therefore fails closed with
`send_state_unknown` for Start or `operation_state_unknown` for Update/Finish,
retains the claim and exact operation identity, and rejects replacements.

Feishu deduplicates an IM message UUID for one hour. After an ambiguous Start,
botd refuses another attempt when its send timeout would reach that window and
returns non-retryable `send_retry_expired`; it makes no new Feishu call and
retains the delivery claim. These unknown/expired states require operator
reconciliation rather than a new operation.

The outcome must be `COMPLETED`, `FAILED`, or `CANCELLED`. `FinishAgentResponse`
is required even when generation fails: it closes CardKit streaming mode and
sets the final preview summary.

`StartAgentResponse.content.actions` may contain up to eight unique buttons.
Each has an `action_id`, label, optional JSON-object payload, and default,
primary, or danger style. Set `include_card_actions = true` on the provider's
subscription to receive them.

Buttons stay on a finished card unless Finish sets `remove_actions = true`.
Use it for buttons that mean nothing once the run ends, such as Stop. It
removes all of the card's buttons, after the final answer is in place. If
Feishu refuses the removal, botd logs it and the finish still succeeds, so keep
handling a click that arrives after Finish.

## The run timeline panel

An answer and the steps that produced it do not belong in the same markdown
snapshot: the step log pushes the answer down the card and keeps moving while
the user is trying to read it. A response can instead carry its timeline in a
collapsible panel above the answer. Collapsed — the default — the panel header
is the step currently running; expanded, it shows the timeline markdown.

The panel is optional and decided once. It exists for the response's whole
lifetime if and only if `StartAgentResponse.content` carried a non-empty
`timeline_markdown` or `timeline_title`. A provider that sends neither gets the
byte-identical card it got before this feature existed.

| Field | Where | Meaning |
| --- | --- | --- |
| `timeline_markdown` | Start, Update, Finish | The expanded panel body. Like `markdown`, always the complete accumulated snapshot, never a delta. |
| `timeline_title` | Start, Update, Finish | The collapsed panel header. Rendered as plain text, so step text cannot inject card markup. |

On Update and Finish each field is independent and **empty means "leave that
part unchanged"**, so a provider can advance the header without resending the
body, or the reverse. A non-empty value replaces that part; a value that
already matches the card is not sent to Feishu again. A panel-less response
ignores both fields rather than rejecting them, so one provider implementation
can talk to both card shapes. `FinishAgentResponse` keeps the last streaming
header unless `timeline_title` carries the completed-state line the run should
settle on, such as `Completed in 12 steps`.

Sizes are shared, because Feishu's ceiling applies to the rendered card rather
than to any one element: the answer `markdown` and the panel's
`timeline_markdown` together must stay within the 30 KiB card limit, measured
against whatever the request leaves unchanged. `timeline_title` is capped at
200 bytes like `title` and `summary`. Both overruns return `field_too_large`.

Budget for the card, not for the fields. `StartAgentResponse` additionally
rejects a card whose **serialized JSON** exceeds 30 KiB, and that JSON carries
scaffolding the field lengths do not: measured at roughly 150 bytes for a
plain card, 750 with a timeline panel and a title, and 1200 with two action
buttons as well. A provider that fills the field budget exactly is therefore
rejected before its first card is ever created — this predates the panel, but
a panel widens the gap. Keep total content near 29 KiB and clip toward
whichever part matters less. Note too that Go's JSON encoder escapes `<` and
`>`, so an `<br>` costs 14 bytes inside the card JSON while counting as 4
against the field gate.

Line breaks are the panel author's problem, not botd's: Feishu renders a
single `\n` as a *soft* break that the client may collapse, so step lines
joined by one newline can run together into a paragraph. Use `<br>`, a
markdown list, or a blank line between entries.

Applying a timeline costs extra CardKit operations. The panel body streams
through the same content API as the answer, which is what preserves the
typewriter effect, while the header moves through a `batch_update`
`partial_update_element`. One Update can therefore make up to three Feishu
calls and one Finish up to four; they stay behind the same 125 ms serializer
and still produce exactly one revision. Coalesce accordingly — an agent that
advances both the answer and the timeline on every tick should aim nearer
2–3 Hz than 8 Hz.

Retries are unchanged in shape. An operation reserves the sequence numbers and
idempotency UUIDs for all of its calls on its first attempt and records each
call as Feishu accepts it, so retrying an ambiguous failure with the same
`operation_id` repeats only the call that is still in doubt. The calls run in
the order answer, timeline body, timeline header, then settings: a partially
applied operation can leave the header lagging the steps it summarizes but
never leading them, and streaming mode is disabled only after every content
call has landed.

A daemon built before this feature ignores the fields as proto3 unknowns and
returns its ordinary receipt, so a provider cannot tell a panel was dropped.
Treat the panel as presentation, not as a channel for anything the answer does
not also say.

## Card actions

An `InboundCardAction` is routed only to the provider that owns the originating
response. It contains the opaque `response_id`, provider-defined `action_id`,
and normalized `payload_json`. The payload preserves typed callback fields:
`tag`, `name`, `option`, `timezone`, `input_value`, `options`, `checked`,
`value`, and `form_value`.

The response API authors buttons only. `name` is preserved as Feishu's
independent form-component identifier and `form_value` is normalized for
forward compatibility with callbacks; this release cannot author a form card.
An action event can identify and mutate its existing response only while that
response is still streaming. It cannot be used as a `StartAgentResponse`
delivery, and an action clicked after Finish is an event for the provider to
handle outside the closed card lifecycle.

The callback token and Feishu card, message, and chat IDs are intentionally
omitted. Do not place secrets or raw routing identifiers in a button's
provider-defined payload: Feishu sends that value back to the callback and the
agent receives it unchanged inside `value.payload`.

## Terminal replacement and follow-up sends

A CardKit response is closed by `FinishAgentResponse`, but its entity remains
mutable. `ReplaceAgentResponse` lets detached work replace the answer and
timeline in that original terminal card without reopening streaming mode. The
request carries the response handle, its exact final revision, a stable
`operation_id`, the complete markdown, summary, and terminal timeline. Success
increments the revision while preserving `COMPLETED`, `FAILED`, or `CANCELLED`.
The mutation is idempotent and uses one CardKit batch patch plus a settings
update, both in the response's existing sequence domain.

The response handle is process-local and TTL-bounded. If it is definitively
missing or expired, `SendAgentFollowUp` remains the compatibility path and
posts one later, standalone message into the same conversation. An ambiguous
replacement must be retried with the same operation id and must not also fall
back to a message, because the replacement may already have committed.

The request carries `provider`, the `conversation_id` from any previously
delivered `InboundAgentEvent`, an `operation_id`, the complete `markdown`, and
an optional `summary` used as the message title and notification preview. For
Feishu, an optional `mention_user_id` prepends a native `at` element to the
first paragraph; it does not put a raw provider route into the message body.
The response returns an opaque `follow_up_id` and a `duplicate` flag. There is
no revision: a follow-up is an ordinary message and cannot be edited
afterwards.

botd records an app-scoped reverse map from `conversation_id` to the concrete
route each time it delivers an agent event, and resolves both the app and chat
privately at send time. A follow-up for a conversation received through app A
can therefore use only app A's sender, even when another app has colliding raw
Feishu ids. Three checks run before any Feishu call:

1. The provider bearer must match the request `provider`.
2. That provider must have `allow_follow_up_messages` in its config. It defaults
   to false; granting it lets the agent start a message the user did not
   prompt, so it is deliberately separate from the ingress selectors.
3. That provider must have received an agent event for that exact conversation
   within the dedupe TTL. Scope follows the conversation, not the daemon: an
   agent can only follow up where it was spoken to.

A conversation botd has no route for and a conversation the caller was never
spoken to in both return `unknown_conversation`, so the RPC cannot be used to
probe which chats exist.

Message shape and limits:

- A follow-up replies to the triggering message. In a thread-scoped conversation
  the thread root keeps it in the existing Feishu thread; flat chats and direct
  messages remain attached to the prompt that started the run.
- `markdown` is capped at 30 KiB and `summary` at 200 bytes. Long bodies are
  split across several Feishu messages by the ordinary send path.
- A configured group conversation routes through its channel alias. Removing
  that alias from config makes the conversation unaddressable. An explicitly
  allowed unconfigured group uses the private ingress route retained for the
  same process-local conversation lifetime.

Retries follow the same rules as `UpdateAgentResponse` and
`FinishAgentResponse`. Reuse the `operation_id` for the byte-equivalent request:
a completed retry returns `duplicate = true` without sending again, and reuse
with different content returns `operation_conflict`. A second attempt while the
first is still in flight returns retryable `operation_in_flight`. The follow-up
handle seeds the Feishu message UUID, so an ambiguous attempt that Feishu
silently accepted cannot be posted twice by its retry; botd refuses a retry that
would fall outside Feishu's one-hour UUID deduplication window and returns
non-retryable `send_retry_expired`. A definitive rejection with nothing in doubt
releases the operation id so corrected content can reuse it.

Conversation routes, grants, and follow-up receipts are in memory alongside the
rest of the agent state and are lost on restart. A daemon built before this RPC
returns `UNIMPLEMENTED`; treat that as "no follow-up channel available" and
degrade to finishing inside the original card.

## Limits and persistence

- Feishu permits at most 10 CardKit card/component operations per second per
  card. `feishu-botd` serializes mutations and spaces attempted calls by at
  least 125 ms (about 8 Hz), leaving margin below that ceiling. Agents should
  still coalesce tokens into snapshots around 5–8 Hz; the example uses 250 ms.
- Feishu automatically closes streaming mode about 10 minutes after it was
  enabled. Finish comfortably before that deadline; do not treat auto-close as
  successful completion.
- A CardKit entity can be operated on for 14 days and can be sent only once.
  Card creation itself has no Feishu idempotency key, so an ambiguous create
  failure can leave an unused entity that botd cannot recover. Once botd has a
  `card_id`, a send retry reuses that card and the same message UUID.
- Agent deliveries, response handles, operation receipts, action ownership,
  conversation routes, follow-up grants, and callback deduplication are in
  memory. They expire after the configured dedupe TTL (six hours by default) and
  are lost when the daemon restarts.
  After restart, an old `response_id` cannot be resumed even if Feishu still
  retains the card, and a `conversation_id` cannot be followed up until that
  conversation speaks to the agent again. Restart does not disable streaming on
  the remote card; Feishu eventually auto-closes it. Finish active responses
  before planned restarts.
- Agent-message provider ownership is the exception: an atomic snapshot under
  `state_dir` retains only opaque `message_ref` to provider mappings for 24
  hours. It gates both mentionless group replies and native reactions. A
  malformed snapshot fails startup rather than widening delivery.
- Proactive reply routes are the second exception. With any
  `allow_proactive_messages` grant, `agent-message-routes.jsonl` under
  `state_dir` maps a `message_ref` (or opaque group alias) to its sealed Feishu
  route for seven days, so `PostAgentMessage` reply targets survive a restart.
  An unreadable or torn journal line only makes that one ref unaddressable;
  rotating an app secret makes all of that app's routes unaddressable.
  The same journal keeps each `PostAgentCard` card's sealed CardKit id and
  sequence, so `UpdateAgentCard` survives a restart.
  The journal also retains group messages delivered to adoption-enabled
  providers before those chats have any grant. Only actual recipients are
  recorded. Ingress route `Put` writes now run under the ingress lock after
  dispatch determines the recipients; immediate lookups share that lock and wait
  for publication. Disk writes therefore also hold up concurrent ingress.
  `agent-chat-grants.json` keeps created and adopted chat grants, including
  grant kinds and created chats' operation ids.
  `agent-chat-announcements.json` keeps each provider's announcement section
  heading block id and its last 128 completed operation ids.
  `PostAgentMessage`, `PostAgentCard`, and `UpdateAgentCard` operation
  receipts and ambient deduplication stay in memory like every other operation
  record.
- Run exactly one active `feishu-botd` process owning a given Feishu app. One
  multi-app process opens one connection for each configured app. Feishu permits
  up to 50 connections but delivers each event to one random client in cluster
  mode, not to every client. Because response/action ownership is process-local,
  active-active replicas can split a message and its later action across
  different state stores. Shared durable routing is required before
  active-active operation is safe.
- Ingress is best-effort and process-local: botd acknowledges Feishu after a
  non-blocking provider enqueue and has no provider ACK/replay log. A provider
  disconnect, full queue, or process restart can lose an event; deduplication
  prevents duplicate handling but does not provide exactly-once delivery.
- When `agent_providers` is configured, startup requires the dedupe TTL to be
  at least one hour plus `send_timeout`. This retains an ambiguous Start claim
  through Feishu's one-hour IM message-UUID retry window.
- Generated cards are limited to 30 KiB by the daemon. Keep final answers below
  that bound and summarize or link to larger artifacts. A timeline panel shares
  that one budget with the answer rather than adding to it.

## Verification boundary

`go test ./...` verifies protocol behavior, routing, callback normalization,
CardKit request construction, revisions, and retry semantics against test
doubles. The 125 ms mutation interval is a runtime invariant rather than a
wall-clock test. Tests do not prove that a particular Feishu tenant has published
the correct app version, granted the scopes, installed the bot, or enabled both
long-connection subscriptions.

Before production use, run a live-tenant smoke test: send one direct message,
send one mentioned message in a configured group, reply to that answer without
another mention, observe multiple cumulative card snapshots, finish the
response, and click an action button. For an ambient/proactive provider, also
post a root with `PostAgentMessage`, reply to it in a thread, have a person
reply to that reply without a mention, and confirm the provider sees `REPLY`
or `AMBIENT` with the posted root as `thread_root_message_ref`, while an
unaddressed message in an ungranted group reaches nobody. Confirm the reply reaches only the
authoring provider, an unmentioned non-reply is ignored, nominal events reach
the intended provider, retry/queue-failure behavior is exercised, and no raw
identifiers or user content appear in logs.

### Durable scheduled follow-ups

Daily or standing tasks must not reuse the ordinary, TTL-limited ingress grant
as if it were a permanent route. Deployments may explicitly enable
`allow_conversation_leases` for a provider that already has
`allow_follow_up_messages`, with `state_dir` configured. The default is off.

While the provider still has a live grant for an inbound conversation, call
`RetainAgentConversation(provider, conversation_id, lease_id, ttl_seconds, acquire=true)`.
Use the standing task's immutable ID as `lease_id`; a lease is bound to that
provider and conversation. `ttl_seconds` is 1–604800 (seven days). Set `acquire=false` for periodic renewal of an existing unexpired lease, without
a new inbound message. Renewal never recreates a missing or cancelled lease. Renew before
expiry; an expired or released lease cannot authorize its own reacquisition.
An old task whose ingress grant already expired needs a new inbound message
in its authorized conversation before it can acquire a lease.

Supply `conversation_lease_id` and a positive `conversation_lease_sequence` on
`SendAgentFollowUp`. Sequence numbers increase for each new logical message and
stay unchanged on retries. A sequence must not advance while the previous send
is incomplete. The daemon retains the most recent 256 completed operation
records and a durable high-water mark: a retry of a retired sequence returns
`operation_retired` and never sends again. Completed retries within the ledger
return the same receipt, including its opaque `message_ref`. The reference is
also registered in the agent-authored-message ownership store, so replies can
route back to the author without exposing raw Feishu message IDs.

Never reuse a task ID. Call `ReleaseAgentConversation` when the task is cancelled or finishes. Release
persists a revocation tombstone for seven days, including when acquisition has
not arrived yet. It is idempotent and waits for an accepted send already in flight; after it returns
success, no new send can use that lease. A delayed acquisition is rejected during
the maximum seven-day lease/retry horizon; renewal remains unable to recreate the
lease even after that bounded tombstone is pruned. An acquisition is exclusively
for a new immutable task ID, never a periodic maintenance retry. Lease sends fail closed if the lease is
missing, expired, released, belongs to another provider, or the app is no longer
allowed. They never fall back to an ordinary conversation grant. Image upload
continues to use its separately authorized ordinary conversation scope; this
lease version grants no additional image-upload access.

`agent-conversation-leases.json` is private daemon state (0600) under `state_dir`.
It contains the private route and operation ledger, is written atomically before
sending, and survives restarts. Corrupt state fails startup. An ambiguous send
that outlives Feishu's message UUID dedupe window is not retried as a fresh send.
Keep this file with the daemon's state backups. Disabling the provider capability
revokes the ability to renew or send using leases even while state remains.
