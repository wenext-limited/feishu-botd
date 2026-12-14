package feishu

import (
	"testing"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func botSenderReceiver(allowed ...string) *CommandReceiver {
	return NewCommandReceiver(CommandReceiverConfig{
		AppAlias: "support", AppID: "cli_test", AppSecret: "secret",
		Channels:                map[string]string{"ops": "oc_ops"},
		BotOpenID:               "ou_bot",
		AllowedBotSenderOpenIDs: allowed,
	}, nil, nil)
}

func ownMention() *larkim.MentionEvent {
	return &larkim.MentionEvent{Key: ptr("@_user_1"), MentionedType: ptr("app"), Id: &larkim.UserId{OpenId: ptr("ou_bot")}, Name: ptr("ibot")}
}

func fromSender(event *larkim.P2MessageReceiveV1, senderType, openID string) *larkim.P2MessageReceiveV1 {
	event.Event.Sender = &larkim.EventSender{SenderType: ptr(senderType), SenderId: &larkim.UserId{OpenId: ptr(openID)}}
	return event
}

func TestBotSenderIsAdmittedOnlyFromTheAllowlistInAGroup(t *testing.T) {
	r := botSenderReceiver("ou_speaker")

	cmd, ok := r.CommandFromEvent(fromSender(messageEvent("evt_1", "om_1", "oc_ops", "@_user_1 status", ownMention()), "app", "ou_speaker"))
	if !ok || !cmd.BotSender || cmd.HumanSender || cmd.SenderID != "ou_speaker" {
		t.Fatalf("allowlisted bot mention = %#v ok=%v", cmd, ok)
	}
	if cmd.SenderIdentity != nil && cmd.SenderIdentity.SenderType == "user" {
		t.Fatal("a bot was given a person's identity")
	}

	reply := fromSender(messageEvent("evt_2", "om_2", "oc_ops", "done"), "app", "ou_speaker")
	reply.Event.Message.ParentId = ptr("om_agent_answer")
	if cmd, ok := r.CommandFromEvent(reply); !ok || !cmd.BotSender || !cmd.UnmentionedReply {
		t.Fatalf("allowlisted bot reply = %#v ok=%v", cmd, ok)
	}

	for name, event := range map[string]*larkim.P2MessageReceiveV1{
		"bot not on the allowlist":     fromSender(messageEvent("evt_3", "om_3", "oc_ops", "@_user_1 hi", ownMention()), "app", "ou_other_bot"),
		"own bot even if typed user":   fromSender(messageEvent("evt_4", "om_4", "oc_ops", "@_user_1 hi", ownMention()), "user", "ou_bot"),
		"own bot typed app":            fromSender(messageEvent("evt_5", "om_5", "oc_ops", "@_user_1 hi", ownMention()), "app", "ou_bot"),
		"unknown sender type":          fromSender(messageEvent("evt_6", "om_6", "oc_ops", "@_user_1 hi", ownMention()), "anonymous", "ou_speaker"),
		"allowlisted bot, unaddressed": fromSender(messageEvent("evt_7", "om_7", "oc_ops", "chatter"), "app", "ou_speaker"),
	} {
		if cmd, ok := r.CommandFromEvent(event); ok {
			t.Fatalf("%s was admitted: %#v", name, cmd)
		}
	}

	direct := fromSender(messageEvent("evt_8", "om_8", "oc_dm", "hi"), "app", "ou_speaker")
	direct.Event.Message.ChatType = ptr("p2p")
	if cmd, ok := r.CommandFromEvent(direct); ok {
		t.Fatalf("an allowlisted bot's direct message was admitted: %#v", cmd)
	}

	// A person is untouched by the allowlist.
	if cmd, ok := r.CommandFromEvent(fromSender(messageEvent("evt_9", "om_9", "oc_ops", "@_user_1 hi", ownMention()), "user", "ou_alice")); !ok || !cmd.HumanSender || cmd.BotSender {
		t.Fatalf("person = %#v ok=%v", cmd, ok)
	}

	// An empty allowlist admits no bot.
	if _, ok := botSenderReceiver().CommandFromEvent(fromSender(messageEvent("evt_10", "om_10", "oc_ops", "@_user_1 hi", ownMention()), "app", "ou_speaker")); ok {
		t.Fatal("a bot was admitted with no allowlist")
	}
}

func TestBotSenderAllowlistFollowsAReload(t *testing.T) {
	r := botSenderReceiver()
	event := func(id string) *larkim.P2MessageReceiveV1 {
		return fromSender(messageEvent("evt_"+id, "om_"+id, "oc_ops", "@_user_1 hi", ownMention()), "app", "ou_speaker")
	}
	if _, ok := r.CommandFromEvent(event("a")); ok {
		t.Fatal("admitted before the allowlist named it")
	}
	r.UpdateSettings(CommandReceiverConfig{Channels: map[string]string{"ops": "oc_ops"}, BotOpenID: "ou_bot", AllowedBotSenderOpenIDs: []string{"ou_speaker"}})
	if _, ok := r.CommandFromEvent(event("b")); !ok {
		t.Fatal("not admitted after the reload named it")
	}
}

func TestBotMentionsCarryKeyOpenIDAndNameWithoutTheOwnBot(t *testing.T) {
	r := botSenderReceiver()
	speaker := &larkim.MentionEvent{Key: ptr("@_user_2"), MentionedType: ptr("bot"), Id: &larkim.UserId{OpenId: ptr("ou_speaker")}, Name: ptr("Speaker")}
	person := &larkim.MentionEvent{Key: ptr("@_user_3"), MentionedType: ptr("user"), Id: &larkim.UserId{OpenId: ptr("ou_alice")}, Name: ptr("Alice")}
	cmd, ok := r.CommandFromEvent(fromSender(messageEvent("evt", "om", "oc_ops", "@_user_1 can you @_user_2 ask @_user_3", ownMention(), speaker, person, speaker), "user", "ou_alice"))
	if !ok {
		t.Fatal("message dropped")
	}
	if len(cmd.BotMentions) != 1 || cmd.BotMentions[0] != (BotMention{Key: "@_user_2", OpenID: "ou_speaker", Name: "Speaker"}) {
		t.Fatalf("bot mentions = %#v", cmd.BotMentions)
	}
	for _, mention := range cmd.Mentions {
		if mention.UserID == "ou_speaker" || mention.UserID == "ou_bot" {
			t.Fatalf("a bot entered the people list: %#v", cmd.Mentions)
		}
	}
}

func TestMessageReactionFromABotIsNeverForwarded(t *testing.T) {
	r := botSenderReceiver("ou_speaker")
	event := reactionCreatedEvent("evt_bot_reaction", "om", "THUMBSUP")
	event.Event.OperatorType = ptr("app")
	if _, ok := r.MessageReactionFromCreatedEvent(event); ok {
		t.Fatal("a bot's reaction was forwarded")
	}
	event = reactionCreatedEvent("evt_user_reaction", "om", "THUMBSUP")
	event.Event.OperatorType = ptr("user")
	if _, ok := r.MessageReactionFromCreatedEvent(event); !ok {
		t.Fatal("a person's reaction was dropped")
	}
}

func TestOwnBotIsNeverAdmittedEvenIfAllowlisted(t *testing.T) {
	// Config validation refuses this list; the receiver holds the line anyway.
	r := botSenderReceiver("ou_bot")
	event := fromSender(messageEvent("evt_self", "om_self", "oc_ops", "@_user_1 loop", ownMention()), "app", "ou_bot")
	if cmd, ok := r.CommandFromEvent(event); ok {
		t.Fatalf("own bot admitted: %#v", cmd)
	}
	if r.isAllowedBotSender(event.Event.Sender) {
		t.Fatal("own bot reported as an allowed bot sender")
	}
}
