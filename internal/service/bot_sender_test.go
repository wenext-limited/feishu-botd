package service

import (
	"context"
	"reflect"
	"testing"
	"time"

	"feishu-botd/internal/config"
	"feishu-botd/internal/dedupe"
	"feishu-botd/internal/feishu"
	"feishu-botd/internal/ownership"
)

func botSenderService(t *testing.T) (*Service, *fakeOwnerStore) {
	t.Helper()
	cfg := commonsConfig()
	cfg.AgentProviders["speakerfan"] = config.AgentProviderConfig{AllowUnmatchedMessages: true, AllowBotMessages: true}
	cfg.AgentProviders["optout"] = config.AgentProviderConfig{AllowUnmatchedMessages: true, AllowBotMessages: true}
	svc := NewMultiAppService(cfg, map[string]feishu.Sender{"support": newFakePostBackend()}, dedupe.NewMemoryStore(time.Hour), nil)
	owners := &fakeOwnerStore{owners: make(map[string]ownership.Owner)}
	svc.SetAgentOwnershipStore(owners)
	return svc, owners
}

var speakerMention = []AgentBotMention{{Key: "@_user_2", UserID: "ou_speaker", Name: "Speaker"}}

// botGroupMessage is an allowlisted bot's mention of this app's bot, as the
// receiver hands it over.
func botGroupMessage(deliveryID, messageID string) CommandInput {
	in := humanGroupMessage("ops", "oc_ops", deliveryID, messageID)
	in.HumanSender, in.BotSender, in.SenderID = false, true, "ou_speaker"
	in.Command, in.Text, in.Prompt, in.NamedPrompt = "status", "", "status", ""
	in.Mentions = nil
	in.BotMentions = speakerMention
	return in
}

func TestBotMessageReachesOnlyOptedInProvidersWithItsKind(t *testing.T) {
	svc, _ := botSenderService(t)
	fan := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	optout := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "optout", IncludeUnmatchedMessages: true})
	ibot := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	legacy, apiErr := svc.SubscribeCommands(context.Background(), "legacy", []string{"status"})
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	defer legacy.Close()

	mustDispatchAgentPrompt(t, svc, botGroupMessage("delivery_bot", "om_bot"))
	event := receiveAgentEvent(t, fan)
	if event.SenderKind != AgentSenderKindBot || event.SenderID != "ou_speaker" || event.Message == nil {
		t.Fatalf("bot event = %#v", event)
	}
	if event.Message.SenderEmail != "" || event.Message.SenderIdentity != nil || event.Message.Addressing != AgentAddressingMention {
		t.Fatalf("bot message carried person data or wrong addressing: %#v", event.Message)
	}
	if !reflect.DeepEqual(event.Message.BotMentions, speakerMention) {
		t.Fatalf("bot mentions = %#v", event.Message.BotMentions)
	}
	// ibot subscribed with include_bot_messages but holds no grant.
	assertNoAgentEvent(t, optout)
	assertNoAgentEvent(t, ibot)
	select {
	case cmd := <-legacy.C:
		t.Fatalf("a bot message reached a legacy command subscriber: %#v", cmd)
	case <-time.After(40 * time.Millisecond):
	}

	// A person's message: kind PERSON, and bot mentions only for the grantee.
	person := humanGroupMessage("ops", "oc_ops", "delivery_person", "om_person")
	person.Command = "ask"
	person.BotMentions = speakerMention
	mustDispatchAgentPrompt(t, svc, person)
	got := receiveAgentEvent(t, fan)
	if got.SenderKind != AgentSenderKindPerson || !reflect.DeepEqual(got.Message.BotMentions, speakerMention) {
		t.Fatalf("person event to grantee = %#v", got)
	}
	// optout holds the grant, so it sees bot mentions on a person's message;
	// ibot does not.
	for _, sub := range []*AgentSubscription{ibot} {
		select {
		case other := <-sub.C:
			if other.Message.BotMentions != nil {
				t.Fatalf("bot mentions leaked to a provider without the grant: %#v", other.Message)
			}
		case <-time.After(40 * time.Millisecond):
		}
	}
}

func TestBotReplyRoutesOnlyToAnOptedInOwner(t *testing.T) {
	svc, owners := botSenderService(t)
	fan := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	ibot := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "ibot", IncludeUnmatchedMessages: true})
	owners.owners[feishu.MessageRefForApp("support", "om_ibot_answer")] = ownership.Owner{Provider: "ibot", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	owners.owners[feishu.MessageRefForApp("support", "om_fan_answer")] = ownership.Owner{Provider: "speakerfan", ExpiresAt: time.Now().Add(time.Hour).Unix()}

	reply := func(deliveryID, messageID, parent string) CommandInput {
		in := botGroupMessage(deliveryID, messageID)
		in.UnmentionedReply = true
		in.Metadata["parent_id"] = parent
		return in
	}
	// The owner holds no bot grant: nobody gets it, not even another
	// opted-in provider.
	mustDispatchAgentPrompt(t, svc, reply("delivery_r1", "om_r1", "om_ibot_answer"))
	assertNoAgentEvent(t, ibot)
	assertNoAgentEvent(t, fan)

	mustDispatchAgentPrompt(t, svc, reply("delivery_r2", "om_r2", "om_fan_answer"))
	event := receiveAgentEvent(t, fan)
	if event.SenderKind != AgentSenderKindBot || event.Message.Addressing != AgentAddressingReply ||
		event.Message.ReplyToMessageRef != feishu.MessageRefForApp("support", "om_fan_answer") {
		t.Fatalf("owned bot reply = %#v", event)
	}
	assertNoAgentEvent(t, ibot)

	// A reply to a message nobody owns is never a prompt for a bot.
	mustDispatchAgentPrompt(t, svc, reply("delivery_r3", "om_r3", "om_human_message"))
	assertNoAgentEvent(t, fan)
}

func TestBotMessageIsNeverAmbientOrDirect(t *testing.T) {
	svc, _ := botSenderService(t)
	commons := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "commons", IncludeAmbientMessages: true, IncludeUnmatchedMessages: true})
	fan := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})

	// Unaddressed chatter in a chat the ambient grantee observes.
	chatter := botGroupMessage("delivery_chatter", "om_chatter")
	chatter.ChatAlias, chatter.ChatID, chatter.AmbientOnly = "refund-backend", "oc_refund", true
	mustDispatchAgentPrompt(t, svc, chatter)
	assertNoAgentEvent(t, commons)
	assertNoAgentEvent(t, fan)

	// An addressed bot message in that chat reaches no ambient observer.
	addressed := botGroupMessage("delivery_addressed", "om_addressed")
	addressed.ChatAlias, addressed.ChatID = "refund-backend", "oc_refund"
	mustDispatchAgentPrompt(t, svc, addressed)
	if event := receiveAgentEvent(t, fan); event.SenderKind != AgentSenderKindBot {
		t.Fatalf("addressed bot event = %#v", event)
	}
	assertNoAgentEvent(t, commons)

	direct := botGroupMessage("delivery_direct", "om_direct")
	direct.ChatAlias, direct.ChatID = "direct", "oc_dm"
	direct.Metadata["chat_type"] = "p2p"
	mustDispatchAgentPrompt(t, svc, direct)
	assertNoAgentEvent(t, fan)
}

func TestBotSenderIsRateLimitedPerChat(t *testing.T) {
	svc, _ := botSenderService(t)
	fan := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	for i := 0; i < botSenderBurst; i++ {
		id := "om_burst_" + string(rune('a'+i))
		mustDispatchAgentPrompt(t, svc, botGroupMessage("delivery_"+id, id))
		receiveAgentEvent(t, fan)
	}
	mustDispatchAgentPrompt(t, svc, botGroupMessage("delivery_over", "om_over"))
	assertNoAgentEvent(t, fan)

	// Another chat and a person are unaffected.
	other := botGroupMessage("delivery_other_chat", "om_other_chat")
	other.ChatAlias, other.ChatID = "refund-backend", "oc_refund"
	mustDispatchAgentPrompt(t, svc, other)
	receiveAgentEvent(t, fan)
	person := humanGroupMessage("ops", "oc_ops", "delivery_person_after", "om_person_after")
	person.Command = "ask"
	mustDispatchAgentPrompt(t, svc, person)
	receiveAgentEvent(t, fan)

	var limiter botSenderLimiter
	start := time.Now()
	for i := 0; i < botSenderBurst; i++ {
		if !limiter.allow("a", "c", "b", start) {
			t.Fatal("limited before the burst was used")
		}
		limiter.charge("a", "c", "b", start)
	}
	if limiter.allow("a", "c", "b", start.Add(botSenderWindow-time.Millisecond)) {
		t.Fatal("limit lifted inside the window")
	}
	if !limiter.allow("a", "c", "b", start.Add(botSenderWindow)) {
		t.Fatal("limit not lifted after the window")
	}
}

func TestBotSenderNeverTriggersAnEmailLookup(t *testing.T) {
	backend := &emailAgentBackend{fakeAgentBackend: newFakeAgentBackend(), emails: map[string]string{"ou_speaker": "bot@example.com"}}
	svc := newSenderEmailTestService(backend, nil, map[string]config.AgentProviderConfig{
		"fan": {AllowUnmatchedMessages: true, AllowBotMessages: true, AllowSenderEmail: true},
	})
	sub := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "fan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	mustDispatchAgentPrompt(t, svc, CommandInput{
		DeliveryID: "evt_bot_email", Command: "ask", Prompt: "ask", ChatAlias: "ops",
		SenderID: "ou_speaker", BotSender: true,
		Metadata: map[string]string{"message_id": "om_bot_email", "chat_type": "group"},
	})
	event := receiveAgentEvent(t, sub)
	if event.Message.SenderEmail != "" || event.SenderKind != AgentSenderKindBot {
		t.Fatalf("bot event = %#v", event)
	}
	if n := backend.lookups(); n != 0 {
		t.Fatalf("email lookups for a bot = %d, want 0", n)
	}
}

func TestBotSenderIsChargedOnlyForDeliveries(t *testing.T) {
	svc, _ := botSenderService(t)
	fan := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", IncludeUnmatchedMessages: true, IncludeBotMessages: true})
	// Feishu redelivering one event many times costs one delivery.
	for i := 0; i < botSenderBurst*2; i++ {
		mustDispatchAgentPrompt(t, svc, botGroupMessage("delivery_redelivered", "om_redelivered"))
	}
	receiveAgentEvent(t, fan)
	// A reply nobody may receive costs nothing either.
	for i := 0; i < botSenderBurst*2; i++ {
		in := botGroupMessage("delivery_unowned_"+string(rune('a'+i)), "om_unowned_"+string(rune('a'+i)))
		in.UnmentionedReply = true
		in.Metadata["parent_id"] = "om_nobody"
		mustDispatchAgentPrompt(t, svc, in)
	}
	assertNoAgentEvent(t, fan)
	if !svc.botSenderLimiter.allow("support", "ops", "ou_speaker", time.Now()) {
		t.Fatal("redeliveries and undelivered messages used up the bot's budget")
	}
}

func TestBotMessagesFlagSelectsNothingOnItsOwn(t *testing.T) {
	svc, _ := botSenderService(t)
	if _, apiErr := svc.SubscribeAgentEvents(context.Background(), AgentSubscribeOptions{Provider: "speakerfan", IncludeBotMessages: true}); apiErr == nil || apiErr.Code != "missing_subscription" {
		t.Fatalf("bot-only subscription = %v, want missing_subscription", apiErr)
	}
	exact := mustSubscribeAgent(t, svc, AgentSubscribeOptions{Provider: "speakerfan", Commands: []string{"status"}, IncludeBotMessages: true})
	mustDispatchAgentPrompt(t, svc, botGroupMessage("delivery_exact", "om_exact"))
	if event := receiveAgentEvent(t, exact); event.SenderKind != AgentSenderKindBot {
		t.Fatalf("exact-command bot event = %#v", event)
	}
}
