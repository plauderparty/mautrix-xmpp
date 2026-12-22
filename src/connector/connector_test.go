package connector

import (
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestParsePortalID(t *testing.T) {
	parallelTest(t)
	dm, err := parsePortalID("dm:peer@example.org")
	if err != nil || dm.Kind != messaging.ChatDirect || dm.Peer.String() != "peer@example.org" {
		t.Fatalf("dm = %#v, %v", dm, err)
	}
	muc, err := parsePortalID("muc:room@conference.example.org")
	if err != nil || muc.Kind != messaging.ChatGroup {
		t.Fatalf("muc = %#v, %v", muc, err)
	}
	for _, invalid := range []string{"", "peer@example.org", "dm:", "room:x", "dm:not a jid"} {
		if _, err := parsePortalID(networkid.PortalID(invalid)); err == nil {
			t.Errorf("parsePortalID(%q) succeeded", invalid)
		}
	}
}

func TestValidateLoginInput(t *testing.T) {
	parallelTest(t)
	jid, password, err := validateLoginInput(map[string]string{"jid": " Alice@Example.org ", "password": "secret"})
	if err != nil || jid.String() != "alice@example.org" || password != "secret" {
		t.Fatalf("valid input = %q, %q, %v", jid, password, err)
	}
	for _, input := range []map[string]string{
		{},
		{"jid": "alice@example.org", "password": ""},
		{"jid": "alice@example.org/phone", "password": "x"},
		{"jid": "not-a-jid", "password": "x"},
		{"jid": "alice@example.org", "password": string(make([]byte, 5000))},
	} {
		if _, _, err := validateLoginInput(input); err == nil {
			t.Errorf("invalid input %v accepted", input)
		}
	}
}

func TestResolveLoginMUCNick(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("alice@example.org")
	for input, want := range map[string]string{
		"-":       "alice",
		" - ":     "alice",
		" Alice ": "Alice",
		"skip":    "skip",
	} {
		if got, err := resolveLoginMUCNick(input, account); err != nil || got != want {
			t.Errorf("resolveLoginMUCNick(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, input := range []string{
		"",
		"   ",
		"bad nick",
		"bad/nick",
		strings.Repeat("x", 65),
	} {
		if got, err := resolveLoginMUCNick(input, account); err == nil {
			t.Errorf("resolveLoginMUCNick(%q) accepted as %q", input, got)
		}
	}
}

func TestConfigDurationAndValidation(t *testing.T) {
	parallelTest(t)
	var cfg Config
	if err := yaml.Unmarshal([]byte("pending_timeout: 3s\nbackfill_count: 20\n"), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.PendingTimeout != Duration(3_000_000_000) {
		t.Fatalf("send timeout = %v", cfg.PendingTimeout)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("config without an encryption key accepted")
	}
	cfg.EncryptionKeyFile = "/etc/mautrix-xmpp.key"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestHistorySyncConfigDefaultsAndOverrides(t *testing.T) {
	parallelTest(t)
	var cfg Config
	if err := yaml.Unmarshal([]byte("backfill_count: 50\n"), &cfg); err != nil {
		t.Fatal(err)
	}
	if !cfg.historySyncEnabled() {
		t.Fatal("history sync is not enabled by default for an existing config")
	}
	if got := cfg.syncRecentUsers(); got != 20 {
		t.Fatalf("default recent users = %d, want 20", got)
	}
	if got := cfg.syncInitialMessages(); got != 50 {
		t.Fatalf("default initial messages = %d, want 50", got)
	}
	if err := yaml.Unmarshal([]byte("sync_history: false\nsync_recent_users: 7\nsync_initial_messages: 12\n"), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.historySyncEnabled() || cfg.syncRecentUsers() != 7 || cfg.syncInitialMessages() != 12 {
		t.Fatalf("override config = enabled %v, users %d, messages %d", cfg.historySyncEnabled(), cfg.syncRecentUsers(), cfg.syncInitialMessages())
	}
	cfg.EncryptionKeyFile = "/etc/mautrix-xmpp.key"
	cfg.SyncRecentUsers = -1
	if err := cfg.Validate(); err == nil {
		t.Fatal("negative recent-user limit accepted")
	}
}

func TestOriginIDIsIdempotentAndScoped(t *testing.T) {
	parallelTest(t)
	a := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	b := &XMPPClient{Account: identity.MustParseJID("other@example.com")}
	chat := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	one := a.matrixOriginID(chat, "$event")
	if one != a.matrixOriginID(chat, "$event") {
		t.Fatal("same Matrix event did not produce the same origin ID")
	}
	if one == a.matrixOriginID(chat, "$other") || one == b.matrixOriginID(chat, "$event") {
		t.Fatal("origin ID is not scoped by event and account")
	}
}

func TestDirectChatMembersIncludeOwnerExactlyOnce(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	client := &XMPPClient{
		Account:   account,
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("me@example.com")}},
	}
	requireOwner := func(members *bridgev2.ChatMemberList) {
		t.Helper()
		var owners []bridgev2.ChatMember
		for _, member := range members.MemberMap {
			if member.IsFromMe {
				owners = append(owners, member)
			}
			if member.Sender == client.GetUserID() {
				t.Fatalf("direct chat included own XMPP ghost: %#v", members.MemberMap)
			}
		}
		if len(owners) != 1 || owners[0].Sender != "" || owners[0].SenderLogin != client.UserLogin.ID || owners[0].Membership != event.MembershipJoin {
			t.Fatalf("owner members = %#v", owners)
		}
	}
	peer := identity.MustParseJID("peer@example.org")
	members := client.directChatMembers(messaging.DirectChat(peer))
	if len(members.MemberMap) != 2 {
		t.Fatalf("direct members = %#v", members.MemberMap)
	}
	requireOwner(members)
	if _, ok := members.MemberMap[networkid.UserID(identity.UserID(peer))]; !ok {
		t.Fatalf("peer missing from direct members: %#v", members.MemberMap)
	}

	selfMembers := client.directChatMembers(messaging.DirectChat(account))
	if len(selfMembers.MemberMap) != 1 {
		t.Fatalf("self chat members = %#v", selfMembers.MemberMap)
	}
	requireOwner(selfMembers)

	pmMembers := client.directChatMembers(messaging.PrivateChat(identity.MustParseJID("room@conference.example.org"), "occupant"))
	if len(pmMembers.MemberMap) != 2 {
		t.Fatalf("private chat members = %#v", pmMembers.MemberMap)
	}
	requireOwner(pmMembers)
}

func TestSenderIdentity(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	client := &XMPPClient{
		Account:   account,
		Main:      &Connector{Config: Config{AllowRealJID: true}},
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("me@example.com")}},
	}
	peer := identity.MustParseJID("peer@example.org")
	direct := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: peer,
	}
	sender, _ := client.senderFor(direct)
	if sender.IsFromMe || sender.Sender != "xmpp:peer@example.org" {
		t.Fatalf("peer sender = %#v", sender)
	}
	direct.Sender = account
	sender, _ = client.senderFor(direct)
	if !sender.IsFromMe || sender.SenderLogin != client.UserLogin.ID {
		t.Fatalf("own sender = %#v", sender)
	}

	room := identity.MustParseJID("room@conference.example.org")
	real := identity.MustParseJID("alice@example.org")
	group := &messaging.Event{
		Account: account, Chat: messaging.GroupChat(room), OccupantID: "occ-1", OccupantNick: "Alice",
		DisclosedRealJID: &real,
	}
	sender, _ = client.senderFor(group)
	if sender.Sender != "xmpp:alice@example.org" {
		t.Fatalf("disclosed sender = %#v", sender)
	}
	client.Main.Config.AllowRealJID = false
	sender, _ = client.senderFor(group)
	if sender.Sender == "xmpp:alice@example.org" || sender.Sender == "" {
		t.Fatalf("hidden JID leaked or sender missing: %#v", sender)
	}
}

func TestReactionSetOrderingIsDeterministic(t *testing.T) {
	parallelTest(t)
	set := map[string]string{"b": "🎉", "a": "👍", "c": "❤"}
	got := sortedReactionValues(set)
	want := []string{"👍", "🎉", "❤"}
	if len(got) != len(want) {
		t.Fatalf("len = %d", len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reactions = %#v, want %#v", got, want)
		}
	}
	if out := sortedReactionValues(map[string]string{}); len(out) != 0 {
		t.Fatalf("empty reaction removal produced %#v", out)
	}
}

func TestMediaTypeMapping(t *testing.T) {
	parallelTest(t)
	for mime, want := range map[string]event.MessageType{
		"image/png": event.MsgImage, "video/mp4": event.MsgVideo,
		"audio/ogg": event.MsgAudio, "application/pdf": event.MsgFile,
	} {
		if got := messageTypeForMIME(mime); got != want {
			t.Errorf("messageTypeForMIME(%q) = %q, want %q", mime, got, want)
		}
	}
}

func TestControlOriginIDDependsOnKindAndTargetEvent(t *testing.T) {
	parallelTest(t)
	client := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	chat := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	a := client.controlOriginID(chat, "edit", "$e1")
	if a != client.controlOriginID(chat, "edit", "$e1") {
		t.Fatal("control origin ID is not idempotent")
	}
	if a == client.controlOriginID(chat, "retract", "$e1") || a == client.controlOriginID(chat, "edit", "$e2") {
		t.Fatal("control origin IDs collided")
	}
}

func TestMessageContentFallback(t *testing.T) {
	parallelTest(t)
	ev := &messaging.Event{Unsupported: []string{"encrypted:urn:xmpp:omemo:2"}}
	content := messageContentForLanguage("en", ev)
	if content.Body == "" || content.MsgType != event.MsgText {
		t.Fatalf("unsupported content = %#v", content)
	}
}

func TestPrivateMessagePortalAndGhostStayRoomScoped(t *testing.T) {
	parallelTest(t)
	chat, err := parsePortalID("pm:room@conference.example.org/occupant%2Fone")
	if err != nil {
		t.Fatal(err)
	}
	if chat.Kind != messaging.ChatPM || chat.OccupantID != "occupant/one" || chat.PortalID() != "pm:room@conference.example.org/occupant%2Fone" {
		t.Fatalf("private chat = %#v", chat)
	}
	client := &XMPPClient{
		Account: identity.MustParseJID("me@example.com"),
		Main:    &Connector{Config: Config{AllowRealJID: true}},
	}
	room := identity.MustParseJID("room@conference.example.org")
	real := identity.MustParseJID("alice@example.org")
	ev := &messaging.Event{
		Account: client.Account, Chat: messaging.PrivateChat(room, "occ-1"),
		OccupantID: "occ-1", OccupantNick: "Alice", DisclosedRealJID: &real,
	}
	sender, id := client.senderFor(ev)
	if sender.IsFromMe || string(sender.Sender) != mucPMGhostID(ev.Chat) || string(id) != mucPMGhostID(ev.Chat) {
		t.Fatalf("private sender leaked real identity: %#v %q", sender, id)
	}
	if strings.Contains(string(sender.Sender), "alice@example.org") {
		t.Fatal("private message ghost used the disclosed real JID")
	}
}

func TestXMPPClientEngineAccessSynchronized(t *testing.T) {
	parallelTest(t)
	client := &XMPPClient{}
	eng := engine.New(engine.Config{}, nil, nil, nil, zerolog.Nop())
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2000 {
				if got := client.getEngine(); got != nil && got != eng {
					t.Errorf("unexpected engine pointer %p", got)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 2000 {
			client.setEngine(eng)
			client.setEngine(nil)
		}
	}()
	wg.Wait()
}

func TestFormattingSurvivesConnectorContentConversion(t *testing.T) {
	parallelTest(t)
	doc, err := formatting.Parse(`<strong>hi</strong> <a href="https://example.org">link</a>`)
	if err != nil {
		t.Fatal(err)
	}
	content := messageContentForLanguage("en", &messaging.Event{Body: "hi link", Formatting: doc})
	if content.Format != event.FormatHTML || !strings.Contains(content.FormattedBody, "<strong>hi</strong>") {
		t.Fatalf("formatted content = %#v", content)
	}
	if content.Body != "hi link" {
		t.Fatalf("fallback changed: %q", content.Body)
	}
}
