package xmppwire

import (
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestInspectMessageReportsChatStateWithBody(t *testing.T) {
	el := parseXML(t, `<message from="peer@example.org/phone" to="me@example.com" type="chat"><body>hello</body><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	info, err := InspectMessage(el, DecodeOptions{Account: identity.MustParseJID("me@example.com")})
	if err != nil {
		t.Fatal(err)
	}
	if info.ChatState != "composing" {
		t.Fatalf("chat state = %q, want composing", info.ChatState)
	}
	ev, err := DecodeMessage(el, directOpts())
	if err != nil || ev.Kind != messaging.EventMessage || ev.Body != "hello" {
		t.Fatalf("message = %#v, %v", ev, err)
	}
}

func TestChatStateBuildersValidateTargets(t *testing.T) {
	peer := identity.MustParseJID("peer@example.org")
	direct, err := BuildChatState(messaging.DirectChat(peer), identity.JID{}, true, "id-1")
	if err != nil || direct.Child(NSChatStates, "composing") == nil || direct.Attr("type") != "chat" {
		t.Fatalf("direct state = %#v, %v", direct, err)
	}
	room := identity.MustParseJID("room@conference.example.org")
	group, err := BuildChatState(messaging.GroupChat(room), identity.JID{}, false, "")
	if err != nil || group.Attr("type") != "groupchat" || group.Child(NSChatStates, "active") == nil {
		t.Fatalf("group state = %#v, %v", group, err)
	}
	pm := messaging.PrivateChat(room, "occ-1")
	if _, err := BuildChatState(pm, identity.JID{}, true, ""); err == nil {
		t.Fatal("private state without occupant target was accepted")
	}
	target := identity.MustParseJID("room@conference.example.org/occ-1")
	if built, err := BuildChatState(pm, target, true, ""); err != nil || built.Attr("to") != target.String() {
		t.Fatalf("private state = %#v, %v", built, err)
	}
}

func TestDecodePresenceAvailabilityFields(t *testing.T) {
	info, err := DecodePresence(parseXML(t, `<presence xmlns="jabber:client" from="peer@example.org/phone"><show>dnd</show><status>busy</status><priority>7</priority></presence>`))
	if err != nil {
		t.Fatal(err)
	}
	if info.From.Resource != "phone" || info.Type != "" || info.Show != "dnd" || info.Status != "busy" || info.Priority != 7 {
		t.Fatalf("presence = %#v", info)
	}
	built := BuildPresenceOptions(PresenceOptions{Show: "away", Status: "lunch", Priority: -3})
	if built.Child(NSClient, "show").Text != "away" || built.Child(NSClient, "priority").Text != "-3" {
		t.Fatalf("built presence = %#v", built)
	}
}

func TestDecodePresenceToleratesUnknownShowAndPriority(t *testing.T) {
	info, err := DecodePresence(parseXML(t, `<presence xmlns="jabber:client" from="peer@example.org/phone"><show>online</show><status>here</status><priority>999</priority></presence>`))
	if err != nil {
		t.Fatalf("unknown availability fields rejected stanza: %v", err)
	}
	if info.Show != "" || info.Status != "here" || info.Priority != 0 {
		t.Fatalf("tolerant presence = %#v", info)
	}
	info, err = DecodePresence(parseXML(t, `<presence from="peer@example.org/phone"><show> DND </show><priority>not-a-number</priority></presence>`))
	if err != nil {
		t.Fatalf("invalid priority rejected stanza: %v", err)
	}
	if info.Show != "dnd" || info.Priority != 0 {
		t.Fatalf("presence with invalid priority = %#v", info)
	}
	if _, err := DecodePresence(parseXML(t, `<presence type="unexpected" from="peer@example.org/phone"/>`)); err == nil {
		t.Fatal("unknown presence type was accepted")
	}
}
