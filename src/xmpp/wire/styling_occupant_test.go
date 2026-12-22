package xmppwire

import (
	"strings"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func groupOpts(room string, trustOccupantID bool) DecodeOptions {
	return DecodeOptions{
		Account:         identity.MustParseJID("me@example.com"),
		Chat:            messaging.GroupChat(identity.MustParseJID(room)),
		Now:             directOpts().Now,
		TrustOccupantID: trustOccupantID,
	}
}

func TestDecodeStylingMessageAndUnstyled(t *testing.T) {
	room := "room@conference.example.org"
	styled := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/alice" type="groupchat">
		<body>This is *bold* and _italic_.</body>
	</message>`)
	ev, err := DecodeMessage(styled, groupOpts(room, false))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Formatting == nil {
		t.Fatal("XEP-0393 formatting was not parsed")
	}
	if got := formatting.RenderHTML(ev.Formatting); !strings.Contains(got, "<strong>bold</strong>") || !strings.Contains(got, "<em>italic</em>") {
		t.Fatalf("decoded formatting = %q", got)
	}
	if ev.Body != "This is *bold* and _italic_." {
		t.Fatalf("plain fallback changed: %q", ev.Body)
	}

	unstyled := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/alice" type="groupchat">
		<body>*literal*</body><unstyled xmlns="urn:xmpp:styling:0"/>
	</message>`)
	ev, err = DecodeMessage(unstyled, groupOpts(room, false))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Formatting != nil || ev.Body != "*literal*" {
		t.Fatalf("unstyled message = %#v", ev)
	}

	// XHTML-IM is richer and takes precedence when both representations exist.
	both := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/alice" type="groupchat">
		<body>*plain*</body><html xmlns="http://jabber.org/protocol/xhtml-im"><body xmlns="http://www.w3.org/1999/xhtml"><p><strong>rich</strong></p></body></html>
	</message>`)
	ev, err = DecodeMessage(both, groupOpts(room, false))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Formatting == nil || formatting.PlainText(ev.Formatting) != "rich" {
		t.Fatalf("XHTML precedence failed: %#v", ev.Formatting)
	}
}

func TestBuildMessageUsesStylingOnlyWhenExact(t *testing.T) {
	doc, err := formatting.Parse(`<p><strong>bold</strong> plain</p>`)
	if err != nil {
		t.Fatal(err)
	}
	event := &messaging.Event{
		Account: identity.MustParseJID("me@example.com"),
		Chat:    messaging.GroupChat(identity.MustParseJID("room@conference.example.org")),
		Kind:    messaging.EventMessage, Sender: identity.MustParseJID("me@example.com"),
		Body: "bold plain", OriginID: "origin-1", Formatting: doc,
	}
	stanza, err := BuildMessage(event)
	if err != nil {
		t.Fatal(err)
	}
	if body := bodyOf(stanza); body != "*bold* plain" {
		t.Fatalf("styled body = %q", body)
	}
	if stanza.Child(NSStyling, "unstyled") != nil {
		t.Fatal("representable formatting was marked unstyled")
	}
	if stanza.Child(NSXHTMLIM, "html") == nil {
		t.Fatal("XHTML-IM compatibility representation missing")
	}

	unformatted := *event
	unformatted.Formatting = nil
	unformatted.Body = "*literal*"
	stanza, err = BuildMessage(&unformatted)
	if err != nil {
		t.Fatal(err)
	}
	if bodyOf(stanza) != "*literal*" || stanza.Child(NSStyling, "unstyled") == nil {
		t.Fatalf("unformatted message did not preserve literal text: %#v", stanza)
	}

	linkDoc, err := formatting.Parse(`<p><a href="https://example.org">link</a></p>`)
	if err != nil {
		t.Fatal(err)
	}
	withLink := *event
	withLink.Formatting = linkDoc
	withLink.Body = "link"
	stanza, err = BuildMessage(&withLink)
	if err != nil {
		t.Fatal(err)
	}
	if bodyOf(stanza) != "link" || stanza.Child(NSStyling, "unstyled") == nil {
		t.Fatal("unrepresentable formatting was emitted as styling syntax")
	}
}

func TestDecodeOccupantIDOnlyWhenTrusted(t *testing.T) {
	room := "room@conference.example.org"
	message := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/new-nick" type="groupchat">
		<body>hello</body><occupant-id xmlns="urn:xmpp:occupant-id:0" id="stable-123"/>
	</message>`)
	opts := groupOpts(room, false)
	ev, err := DecodeMessage(message, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ev.OccupantID != "new-nick" {
		t.Fatalf("untrusted occupant id used: %q", ev.OccupantID)
	}
	opts.TrustOccupantID = true
	ev, err = DecodeMessage(message, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ev.OccupantID != "stable-123" {
		t.Fatalf("trusted occupant id = %q", ev.OccupantID)
	}

	for _, invalid := range []string{
		`<occupant-id xmlns="urn:xmpp:occupant-id:0"/>`,
		`<occupant-id xmlns="urn:xmpp:occupant-id:0" id=" padded "/>`,
		`<occupant-id xmlns="urn:xmpp:occupant-id:0" id="one"/><occupant-id xmlns="urn:xmpp:occupant-id:0" id="two"/>`,
		`<occupant-id xmlns="urn:xmpp:occupant-id:0" id="line&#10;break"/>`,
	} {
		bad := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/new-nick" type="groupchat"><body>hello</body>`+invalid+`</message>`)
		ev, err := DecodeMessage(bad, opts)
		if err != nil {
			t.Fatal(err)
		}
		if ev.OccupantID != "new-nick" {
			t.Fatalf("malformed occupant id %q was trusted: %q", invalid, ev.OccupantID)
		}
	}
}

func TestDecodeMUCPresenceCarriesOccupantID(t *testing.T) {
	presence := parseXML(t, `<presence xmlns="jabber:client" from="room@conference.example.org/alice">
		<x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant" id="fallback-id"/></x>
		<occupant-id xmlns="urn:xmpp:occupant-id:0" id="stable-123"/>
	</presence>`)
	decoded, isMUC, err := DecodeMUCPresence(presence, false)
	if err != nil || !isMUC {
		t.Fatalf("isMUC=%v err=%v", isMUC, err)
	}
	if decoded.Occupant.ID != "fallback-id" || decoded.Occupant.FallbackID != "fallback-id" || decoded.Occupant.OccupantID != "stable-123" {
		t.Fatalf("occupant = %#v", decoded.Occupant)
	}
}
