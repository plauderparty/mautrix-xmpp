package xmppwire

import (
	"errors"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func TestRejectsForgedCarbonEnvelope(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="attacker@example.org" to="me@example.com" type="chat">
		<received xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="victim@example.org/phone" to="me@example.com" type="chat"><body>spoofed</body></message>
		</forwarded></received>
	</message>`)
	opts := directOpts()
	if _, err := InspectMessage(el, opts); err == nil {
		t.Fatal("forged carbon envelope was accepted")
	}
	if _, err := DecodeMessage(el, opts); err == nil {
		t.Fatal("forged carbon envelope was decoded")
	}
	// A message merely containing a carbon-like child from a remote peer must
	// never be unwrapped as a trusted carbon.
	el = parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<received xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="victim@example.org" to="me@example.com" type="chat"><body>spoofed</body></message>
		</forwarded></received>
	</message>`)
	if _, err := DecodeMessage(el, opts); err == nil {
		t.Fatal("remote carbon-shaped payload was decoded as a carbon")
	}
}

func TestRejectsUnsolicitedAndWrongArchiveMAM(t *testing.T) {
	raw := `<message xmlns="jabber:client" from="attacker@example.org" to="me@example.com">
		<result xmlns="urn:xmpp:mam:2" queryid="q1" id="arc-1"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="victim@example.org" to="me@example.com" type="chat"><body>forged archive</body></message>
		</forwarded></result>
	</message>`
	el := parseXML(t, raw)
	opts := directOpts()
	if _, err := DecodeMessage(el, opts); err == nil {
		t.Fatal("MAM result without an active query was accepted")
	}
	opts.MAM = &MAMContext{QueryID: "q1", Archive: identity.MustParseJID("me@example.com")}
	if _, err := DecodeMessage(el, opts); err == nil {
		t.Fatal("MAM result from a non-archive sender was accepted")
	}
	// Missing sender is permitted only for the account's own archive.
	noSender := parseXML(t, `<message xmlns="jabber:client" to="me@example.com">
		<result xmlns="urn:xmpp:mam:2" queryid="q1" id="arc-1"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat"><body>archived</body></message>
		</forwarded></result>
	</message>`)
	ev, err := DecodeMessage(noSender, opts)
	if err != nil || !ev.IsMAM || ev.Body != "archived" {
		t.Fatalf("own-archive result = %#v, %v", ev, err)
	}
}

func TestEncryptedCarbonAndMAMPreserveWrapperContext(t *testing.T) {
	acct := identity.MustParseJID("me@example.com")
	opts := DecodeOptions{Account: acct, Chat: messaging.DirectChat(identity.MustParseJID("peer@example.org"))}
	encrypted := `<encrypted xmlns="eu.siacs.conversations.axolotl"><header sid="123">
		<key rid="999">AA==</key></header></encrypted><body>fallback secret</body>`
	carbon := parseXML(t, `<message xmlns="jabber:client" from="me@example.com" to="me@example.com/phone">
		<received xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat">`+encrypted+`</message>
		</forwarded></received>
	</message>`)
	enc, found, err := DecodeEncryptedInbound(carbon, opts, acct, 4242)
	if !found || !errors.Is(err, omemo.ErrNotForUs) {
		t.Fatalf("carbon decode: found=%v err=%v", found, err)
	}
	if enc == nil || enc.Base == nil || !enc.Base.IsCarbon || enc.Base.IsMAM ||
		enc.Base.Body != "" || len(enc.Base.Unsupported) != 0 {
		t.Fatalf("carbon encrypted base = %+v", enc)
	}

	mamOpts := opts
	mamOpts.MAM = &MAMContext{QueryID: "q1", Archive: acct}
	mam := parseXML(t, `<message xmlns="jabber:client" from="me@example.com" to="me@example.com">
		<result xmlns="urn:xmpp:mam:2" queryid="q1" id="arc-1"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat">`+encrypted+`</message>
		</forwarded></result>
	</message>`)
	enc, found, err = DecodeEncryptedInbound(mam, mamOpts, acct, 4242)
	if !found || !errors.Is(err, omemo.ErrNotForUs) {
		t.Fatalf("MAM decode: found=%v err=%v", found, err)
	}
	if enc == nil || enc.Base == nil || !enc.Base.IsMAM || enc.Base.IsCarbon ||
		enc.Base.ArchiveID != "arc-1" || enc.Base.Body != "" || len(enc.Base.Unsupported) != 0 {
		t.Fatalf("MAM encrypted base = %+v", enc)
	}

	// RFC 6121 direct stanzas retain no wrapper flags so live failures still
	// become visible unsupported-content placeholders.
	live := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat">`+encrypted+`</message>`)
	enc, found, err = DecodeEncryptedInbound(live, opts, acct, 4242)
	if !found || !errors.Is(err, omemo.ErrNotForUs) {
		t.Fatalf("live decode: found=%v err=%v", found, err)
	}
	if enc == nil || enc.Base == nil || enc.Base.IsCarbon || enc.Base.IsMAM || enc.Base.Body != "" {
		t.Fatalf("live encrypted base = %+v", enc)
	}
}

func TestStanzaIDRequiresTrustedArchive(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat" id="raw-1">
		<body>hello</body>
		<stanza-id xmlns="urn:xmpp:sid:0" by="attacker.example" id="fake"/>
		<stanza-id xmlns="urn:xmpp:sid:0" by="me@example.com" id="real"/>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.StanzaIDs) != 1 || ev.StanzaIDs[0].ID != "real" || ev.StanzaIDs[0].By != "me@example.com" {
		t.Fatalf("stanza IDs = %#v", ev.StanzaIDs)
	}
}

func TestMessageTypeAndGroupTypeValidation(t *testing.T) {
	// RFC 6121 §5.2.2 defines the default when a type is omitted; treating an
	// unrecognized value as normal is a local tolerance policy so user content
	// is not silently dropped.
	for _, typ := range []string{"", "normal", "chat", "error", "headline", "bogus"} {
		attr := ""
		if typ != "" {
			attr = ` type="` + typ + `"`
		}
		el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org"`+attr+`><body>x</body></message>`)
		ev, err := DecodeMessage(el, directOpts())
		if err != nil {
			t.Fatalf("type %q error = %v", typ, err)
		}
		if ev.Kind != messaging.EventMessage || ev.Body != "x" {
			t.Fatalf("type %q event = %#v", typ, ev)
		}
	}
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" type="groupchat"><body>x</body></message>`)
	if _, err := DecodeMessage(el, directOpts()); !errors.Is(err, ErrNotMessage) {
		t.Fatalf("groupchat in direct chat error = %v", err)
	}
	// In a group chat only groupchat messages belong to the room; an unknown
	// type normalizes to normal and is rejected rather than misrouted.
	opts := DecodeOptions{
		Account: identity.MustParseJID("me@example.com"),
		Chat:    messaging.GroupChat(identity.MustParseJID("room@conference.example.org")),
	}
	for _, typ := range []string{"bogus", "chat"} {
		el := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org/alice" type="`+typ+`"><body>x</body></message>`)
		if _, err := DecodeMessage(el, opts); !errors.Is(err, ErrNotMessage) {
			t.Fatalf("group type %q error = %v, want ErrNotMessage", typ, err)
		}
	}
}

func TestChatStateWithBodyDoesNotDropMessage(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" type="chat">
		<body>hello</body><composing xmlns="http://jabber.org/protocol/chatstates"/>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.Kind != messaging.EventMessage || ev.Body != "hello" {
		t.Fatalf("event = %#v", ev)
	}
}

func TestMultipleAttachmentsRejected(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org">
		<x xmlns="jabber:x:oob"><url>https://files.example.org/a</url></x>
		<x xmlns="jabber:x:oob"><url>https://files.example.org/b</url></x>
	</message>`)
	if _, err := DecodeMessage(el, directOpts()); err == nil {
		t.Fatal("message with multiple OOB attachments was accepted")
	}
}

func TestMUCSubjectSpoofingRejected(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.org")
	// XEP-0045 §7.2.15/§8.1: a valid subject reflection may come from either
	// the room or the occupant JID, but non-groupchat traffic is ignored.
	got, subject, ok, err := DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org/alice" type="groupchat"><subject>topic</subject></message>`))
	if err != nil || !ok || subject != "topic" || !got.EqualBare(room) {
		t.Fatalf("occupant subject ok=%v err=%v got=%v subject=%q", ok, err, got, subject)
	}
	_, _, ok, err = DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org" type="chat"><subject>spoof</subject></message>`))
	if err != nil || ok {
		t.Fatalf("non-groupchat subject ok=%v err=%v", ok, err)
	}
	_, _, ok, err = DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org" type="groupchat"><subject>topic</subject><body>message</body></message>`))
	if err != nil || ok {
		t.Fatalf("subject with body treated as topic change: ok=%v err=%v", ok, err)
	}
	got, subject, ok, err = DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org" type="groupchat"><subject>Real</subject></message>`))
	if err != nil || !ok || subject != "Real" || !got.EqualBare(room) {
		t.Fatalf("room subject = %q/%v/%v", subject, got, err)
	}
}

func TestMAMQueryUsesDataFormWithField(t *testing.T) {
	iq := BuildMAMQueryPage("q1", "", "peer@example.org", nil, "", 10)
	query := iq.Child(NSMAM, "query")
	if query == nil {
		t.Fatal("missing MAM query")
	}
	if query.Child(NSMAM, "with") != nil {
		t.Fatal("legacy <with> child used instead of a data form")
	}
	form := query.Child(NSDataForm, "x")
	if form == nil || form.Attr("type") != "submit" {
		t.Fatalf("query form = %#v", form)
	}
	var formType, with string
	for _, field := range form.ChildrenNamed(NSDataForm, "field") {
		value := field.Child(NSDataForm, "value")
		if value == nil {
			continue
		}
		switch field.Attr("var") {
		case "FORM_TYPE":
			formType = value.Text
		case "with":
			with = value.Text
		}
	}
	if formType != NSMAM || with != "peer@example.org" {
		t.Fatalf("form values FORM_TYPE=%q with=%q", formType, with)
	}
}

func TestIQErrorResponseAddressingAndPayload(t *testing.T) {
	req := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", "ping-1").
		SetAttr("from", "peer@example.org/phone").SetAttr("to", "me@example.com/device")
	req.Add(New(NSPing, "ping"))
	resp := BuildIQError(req, "cancel", "service-unavailable")
	if resp.Attr("type") != "error" || resp.Attr("id") != "ping-1" ||
		resp.Attr("to") != "peer@example.org/phone" || resp.Attr("from") != "me@example.com/device" {
		t.Fatalf("error addressing = %#v", resp)
	}
	if resp.Child(NSPing, "ping") == nil {
		t.Fatal("IQ error omitted the original request payload")
	}
	if resp.Child(NSClient, "error") == nil {
		t.Fatal("IQ error omitted the error element")
	}
}
