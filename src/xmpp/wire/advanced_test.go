package xmppwire

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestFormattingBuildAndDecodeRoundTrip(t *testing.T) {
	doc, err := formatting.Parse(`<p><strong>bold</strong> <a href="https://example.org/x">link</a></p>`)
	if err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: identity.MustParseJID("me@example.com"),
		Chat:   messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		Sender: identity.MustParseJID("me@example.com"), OriginID: "o1", Body: "bold link", Formatting: doc,
	}
	stanza, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	stanza.SetAttr("from", ev.Sender.String())
	htmlPart := stanza.Child(NSXHTMLIM, "html")
	if htmlPart == nil || htmlPart.Child(NSXHTML, "body") == nil {
		t.Fatal("XHTML-IM part missing")
	}
	decoded, err := DecodeMessage(stanza, DecodeOptions{
		Account: ev.Account, Chat: ev.Chat, Now: time.Unix(1, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Body != "bold link" || decoded.Formatting == nil {
		t.Fatalf("decoded body/formatting = %q %#v", decoded.Body, decoded.Formatting)
	}
	if got := formatting.PlainText(decoded.Formatting); got != "bold link" {
		t.Fatalf("decoded formatting text = %q", got)
	}
	if !strings.Contains(formatting.RenderHTML(decoded.Formatting), "<strong>bold</strong>") {
		t.Fatalf("decoded formatting lost bold: %s", formatting.RenderHTML(decoded.Formatting))
	}
}

func TestPrivateMessageDecodeIgnoresHiddenRealJID(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.org")
	opts := DecodeOptions{
		Account: identity.MustParseJID("me@example.com"), Chat: messaging.PrivateChat(room, "occ-1"),
		Now: time.Now(),
	}
	el := parseXML(t, `<message from="room@conference.example.org/Alice" to="me@example.com" type="chat">
		<body>private</body><x xmlns="http://jabber.org/protocol/muc#user"><item id="occ-1" jid="alice@example.org/phone"/></x>
	</message>`)
	ev, err := DecodeMessage(el, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Chat.Kind != messaging.ChatPM || ev.OccupantID != "occ-1" || ev.DisclosedRealJID != nil || !ev.Sender.IsZero() {
		t.Fatalf("private event leaked or lost identity: %#v", ev)
	}
}

func TestPrivateMessageBuildRequiresCurrentOccupant(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.org")
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: identity.MustParseJID("me@example.com"),
		Chat: messaging.PrivateChat(room, "occ-1"), Sender: identity.MustParseJID("me@example.com"),
		OriginID: "o1", Body: "hi",
	}
	if _, err := BuildMessage(ev); err == nil {
		t.Fatal("private message without live target was accepted")
	}
	ev.DeliveryTarget = identity.MustParseJID("room@conference.example.org/Alice")
	stanza, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	if stanza.Attr("to") != ev.DeliveryTarget.String() || stanza.Attr("type") != "chat" {
		t.Fatalf("unexpected private message addressing: %s %s", stanza.Attr("to"), stanza.Attr("type"))
	}
}

func TestDecodeMUCInvitationAndAddressValidation(t *testing.T) {
	account := identity.MustParseJID("me@example.com")
	el := parseXML(t, `<message xmlns="jabber:client" from="room@conference.example.org" type="normal">
		<x xmlns="http://jabber.org/protocol/muc#user"><invite from="alice@example.org"><reason>join us</reason></invite><password>secret</password></x>
	</message>`)
	inv, ok, err := DecodeMUCInvite(el, account)
	if err != nil || !ok || inv.Room.String() != "room@conference.example.org" || inv.Inviter.String() != "alice@example.org" || inv.Password != "secret" {
		t.Fatalf("invite = %#v, ok=%v, err=%v", inv, ok, err)
	}
	other := parseXML(t, `<message from="room@conference.example.org"><x xmlns="http://jabber.org/protocol/muc#user"><invite to="other@example.com" from="alice@example.org"/></x></message>`)
	if _, _, err := DecodeMUCInvite(other, account); err == nil {
		t.Fatal("invitation addressed to another account accepted")
	}
}

func TestDecodeDirectMUCInvitation(t *testing.T) {
	account := identity.MustParseJID("me@example.com")
	el := parseXML(t, `<message xmlns="jabber:client" from="alice@example.org/phone" to="me@example.com" type="normal">
		<x xmlns="jabber:x:conference" jid="room@conference.example.org" password="secret" reason="join us"/>
	</message>`)
	inv, ok, err := DecodeDirectMUCInvite(el, account)
	if err != nil || !ok || inv.Room.String() != "room@conference.example.org" || inv.Inviter.String() != "alice@example.org" || inv.Password != "secret" || inv.Reason != "join us" {
		t.Fatalf("invite = %#v, ok=%v, err=%v", inv, ok, err)
	}
	for _, raw := range []string{
		`<message from="alice@example.org"><x xmlns="jabber:x:conference" jid="room@conference.example.org/resource"/></message>`,
		`<message from="alice@example.org"><x xmlns="jabber:x:conference" jid="invalid"/></message>`,
		`<message from="alice@example.org" to="other@example.com"><x xmlns="jabber:x:conference" jid="room@conference.example.org"/></message>`,
		`<message from="alice@example.org" type="groupchat"><x xmlns="jabber:x:conference" jid="room@conference.example.org"/></message>`,
		`<message from="alice@example.org"><x xmlns="jabber:x:conference" jid="room@conference.example.org" password="` + strings.Repeat("x", 1025) + `"/></message>`,
	} {
		if _, _, err := DecodeDirectMUCInvite(parseXML(t, raw), account); err == nil {
			t.Fatalf("invalid direct invitation accepted: %s", raw)
		}
	}
}

func TestDataFormPreservesServerFields(t *testing.T) {
	el := parseXML(t, `<iq type="result"><query xmlns="http://jabber.org/protocol/muc#owner">
		<x xmlns="jabber:x:data" type="form"><field var="FORM_TYPE"><value>http://jabber.org/protocol/muc#roomconfig</value></field>
		<field var="muc#roomconfig_publicroom"><value>1</value></field><field var="required"><value>keep</value></field></x>
	</query></iq>`)
	form := ParseDataForm(el.Child(NSMUCOwner, "query").Child(NSDataForm, "x"))
	form.Set("muc#roomconfig_publicroom", "0")
	if form.Value("muc#roomconfig_publicroom") != "0" || form.Value("required") != "keep" {
		t.Fatalf("form mutation failed: %#v", form)
	}
	submit := BuildMUCOwnerSubmit("room@conference.example.org", "id1", form)
	if submit.Child(NSMUCOwner, "query").Child(NSDataForm, "x").Attr("type") != "submit" {
		t.Fatal("submit form missing")
	}
}

func TestRoomAvatarHashAndVCardValidation(t *testing.T) {
	data := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 32)...)
	sum := sha1.Sum(data)
	hash := hex.EncodeToString(sum[:])
	iq := parseXML(t, `<iq type="result"><query xmlns="http://jabber.org/protocol/disco#info">
		<x xmlns="jabber:x:data" type="result"><field var="muc#roominfo_avatarhash"><value>`+hash+`</value></field></x>
	</query></iq>`)
	got, ok := DecodeRoomAvatarHash(iq)
	if !ok || got != hash {
		t.Fatalf("hash = %q, ok=%v", got, ok)
	}
	vcard := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><PHOTO><TYPE>image/png</TYPE><BINVAL>`+
		base64.StdEncoding.EncodeToString(data)+`</BINVAL></PHOTO></vCard></iq>`)
	photo, mime, err := DecodeVCardPhoto(vcard)
	if err != nil || mime != "image/png" || !ValidRoomAvatarHash(photo, hash) {
		t.Fatalf("vcard photo = %d %q %v", len(photo), mime, err)
	}
	untyped := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><PHOTO><BINVAL>`+
		base64.StdEncoding.EncodeToString(data)+`</BINVAL></PHOTO></vCard></iq>`)
	if photo, mime, err := DecodeVCardPhoto(untyped); err != nil || mime != "image/png" || len(photo) != len(data) {
		t.Fatalf("untyped vcard photo = %d %q %v", len(photo), mime, err)
	}
	svg := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><PHOTO><TYPE>image/svg+xml</TYPE><BINVAL>`+
		base64.StdEncoding.EncodeToString([]byte("<svg/>"))+`</BINVAL></PHOTO></vCard></iq>`)
	if _, _, err := DecodeVCardPhoto(svg); err == nil {
		t.Fatal("active SVG avatar accepted")
	}
}

func TestDecodeRoomInfoName(t *testing.T) {
	iq := parseXML(t, `<iq type="result"><query xmlns="http://jabber.org/protocol/disco#info"><x xmlns="jabber:x:data" type="result">
		<field var="muc#roominfo_roomname"><value>Gardening</value></field></x></query></iq>`)
	if name, ok := DecodeRoomInfoName(iq); !ok || name != "Gardening" {
		t.Fatalf("room name = %q, ok=%v", name, ok)
	}
}
