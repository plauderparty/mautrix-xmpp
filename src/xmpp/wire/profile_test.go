package xmppwire

import (
	"strings"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestVCardProfileRoundTripPreservesUnrelatedFields(t *testing.T) {
	existing := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><FN>Alice Example</FN><NICKNAME>Old</NICKNAME><NOTE>Old status</NOTE><PHOTO><TYPE>image/png</TYPE><BINVAL>AAAA</BINVAL></PHOTO><UNKNOWN><X/></UNKNOWN></vCard></iq>`)
	iq := BuildVCardProfileSetPreserving("alice@example.org", "profile-1", existing, "New", "Available", true, true)
	vcard := iq.Child(NSVCard, "vCard")
	if vcard == nil || vcard.Child(NSVCard, "FN") == nil || vcard.Child(NSVCard, "PHOTO") == nil {
		t.Fatalf("preserved fields missing: %#v", vcard)
	}
	if vcard.Child(NSVCard, "UNKNOWN") != nil {
		t.Fatal("unknown remote XML was re-emitted")
	}
	profile, err := DecodeVCardProfile(iq)
	if err != nil || profile.Nickname != "New" || profile.Status != "Available" {
		t.Fatalf("decoded profile = %#v, %v", profile, err)
	}
	clear := BuildVCardProfileSetPreserving("alice@example.org", "profile-2", iq, "", "", true, true)
	profile, err = DecodeVCardProfile(clear)
	if err != nil || profile.HasNickname || profile.HasStatus {
		t.Fatalf("cleared profile = %#v, %v", profile, err)
	}
}

func TestVCardProfileRejectsNestedFieldsAndReadsDESCFallback(t *testing.T) {
	iq := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><NICKNAME><B>Nested</B></NICKNAME><DESC>Fallback status</DESC></vCard></iq>`)
	profile, err := DecodeVCardProfile(iq)
	if err != nil || profile.HasNickname || !profile.HasStatus || profile.Status != "Fallback status" {
		t.Fatalf("decoded profile = %#v, %v", profile, err)
	}
}

func TestDecodeUserNickPEPAndItem(t *testing.T) {
	from := "peer@example.org/phone"
	msg := parseXML(t, `<message from="`+from+`" type="headline"><event xmlns="http://jabber.org/protocol/pubsub#event"><items node="http://jabber.org/protocol/nick"><item id="current"><nick xmlns="http://jabber.org/protocol/nick">Alice</nick></item></items></event></message>`)
	evt, ok := DecodeUserNickPEPEvent(msg)
	if !ok || evt == nil || !evt.From.EqualBare(identity.MustParseJID("peer@example.org")) || !evt.HasNick || evt.Nickname != "Alice" {
		t.Fatalf("PEP event = %#v, %v", evt, ok)
	}
	item := parseXML(t, `<iq type="result"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="http://jabber.org/protocol/nick"><item id="current"><nick xmlns="http://jabber.org/protocol/nick">Alice</nick></item></items></pubsub></iq>`)
	nick, found, err := DecodeUserNickItem(item)
	if err != nil || !found || nick != "Alice" {
		t.Fatalf("nick item = %q, %v, %v", nick, found, err)
	}
	bad := parseXML(t, `<message from="`+from+`"><event xmlns="http://jabber.org/protocol/pubsub#event"><items node="http://jabber.org/protocol/nick"><item><nick xmlns="http://jabber.org/protocol/nick">`+strings.Repeat("x", 2)+`</nick></item></items></event></message>`)
	if evt, ok := DecodeUserNickPEPEvent(bad); !ok || evt == nil || evt.Nickname != "xx" {
		t.Fatalf("valid inline nick rejected: %#v", evt)
	}
}
