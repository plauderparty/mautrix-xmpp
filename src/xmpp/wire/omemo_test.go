package xmppwire

import (
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func testEvent(t *testing.T, body string) *messaging.Event {
	t.Helper()
	acct := identity.MustParseJID("alice@example.org")
	peer := identity.MustParseJID("bob@example.org")
	return &messaging.Event{
		Account: acct, Chat: messaging.DirectChat(peer), Sender: acct,
		Kind: messaging.EventMessage, Body: body, OriginID: "origin-1", Timestamp: time.Now().UTC(),
	}
}

func TestSCEEnvelopeRoundTripAndValidation(t *testing.T) {
	ev := testEvent(t, "hello **world**")
	ev.ReplyTo = "target-1"
	ev.ReplyToJID = identity.MustParseJID("bob@example.org/phone")
	content, err := BuildMessageContent(ev)
	if err != nil {
		t.Fatal(err)
	}
	env, err := BuildSCEEnvelope(content, "alice@example.org", "", []byte("random-padding-123"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeXML(env)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := DecodeSCEEnvelope(raw, "alice@example.org", "", false)
	if err != nil {
		t.Fatal(err)
	}
	base := &messaging.Event{
		Account: ev.Account, Chat: ev.Chat, Sender: ev.Sender, Kind: messaging.EventMessage,
		OriginID: ev.OriginID, Timestamp: ev.Timestamp,
	}
	decoded, err := DecodeDecryptedContent(base, parsed, DecodeOptions{Account: ev.Account, Chat: ev.Chat, Now: ev.Timestamp})
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Body != ev.Body || decoded.ReplyTo != "target-1" || decoded.ReplyToJID != ev.ReplyToJID {
		t.Fatalf("decoded = %+v", decoded)
	}
	// Wrong sender or group target must fail.
	if _, err := DecodeSCEEnvelope(raw, "mallory@example.org", "", false); err == nil {
		t.Fatal("SCE with mismatched sender accepted")
	}
	if _, err := DecodeSCEEnvelope(raw, "alice@example.org", "room@conference.example.org", true); err == nil {
		t.Fatal("group SCE without to accepted")
	}
	for _, invalid := range []string{
		`<envelope xmlns="urn:xmpp:sce:1"><content/><from jid="alice@example.org"/></envelope>`,
		`<envelope xmlns="urn:xmpp:sce:1"><content><encrypted xmlns="urn:xmpp:omemo:2"/></content><rpad>x</rpad></envelope>`,
		`<envelope xmlns="urn:xmpp:sce:1"><content><body xmlns="jabber:client">x</body></content><rpad>x</rpad><rpad>y</rpad></envelope>`,
		`<envelope xmlns="urn:xmpp:sce:1"><content><body xmlns="jabber:client">x</body></content><rpad>x</rpad></envelope><extra/>`,
	} {
		b, err := ParseXML([]byte(invalid))
		if err == nil {
			_, err = DecodeSCEEnvelope(mustEncode(t, b), "alice@example.org", "", false)
		}
		if err == nil {
			t.Errorf("invalid SCE accepted: %s", invalid)
		}
	}
}

func mustEncode(t *testing.T, el *Element) []byte {
	t.Helper()
	raw, err := EncodeXML(el)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestOMEMO2MessageBuildParseAndOwnKeySelection(t *testing.T) {
	ev := testEvent(t, "secret body")
	// Event body must never appear outside the encrypted payload.
	ev.Body = "TOP SECRET FALLBACK"
	msg, err := BuildOMEMO2Message(ev, 111, []OMEMO2Key{
		{JID: "bob@example.org", Device: 222, Data: []byte("bob-key"), Kex: true},
		{JID: "alice@example.org", Device: 333, Data: []byte("own-other"), Kex: false},
	}, []byte("ciphertext"), true)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Child(NSClient, "body") != nil {
		t.Fatal("OMEMO2 builder emitted a plaintext body")
	}
	if msg.Child(NSHints, "store") == nil {
		t.Fatal("OMEMO2 builder omitted the archive store hint")
	}
	raw := mustEncode(t, msg)
	parsed, err := ParseXML(raw)
	if err != nil {
		t.Fatal(err)
	}
	parsed.SetAttr("from", "bob@example.org")
	acct := identity.MustParseJID("alice@example.org")
	opts := DecodeOptions{Account: acct, Chat: messaging.DirectChat(identity.MustParseJID("bob@example.org")), Now: time.Now()}
	enc, found, err := DecodeEncryptedInbound(parsed, opts, acct, 333)
	if err != nil || !found || enc.OMEMO2 == nil {
		t.Fatalf("decode: found=%v err=%v enc=%+v", found, err, enc)
	}
	if string(enc.OMEMO2.Key) != "own-other" || string(enc.OMEMO2.Payload) != "ciphertext" || enc.OMEMO2.SID != 111 {
		t.Fatalf("envelope = %+v", enc.OMEMO2)
	}
	if enc.Base.Body != "" || len(enc.Base.Unsupported) != 0 {
		t.Fatalf("base leaked content: %+v", enc.Base)
	}
	// Not addressed to this device.
	if _, _, err := DecodeEncryptedInbound(parsed, opts, acct, 444); err == nil {
		t.Fatal("envelope without our key accepted")
	}
	// A duplicate key for our device is always an error.
	header := msg.Child(NSOMEMO2, "encrypted").Child(NSOMEMO2, "header")
	keys := header.ChildrenNamed(NSOMEMO2, "keys")[0]
	keys.Add(WithText(NSOMEMO2, "key", omemo.EncodeBase64([]byte("dup"))).SetAttr("rid", "333"))
	dupMsg, _ := ParseXML(mustEncode(t, msg))
	if _, _, err := DecodeEncryptedInbound(dupMsg, opts, acct, 333); err == nil {
		t.Fatal("duplicate key for own device accepted")
	}
	// Legacy fallback-body protection still produces only an unsupported marker.
	legacy := parseXMLString(t, `<message from="bob@example.org" to="alice@example.org" type="chat"><body>fallback secret</body><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="333">AA==</key></keys></header><payload>AA==</payload></encrypted></message>`)
	event, err := DecodeMessage(legacy, opts)
	if err != nil {
		t.Fatal(err)
	}
	if event.Body != "" || len(event.Unsupported) != 1 {
		t.Fatalf("fallback body leaked: %+v", event)
	}
}

func TestOMEMO2EnvelopeRejectsPathologicalInput(t *testing.T) {
	acct := identity.MustParseJID("alice@example.org")
	opts := DecodeOptions{Account: acct, Chat: messaging.DirectChat(identity.MustParseJID("bob@example.org")), Now: time.Now()}
	cases := []string{
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"/></message>`,
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="0"><keys jid="alice@example.org"><key rid="3">AA==</key></keys></header></encrypted></message>`,
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="3" kex="maybe">AA==</key></keys></header></encrypted></message>`,
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="3">AA==</key><key rid="3">AA==</key></keys></header></encrypted></message>`,
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="3"></key></keys></header></encrypted></message>`,
		`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="3">!!notbase64</key></keys></header><payload>AA==</payload></encrypted><encrypted xmlns="urn:xmpp:omemo:2"/></message>`,
	}
	for _, raw := range cases {
		el := parseXMLString(t, raw)
		if _, found, err := DecodeEncryptedInbound(el, opts, acct, 3); err == nil && found {
			t.Errorf("pathological envelope accepted: %s", raw)
		}
	}
	// Two encrypted elements are rejected for privacy rather than choosing one.
	el := parseXMLString(t, `<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"/><encrypted xmlns="eu.siacs.conversations.axolotl"/></message>`)
	if _, found, err := DecodeEncryptedInbound(el, opts, acct, 3); !found || err == nil {
		t.Fatal("multiple encrypted elements accepted")
	}
}

func parseXMLString(t *testing.T, raw string) *Element {
	t.Helper()
	el, err := ParseXML([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return el
}

func wrapPubSubResult(node, itemID string, payload *Element) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "result").SetAttr("id", "1")
	items := New(NSPubSub, "items").SetAttr("node", node)
	item := New(NSPubSub, "item").SetAttr("id", itemID).Add(payload)
	iq.Add(New(NSPubSub, "pubsub").Add(items.Add(item)))
	return iq
}

func TestOMEMO2DeviceListAndBundleRoundTrip(t *testing.T) {
	now := time.Now()
	account, err := omemo.NewAccount(42, now, nil)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := account.Bundle()
	if err != nil {
		t.Fatal(err)
	}
	parsedBundle, err := DecodeOMEMOBundle(wrapPubSubResult(OMEMONodeBundles, "42", BuildOMEMOBundle(bundle)), 42)
	if err != nil {
		t.Fatal(err)
	}
	if err := omemo.VerifyBundle(parsedBundle); err != nil || len(parsedBundle.PreKeys) != omemo.DefaultPreKeys {
		t.Fatalf("bundle roundtrip err=%v prekeys=%d", err, len(parsedBundle.PreKeys))
	}
	if _, err := DecodeOMEMOBundle(wrapPubSubResult(OMEMONodeBundles, "43", BuildOMEMOBundle(bundle)), 42); err == nil {
		t.Fatal("bundle for wrong device accepted")
	}
	// Tamper with the signed prekey signature.
	tampered := BuildOMEMOBundle(bundle)
	spks := tampered.Child(NSOMEMO2, "spks")
	spks.Text = omemo.EncodeBase64(make([]byte, 64))
	if _, err := DecodeOMEMOBundle(wrapPubSubResult(OMEMONodeBundles, "42", tampered), 42); err == nil {
		t.Fatal("bundle with invalid signature accepted")
	}

	devices := []OMEMODevice{{ID: 42}, {ID: 7, Label: "phone", LabelSig: make([]byte, 64)}, {ID: 42}}
	parsedDevices, err := DecodeOMEMODeviceList(wrapPubSubResult(OMEMONodeDevices, "current", BuildOMEMODeviceList(devices)))
	if err != nil {
		t.Fatal(err)
	}
	if len(parsedDevices) != 2 || parsedDevices[0].ID != 7 || parsedDevices[1].ID != 42 {
		t.Fatalf("devices = %+v", parsedDevices)
	}
	if parsedDevices[0].Label != "phone" || len(parsedDevices[0].LabelSig) != 64 {
		t.Fatalf("label was not preserved: %+v", parsedDevices[0])
	}
	// Invalid device ids, duplicate ids and multiple current items are rejected.
	for _, raw := range []string{
		`<devices xmlns="urn:xmpp:omemo:2"><device id="0"/></devices>`,
		`<devices xmlns="urn:xmpp:omemo:2"><device id="2147483648"/></devices>`,
		`<devices xmlns="urn:xmpp:omemo:2"><device id="5"/><device id="5"/></devices>`,
	} {
		if _, err := DecodeOMEMODeviceList(wrapPubSubResult(OMEMONodeDevices, "current", parseXMLString(t, raw))); err == nil {
			t.Errorf("invalid device list accepted: %s", raw)
		}
	}
}

func TestLegacyDeviceListAndBundleRoundTrip(t *testing.T) {
	account, err := omemo.NewAccount(77, time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := account.EnsureLegacy(time.Now().Unix(), 0, nil); err != nil {
		t.Fatal(err)
	}
	bundle, err := account.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := DecodeLegacyBundle(wrapPubSubResult(LegacyBundleNode(77), "current", BuildLegacyBundle(bundle)), 77)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.SignedPreKeyID != bundle.SignedPreKeyID || len(parsed.PreKeys) != len(bundle.PreKeys) ||
		!strings.EqualFold(omemo.EncodeBase64(parsed.IdentityKey), omemo.EncodeBase64(bundle.IdentityKey)) {
		t.Fatalf("legacy bundle mismatch")
	}
	devices, err := DecodeLegacyDeviceList(wrapPubSubResult(LegacyNodeDevices, "current", BuildLegacyDeviceList([]uint32{5, 3, 5})))
	if err != nil || len(devices) != 2 || devices[0] != 3 || devices[1] != 5 {
		t.Fatalf("legacy devices = %v err=%v", devices, err)
	}
	if _, err := DecodeLegacyBundle(wrapPubSubResult(LegacyBundleNode(78), "current", BuildLegacyBundle(bundle)), 77); err == nil {
		t.Fatal("legacy bundle for wrong device accepted")
	}
	for _, raw := range []string{
		`<bundle xmlns="eu.siacs.conversations.axolotl"><signedPreKeyPublic signedPreKeyId="1">AA==</signedPreKeyPublic></bundle>`,
		`<bundle xmlns="eu.siacs.conversations.axolotl"><signedPreKeyPublic signedPreKeyId="0">AA==</signedPreKeyPublic></bundle>`,
	} {
		if _, err := DecodeLegacyBundle(wrapPubSubResult(LegacyBundleNode(77), "current", parseXMLString(t, raw)), 77); err == nil {
			t.Errorf("invalid legacy bundle accepted: %s", raw)
		}
	}
}

func FuzzDecodeEncryptedInbound(f *testing.F) {
	f.Add([]byte(`<message from="bob@example.org"><encrypted xmlns="urn:xmpp:omemo:2"><header sid="1"><keys jid="alice@example.org"><key rid="3">AA==</key></keys></header><payload>AA==</payload></encrypted></message>`))
	f.Add([]byte(`<message from="bob@example.org"><encrypted xmlns="eu.siacs.conversations.axolotl"><header sid="1"><key rid="3">AA==</key><iv>AAAAAAAAAAAAAAAA</iv></header><payload>AA==</payload></encrypted></message>`))
	acct := identity.MustParseJID("alice@example.org")
	opts := DecodeOptions{Account: acct, Chat: messaging.DirectChat(identity.MustParseJID("bob@example.org")), Now: time.Now()}
	f.Fuzz(func(t *testing.T, data []byte) {
		el, err := ParseXML(data)
		if err != nil {
			return
		}
		_, _, _ = DecodeEncryptedInbound(el, opts, acct, 3)
	})
}
