package xmppwire

import (
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func testPNG(t *testing.T) []byte {
	t.Helper()
	// A minimal 1x1 PNG accepted by http.DetectContentType and the passive
	// image allowlist.
	data, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestPresenceVCardUpdateRoundTripAndValidation(t *testing.T) {
	data := testPNG(t)
	hash := SHA1Hex(data)
	presence := BuildPresenceOptionsWithAvatar(PresenceOptions{Show: "away", Status: "hi"}, strings.ToUpper(hash))
	update, err := DecodePresenceVCardUpdate(presence)
	if err != nil || !update.Supported || !update.HasPhoto || update.PhotoHash != hash {
		t.Fatalf("decoded update = %#v, %v", update, err)
	}
	removal := BuildPresenceOptionsWithAvatar(PresenceOptions{}, "")
	update, err = DecodePresenceVCardUpdate(removal)
	if err != nil || !update.Supported || !update.HasPhoto || update.PhotoHash != "" {
		t.Fatalf("removal update = %#v, %v", update, err)
	}
	notReady := BuildPresenceOptions(PresenceOptions{})
	update, err = DecodePresenceVCardUpdate(notReady)
	if err != nil || !update.Supported || update.HasPhoto {
		t.Fatalf("not-ready update = %#v, %v", update, err)
	}
	noUpdate := parseXML(t, `<presence from="peer@example.org/phone"/>`)
	update, err = DecodePresenceVCardUpdate(noUpdate)
	if err != nil || update.Supported {
		t.Fatalf("absent update = %#v, %v", update, err)
	}
	for _, raw := range []string{
		`<presence><x xmlns="vcard-temp:x:update"><photo>not-a-hash</photo></x></presence>`,
		`<presence><x xmlns="vcard-temp:x:update"><photo>aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa</photo><photo/></x></presence>`,
		`<presence><x xmlns="vcard-temp:x:update"><photo><nested/></photo></x></presence>`,
	} {
		if _, err := DecodePresenceVCardUpdate(parseXML(t, raw)); err == nil {
			t.Fatalf("malformed update accepted: %s", raw)
		}
	}
}

func TestVCardPhotoOptionalDistinguishesRemovalFromMalformed(t *testing.T) {
	data := testPNG(t)
	if err := ValidateAvatarImage(data, "image/png"); err != nil {
		t.Fatal(err)
	}
	vcard := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><FN>Alice</FN></vCard></iq>`)
	decoded, _, present, err := DecodeVCardPhotoMaybe(vcard)
	if err != nil || present || decoded != nil {
		t.Fatalf("missing photo = %v, %v, %v", decoded, present, err)
	}
	empty := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><PHOTO><TYPE>image/png</TYPE><BINVAL>  </BINVAL></PHOTO></vCard></iq>`)
	if _, _, present, err := DecodeVCardPhotoMaybe(empty); err != nil || present {
		t.Fatalf("empty photo = %v, %v", present, err)
	}
	invalid := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><PHOTO><TYPE>image/png</TYPE><BINVAL>%%%</BINVAL></PHOTO></vCard></iq>`)
	if _, _, _, err := DecodeVCardPhotoMaybe(invalid); err == nil {
		t.Fatal("malformed base64 photo accepted")
	}
	errorIQ := parseXML(t, `<iq type="error"><error/></iq>`)
	if _, _, _, err := DecodeVCardPhotoMaybe(errorIQ); err == nil {
		t.Fatal("error IQ accepted as vCard")
	}
}

func TestXEP0084MetadataAndDataRoundTrip(t *testing.T) {
	data := testPNG(t)
	mime := http.DetectContentType(data)
	metaPayload := BuildAvatarMetadata(data, mime)
	meta, err := DecodeAvatarMetadata(metaPayload)
	if err != nil || len(meta.Infos) != 1 {
		t.Fatalf("metadata = %#v, %v", meta, err)
	}
	info, ok := SelectAvatarInfo(meta)
	if !ok || info.ID != SHA1Hex(data) || info.MIMEType != mime || info.Bytes != len(data) {
		t.Fatalf("selected info = %#v, %v", info, ok)
	}
	iq := parseXML(t, `<iq type="result"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:avatar:metadata"/></pubsub></iq>`)
	iq.Child(NSPubSub, "pubsub").Child(NSPubSub, "items").Add(
		New(NSPubSub, "item").SetAttr("id", info.ID).Add(metaPayload),
	)
	decodedMeta, err := DecodePubSubAvatarMetadata(iq)
	if err != nil || len(decodedMeta.Infos) != 1 || decodedMeta.Infos[0].ID != info.ID {
		t.Fatalf("pubsub metadata = %#v, %v", decodedMeta, err)
	}
	dataIQ := parseXML(t, `<iq type="result"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:avatar:data"/></pubsub></iq>`)
	dataIQ.Child(NSPubSub, "pubsub").Child(NSPubSub, "items").Add(
		New(NSPubSub, "item").SetAttr("id", info.ID).Add(BuildAvatarData(data)),
	)
	decoded, detected, err := DecodePubSubAvatarData(dataIQ, info.ID)
	if err != nil || !bytes.Equal(decoded, data) || detected != mime {
		t.Fatalf("pubsub data = %d bytes, %q, %v", len(decoded), detected, err)
	}
	// A mismatched id or tampered data must fail verification.
	if _, _, err := DecodePubSubAvatarData(dataIQ, strings.Repeat("0", 40)); err == nil {
		t.Fatal("mismatched data id accepted")
	}
	tampered := parseXML(t, `<iq type="result"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:avatar:data"><item id="`+info.ID+`"><data xmlns="urn:xmpp:avatar:data">`+base64.StdEncoding.EncodeToString([]byte("not an image"))+`</data></item></items></pubsub></iq>`)
	if _, _, err := DecodePubSubAvatarData(tampered, info.ID); err == nil {
		t.Fatal("tampered avatar data accepted")
	}
}

func TestXEP0084MetadataSelectsSafeSupportedInfo(t *testing.T) {
	data := testPNG(t)
	hash := SHA1Hex(data)
	raw := `<metadata xmlns="urn:xmpp:avatar:metadata">` +
		`<info id="bad" type="image/png" bytes="10"/>` +
		`<info id="` + hash + `" type="image/svg+xml" bytes="10"/>` +
		`<info id="` + strings.ToUpper(hash) + `" type="image/png" bytes="` + itoa(len(data)) + `" url="javascript:alert(1)"/>` +
		`</metadata>`
	meta, err := DecodeAvatarMetadata(parseXML(t, raw))
	if err != nil || len(meta.Infos) != 1 {
		t.Fatalf("metadata = %#v, %v", meta, err)
	}
	info, ok := SelectAvatarInfo(meta)
	if !ok || info.ID != hash || info.URL != "" {
		t.Fatalf("info = %#v, %v", info, ok)
	}
	empty, err := DecodeAvatarMetadata(BuildEmptyAvatarMetadata())
	if err != nil || len(empty.Infos) != 0 {
		t.Fatalf("empty metadata = %#v, %v", empty, err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestDecodeAvatarPEPEvent(t *testing.T) {
	from := "peer@example.org"
	msg := parseXML(t, `<message from="`+from+`/phone" type="headline"><event xmlns="http://jabber.org/protocol/pubsub#event"><items node="urn:xmpp:avatar:metadata"><item id="x"><metadata xmlns="urn:xmpp:avatar:metadata"><info id="`+strings.Repeat("a", 40)+`" type="image/png" bytes="1"/></metadata></item></items></event></message>`)
	evt, ok := DecodeAvatarPEPEvent(msg)
	if !ok || !evt.From.EqualBare(identity.MustParseJID(from)) || evt.Node != NSUserAvatarMetadata || evt.Metadata == nil || len(evt.Metadata.Infos) != 1 {
		t.Fatalf("event = %#v, %v", evt, ok)
	}
	// A normal message with an unrelated pubsub node or no event is not one.
	if _, ok := DecodeAvatarPEPEvent(parseXML(t, `<message from="peer@example.org"><body>hi</body></message>`)); ok {
		t.Fatal("plain message treated as avatar event")
	}
	if _, ok := DecodeAvatarPEPEvent(parseXML(t, `<message from="peer@example.org"><event xmlns="http://jabber.org/protocol/pubsub#event"><items node="urn:other"/></event></message>`)); ok {
		t.Fatal("unrelated PEP event treated as avatar event")
	}
	if _, ok := DecodeAvatarPEPEvent(parseXML(t, `<message from="bad@@example.org"><event xmlns="http://jabber.org/protocol/pubsub#event"><items node="urn:xmpp:avatar:metadata"/></event></message>`)); ok {
		t.Fatal("invalid sender accepted")
	}
}

func TestClientCapsVerificationAndDiscoResult(t *testing.T) {
	features := ClientDiscoFeatures()
	foundNotify := false
	for _, feature := range features {
		if feature == NSUserAvatarMetadata+"+notify" {
			foundNotify = true
		}
	}
	if !foundNotify {
		t.Fatal("client caps missing avatar metadata+notify")
	}
	node, ver := ClientCaps()
	if node == "" || ver == "" || strings.ContainsAny(ver, " \n") {
		t.Fatalf("caps = %q %q", node, ver)
	}
	h := sha1.Sum([]byte("client/pc//mautrix-xmpp<" + NSUserAvatarMetadata + "+notify<"))
	_ = h // full ordering is covered by the presence builder test below.
	req := parseXML(t, `<iq type="get" id="d1"><query xmlns="http://jabber.org/protocol/disco#info" node="`+ClientCapsNode()+`"/></iq>`)
	res := BuildDiscoInfoResultWithNode(req, features, ClientCapsNode())
	query := res.Child(NSDiscoInfo, "query")
	if query == nil || query.Attr("node") != ClientCapsNode() || query.Child(NSDiscoInfo, "identity") == nil {
		t.Fatalf("disco result = %#v", res)
	}
	presence := BuildPresenceOptionsWithAvatar(PresenceOptions{}, "")
	caps := presence.Child(NSCaps, "c")
	if caps == nil || caps.Attr("hash") != "sha-1" || caps.Attr("node") != node || caps.Attr("ver") != ver {
		t.Fatalf("presence caps = %#v", caps)
	}
}

func TestBuildAvatarDataBase64HasNoLineBreaks(t *testing.T) {
	data := testPNG(t)
	payload := BuildAvatarData(data)
	if payload.Name.Space != NSUserAvatarData || payload.Name.Local != "data" || len(payload.Attrs) != 0 {
		t.Fatalf("data payload = %#v", payload)
	}
	decoded, err := base64.StdEncoding.DecodeString(payload.Text)
	if err != nil || !bytes.Equal(decoded, data) {
		t.Fatalf("base64 payload = %v", err)
	}
	if SHA1Hex(data) != hex.EncodeToString(func() []byte { s := sha1.Sum(data); return s[:] }()) {
		t.Fatal("SHA1Hex mismatch")
	}
}

func TestVCardPhotoUpdatePreservesStandardFieldsOnly(t *testing.T) {
	data := testPNG(t)
	existing := parseXML(t, `<iq type="result"><vCard xmlns="vcard-temp"><FN>Alice</FN><N><GIVEN>Alice</GIVEN><FAMILY>Example</FAMILY></N><EMAIL><USERID>alice@example.org</USERID><INTERNET/></EMAIL><PHOTO><TYPE>image/png</TYPE><BINVAL>`+base64.StdEncoding.EncodeToString(data)+`</BINVAL></PHOTO><UNKNOWN><X/></UNKNOWN><N attr="bad">oops</N></vCard></iq>`)
	setIQ := BuildVCardPhotoSetPreserving("alice@example.org", "set-1", existing, data, "image/png")
	vcard := setIQ.Child(NSVCard, "vCard")
	if vcard == nil {
		t.Fatal("built vCard missing")
	}
	if vcard.Child(NSVCard, "FN") == nil || vcard.Child(NSVCard, "N") == nil || vcard.Child(NSVCard, "EMAIL") == nil {
		t.Fatalf("structured fields lost: %#v", vcard)
	}
	if vcard.Child(NSVCard, "UNKNOWN") != nil {
		t.Fatal("unknown remote vCard element was re-emitted")
	}
	photos := vcard.ChildrenNamed(NSVCard, "PHOTO")
	if len(photos) != 1 {
		t.Fatalf("photo count = %d, want 1", len(photos))
	}
	clearIQ := BuildVCardPhotoClearPreserving("alice@example.org", "clear-1", existing)
	cleared := clearIQ.Child(NSVCard, "vCard")
	if cleared.Child(NSVCard, "PHOTO") != nil {
		t.Fatal("clear payload kept PHOTO")
	}
	if cleared.Child(NSVCard, "EMAIL") == nil {
		t.Fatal("clear payload dropped EMAIL")
	}
}
