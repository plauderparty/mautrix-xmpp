package xmppwire

import (
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func mediaEvent(t *testing.T, attachment media.Attachment) *messaging.Event {
	t.Helper()
	return &messaging.Event{
		Kind: messaging.EventMessage, Account: identity.MustParseJID("me@example.com"),
		Chat:     messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		Sender:   identity.MustParseJID("me@example.com"),
		OriginID: "media-origin", Timestamp: time.Unix(1700000000, 0).UTC(),
		Attachments: []media.Attachment{attachment},
	}
}

func TestBuildMessagePlaintextAttachmentUsesURLCopyInBodyAndOOB(t *testing.T) {
	att := media.Attachment{
		URL: "https://upload.example.org/files/photo.gif", Filename: "photo.gif",
		MIMEType: "image/gif", Size: 123,
	}
	ev := mediaEvent(t, att)
	// Captions are sent as a separate message; the media body must stay the URL.
	ev.Body = "ignored caption"
	stanza, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	body := stanza.Child(NSClient, "body")
	if body == nil || body.Text != att.URL {
		t.Fatalf("body = %#v, want attachment URL", body)
	}
	oob := stanza.Child(NSOOB, "x")
	if oob == nil || oob.Attr("filename") != att.Filename {
		t.Fatalf("OOB = %#v", oob)
	}
	urlEl := oob.Child(NSOOB, "url")
	if urlEl == nil || urlEl.Text != att.URL {
		t.Fatalf("OOB URL = %#v", urlEl)
	}
	// A Gajim-style message with matching body and OOB URL decodes without
	// retaining the URL as Matrix text.
	stanza.SetAttr("from", ev.Sender.String())
	decoded, err := DecodeMessage(stanza, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Body != "" || len(decoded.Attachments) != 1 || decoded.Attachments[0].URL != att.URL {
		t.Fatalf("decoded attachment = %+v", decoded)
	}
}

func TestBuildMessageEncryptedAttachmentFailsClosedInPlaintext(t *testing.T) {
	_, enc, err := media.EncryptAESGCM([]byte("GIF89a"))
	if err != nil {
		t.Fatal(err)
	}
	att := media.Attachment{
		URL: "https://upload.example.org/files/photo.gif", Filename: "photo.gif",
		Encryption: enc,
	}
	ev := mediaEvent(t, att)
	if _, err := BuildMessage(ev); err == nil {
		t.Fatal("plaintext builder accepted an encrypted attachment")
	}
	if _, err := BuildMessageBody(ev, false); err == nil {
		t.Fatal("plaintext body builder leaked an aesgcm URL")
	}
	body, err := BuildMessageBody(ev, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(body, "aesgcm://upload.example.org/files/photo.gif#") {
		t.Fatalf("encrypted body = %q", body)
	}
	content, err := BuildMessageContent(ev)
	if err != nil {
		t.Fatal(err)
	}
	if got := content.Child(NSClient, "body"); got == nil || got.Text != body {
		t.Fatalf("SCE content body = %#v, want %q", got, body)
	}
	oob := content.Child(NSOOB, "x")
	if oob == nil || oob.Child(NSOOB, "url") == nil || oob.Child(NSOOB, "url").Text != body {
		t.Fatalf("SCE content OOB = %#v", oob)
	}
}

func TestDecodeDecryptedOMEMOAESGCMMedia(t *testing.T) {
	plaintext := []byte("GIF89a-media-data")
	_, enc, err := media.EncryptAESGCM(plaintext)
	if err != nil {
		t.Fatal(err)
	}
	aesURL, err := media.FormatAESGCMURL("https://upload.example.org/files/pic%20one.gif?token=abc", enc.IV, enc.Key)
	if err != nil {
		t.Fatal(err)
	}
	base := &messaging.Event{
		Account: identity.MustParseJID("me@example.com"),
		Chat:    messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		Sender:  identity.MustParseJID("peer@example.org"),
		Kind:    messaging.EventMessage, OriginID: "o1", Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	opts := DecodeOptions{
		Account: base.Account, Chat: base.Chat, Now: base.Timestamp, Decrypted: true,
	}
	// Gajim sends both an aesgcm body and a matching OOB element.
	content := parseXML(t, `<message xmlns="jabber:client">
		<body>`+aesURL+`</body>
		<x xmlns="jabber:x:oob"><url>`+aesURL+`</url></x>
	</message>`)
	decoded, err := DecodeDecryptedContent(base, content, opts)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Body != "" || len(decoded.Attachments) != 1 || len(decoded.Unsupported) != 0 {
		t.Fatalf("decoded encrypted media = %+v", decoded)
	}
	att := decoded.Attachments[0]
	if att.URL != "https://upload.example.org/files/pic%20one.gif?token=abc" ||
		strings.Contains(att.URL, "#") || att.Filename != "pic one.gif" {
		t.Fatalf("attachment URL/filename = %q / %q", att.URL, att.Filename)
	}
	if att.Encryption == nil || att.Encryption.Scheme != media.EncryptionAESGCM ||
		string(att.Encryption.Key) != string(enc.Key) || string(att.Encryption.IV) != string(enc.IV) {
		t.Fatalf("attachment encryption = %+v", att.Encryption)
	}
	// Legacy OMEMO authenticates only the body, so there is no OOB copy.
	legacyContent := BuildBodyMessage(aesURL)
	legacyDecoded, err := DecodeDecryptedContent(base, legacyContent, opts)
	if err != nil {
		t.Fatal(err)
	}
	if legacyDecoded.Body != "" || len(legacyDecoded.Attachments) != 1 || legacyDecoded.Attachments[0].Encryption == nil {
		t.Fatalf("legacy decoded encrypted media = %+v", legacyDecoded)
	}
}

func TestDecodeAESGCMOutsideAuthenticatedOMEMOARejectsFetch(t *testing.T) {
	_, enc, err := media.EncryptAESGCM([]byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	aesURL, err := media.FormatAESGCMURL("https://upload.example.org/file.gif", enc.IV, enc.Key)
	if err != nil {
		t.Fatal(err)
	}
	// Plain text message carrying an aesgcm body/OOB must not become an
	// attachment because the URL key was not protected by OMEMO.
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com">
		<body>`+aesURL+`</body>
		<x xmlns="jabber:x:oob"><url>`+aesURL+`</url></x>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.Attachments) != 0 {
		t.Fatalf("plaintext aesgcm became an attachment: %+v", ev.Attachments)
	}
	if ev.Body != aesURL {
		t.Fatalf("plaintext aesgcm body was changed: %q", ev.Body)
	}
}

func TestDecodeAESGCMBodyWithThumbnailIgnoresThumbnail(t *testing.T) {
	_, enc, err := media.EncryptAESGCM([]byte("secret"))
	if err != nil {
		t.Fatal(err)
	}
	aesURL, err := media.FormatAESGCMURL("https://upload.example.org/file.gif", enc.IV, enc.Key)
	if err != nil {
		t.Fatal(err)
	}
	content := parseXML(t, `<message xmlns="jabber:client"><body>`+aesURL+`
data:image/jpeg,/9j/4AAQ</body></message>`)
	base := &messaging.Event{
		Account: identity.MustParseJID("me@example.com"),
		Chat:    messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		Sender:  identity.MustParseJID("peer@example.org"),
		Kind:    messaging.EventMessage, OriginID: "o1", Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	opts := DecodeOptions{Account: base.Account, Chat: base.Chat, Now: base.Timestamp, Decrypted: true}
	decoded, err := DecodeDecryptedContent(base, content, opts)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Body != "" || len(decoded.Attachments) != 1 {
		t.Fatalf("decoded = %+v", decoded)
	}
}
