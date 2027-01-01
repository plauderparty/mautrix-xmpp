package xmppwire

import (
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestDecodeReplyWithExplicitFallback(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" id="m2" type="chat">
		<body>&gt; ja, alles super xD
test123</body>
		<reply xmlns="urn:xmpp:reply:0" to="peer@example.org/tablet" id="m1"/>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="20"/></fallback>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.ReplyTo != "m1" || ev.ReplyToJID.String() != "peer@example.org/tablet" {
		t.Fatalf("reply metadata = %q / %q", ev.ReplyTo, ev.ReplyToJID)
	}
	if len(ev.ReplyFallback) != 1 || ev.ReplyFallback[0] != (messaging.TextRange{Start: 0, End: 20}) {
		t.Fatalf("fallback = %#v", ev.ReplyFallback)
	}
	if ev.Body != "> ja, alles super xD\ntest123" {
		t.Fatalf("body was modified during decode: %q", ev.Body)
	}
}

func TestDecodeReplyFallbackCountsUnicodeCodePoints(t *testing.T) {
	// "> 😀 x\n" is 6 code points and 8 UTF-8 bytes; XEP-0426 counts code
	// points, so end=6 must select exactly the quote line.
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>&gt; 😀 x
yes</body>
		<reply xmlns="urn:xmpp:reply:0" id="m1"/>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="6"/></fallback>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.ReplyFallback) != 1 || ev.ReplyFallback[0] != (messaging.TextRange{Start: 0, End: 6}) {
		t.Fatalf("fallback = %#v", ev.ReplyFallback)
	}
	cleaned := ev.WithoutReplyFallback()
	if cleaned.Body != "yes" {
		t.Fatalf("cleaned body = %q", cleaned.Body)
	}
}

func TestDecodeReplyHeuristicLeadingQuote(t *testing.T) {
	for _, body := range []string{
		"> ja, alles super xD\ntest123",
		"> quoted\r\ntest123",
		"> quoted\n\ntest123",
		"> > nested\n> still quoted\nreply",
	} {
		el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
			<body>`+xmlEscape(body)+`</body><reply xmlns="urn:xmpp:reply:0" id="m1"/>
		</message>`)
		ev, err := DecodeMessage(el, directOpts())
		if err != nil {
			t.Fatal(err)
		}
		if len(ev.ReplyFallback) != 1 {
			t.Fatalf("body %q: fallback = %#v", body, ev.ReplyFallback)
		}
		cleaned := ev.WithoutReplyFallback()
		if cleaned.Body != "test123" && cleaned.Body != "reply" {
			t.Fatalf("body %q cleaned to %q", body, cleaned.Body)
		}
	}
}

func TestDecodeReplyDoesNotStripLegitimateOrIncompleteQuote(t *testing.T) {
	// A message without a reply element must keep a leading quote untouched.
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat"><body>&gt; quote
body</body></message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.ReplyFallback) != 0 || ev.Body != "> quote\nbody" {
		t.Fatalf("plain quote treated as fallback: %#v %q", ev.ReplyFallback, ev.Body)
	}
	// A reply whose body consists only of quoted lines must not become empty.
	el = parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat"><body>&gt; only quote</body><reply xmlns="urn:xmpp:reply:0" id="m1"/></message>`)
	ev, err = DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.ReplyFallback) != 0 || ev.Body != "> only quote" {
		t.Fatalf("pure quote reply lost content: %#v %q", ev.ReplyFallback, ev.Body)
	}
}

func TestDecodeReplyFallbackIgnoresOtherTargetsAndMalformedRegions(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>&gt; quoted
reply</body>
		<reply xmlns="urn:xmpp:reply:0" id="m1"/>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:message-correct:0"><body start="0" end="8"/></fallback>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="9999"/></fallback>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	// Invalid explicit ranges fall back to recognizing the conventional quote.
	if len(ev.ReplyFallback) != 1 || ev.ReplyFallback[0].Start != 0 {
		t.Fatalf("fallback = %#v", ev.ReplyFallback)
	}
	if got := ev.WithoutReplyFallback().Body; got != "reply" {
		t.Fatalf("cleaned body = %q", got)
	}
	// A fallback targeting only the subject must not mark the body.
	el = parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>body text</body><reply xmlns="urn:xmpp:reply:0" id="m1"/>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><subject start="0" end="4"/></fallback>
	</message>`)
	ev, err = DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.ReplyFallback) != 0 || ev.Body != "body text" {
		t.Fatalf("subject fallback affected body: %#v %q", ev.ReplyFallback, ev.Body)
	}
}

func TestDecodeReplyInvalidAuthorIsIgnored(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>reply</body><reply xmlns="urn:xmpp:reply:0" to="not a jid" id="m1"/>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.ReplyTo != "m1" || !ev.ReplyToJID.IsZero() {
		t.Fatalf("reply = %q / %#v", ev.ReplyTo, ev.ReplyToJID)
	}
}

func TestBuildReplyUsesAuthorAndNeverMarksWholeBodyFallback(t *testing.T) {
	base := testEvent(t, "reply text")
	base.ReplyTo = "target-1"
	base.ReplyToJID = identity.MustParseJID("peer@example.org/tablet")
	msg, err := BuildMessage(base)
	if err != nil {
		t.Fatal(err)
	}
	reply := msg.Child(NSReply, "reply")
	if reply == nil || reply.Attr("id") != "target-1" || reply.Attr("to") != "peer@example.org/tablet" {
		t.Fatalf("reply = %#v", reply)
	}
	if fallback := msg.Child(NSFallback, "fallback"); fallback != nil {
		t.Fatalf("outbound reply emitted misleading fallback: %#v", fallback)
	}

	// A direct event without an explicit author omits "to" instead of
	// inventing one; callers that know the target author must set it.
	noAuthor := testEvent(t, "reply text")
	noAuthor.ReplyTo = "target-2"
	msg, err = BuildMessage(noAuthor)
	if err != nil {
		t.Fatal(err)
	}
	reply = msg.Child(NSReply, "reply")
	if reply == nil || reply.Attr("id") != "target-2" || reply.Attr("to") != "" {
		t.Fatalf("direct reply without author = %#v", reply)
	}

	// Group replies preserve the explicitly supplied author address (or omit
	// it when unknown) instead of inventing the room JID as the author.
	group := &messaging.Event{
		Kind: messaging.EventMessage, Account: base.Account,
		Chat:   messaging.GroupChat(identity.MustParseJID("room@conference.example.org")),
		Sender: base.Account, OccupantID: "alice", Body: "group reply",
		OriginID: "origin-2", Timestamp: time.Now().UTC(), ReplyTo: "group-target",
	}
	groupEv, err := BuildMessage(group)
	if err != nil {
		t.Fatal(err)
	}
	reply = groupEv.Child(NSReply, "reply")
	if reply == nil || reply.Attr("id") != "group-target" || reply.Attr("to") != "" {
		t.Fatalf("group reply = %#v", reply)
	}
}

func xmlEscape(value string) string {
	replacer := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
	return replacer.Replace(value)
}

func TestBuildLegacyMessageCarriesReplyOutsideEncryption(t *testing.T) {
	ev := testEvent(t, "legacy reply body")
	ev.ReplyTo = "target-legacy"
	ev.ReplyToJID = identity.MustParseJID("peer@example.org/phone")
	msg, err := BuildLegacyMessage(ev, 1, make([]byte, 12),
		[]LegacyKey{{Device: 2, Data: []byte("key")}}, []byte("ciphertext"), true)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Child(NSLegacyOMEMO, "encrypted") == nil {
		t.Fatal("legacy stanza has no encrypted payload")
	}
	if msg.Child(NSClient, "body") != nil {
		t.Fatal("legacy reply leaked a plaintext body")
	}
	reply := msg.Child(NSReply, "reply")
	if reply == nil || reply.Attr("id") != "target-legacy" || reply.Attr("to") != "peer@example.org/phone" {
		t.Fatalf("legacy reply metadata = %#v", reply)
	}
	if msg.Child(NSFallback, "fallback") != nil {
		t.Fatal("legacy reply emitted a whole-body fallback marker")
	}
	raw, err := EncodeXML(msg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "legacy reply body") {
		t.Fatalf("legacy stanza leaked plaintext: %s", raw)
	}
}

func TestBuildLegacyMessageCarriesCorrectionOutsideEncryption(t *testing.T) {
	ev := testEvent(t, "legacy correction secret")
	ev.Kind = messaging.EventEdit
	ev.Replaces = "sender-origin-1"
	msg, err := BuildLegacyMessage(ev, 1, make([]byte, 12),
		[]LegacyKey{{Device: 2, Data: []byte("key")}}, []byte("ciphertext"), true)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Child(NSLegacyOMEMO, "encrypted") == nil {
		t.Fatal("legacy correction has no encrypted payload")
	}
	if msg.Child(NSClient, "body") != nil {
		t.Fatal("legacy correction leaked a plaintext body")
	}
	replace := msg.Child(NSCorrection, "replace")
	if replace == nil || replace.Attr("id") != "sender-origin-1" {
		t.Fatalf("legacy correction metadata = %#v", replace)
	}
	if msg.Child(NSFallback, "fallback") != nil {
		t.Fatal("legacy correction emitted an empty whole-body fallback marker")
	}
	if msg.Attr("id") != ev.OriginID {
		t.Fatalf("legacy correction stanza id = %q, want %q", msg.Attr("id"), ev.OriginID)
	}
	raw, err := EncodeXML(msg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "legacy correction secret") {
		t.Fatalf("legacy correction stanza leaked plaintext: %s", raw)
	}

	ev.Replaces = ""
	if _, err := BuildLegacyMessage(ev, 1, make([]byte, 12),
		[]LegacyKey{{Device: 2, Data: []byte("key")}}, []byte("ciphertext"), true); err == nil {
		t.Fatal("legacy correction without a replacement target was accepted")
	}
}

func TestDecodeOuterReplyFromGajimShapedEncryptedStanza(t *testing.T) {
	plaintext := "> ja, alles super xD\nlegacy reply"
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" id="g2" type="chat">
		<encrypted xmlns="eu.siacs.conversations.axolotl"><header sid="1"/></encrypted>
		<reply xmlns="urn:xmpp:reply:0" to="peer@example.org/tablet" id="g1"/>
		<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="20"/></fallback>
	</message>`)
	outer := DecodeOuterReply(el, plaintext)
	if outer == nil {
		t.Fatal("outer reply was not decoded")
	}
	if outer.ID != "g1" || outer.To.String() != "peer@example.org/tablet" {
		t.Fatalf("outer reply = %#v", outer)
	}
	if len(outer.Fallback) != 1 || outer.Fallback[0] != (messaging.TextRange{Start: 0, End: 20}) {
		t.Fatalf("outer fallback = %#v", outer.Fallback)
	}
	ev := testEvent(t, plaintext)
	ev.ReplyTo, ev.ReplyToJID, ev.ReplyFallback = outer.ID, outer.To, outer.Fallback
	if got := ev.WithoutReplyFallback().Body; got != "legacy reply" {
		t.Fatalf("outer fallback cleanup = %q", got)
	}

	// Without an explicit fallback marker, the conventional leading quote is
	// still recognized against the decrypted body.
	el = parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<encrypted xmlns="eu.siacs.conversations.axolotl"><header sid="1"/></encrypted>
		<reply xmlns="urn:xmpp:reply:0" to="me@example.com" id="g1"/>
	</message>`)
	outer = DecodeOuterReply(el, plaintext)
	if outer == nil || len(outer.Fallback) != 1 || outer.Fallback[0].End != 21 {
		t.Fatalf("heuristic outer fallback = %#v", outer)
	}
}

func TestDecodeOuterReplyRequiresValidID(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com"><encrypted xmlns="eu.siacs.conversations.axolotl"/><reply xmlns="urn:xmpp:reply:0" to="me@example.com"/></message>`)
	if outer := DecodeOuterReply(el, "body"); outer != nil {
		t.Fatalf("reply without id accepted: %#v", outer)
	}
	if outer := DecodeOuterReply(el, ""); outer != nil {
		t.Fatalf("empty stanza accepted: %#v", outer)
	}
}
