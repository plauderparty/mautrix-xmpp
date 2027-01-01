package xmppwire

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"mellium.im/xmlstream"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func parseXML(t *testing.T, input string) *Element {
	t.Helper()
	dec := xml.NewDecoder(strings.NewReader(input))
	for {
		token, err := dec.Token()
		if err != nil {
			t.Fatalf("parse input: %v", err)
		}
		if start, ok := token.(xml.StartElement); ok {
			el, err := ParseElement(dec, start)
			if err != nil {
				t.Fatalf("ParseElement: %v", err)
			}
			return el
		}
	}
}

func directOpts() DecodeOptions {
	return DecodeOptions{
		Account: identity.MustParseJID("me@example.com"),
		Chat:    messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		Now:     time.Unix(1700000000, 0).UTC(),
	}
}

func TestDecodeDirectMessageWithExtensions(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat" id="raw-1">
		<body>Hello</body>
		<origin-id xmlns="urn:xmpp:sid:0" id="origin-1"/>
		<stanza-id xmlns="urn:xmpp:sid:0" by="me@example.com" id="stanza-1"/>
		<reply xmlns="urn:xmpp:reply:0" to="peer@example.org" id="earlier"/>
		<markable xmlns="urn:xmpp:chat-markers:0"/>
		<request xmlns="urn:xmpp:receipts"/>
		<x xmlns="jabber:x:oob" filename="photo.png"><url>https://files.example.org/photo.png</url></x>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.Kind != messaging.EventMessage || ev.Body != "Hello" || ev.ReplyTo != "earlier" {
		t.Fatalf("unexpected event: %#v", ev)
	}
	if ev.OriginID != "origin-1" || len(ev.StanzaIDs) != 1 || ev.StanzaIDs[0].ID != "stanza-1" {
		t.Fatalf("IDs not decoded: %#v", ev)
	}
	if !ev.Markable || !ev.ReceiptRequested || len(ev.Attachments) != 1 {
		t.Fatalf("extensions not decoded: %#v", ev)
	}
	if got := ev.SenderKey(); got != "peer@example.org" {
		t.Fatalf("sender key = %q", got)
	}
	if got := ev.Attachments[0].URL; got != "https://files.example.org/photo.png" {
		t.Fatalf("attachment URL = %q", got)
	}
}

func TestDecodeAttachmentWithoutBody(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com">
		<x xmlns="jabber:x:oob"><url>https://files.example.org/photo.png</url></x>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.Body != "" || len(ev.Attachments) != 1 || ev.Attachments[0].Filename != "photo.png" {
		t.Fatalf("attachment-only event = %#v", ev)
	}
}

func TestDecodeCarbonSharesIdentifiers(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="me@example.com" to="me@example.com/phone">
		<received xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0">
			<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat" id="raw-1">
				<body>Hello</body><origin-id xmlns="urn:xmpp:sid:0" id="origin-1"/>
			</message>
		</forwarded></received>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if !ev.IsCarbon || ev.Body != "Hello" || ev.OriginID != "origin-1" {
		t.Fatalf("unexpected carbon event: %#v", ev)
	}
}

func TestDecodeMAMResult(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="me@example.com" to="me@example.com">
		<result xmlns="urn:xmpp:mam:2" queryid="q1" id="archive-1"><forwarded xmlns="urn:xmpp:forward:0">
			<delay xmlns="urn:xmpp:delay" stamp="2023-11-14T22:13:20Z"/>
			<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat">
				<body>Archived</body><stanza-id xmlns="urn:xmpp:sid:0" by="me@example.com" id="stanza-1"/>
			</message>
		</forwarded></result>
	</message>`)
	opts := directOpts()
	opts.MAM = &MAMContext{QueryID: "q1", Archive: identity.MustParseJID("me@example.com")}
	ev, err := DecodeMessage(el, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !ev.IsMAM || ev.ArchiveID != "archive-1" || ev.Body != "Archived" {
		t.Fatalf("unexpected MAM event: %#v", ev)
	}
	if got, want := ev.Timestamp, time.Unix(1700000000, 0).UTC(); !got.Equal(want) {
		t.Fatalf("timestamp = %v, want %v", got, want)
	}
}

func TestDecodeEditsRetractionsAndReactions(t *testing.T) {
	tests := []struct {
		xml  string
		kind messaging.EventKind
		body string
	}{
		{`<message from="peer@example.org" to="me@example.com"><body>new</body><replace xmlns="urn:xmpp:message-correct:0" id="m1"/></message>`, messaging.EventEdit, "new"},
		{`<message from="peer@example.org" to="me@example.com"><retract xmlns="urn:xmpp:message-retract:1" id="m1"/><body fallback="true">gone</body><fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:message-retract:1"/></message>`, messaging.EventRetraction, ""},
		{`<message from="peer@example.org" to="me@example.com"><reactions xmlns="urn:xmpp:reactions:0" id="m1"><reaction>👍</reaction><reaction>🎉</reaction></reactions></message>`, messaging.EventReactions, ""},
	}
	for _, tc := range tests {
		ev, err := DecodeMessage(parseXML(t, tc.xml), directOpts())
		if err != nil {
			t.Fatalf("%s: %v", tc.kind, err)
		}
		if ev.Kind != tc.kind || ev.Body != tc.body {
			t.Errorf("%s: got kind=%q body=%q", tc.kind, ev.Kind, ev.Body)
		}
	}
}

func TestDecodeReceiptAndMarker(t *testing.T) {
	receipt, err := DecodeMessage(parseXML(t, `<message from="peer@example.org" to="me@example.com"><received xmlns="urn:xmpp:receipts" id="m1"/></message>`), directOpts())
	if err != nil || receipt.Kind != messaging.EventReceipt || receipt.ReceiptFor != "m1" {
		t.Fatalf("receipt = %#v, %v", receipt, err)
	}
	marker, err := DecodeMessage(parseXML(t, `<message from="peer@example.org" to="me@example.com"><displayed xmlns="urn:xmpp:chat-markers:0" id="m2"/></message>`), directOpts())
	if err != nil || marker.Kind != messaging.EventReadMarker || marker.ReceiptFor != "m2" {
		t.Fatalf("marker = %#v, %v", marker, err)
	}
}

func TestDecodeTyping(t *testing.T) {
	el := parseXML(t, `<message from="peer@example.org" to="me@example.com"><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil || ev.Kind != messaging.EventTyping || !ev.Typing {
		t.Fatalf("typing = %#v, %v", ev, err)
	}
}

func TestDecodeEncryptedMessageDoesNotBridgeFallbackBody(t *testing.T) {
	el := parseXML(t, `<message from="peer@example.org" to="me@example.com">
		<body>OMEMO encrypted message</body>
		<encrypted xmlns="urn:xmpp:omemo:2"><payload>secret</payload></encrypted>
		<markable xmlns="urn:xmpp:chat-markers:0"/>
		<request xmlns="urn:xmpp:receipts"/>
	</message>`)
	ev, err := DecodeMessage(el, directOpts())
	if err != nil {
		t.Fatal(err)
	}
	if ev.Body != "" || len(ev.Unsupported) != 1 || !strings.HasPrefix(ev.Unsupported[0], "encrypted:") {
		t.Fatalf("encrypted body leaked or marker missing: %#v", ev)
	}
	if !ev.Markable || !ev.ReceiptRequested {
		t.Fatalf("outer receipt/marker hints were lost on encrypted message: %#v", ev)
	}
}

func TestGroupOccupantRealJIDPolicy(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.org")
	input := `<message xmlns="jabber:client" from="room@conference.example.org/alice" type="groupchat">
		<body>hi</body><x xmlns="http://jabber.org/protocol/muc#user"><item id="occ-1" nick="Alice" jid="alice@example.org/phone"/></x>
	</message>`
	opts := DecodeOptions{Account: identity.MustParseJID("me@example.com"), Chat: messaging.GroupChat(room), Now: time.Now()}
	hidden, err := DecodeMessage(parseXML(t, input), opts)
	if err != nil {
		t.Fatal(err)
	}
	if !hidden.Sender.IsZero() || hidden.DisclosedRealJID != nil || hidden.OccupantID != "alice" {
		t.Fatalf("message-supplied identity was trusted: %#v", hidden)
	}

}

func TestBuildMessageRoundTrip(t *testing.T) {
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: identity.MustParseJID("me@example.com"),
		Chat:     messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		OriginID: "origin-1", Sender: identity.MustParseJID("me@example.com"),
		Body: "hello", Markable: true, ReceiptRequested: true,
	}
	el, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	if el.Attr("to") != "peer@example.org" || el.Attr("type") != "chat" || el.Attr("id") != "origin-1" {
		t.Fatalf("unexpected stanza attrs: %#v", el.Attrs)
	}
	if el.Child(NSClient, "body") == nil || el.Child(NSChatStates, "composing") != nil {
		t.Fatalf("unexpected children: %#v", el.Children)
	}
	if el.Child(NSMarkers, "markable") == nil || el.Child(NSReceipts, "request") == nil {
		t.Fatalf("missing outer receipt/marker hints: %#v", el.Children)
	}
}

func TestBuildReactionsAndRetraction(t *testing.T) {
	ev := &messaging.Event{
		Kind: messaging.EventReactions, Account: identity.MustParseJID("me@example.com"),
		Chat:     messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		OriginID: "origin-2", Sender: identity.MustParseJID("me@example.com"),
		ReactsTo: "m1", Reactions: []string{"👍"},
	}
	el, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	reactions := el.Child(NSReactions, "reactions")
	if reactions == nil || reactions.Attr("id") != "m1" || len(reactions.ChildrenNamed(NSReactions, "reaction")) != 1 {
		t.Fatalf("bad reactions stanza: %#v", reactions)
	}

	retract := *ev
	retract.Kind, retract.Retracts = messaging.EventRetraction, "m1"
	el, err = BuildMessage(&retract)
	if err != nil {
		t.Fatal(err)
	}
	if el.Child(NSRetract1, "retract") == nil {
		t.Fatal("retraction element missing")
	}
}

func TestMAMFinAndQuery(t *testing.T) {
	fin, ok := DecodeMAMFin(parseXML(t, `<iq type="result" id="q1" from="me@example.com"><fin xmlns="urn:xmpp:mam:2" complete="true"><set xmlns="http://jabber.org/protocol/rsm"><first>a</first><last>b</last><count>2</count></set></fin></iq>`))
	if !ok || !fin.Complete || fin.QueryID != "" || fin.First != "a" || fin.Last != "b" || fin.Count != 2 {
		t.Fatalf("fin = %#v, %v", fin, ok)
	}
	query := BuildMAMQueryPage("q1", "", "peer@example.org", nil, "cursor", 50)
	if query.Child(NSMAM, "query") == nil {
		t.Fatal("MAM query missing")
	}
}

func TestParseElementLimits(t *testing.T) {
	deep := `<message xmlns="jabber:client">` + strings.Repeat("<a>", MaxDepth+1) + strings.Repeat("</a>", MaxDepth+1) + `</message>`
	dec := xml.NewDecoder(strings.NewReader(deep))
	for {
		token, err := dec.Token()
		if err != nil {
			t.Fatal(err)
		}
		if start, ok := token.(xml.StartElement); ok {
			if _, err := ParseElement(dec, start); !errors.Is(err, ErrTooLarge) {
				t.Fatalf("deep input error = %v, want ErrTooLarge", err)
			}
			return
		}
	}
}

func TestParseElementNodeAndAttributeLimits(t *testing.T) {
	for name, input := range map[string]string{
		"nodes": `<message xmlns="jabber:client">` + strings.Repeat("<a/>", MaxNodes) + `</message>`,
		"attrs": func() string {
			var b strings.Builder
			b.WriteString(`<message xmlns="jabber:client"`)
			for i := 0; i < MaxAttributes; i++ {
				b.WriteString(fmt.Sprintf(` a%d="x"`, i))
			}
			b.WriteString(`/>`)
			return b.String()
		}(),
	} {
		dec := xml.NewDecoder(strings.NewReader(input))
		for {
			token, err := dec.Token()
			if err != nil {
				t.Fatal(err)
			}
			if start, ok := token.(xml.StartElement); ok {
				if _, err := ParseElement(dec, start); !errors.Is(err, ErrTooLarge) {
					t.Fatalf("%s input error = %v, want ErrTooLarge", name, err)
				}
				break
			}
		}
	}
}

func TestMalformedSenderRejected(t *testing.T) {
	el := parseXML(t, `<message from="not a jid"><body>x</body></message>`)
	if _, err := DecodeMessage(el, directOpts()); err == nil {
		t.Fatal("malformed sender accepted")
	}
}

func TestDecodeMUCSubject(t *testing.T) {
	room := identity.MustParseJID("room@conference.example.org")
	gotRoom, subject, ok, err := DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org" type="groupchat"><subject>Planning</subject></message>`))
	if err != nil || !ok || !gotRoom.EqualBare(room) || subject != "Planning" {
		t.Fatalf("subject = %q, %v, %v", subject, ok, err)
	}
	_, subject, ok, err = DecodeMUCSubject(parseXML(t, `<message from="room@conference.example.org" type="groupchat"><subject></subject></message>`))
	if err != nil || !ok || subject != "" {
		t.Fatalf("cleared subject = %q, %v, %v", subject, ok, err)
	}
}

func TestTokenReaderEmitsStartBeforeContent(t *testing.T) {
	root := New(NSClient, "message").SetAttr("id", "m1")
	body := New(NSClient, "body")
	body.Text = "hello"
	root.Add(body)
	reader := NewTokenReader(root)
	first, err := reader.Token()
	if err != nil {
		t.Fatal(err)
	}
	start, ok := first.(xml.StartElement)
	if !ok || start.Name.Local != "message" || start.Name.Space != NSClient {
		t.Fatalf("first token = %#v, want message start element", first)
	}
	var encoded bytes.Buffer
	encoder := xml.NewEncoder(&encoded)
	// Serialize the full tree and prove that an external decoder accepts it.
	if _, err := xmlstream.Copy(encoder, NewTokenReader(root)); err != nil {
		t.Fatal(err)
	}
	if err := encoder.Flush(); err != nil {
		t.Fatal(err)
	}
	decoder := xml.NewDecoder(bytes.NewReader(encoded.Bytes()))
	tok, err := decoder.Token()
	if err != nil {
		t.Fatal(err)
	}
	parsedStart, ok := tok.(xml.StartElement)
	if !ok {
		t.Fatalf("encoded root token = %#v", tok)
	}
	parsed, err := ParseElement(decoder, parsedStart)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Attr("id") != "m1" || parsed.Child(NSClient, "body") == nil || parsed.Child(NSClient, "body").Text != "hello" {
		t.Fatalf("round-tripped element = %#v", parsed)
	}
}

func TestParseElementReaderAcceptsSelfClosingAndNestedElements(t *testing.T) {
	for _, input := range []string{
		`<iq xmlns='jabber:client' type='result' id='one'/>`,
		`<message xmlns='jabber:client' id='two'><body>hello</body></message>`,
	} {
		decoder := xml.NewDecoder(strings.NewReader(input))
		tok, err := decoder.Token()
		if err != nil {
			t.Fatal(err)
		}
		start := tok.(xml.StartElement)
		el, err := ParseElementReader(decoder, start)
		if err != nil {
			t.Fatalf("ParseElementReader(%s): %v", input, err)
		}
		if el.Name.Local != start.Name.Local || el.Attr("id") == "" {
			t.Fatalf("parsed element = %#v", el)
		}
	}
}

func TestTokenReaderPreservesParsedMixedContentOrder(t *testing.T) {
	element := parseXML(t, `<message xmlns="jabber:client"><body>before<b>inside</b>after</body></message>`)
	reader := NewTokenReader(element)
	var tokens []xml.Token
	for {
		token, err := reader.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, token)
	}
	var textOrder []string
	inBody := false
	for _, token := range tokens {
		switch value := token.(type) {
		case xml.StartElement:
			if value.Name.Local == "body" {
				inBody = true
			}
		case xml.EndElement:
			if value.Name.Local == "body" {
				inBody = false
			}
		case xml.CharData:
			if inBody {
				textOrder = append(textOrder, string(value))
			}
		}
	}
	if got := strings.Join(textOrder, "|"); got != "before|inside|after" {
		t.Fatalf("mixed content order = %q, want before|inside|after", got)
	}
}

func TestBuildEncryptedMessagesRequestOuterReceipts(t *testing.T) {
	account := identity.MustParseJID("me@example.com")
	peer := identity.MustParseJID("peer@example.org")
	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account,
		Chat:     messaging.DirectChat(peer),
		OriginID: "origin-omemo", Sender: account,
		Body: "secret", Markable: true, ReceiptRequested: true,
	}
	omemo2, err := BuildOMEMO2Message(event, 1, []OMEMO2Key{{JID: peer.String(), Device: 7, Data: []byte("key")}}, []byte("payload"), true)
	if err != nil {
		t.Fatalf("BuildOMEMO2Message: %v", err)
	}
	if omemo2.Child(NSMarkers, "markable") == nil || omemo2.Child(NSReceipts, "request") == nil {
		t.Fatalf("OMEMO 2 stanza lacks outer receipt/marker hints: %#v", omemo2.Children)
	}
	legacy, err := BuildLegacyMessage(event, 1, make([]byte, 12), []LegacyKey{{Device: 7, Data: []byte("key")}}, []byte("payload"), true)
	if err != nil {
		t.Fatalf("BuildLegacyMessage: %v", err)
	}
	if legacy.Child(NSMarkers, "markable") == nil || legacy.Child(NSReceipts, "request") == nil {
		t.Fatalf("legacy OMEMO stanza lacks outer receipt/marker hints: %#v", legacy.Children)
	}
	if inner, err := BuildMessageContent(event); err != nil {
		t.Fatal(err)
	} else if inner.Child(NSMarkers, "markable") != nil || inner.Child(NSReceipts, "request") != nil {
		t.Fatalf("inner SCE content duplicated outer hints: %#v", inner.Children)
	}
}

func TestBuildMessageEditReferencesSenderAssignedID(t *testing.T) {
	ev := &messaging.Event{
		Kind: messaging.EventEdit, Account: identity.MustParseJID("me@example.com"),
		Chat:     messaging.DirectChat(identity.MustParseJID("peer@example.org")),
		OriginID: "edit-origin-1", Sender: identity.MustParseJID("me@example.com"),
		Replaces: "original-sender-id", Body: "corrected body",
	}
	stanza, err := BuildMessage(ev)
	if err != nil {
		t.Fatal(err)
	}
	if stanza.Attr("id") != "edit-origin-1" {
		t.Fatalf("correction stanza id = %q", stanza.Attr("id"))
	}
	replace := stanza.Child(NSCorrection, "replace")
	if replace == nil || replace.Attr("id") != "original-sender-id" {
		t.Fatalf("correction target = %#v", replace)
	}
	if stanza.Child(NSClient, "body") == nil {
		t.Fatal("correction body missing")
	}
	if fallback := stanza.Child(NSFallback, "fallback"); fallback == nil || fallback.Attr("for") != NSCorrection {
		t.Fatalf("correction fallback = %#v", fallback)
	}
}

func TestDecodeOuterCorrection(t *testing.T) {
	el := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>fallback</body>
		<encrypted xmlns="urn:xmpp:omemo:2"></encrypted>
		<replace xmlns="urn:xmpp:message-correct:0" id="sender-origin"/>
	</message>`)
	if got := DecodeOuterCorrection(el); got != "sender-origin" {
		t.Fatalf("outer correction target = %q", got)
	}
	if got := DecodeOuterCorrection(parseXML(t, `<message xmlns="jabber:client"/>`)); got != "" {
		t.Fatalf("missing correction decoded as %q", got)
	}
	mixed := parseXML(t, `<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<retract xmlns="urn:xmpp:message-retract:1" id="retract-target"/>
		<replace xmlns="urn:xmpp:message-correct:0" id="edit-target"/>
	</message>`)
	if got := DecodeOuterCorrection(mixed); got != "" {
		t.Fatalf("retraction with correction fallback decoded as edit %q", got)
	}
}
