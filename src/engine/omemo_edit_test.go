package engine

import (
	"testing"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestApplyOuterCorrectionMetadata(t *testing.T) {
	outer, err := xmppwire.ParseXML([]byte(`<message xmlns="jabber:client" from="peer@example.org" to="me@example.com" type="chat">
		<body>fallback</body><encrypted xmlns="urn:xmpp:omemo:2"></encrypted>
		<replace xmlns="urn:xmpp:message-correct:0" id="sender-origin"/>
	</message>`))
	if err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Body: "corrected body",
		ReplyTo: "stale-reply", ReplyToJID: identity.MustParseJID("peer@example.org"),
		ReplyFallback: []messaging.TextRange{{Start: 0, End: 3}},
	}
	applyOuterCorrectionMetadata(ev, outer)
	if ev.Kind != messaging.EventEdit || ev.Replaces != "sender-origin" || ev.Body != "corrected body" {
		t.Fatalf("outer correction result = %#v", ev)
	}
	if ev.ReplyTo != "" || ev.ReplyToJID != (identity.JID{}) || ev.ReplyFallback != nil {
		t.Fatalf("reply metadata survived correction: %#v", ev)
	}

	// Authenticated inner correction metadata must win over outer metadata.
	inner := &messaging.Event{Kind: messaging.EventEdit, Replaces: "inner-origin", Body: "authenticated"}
	applyOuterCorrectionMetadata(inner, outer)
	if inner.Kind != messaging.EventEdit || inner.Replaces != "inner-origin" {
		t.Fatalf("inner correction was overwritten: %#v", inner)
	}

	// An empty decrypted body cannot become a valid edit.
	empty := &messaging.Event{Kind: messaging.EventMessage}
	applyOuterCorrectionMetadata(empty, outer)
	if empty.Kind != messaging.EventMessage || empty.Replaces != "" {
		t.Fatalf("empty body became edit: %#v", empty)
	}
}
