package messaging

import (
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func baseMessage() Event {
	return Event{
		Kind:      EventMessage,
		Account:   identity.MustParseJID("me@example.com"),
		Chat:      DirectChat(identity.MustParseJID("peer@example.org")),
		Sender:    identity.MustParseJID("peer@example.org"),
		Timestamp: time.Unix(1700000000, 0).UTC(),
		Body:      "hello",
	}
}

func TestEventValidation(t *testing.T) {
	valid := []Event{
		baseMessage(),
		func() Event {
			e := baseMessage()
			e.Kind, e.Replaces, e.Body = EventEdit, "m1", "fixed"
			return e
		}(),
		func() Event {
			e := baseMessage()
			e.Kind, e.Retracts = EventRetraction, "m1"
			return e
		}(),
		func() Event {
			e := baseMessage()
			e.Kind, e.ReactsTo, e.Reactions = EventReactions, "m1", []string{"👍", "🎉"}
			return e
		}(),
	}
	for i, e := range valid {
		if err := e.Validate(); err != nil {
			t.Errorf("case %d: %v", i, err)
		}
	}

	invalid := []Event{
		{},
		func() Event { e := baseMessage(); e.Body = ""; return e }(),
		func() Event { e := baseMessage(); e.Kind = EventEdit; e.Replaces = "m1"; e.Body = ""; return e }(),
		func() Event { e := baseMessage(); e.Kind = EventRetraction; return e }(),
		func() Event { e := baseMessage(); e.Body = strings.Repeat("x", MaxBodyBytes+1); return e }(),
		func() Event { e := baseMessage(); e.Kind = "surprise"; return e }(),
	}
	for i, e := range invalid {
		if err := e.Validate(); err == nil {
			t.Errorf("invalid case %d accepted", i)
		}
	}
}

func TestDedupKeysMatchAcrossCarbonCopies(t *testing.T) {
	direct := baseMessage()
	direct.OriginID = "origin-1"
	direct.StanzaIDs = []StanzaID{{By: "example.com", ID: "s-1"}}

	carbon := direct
	carbon.IsCarbon = true
	carbon.Timestamp = direct.Timestamp.Add(time.Hour)

	if got, want := len(carbon.DedupKeys()), 2; got != want {
		t.Fatalf("got %d dedup keys, want %d", got, want)
	}
	for _, key := range direct.DedupKeys() {
		found := false
		for _, other := range carbon.DedupKeys() {
			found = found || key == other
		}
		if !found {
			t.Fatalf("carbon did not share key %q", key)
		}
	}
}

func TestDedupKeysAreScopedBySenderAndChat(t *testing.T) {
	a := baseMessage()
	a.OriginID = "same"
	a.Chat = DirectChat(identity.MustParseJID("one@example.org"))
	b := a
	b.Sender = identity.MustParseJID("second@example.org")
	c := a
	c.Chat = DirectChat(identity.MustParseJID("two@example.org"))

	keys := map[string]bool{}
	for _, e := range []Event{a, b, c} {
		k := e.DedupKeys()[0]
		if keys[k] {
			t.Fatalf("origin ID collided across sender/chat: %q", k)
		}
		keys[k] = true
	}
}

func TestNoContentBasedDeduplication(t *testing.T) {
	a, b := baseMessage(), baseMessage()
	if len(a.DedupKeys()) != 0 || len(b.DedupKeys()) != 0 {
		t.Fatal("messages without protocol IDs must not be deduplicated by content")
	}
}

func TestPrimaryIDPrefersArchiveThenStanzaThenOrigin(t *testing.T) {
	e := baseMessage()
	e.OriginID = "o"
	e.StanzaIDs = []StanzaID{{By: "example.org", ID: "s"}}
	e.ArchiveID = "a"

	if key, ok := e.PrimaryIDKey(); !ok || !strings.Contains(key, "archive\x00a") {
		t.Fatalf("got %q, %v", key, ok)
	}
	e.ArchiveID = ""
	if key, _ := e.PrimaryIDKey(); !strings.Contains(key, "stanza\x00example.org\x00s") {
		t.Fatalf("got %q", key)
	}
	e.StanzaIDs = nil
	if key, _ := e.PrimaryIDKey(); !strings.Contains(key, "origin\x00") {
		t.Fatalf("got %q", key)
	}
	if _, ok := (&Event{}).PrimaryIDKey(); ok {
		t.Fatal("empty event must not have a primary ID")
	}
}

func TestPortalIDs(t *testing.T) {
	peer := identity.MustParseJID("Peer@Example.org/phone")
	if got := DirectChat(peer).PortalID(); got != "dm:peer@example.org" {
		t.Fatalf("direct portal ID = %q", got)
	}
	if got := GroupChat(peer).PortalID(); got != "muc:peer@example.org" {
		t.Fatalf("group portal ID = %q", got)
	}
	if DirectChat(peer) == GroupChat(peer) {
		t.Fatal("direct and group chats must not compare equal")
	}
}
