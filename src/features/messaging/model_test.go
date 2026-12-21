package messaging

import (
	"encoding/json"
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

func TestReactionRemoveFlagRoundTrip(t *testing.T) {
	ev := baseMessage()
	ev.Kind, ev.ReactsTo, ev.Reactions, ev.ReactionRemove = EventReactions, "m1", nil, true
	if err := ev.Validate(); err != nil {
		t.Fatalf("valid reaction removal rejected: %v", err)
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Event
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.ReactionRemove || decoded.Kind != EventReactions || decoded.ReactsTo != "m1" {
		t.Fatalf("decoded reaction removal = %#v", decoded)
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
	// RemoteID is a derived bridge hash, not a protocol identifier. It must
	// not resurrect content-based deduplication when no stable ID exists.
	a.RemoteID, b.RemoteID = "derived-a", "derived-b"
	if len(a.DedupKeys()) != 0 || len(b.DedupKeys()) != 0 {
		t.Fatal("derived remote IDs must not be deduplication keys")
	}
}

func TestRawStanzaIDDeduplicatesCopiesScopedBySender(t *testing.T) {
	direct := baseMessage()
	direct.RawID = "raw-1"
	carbon := direct
	carbon.IsCarbon = true
	keys := direct.DedupKeys()
	if len(keys) != 1 || len(carbon.DedupKeys()) != 1 || keys[0] != carbon.DedupKeys()[0] {
		t.Fatalf("direct and carbon must share one raw-id dedup key: %v vs %v", keys, carbon.DedupKeys())
	}
	if strings.Contains(keys[0], "remote") || !strings.Contains(keys[0], "raw:"+direct.SenderKey()+":raw-1") {
		t.Fatalf("raw dedup key is not sender-scoped: %q", keys[0])
	}

	otherSender := direct
	otherSender.Sender = identity.MustParseJID("other@example.org")
	otherChat := direct
	otherChat.Chat = DirectChat(identity.MustParseJID("other@example.org"))
	if otherSender.DedupKeys()[0] == keys[0] || otherChat.DedupKeys()[0] == keys[0] {
		t.Fatal("raw-id dedup key collided across sender or chat")
	}

	// A stronger stable identifier supersedes the raw stanza ID.
	direct.OriginID = "origin-1"
	if got := direct.DedupKeys(); len(got) != 1 || got[0] == keys[0] || !strings.Contains(got[0], "origin:") {
		t.Fatalf("origin ID did not supersede raw stanza ID: %v", got)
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

func TestReplyValidationAndFallbackStripping(t *testing.T) {
	ev := baseMessage()
	ev.ReplyTo = "target-1"
	ev.ReplyToJID = identity.MustParseJID("peer@example.org/resource")
	ev.ReplyFallback = []TextRange{{Start: 0, End: 5}}
	if err := ev.Validate(); err != nil {
		t.Fatalf("valid reply rejected: %v", err)
	}
	for name, mutate := range map[string]func(*Event){
		"author without id":      func(e *Event) { e.ReplyTo = "" },
		"invalid author":         func(e *Event) { e.ReplyToJID = identity.JID{Local: "bad", Domain: "invalid domain"} },
		"fallback without reply": func(e *Event) { e.ReplyTo, e.ReplyToJID = "", identity.JID{} },
		"reversed range":         func(e *Event) { e.ReplyFallback = []TextRange{{Start: 3, End: 2}} },
		"range past body":        func(e *Event) { e.ReplyFallback = []TextRange{{Start: 0, End: 50}} },
		"overlapping ranges":     func(e *Event) { e.ReplyFallback = []TextRange{{Start: 0, End: 4}, {Start: 2, End: 5}} },
	} {
		bad := ev
		mutate(&bad)
		if err := bad.Validate(); err == nil {
			t.Errorf("%s: invalid reply accepted", name)
		}
	}

	ev = baseMessage()
	ev.Body = "> old text\nreply"
	ev.ReplyTo = "target-1"
	ev.ReplyFallback = []TextRange{{Start: 0, End: 11}}
	cleaned := ev.WithoutReplyFallback()
	if cleaned.Body != "reply" {
		t.Fatalf("cleaned body = %q", cleaned.Body)
	}
	if len(cleaned.ReplyFallback) != 0 || ev.Body != "> old text\nreply" {
		t.Fatalf("fallback state was not isolated: %#v / %q", cleaned.ReplyFallback, ev.Body)
	}
}
