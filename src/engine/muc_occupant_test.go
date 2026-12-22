package engine

import (
	"context"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func mucPresenceWithOccupantID(room, nick, typ, aff, role string, codes []string, occupantID string) *xmppwire.Element {
	p := mucPresence(room, nick, typ, aff, role, "", codes...)
	// A nick change carries the target nick in the item; keep the resource
	// authoritative for the fallback identity in these tests.
	if occupantID != "" {
		p.Add(xmppwire.New(xmppwire.NSOccupantID, "occupant-id").SetAttr("id", occupantID))
	}
	return p
}

func putRoomOccupantIDCapability(e *Engine, room identity.JID, supported bool) {
	features := []capabilities.Feature{}
	if supported {
		features = append(features, capabilities.OccupantID)
	}
	now := e.cfg.Now().UTC()
	e.caps.Put(capabilities.Set{
		Entity: room.String(), Features: features, Source: "disco#info",
		Observed: now, ExpiresAt: now.Add(time.Hour),
	})
}

func TestMUCUsesStableOccupantIDAcrossNickChange(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	room := identity.MustParseJID("room@conference.example.org")
	putRoomOccupantIDCapability(e, room, true)

	joinDone := make(chan error, 1)
	go func() { joinDone <- e.JoinMUC(context.Background(), room, "me") }()
	awaitJoinPresence(t, conn, room)
	conn.in <- mucPresenceWithOccupantID(room.String(), "me", "", "owner", "moderator", []string{"110"}, "self-stable")
	if err := <-joinDone; err != nil {
		t.Fatal(err)
	}

	conn.in <- mucPresenceWithOccupantID(room.String(), "alice", "", "member", "participant", nil, "alice-stable")
	eventually(t, "alice joins", func() bool { return sink.groupCount() == 1 })
	sink.mu.Lock()
	joined := *sink.groupPresences[0]
	sink.mu.Unlock()
	if joined.Occupant.ID != "alice-stable" || joined.Occupant.Nick != "alice" || joined.Action != groups.PresenceJoin {
		t.Fatalf("alice presence = %#v", joined)
	}

	// XEP-0045 announces a nickname change with status 303. The stable
	// XEP-0421 id must prevent a Matrix leave/join cycle.
	conn.in <- mucPresenceWithOccupantID(room.String(), "alice", "unavailable", "member", "participant", []string{"303"}, "alice-stable")
	time.Sleep(10 * time.Millisecond)
	if got := sink.groupCount(); got != 1 {
		t.Fatalf("nick-change unavailable produced %d group events", got)
	}
	conn.in <- mucPresenceWithOccupantID(room.String(), "alice2", "", "member", "participant", nil, "alice-stable")
	eventually(t, "alice rename", func() bool { return sink.groupCount() == 2 })
	sink.mu.Lock()
	renamed := *sink.groupPresences[1]
	sink.mu.Unlock()
	if renamed.Action != groups.PresenceUpdate || renamed.Occupant.ID != "alice-stable" || renamed.Occupant.Nick != "alice2" {
		t.Fatalf("renamed presence = %#v", renamed)
	}

	msg := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", "room@conference.example.org/alice2").
		SetAttr("to", "me@example.com").
		SetAttr("type", "groupchat")
	msg.Add(xmppwire.WithText(xmppwire.NSClient, "body", "hello"))
	msg.Add(xmppwire.New(xmppwire.NSOccupantID, "occupant-id").SetAttr("id", "alice-stable"))
	conn.in <- msg
	eventually(t, "group message", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	got := *sink.events[0]
	sink.mu.Unlock()
	if got.OccupantID != "alice-stable" || got.OccupantNick != "alice2" {
		t.Fatalf("group message occupant = %#v", got)
	}

	pm := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", "room@conference.example.org/alice2").
		SetAttr("to", "me@example.com").
		SetAttr("type", "chat")
	pm.Add(xmppwire.WithText(xmppwire.NSClient, "body", "private"))
	pm.Add(xmppwire.New(xmppwire.NSOccupantID, "occupant-id").SetAttr("id", "alice-stable"))
	conn.in <- pm
	eventually(t, "private message", func() bool { return sink.count() == 2 })
	sink.mu.Lock()
	got = *sink.events[1]
	sink.mu.Unlock()
	if got.Chat.Kind != messaging.ChatPM || got.Chat.OccupantID != "alice-stable" || got.OccupantID != "alice-stable" {
		t.Fatalf("private message chat = %#v", got.Chat)
	}
}

func TestMUCLateOccupantIDCapabilityRekeysRoster(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	room := identity.MustParseJID("room@conference.example.org")

	joinDone := make(chan error, 1)
	go func() { joinDone <- e.JoinMUC(context.Background(), room, "me") }()
	awaitJoinPresence(t, conn, room)
	// Capability evidence is not available yet, so the raw XEP-0421 id must
	// not be trusted even though the presence carries it.
	conn.in <- mucPresenceWithOccupantID(room.String(), "me", "", "owner", "moderator", []string{"110"}, "self-stable")
	if err := <-joinDone; err != nil {
		t.Fatal(err)
	}
	conn.in <- mucPresenceWithOccupantID(room.String(), "alice", "", "member", "participant", nil, "alice-stable")
	eventually(t, "fallback join", func() bool { return sink.groupCount() == 1 })
	sink.mu.Lock()
	fallback := *sink.groupPresences[0]
	sink.mu.Unlock()
	if fallback.Occupant.ID != "alice" {
		t.Fatalf("untrusted occupant id used before capability: %#v", fallback.Occupant)
	}

	putRoomOccupantIDCapability(e, room, true)
	e.reconcileMUCOccupantIDs(context.Background(), room)
	eventually(t, "identity migration", func() bool { return sink.groupCount() == 3 })
	sink.mu.Lock()
	left := *sink.groupPresences[1]
	migrated := *sink.groupPresences[2]
	sink.mu.Unlock()
	if left.Action != groups.PresenceLeave || left.Occupant.ID != "alice" {
		t.Fatalf("fallback leave = %#v", left)
	}
	if migrated.Action != groups.PresenceUpdate || migrated.Occupant.ID != "alice-stable" || migrated.Occupant.Nick != "alice" {
		t.Fatalf("stable update = %#v", migrated)
	}
}

func awaitJoinPresence(t *testing.T, conn *fakeConn, room identity.JID) {
	t.Helper()
	eventually(t, "MUC join presence", func() bool {
		select {
		case stanza := <-conn.sent:
			return stanza.Name.Local == "presence" && stanza.Attr("to") == room.String()+"/me"
		default:
			return false
		}
	})
}
