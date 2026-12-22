package engine

import (
	"context"
	"encoding/xml"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func waitConnected(t *testing.T, e *Engine) {
	t.Helper()
	eventually(t, "engine connection", func() bool { return e.connection() != nil })
}

func TestOutboundTypingIsEphemeralAndUsesChatState(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, store := newTestEngine(conn)
	chat := messaging.DirectChat(peer)
	if err := e.SendTyping(context.Background(), chat, true); err != nil {
		t.Fatalf("offline SendTyping: %v", err)
	}
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	eventually(t, "typing worker start", func() bool {
		e.typingMu.Lock()
		defer e.typingMu.Unlock()
		return e.typingConn == conn
	})
	if err := e.SendTyping(context.Background(), chat, true); err != nil {
		t.Fatal(err)
	}
	select {
	case stanza := <-conn.sent:
		if stanza.Name.Local != "message" || stanza.Attr("to") != peer.String() || stanza.Attr("type") != "chat" ||
			stanza.Child(xmppwire.NSChatStates, "composing") == nil {
			t.Fatalf("typing stanza = %#v", stanza)
		}
		if stanza.Child(xmppwire.NSStanzaID, "origin-id") != nil {
			t.Fatal("typing unexpectedly received a durable origin ID")
		}
	case <-time.After(time.Second):
		t.Fatal("typing stanza was not sent")
	}
	if err := e.SendTyping(context.Background(), chat, false); err != nil {
		t.Fatal(err)
	}
	select {
	case stanza := <-conn.sent:
		if stanza.Child(xmppwire.NSChatStates, "active") == nil {
			t.Fatalf("stop typing stanza = %#v", stanza)
		}
	case <-time.After(time.Second):
		t.Fatal("stop typing was not sent")
	}
	jobs, err := store.ClaimDue(context.Background(), account, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 {
		t.Fatalf("typing entered the durable outbox: %d", len(jobs))
	}
}

func TestInboundTypingDoesNotCreateMessageEvent(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	conn.in <- parseWire(t, `<message from="peer@example.org/phone" to="me@example.com" type="chat"><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	eventually(t, "inbound typing", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.typingEvents) == 1
	})
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.events) != 0 {
		t.Fatalf("typing created durable message events: %d", len(sink.events))
	}
	if ev := sink.typingEvents[0]; ev.Kind != messaging.EventTyping || !ev.Typing || ev.Chat.Peer != peer {
		t.Fatalf("typing event = %#v", ev)
	}
}

func TestInboundBodyWithChatStateDeliversBoth(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	conn.in <- parseWire(t, `<message xmlns="jabber:client" from="peer@example.org/phone" to="me@example.com" type="chat"><body>hello</body><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	eventually(t, "message and typing", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.events) == 1 && len(sink.typingEvents) == 1
	})
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.events[0].Body != "hello" || sink.typingEvents[0].Kind != messaging.EventTyping || !sink.typingEvents[0].Typing {
		t.Fatalf("events = %#v, typing = %#v", sink.events[0], sink.typingEvents[0])
	}
}

func TestRosterPresenceTracksAvailability(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	conn.in <- parseWire(t, `<presence xmlns="jabber:client" from="peer@example.org/phone"><show>away</show><status>lunch</status><priority>5</priority></presence>`)
	eventually(t, "online presence", func() bool {
		return e.Presence(peer).Online
	})
	got := e.Presence(peer)
	if !got.Known || got.Priority != 5 || got.Status != "lunch" || got.Show != "away" {
		t.Fatalf("presence summary = %+v", got)
	}
	conn.in <- parseWire(t, `<presence from="peer@example.org/phone" type="unavailable"/>`)
	eventually(t, "offline presence", func() bool {
		got := e.Presence(peer)
		return got.Known && !got.Online
	})
}

func TestDiscoInfoAdvertisesChatStates(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	conn.in <- parseWire(t, `<iq from="peer@example.org/phone" to="me@example.com/mautrix" type="get" id="disco-1"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`)
	deadline := time.After(time.Second)
	for {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local == "iq" && stanza.Attr("id") == "disco-1" {
				if stanza.Attr("type") != "result" {
					t.Fatalf("disco response type = %q", stanza.Attr("type"))
				}
				query := stanza.Child(xmppwire.NSDiscoInfo, "query")
				if query == nil {
					t.Fatalf("disco response has no query: %#v", stanza)
				}
				found := false
				for _, child := range query.Children {
					if child.Name.Local == "feature" && child.Attr("var") == xmppwire.NSChatStates {
						found = true
					}
				}
				if !found {
					t.Fatalf("chatstates missing from disco: %#v", query)
				}
				return
			}
		case <-deadline:
			t.Fatal("disco response was not sent")
		}
	}
}

func parseWire(t *testing.T, raw string) *xmppwire.Element {
	t.Helper()
	dec := xml.NewDecoder(strings.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		t.Fatal(err)
	}
	start, ok := tok.(xml.StartElement)
	if !ok {
		t.Fatal("expected start element")
	}
	el, err := xmppwire.ParseElement(dec, start)
	if err != nil {
		t.Fatal(err)
	}
	return el
}

func TestTypingCoalescesLatestStateAndClearsOnDisconnect(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	chat := messaging.DirectChat(peer)
	e.startTypingSession(conn)
	if err := e.SendTyping(context.Background(), chat, true); err != nil {
		t.Fatal(err)
	}
	if err := e.SendTyping(context.Background(), chat, false); err != nil {
		t.Fatal(err)
	}
	e.typingMu.Lock()
	pending := e.typingPending[chat.PortalID()]
	count := len(e.typingPending)
	e.typingMu.Unlock()
	if count != 1 || pending.typing {
		t.Fatalf("typing was not coalesced to the latest state: count=%d pending=%+v", count, pending)
	}
	e.endTypingSession(conn)
	e.typingMu.Lock()
	defer e.typingMu.Unlock()
	if len(e.typingPending) != 0 || e.typingConn != nil {
		t.Fatalf("disconnect retained typing state: %+v", e.typingPending)
	}
}

func TestRosterPresenceForwardsTransitionsAndForget(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)

	conn.in <- parseWire(t, `<presence xmlns="jabber:client" from="peer@example.org/phone"><show>away</show><status>lunch</status><priority>5</priority></presence>`)
	eventually(t, "away presence sink event", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rosterPresence) == 1
	})
	sink.mu.Lock()
	first := sink.rosterPresence[0]
	sink.mu.Unlock()
	if first.jid != "peer@example.org" || !first.summary.Known || !first.summary.Online || first.summary.Show != "away" || first.summary.Status != "lunch" {
		t.Fatalf("first presence event = %+v", first)
	}

	// A second resource removed must keep the peer online and must not emit a
	// disconnect transition.
	conn.in <- parseWire(t, `<presence from="peer@example.org/laptop" type="unavailable"/>`)
	conn.in <- parseWire(t, `<presence from="peer@example.org/phone" type="unavailable"/>`)
	eventually(t, "offline presence sink event", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		if len(sink.rosterPresence) < 2 {
			return false
		}
		last := sink.rosterPresence[len(sink.rosterPresence)-1]
		return last.summary.Known && !last.summary.Online
	})

	conn.in <- parseWire(t, `<presence from="peer@example.org/phone"/>`)
	eventually(t, "relogin presence", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		last := sink.rosterPresence[len(sink.rosterPresence)-1]
		return last.summary.Online
	})
	e.forgetPresence(context.Background(), peer)
	eventually(t, "forgotten presence event", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		last := sink.rosterPresence[len(sink.rosterPresence)-1]
		return !last.summary.Known
	})
}

func TestOwnPresenceUpdatesUseAvailableAwayStanza(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)

	e.SetOwnPresence(presence.Options{Show: "away", Status: "from matrix"})
	select {
	case stanza := <-conn.sent:
		if stanza.Name.Local != "presence" || stanza.Attr("type") != "" {
			t.Fatalf("presence stanza = %#v", stanza)
		}
		show := stanza.Child(xmppwire.NSClient, "show")
		status := stanza.Child(xmppwire.NSClient, "status")
		if show == nil || show.Text != "away" || status == nil || status.Text != "from matrix" {
			t.Fatalf("away presence = %#v", stanza)
		}
	case <-time.After(time.Second):
		t.Fatal("away presence was not sent")
	}
	// Repeating the same desired state must not spam the stream.
	e.SetOwnPresence(presence.Options{Show: "away", Status: "from matrix"})
	select {
	case stanza := <-conn.sent:
		t.Fatalf("unchanged presence was resent: %#v", stanza)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestOwnPresenceDesiredStateSurvivesOfflineUntilConnect(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	e.SetOwnPresence(presence.Options{Show: "away", Priority: 3})
	cancel, _ := startEngine(t, e)
	defer cancel()
	waitConnected(t, e)
	select {
	case stanza := <-conn.sent:
		show := stanza.Child(xmppwire.NSClient, "show")
		priority := stanza.Child(xmppwire.NSClient, "priority")
		if show == nil || show.Text != "away" || priority == nil || priority.Text != "3" {
			t.Fatalf("desired presence = %#v", stanza)
		}
	case <-time.After(time.Second):
		t.Fatal("desired presence was not applied after connect")
	}
}
