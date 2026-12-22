package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type historyRecord struct {
	id     string
	from   string
	to     string
	body   string
	origin string
}

type archiveServer struct {
	mu      sync.Mutex
	records []historyRecord
	queries []string
	maxPage int
	conn    *fakeConn
}

func newArchiveServer(conn *fakeConn, records []historyRecord) *archiveServer {
	s := &archiveServer{records: records, conn: conn}
	conn.onSend = s.onSend
	return s
}

func (s *archiveServer) onSend(stanza *xmppwire.Element) {
	if stanza == nil || stanza.Name.Local != "iq" {
		return
	}
	query := stanza.Child(xmppwire.NSMAM, "query")
	if query == nil {
		return
	}
	var with, before, after string
	if form := query.Child(xmppwire.NSDataForm, "x"); form != nil {
		for _, field := range form.ChildrenNamed(xmppwire.NSDataForm, "field") {
			if field.Attr("var") == "with" {
				if value := field.Child(xmppwire.NSDataForm, "value"); value != nil {
					with = value.Text
				}
			}
		}
	}
	max := 0
	hasBefore := false
	if set := query.Child(xmppwire.NSMAMRSM, "set"); set != nil {
		if el := set.Child(xmppwire.NSMAMRSM, "max"); el != nil {
			max, _ = strconv.Atoi(el.Text)
		}
		if el := set.Child(xmppwire.NSMAMRSM, "before"); el != nil {
			hasBefore = true
			before = el.Text
		}
		if el := set.Child(xmppwire.NSMAMRSM, "after"); el != nil {
			after = el.Text
		}
	}
	queryID := query.Attr("queryid")
	s.mu.Lock()
	s.queries = append(s.queries, fmt.Sprintf("with=%s before=%q after=%q max=%d", with, before, after, max))
	s.mu.Unlock()

	go func() {
		matched := make([]historyRecord, 0)
		for _, rec := range s.records {
			fromBare := strings.SplitN(rec.from, "/", 2)[0]
			if with != "" && fromBare != with && rec.to != with {
				continue
			}
			matched = append(matched, rec)
		}
		start, end := 0, len(matched)
		if after != "" {
			for i, rec := range matched {
				if rec.id == after {
					start = i + 1
					break
				}
			}
		}
		if before != "" {
			end = len(matched)
			for i, rec := range matched {
				if rec.id == before {
					end = i
					break
				}
			}
		}
		window := matched[start:end]
		if s.maxPage > 0 && (max == 0 || max > s.maxPage) {
			max = s.maxPage
		}
		complete := true
		if hasBefore {
			if max > 0 && len(window) > max {
				window = window[len(window)-max:]
				complete = false
			}
		} else if max > 0 && len(window) > max {
			window = window[:max]
			complete = false
		}
		for _, rec := range window {
			s.conn.in <- s.result(queryID, rec)
		}
		from := stanza.Attr("to")
		if from == "" {
			from = account.String()
		}
		first, last, count := "", "", ""
		if len(window) > 0 {
			first = window[0].id
			last = window[len(window)-1].id
			count = strconv.Itoa(len(window))
		}
		s.conn.in <- mamFinResult(from, queryID, complete, first, last, count)
	}()
}

func (s *archiveServer) result(queryID string, rec historyRecord) *xmppwire.Element {
	outer := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String())
	res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", rec.id)
	forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
	inner := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", rec.from).SetAttr("to", rec.to).SetAttr("type", "chat").SetAttr("id", "raw-"+rec.id)
	inner.Add(xmppwire.WithText(xmppwire.NSClient, "body", rec.body))
	inner.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", rec.origin))
	forwarded.Add(inner)
	res.Add(forwarded)
	outer.Add(res)
	return outer
}

func (s *archiveServer) queryLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.queries...)
}

func selfRecord(id, peer, body string) historyRecord {
	return historyRecord{id: id, from: account.String(), to: peer, body: body, origin: "origin-" + id}
}

func peerRecord(id, peer, body string) historyRecord {
	return historyRecord{id: id, from: peer + "/phone", to: account.String(), body: body, origin: "origin-" + id}
}

func newHistoryEngine(conn *fakeConn, store *reliability.MemoryStore, sink *collectingSink, recent, initial int) *Engine {
	cfg := Config{
		Account: account, AutoReceipts: false,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		ClaimInterval: 2 * time.Millisecond,
		MAMPageSize:   2,
		HistorySync:   true, HistoryRecentUsers: recent, HistoryInitialMessages: initial,
		HistoryScanInterval: time.Hour,
		Now:                 time.Now,
		RandomFloat:         func() float64 { return 0.5 },
	}
	return New(cfg, &fakeDialer{conns: []Connection{conn}}, store, sink, zerolog.Nop())
}

func TestHistoryInitialSeedDiscoversRecentUsersAndCapsMessages(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	alice := "alice@example.org"
	bob := "bob@example.org"
	carol := "carol@example.org"
	records := []historyRecord{
		peerRecord("r1", alice, "a1"), selfRecord("r2", alice, "a2"), peerRecord("r3", alice, "a3"),
		selfRecord("r4", alice, "a4"), peerRecord("r5", alice, "a5"),
		selfRecord("r6", bob, "b1"), peerRecord("r7", bob, "b2"),
		peerRecord("r8", carol, "never-answered"),
	}
	server := newArchiveServer(conn, records)
	server.maxPage = 2
	sink := newSink()
	store := reliability.NewMemoryStore()
	e := newHistoryEngine(conn, store, sink, 2, 3)
	startEngine(t, e)

	eventually(t, "seeded messages", func() bool {
		cursor, ok, _ := store.GetCursor(context.Background(), account, accountArchiveCursor)
		return sink.count() == 5 && ok && cursor == "r8"
	})
	sink.mu.Lock()
	got := append([]*messaging.Event(nil), sink.events...)
	sink.mu.Unlock()
	byChat := make(map[string][]string)
	for _, ev := range got {
		byChat[ev.Chat.Peer.String()] = append(byChat[ev.Chat.Peer.String()], ev.Body)
	}
	if got := strings.Join(byChat[alice], ","); got != "a3,a4,a5" {
		t.Fatalf("alice messages = %q, want last three in order", got)
	}
	if got := strings.Join(byChat[bob], ","); got != "b1,b2" {
		t.Fatalf("bob messages = %q", got)
	}
	if _, ok := byChat[carol]; ok {
		t.Fatal("inbound-only user was auto-seeded")
	}
	if cursor, ok, err := store.GetCursor(context.Background(), account, accountArchiveCursor); err != nil || !ok || cursor != "r8" {
		t.Fatalf("account cursor = %q, %v, %v; want archive tail r8", cursor, ok, err)
	}
	for _, peerID := range []string{alice, bob} {
		chat := messaging.DirectChat(identity.MustParseJID(peerID))
		if cursor, ok, _ := store.GetCursor(context.Background(), account, MAMCursorScope(chat)); !ok || cursor == "" {
			t.Fatalf("%s cursor not saved: %q %v", peerID, cursor, ok)
		}
	}
}

func TestHistoryReconnectImportsAllMessagesForKnownChats(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	alice := "alice@example.org"
	records := []historyRecord{
		selfRecord("r1", alice, "old"), peerRecord("r2", alice, "old2"),
	}
	for i := 3; i <= 10; i++ {
		body := "missed-" + strconv.Itoa(i)
		if i%2 == 0 {
			records = append(records, selfRecord("r"+strconv.Itoa(i), alice, body))
		} else {
			records = append(records, peerRecord("r"+strconv.Itoa(i), alice, body))
		}
	}
	conn := newFakeConn()
	newArchiveServer(conn, records)
	sink := newSink()
	store := reliability.NewMemoryStore()
	chat := messaging.DirectChat(identity.MustParseJID(alice))
	if err := store.SetCursor(ctx, account, accountArchiveCursor, "r2"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCursor(ctx, account, MAMCursorScope(chat), "r2"); err != nil {
		t.Fatal(err)
	}
	e := newHistoryEngine(conn, store, sink, 20, 3)
	startEngine(t, e)

	eventually(t, "all missed messages", func() bool {
		cursor, ok, _ := store.GetCursor(ctx, account, accountArchiveCursor)
		return sink.count() == 8 && ok && cursor == "r10"
	})
	if sink.count() != 8 {
		t.Fatalf("delivered %d missed messages, want all 8 despite initial cap 3", sink.count())
	}
	if cursor, ok, _ := store.GetCursor(ctx, account, accountArchiveCursor); !ok || cursor != "r10" {
		t.Fatalf("account cursor = %q, %v; want r10", cursor, ok)
	}
}

func TestHistoryReconnectCapsNewConversationAtInitialLimit(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	alice := "alice@example.org"
	bob := "bob@example.org"
	records := []historyRecord{
		peerRecord("r0", alice, "old-in"), selfRecord("r1", alice, "old-alice"), peerRecord("r2", bob, "old-bob"),
		peerRecord("r3", alice, "alice missed"),
		peerRecord("r4", bob, "bob-1"), peerRecord("r5", alice, "alice missed 2"),
		peerRecord("r6", bob, "bob-2"), peerRecord("r7", bob, "bob-3"),
		peerRecord("r8", bob, "bob-4"), peerRecord("r9", bob, "bob-5"),
	}
	conn := newFakeConn()
	server := newArchiveServer(conn, records)
	server.maxPage = 2
	sink := newSink()
	store := reliability.NewMemoryStore()
	aliceChat := messaging.DirectChat(identity.MustParseJID(alice))
	if err := store.SetCursor(ctx, account, accountArchiveCursor, "r2"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCursor(ctx, account, MAMCursorScope(aliceChat), "r1"); err != nil {
		t.Fatal(err)
	}
	// Mark alice as an established portal. Bob has no portal/cursor and is new.
	e := newHistoryEngine(conn, store, sink, 20, 3)
	e.sink = &presenceSink{collectingSink: sink, known: map[string]bool{aliceChat.PortalID(): true}}
	startEngine(t, e)

	// Alice gets both missed messages. Bob is a new conversation and only
	// receives its latest three messages (bob-3, bob-4, bob-5).
	eventually(t, "catch-up events", func() bool {
		cursor, ok, _ := store.GetCursor(ctx, account, accountArchiveCursor)
		return sink.count() == 5 && ok && cursor == "r9"
	})
	sink.mu.Lock()
	byChat := make(map[string][]string)
	for _, ev := range sink.events {
		byChat[ev.Chat.Peer.String()] = append(byChat[ev.Chat.Peer.String()], ev.Body)
	}
	sink.mu.Unlock()
	if got := strings.Join(byChat[alice], ","); got != "alice missed,alice missed 2" {
		t.Fatalf("alice missed = %q", got)
	}
	if got := strings.Join(byChat[bob], ","); got != "bob-3,bob-4,bob-5" {
		t.Fatalf("bob seed = %q, want latest three", got)
	}
	bobChat := messaging.DirectChat(identity.MustParseJID(bob))
	if cursor, ok, _ := store.GetCursor(ctx, account, MAMCursorScope(bobChat)); !ok || cursor != "r9" {
		t.Fatalf("bob cursor = %q, %v; want r9", cursor, ok)
	}
	if cursor, ok, _ := store.GetCursor(ctx, account, accountArchiveCursor); !ok || cursor != "r9" {
		t.Fatalf("account cursor = %q, %v; want r9", cursor, ok)
	}
}

type presenceSink struct {
	*collectingSink
	known map[string]bool
}

func (s *presenceSink) HasDirectChat(_ context.Context, chat messaging.Chat) (bool, error) {
	return s.known[chat.PortalID()], nil
}

func TestHistoryRecentUsersAreOrderedByMostRecentContact(t *testing.T) {
	parallelTest(t)
	alice := "alice@example.org"
	bob := "bob@example.org"
	records := []historyRecord{
		selfRecord("r1", alice, "older contact"),
		selfRecord("r2", bob, "newer contact"),
	}
	conn := newFakeConn()
	server := newArchiveServer(conn, records)
	server.maxPage = 10
	sink := newSink()
	store := reliability.NewMemoryStore()
	e := newHistoryEngine(conn, store, sink, 1, 1)
	startEngine(t, e)
	eventually(t, "most recent user", func() bool {
		cursor, ok, _ := store.GetCursor(context.Background(), account, accountArchiveCursor)
		return sink.count() == 1 && ok && cursor == "r2"
	})
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.events) != 1 || sink.events[0].Body != "newer contact" || sink.events[0].Chat.Peer.String() != bob {
		t.Fatalf("seeded events = %#v", sink.events)
	}
}

func TestHistorySyncDisabledPerformsNoArchiveQueries(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	server := newArchiveServer(conn, []historyRecord{selfRecord("r1", "alice@example.org", "hello")})
	sink := newSink()
	store := reliability.NewMemoryStore()
	e := newHistoryEngine(conn, store, sink, 20, 50)
	// Replace the constructor's enabled configuration with the disabled policy.
	e.cfg.HistorySync = false
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	time.Sleep(20 * time.Millisecond)
	if queries := server.queryLog(); len(queries) != 0 {
		t.Fatalf("disabled history sync issued queries: %v", queries)
	}
	if sink.count() != 0 {
		t.Fatalf("disabled history sync delivered %d events", sink.count())
	}
}
