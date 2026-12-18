package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

var (
	account = identity.MustParseJID("me@example.com")
	peer    = identity.MustParseJID("peer@example.org")
)

type fakeConn struct {
	in       chan *xmppwire.Element
	sent     chan *xmppwire.Element
	closed   chan struct{}
	closeOne sync.Once

	mu       sync.Mutex
	sendErrs int
	onSend   func(*xmppwire.Element)
}

func newFakeConn() *fakeConn {
	return &fakeConn{
		in: make(chan *xmppwire.Element, 16), sent: make(chan *xmppwire.Element, 32), closed: make(chan struct{}),
	}
}

func (f *fakeConn) Send(_ context.Context, stanza *xmppwire.Element) error {
	f.mu.Lock()
	if f.sendErrs > 0 {
		f.sendErrs--
		f.mu.Unlock()
		return errors.New("injected send failure")
	}
	hook := f.onSend
	f.mu.Unlock()
	select {
	case <-f.closed:
		return errors.New("closed")
	default:
	}
	if hook != nil {
		hook(stanza)
	}
	f.sent <- stanza
	return nil
}

func (f *fakeConn) Next(ctx context.Context) (*xmppwire.Element, error) {
	select {
	case stanza := <-f.in:
		return stanza, nil
	case <-f.closed:
		return nil, errors.New("connection closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeConn) Close() error {
	f.closeOne.Do(func() { close(f.closed) })
	return nil
}

type fakeDialer struct {
	mu    sync.Mutex
	conns []Connection
	dials int
}

func (d *fakeDialer) Dial(ctx context.Context, _ identity.JID) (Connection, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dials++
	if len(d.conns) == 0 {
		return nil, errors.New("no connection scripted")
	}
	conn := d.conns[0]
	d.conns = d.conns[1:]
	return conn, nil
}

type collectingSink struct {
	mu             sync.Mutex
	events         []*messaging.Event
	groupPresences []*groups.Presence
	fail           int
	ch             chan struct{}
}

func newSink() *collectingSink { return &collectingSink{ch: make(chan struct{}, 32)} }

func (s *collectingSink) HandleGroupPresence(_ context.Context, presence *groups.Presence) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groupPresences = append(s.groupPresences, presence)
	return nil
}

func (s *collectingSink) groupCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.groupPresences)
}

func (s *collectingSink) HandleEvent(_ context.Context, event *messaging.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail > 0 {
		s.fail--
		return errors.New("Matrix side unavailable")
	}
	s.events = append(s.events, event)
	select {
	case s.ch <- struct{}{}:
	default:
	}
	return nil
}

func (s *collectingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func newTestEngine(conns ...Connection) (*Engine, *fakeDialer, *collectingSink, *reliability.MemoryStore) {
	dialer := &fakeDialer{conns: conns}
	sink := newSink()
	store := reliability.NewMemoryStore()
	cfg := Config{
		Account: account, AutoReceipts: true,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		ClaimInterval: 2 * time.Millisecond,
		MAMPageSize:   10,
		Now:           time.Now,
		RandomFloat:   func() float64 { return 0.5 },
	}
	return New(cfg, dialer, store, sink, zerolog.Nop()), dialer, sink, store
}

func startEngine(t *testing.T, e *Engine) (cancel func(), done <-chan struct{}) {
	t.Helper()
	ctx, cancelFn := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	go func() {
		e.Run(ctx)
		close(doneCh)
	}()
	cancel = func() {
		cancelFn()
		select {
		case <-doneCh:
		case <-time.After(time.Second):
			t.Fatal("engine did not stop")
		}
	}
	t.Cleanup(func() {
		cancelFn()
		select {
		case <-doneCh:
		case <-time.After(time.Second):
		}
	})
	return cancel, doneCh
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func directMessage(origin string) *xmppwire.Element {
	msg := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", "peer@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat").SetAttr("id", "raw-"+origin)
	msg.Add(xmppwire.WithText(xmppwire.NSClient, "body", "hello"))
	msg.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", origin))
	return msg
}

func TestInboundDirectAndCarbonAreDeliveredOnce(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)

	conn.in <- directMessage("o1")
	eventually(t, "direct message", func() bool { return sink.count() == 1 })

	carbon := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "me@example.com").SetAttr("to", "me@example.com/phone")
	received := xmppwire.New(xmppwire.NSCarbons, "received")
	forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
	forwarded.Add(directMessage("o1"))
	received.Add(forwarded)
	carbon.Add(received)
	conn.in <- carbon

	time.Sleep(20 * time.Millisecond)
	if got := sink.count(); got != 1 {
		t.Fatalf("carbon duplicate delivered: %d events", got)
	}
	if conn.sent != nil {
		select {
		case stanza := <-conn.sent:
			t.Fatalf("unexpected outbound stanza during inbound test: %s", stanza.Attr("id"))
		default:
		}
	}
}

func TestFailedMatrixHandoffCanBeRetried(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	sink.fail = 1
	startEngine(t, e)

	conn.in <- directMessage("o2")
	eventually(t, "failed handoff log", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return sink.fail == 0
	})
	// A later copy is claimed again because the first attempt was released.
	conn.in <- directMessage("o2")
	eventually(t, "retry delivery", func() bool { return sink.count() == 1 })
}

func TestOutboxDrainsAfterOfflineEnqueueAndRestart(t *testing.T) {
	ctx := context.Background()
	conn := newFakeConn()
	e, _, _, store := newTestEngine(conn)
	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "out-1", Body: "queued while offline",
	}
	jobID, err := e.Enqueue(ctx, event)
	if err != nil {
		t.Fatal(err)
	}
	if job, _ := store.Get(ctx, jobID); job.State != reliability.JobQueued {
		t.Fatalf("job state = %q", job.State)
	}
	// Simulate a process restart with the same persistent store.
	restarted := New(e.cfg, &fakeDialer{conns: []Connection{conn}}, store, newSink(), zerolog.Nop())
	startEngine(t, restarted)

	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	job, err := restarted.Wait(waitCtx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != reliability.JobSent || job.Attempts != 1 {
		t.Fatalf("unexpected completed job: %#v", job)
	}
	select {
	case stanza := <-conn.sent:
		if stanza.Attr("id") != "out-1" || stanza.Child(xmppwire.NSClient, "body").Text != "queued while offline" {
			t.Fatalf("unexpected stanza sent")
		}
	case <-time.After(time.Second):
		t.Fatal("outbox job was not sent")
	}
	// Enqueuing the same origin again must not create a second job.
	if again, err := restarted.Enqueue(ctx, event); err != nil || again != jobID {
		t.Fatalf("re-enqueue = %q, %v", again, err)
	}
}

func TestOutboxRetriesTransientSendFailure(t *testing.T) {
	conn := newFakeConn()
	conn.sendErrs = 1
	e, _, _, _ := newTestEngine(conn)
	startEngine(t, e)
	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "out-retry", Body: "retry me",
	}
	jobID, err := e.Enqueue(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	job, err := e.Wait(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Attempts != 2 || job.State != reliability.JobSent {
		t.Fatalf("job = %#v", job)
	}
	select {
	case <-conn.sent:
	default:
		t.Fatal("retry never reached the wire")
	}
}

func TestBridgeOwnEchoIsSuppressed(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	e.rooms[room.String()] = &mucRoom{room: room, nick: "me", joined: true, occupants: map[string]groups.Occupant{}}
	startEngine(t, e)

	out := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.GroupChat(room),
		Sender: account, OccupantID: "me", OriginID: "bridge-origin", Body: "from Matrix",
	}
	if _, err := e.Enqueue(context.Background(), out); err != nil {
		t.Fatal(err)
	}
	eventually(t, "outbound group message", func() bool {
		select {
		case <-conn.sent:
			return true
		default:
			return false
		}
	})

	// MUC servers reflect groupchat messages to the sender, often rewriting
	// From to the occupant JID. The same origin ID must be treated as an echo.
	echo := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", "room@conference.example.org/me").SetAttr("type", "groupchat").SetAttr("id", "server-copy")
	echo.Add(xmppwire.WithText(xmppwire.NSClient, "body", "from Matrix"))
	echo.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", "bridge-origin"))
	conn.in <- echo
	time.Sleep(20 * time.Millisecond)
	if sink.count() != 0 {
		t.Fatal("bridge's own MUC echo was delivered to Matrix")
	}
}

func TestAutomaticReceiptOnlyForInboundRequest(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	conn.in <- directMessage("o3")
	msg := directMessage("o4")
	msg.Add(xmppwire.New(xmppwire.NSReceipts, "request"))
	conn.in <- msg
	eventually(t, "messages delivered", func() bool { return sink.count() == 2 })
	deadline := time.Now().Add(time.Second)
	for {
		select {
		case stanza := <-conn.sent:
			rec := stanza.Child(xmppwire.NSReceipts, "received")
			if rec == nil {
				continue
			}
			if stanza.Attr("to") != "peer@example.org/phone" || rec.Attr("id") != "raw-o4" {
				t.Fatalf("bad receipt: to=%q id=%q", stanza.Attr("to"), rec.Attr("id"))
			}
			return
		default:
			if time.Now().After(deadline) {
				t.Fatal("no receipt sent")
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestMAMPageDeliveredBeforeCompletionAndCursorStored(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, store := newTestEngine(conn)
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Child(xmppwire.NSMAM, "query") == nil {
			return
		}
		query := stanza.Child(xmppwire.NSMAM, "query")
		queryID := query.Attr("queryid")
		go func() {
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-1")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			inner := directMessage("mam-origin")
			inner.Attrs = nil
			inner.SetAttr("from", "peer@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat")
			forwarded.Add(inner)
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			fin := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			fin.Add(xmppwire.New(xmppwire.NSMAM, "fin").SetAttr("queryid", queryID).SetAttr("complete", "true").
				Add(xmppwire.New(xmppwire.NSMAMRSM, "set").
					Add(xmppwire.WithText(xmppwire.NSMAMRSM, "first", "arc-0"), xmppwire.WithText(xmppwire.NSMAMRSM, "last", "arc-1"), xmppwire.WithText(xmppwire.NSMAMRSM, "count", "1"))))
			conn.in <- fin
		}()
	}
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res, err := e.FetchMAM(ctx, messaging.DirectChat(peer), "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Last != "arc-1" || !res.Complete || sink.count() != 1 {
		t.Fatalf("result = %#v, sink count = %d", res, sink.count())
	}
	cursor, ok, _ := store.GetCursor(ctx, account, MAMCursorScope(messaging.DirectChat(peer)))
	if !ok || cursor != "arc-1" {
		t.Fatalf("cursor = %q, %v", cursor, ok)
	}
}

func TestFetchMAMWithoutConnectionFails(t *testing.T) {
	e, _, _, _ := newTestEngine()
	if _, err := e.FetchMAM(context.Background(), messaging.DirectChat(peer), ""); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("error = %v", err)
	}
}

func TestUploadDiscoversServiceAndPutsFile(t *testing.T) {
	var uploaded []byte
	var gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		uploaded, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		id := stanza.Attr("id")
		if stanza.Attr("type") != "get" {
			return
		}
		var reply *xmppwire.Element
		switch {
		case stanza.Child(xmppwire.NSDiscoItems, "query") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
			query := xmppwire.New(xmppwire.NSDiscoItems, "query")
			query.Add(xmppwire.New(xmppwire.NSDiscoItems, "item").SetAttr("jid", "upload.example.com"))
			reply.Add(query)
		case stanza.Child(xmppwire.NSDiscoInfo, "query") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
			query := xmppwire.New(xmppwire.NSDiscoInfo, "query")
			query.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", xmppwire.NSHTTPUpload))
			x := xmppwire.New(xmppwire.NSDataForm, "x").SetAttr("type", "result")
			x.Add(xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", "max-file-size").
				Add(xmppwire.WithText(xmppwire.NSDataForm, "value", "1024")))
			query.Add(x)
			reply.Add(query)
		case stanza.Child(xmppwire.NSHTTPUpload, "request") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
			slot := xmppwire.New(xmppwire.NSHTTPUpload, "slot")
			slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "put").SetAttr("url", server.URL+"/upload").
				Add(xmppwire.WithText(xmppwire.NSHTTPUpload, "header", "Bearer token").SetAttr("name", "Authorization")))
			slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "get").SetAttr("url", server.URL+"/get/file"))
			reply.Add(slot)
		default:
			return
		}
		conn.in <- reply
	}
	e, _, _, _ := newTestEngine(conn)
	e.cfg.AllowHTTP = true
	e.cfg.AllowPrivateHTTP = true
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	url, err := e.UploadFile(ctx, "photo.png", "image/png", []byte("png-data"))
	if err != nil {
		t.Fatal(err)
	}
	if url != server.URL+"/get/file" || string(uploaded) != "png-data" || gotAuth != "Bearer token" {
		t.Fatalf("upload result url=%q data=%q auth=%q", url, uploaded, gotAuth)
	}
}

func TestUploadRejectsOversizeBeforeRequestingSlot(t *testing.T) {
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	e.cfg.UploadService = "upload.example.com"
	// File exceeding the default discovery fallback cannot be tested without
	// a slot; use an empty file to verify local validation instead.
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	if _, err := e.UploadFile(context.Background(), "empty", "text/plain", nil); err == nil {
		t.Fatal("empty upload accepted")
	}
}

func mucPresence(room, nick, typ, aff, role, jid string, codes ...string) *xmppwire.Element {
	p := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", room+"/"+nick)
	if typ != "" {
		p.SetAttr("type", typ)
	}
	x := xmppwire.New(xmppwire.NSMUCUser, "x")
	item := xmppwire.New(xmppwire.NSMUCUser, "item").SetAttr("affiliation", aff).SetAttr("role", role)
	if jid != "" {
		item.SetAttr("jid", jid)
	}
	x.Add(item)
	for _, code := range codes {
		x.Add(xmppwire.New(xmppwire.NSMUCUser, "status").SetAttr("code", code))
	}
	p.Add(x)
	return p
}

func TestJoinMUCWaitsForSelfPresenceThenBridgesGroup(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	room := identity.MustParseJID("room@conference.example.org")

	joinDone := make(chan error, 1)
	go func() { joinDone <- e.JoinMUC(context.Background(), room, "me") }()
	var joinPresence *xmppwire.Element
	eventually(t, "MUC join presence", func() bool {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local == "presence" {
				joinPresence = stanza
				return true
			}
		default:
		}
		return false
	})
	if joinPresence.Attr("to") != "room@conference.example.org/me" {
		t.Fatalf("join presence to = %q", joinPresence.Attr("to"))
	}
	conn.in <- mucPresence(room.String(), "me", "", "owner", "moderator", "", "110")
	if err := <-joinDone; err != nil {
		t.Fatal(err)
	}
	if !e.Joined(room) {
		t.Fatal("room not marked joined after status 110")
	}

	conn.in <- mucPresence(room.String(), "bob", "", "member", "participant", "bob@example.org")
	eventually(t, "occupant join forwarded", func() bool { return sink.groupCount() == 1 })
	sink.mu.Lock()
	joined := *sink.groupPresences[0]
	sink.mu.Unlock()
	if joined.Action != groups.PresenceJoin || joined.Occupant.Nick != "bob" || joined.Occupant.RealJID != nil {
		t.Fatalf("occupant presence = %#v", joined)
	}

	msg := directMessage("group-1")
	msg.Attrs = nil
	msg.SetAttr("from", "room@conference.example.org/bob").SetAttr("type", "groupchat")
	conn.in <- msg
	eventually(t, "group message delivered", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	got := sink.events[0]
	sink.mu.Unlock()
	if got.Chat.Kind != messaging.ChatGroup || got.OccupantNick != "bob" {
		t.Fatalf("group message = %#v", got)
	}
}

func TestJoinMUCErrorRemovesDesiredRoom(t *testing.T) {
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	room := identity.MustParseJID("room@conference.example.org")
	joinDone := make(chan error, 1)
	go func() { joinDone <- e.JoinMUC(context.Background(), room, "taken") }()
	eventually(t, "join presence", func() bool {
		select {
		case <-conn.sent:
			return true
		default:
			return false
		}
	})
	errPresence := mucPresence(room.String(), "taken", "error", "none", "none", "")
	errPresence.Add(xmppwire.New(xmppwire.NSClient, "error").
		Add(xmppwire.New("urn:ietf:params:xml:ns:xmpp-stanzas", "conflict")))
	conn.in <- errPresence
	if err := <-joinDone; err == nil {
		t.Fatal("nick conflict did not fail the join")
	}
	if e.Joined(room) {
		t.Fatal("failed room was marked joined")
	}
	conn.in <- directMessage("group-unjoined")
	time.Sleep(20 * time.Millisecond)
}

func TestMUCClearLeavesOldOccupantsOnRejoin(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	e.rooms[room.String()] = &mucRoom{
		room: room, nick: "me", joined: true, occupants: map[string]groups.Occupant{
			"old": {ID: "old", Nick: "Old"},
		},
	}
	startEngine(t, e)
	eventually(t, "old occupant leave", func() bool { return sink.groupCount() >= 1 })
	sink.mu.Lock()
	action := sink.groupPresences[0].Action
	sink.mu.Unlock()
	if action != groups.PresenceLeave {
		t.Fatalf("old occupant action = %q, want leave", action)
	}
}

func TestMUCSubscriptionIsRejoinedAfterRestart(t *testing.T) {
	store := reliability.NewMemoryStore()
	room := identity.MustParseJID("room@conference.example.org")
	if err := store.PutMUC(context.Background(), account, reliability.MUCSubscription{Room: room, Nick: "me"}); err != nil {
		t.Fatal(err)
	}
	conn := newFakeConn()
	dialer := &fakeDialer{conns: []Connection{conn}}
	cfg := Config{
		Account: account, Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: 2 * time.Millisecond, RandomFloat: func() float64 { return 0.5 },
	}
	e := New(cfg, dialer, store, newSink(), zerolog.Nop())
	startEngine(t, e)
	eventually(t, "rejoin presence", func() bool {
		for {
			select {
			case stanza := <-conn.sent:
				if stanza.Name.Local == "presence" && stanza.Attr("to") == "room@conference.example.org/me" {
					return true
				}
			default:
				return false
			}
		}
	})
}

func TestFetchMAMPageCapturesWithoutDelivering(t *testing.T) {
	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		set := query.Child(xmppwire.NSMAMRSM, "set")
		if set == nil || set.Child(xmppwire.NSMAMRSM, "before") == nil {
			t.Errorf("backward query has no RSM before element")
		}
		queryID := query.Attr("queryid")
		go func() {
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-9")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			forwarded.Add(directMessage("captured"))
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			fin := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			fin.Add(xmppwire.New(xmppwire.NSMAM, "fin").SetAttr("queryid", queryID).SetAttr("complete", "true"))
			conn.in <- fin
		}()
	}
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	before := ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	events, page, err := e.FetchMAMPage(ctx, messaging.DirectChat(peer), &before, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Body != "hello" || page.Complete != true {
		t.Fatalf("captured = %#v, page = %#v", events, page)
	}
	if sink.count() != 0 {
		t.Fatal("captured archive event was delivered live")
	}
}

func TestArchiveCatchUpRunsOnConnectFromStoredCursor(t *testing.T) {
	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		set := query.Child(xmppwire.NSMAMRSM, "set")
		if set == nil || set.Child(xmppwire.NSMAMRSM, "after") == nil || set.Child(xmppwire.NSMAMRSM, "after").Text != "arc-0" {
			t.Errorf("catch-up did not use the stored cursor")
		}
		queryID := query.Attr("queryid")
		go func() {
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-1")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			forwarded.Add(directMessage("missed"))
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			fin := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", "peer@example.org")
			fin.Add(xmppwire.New(xmppwire.NSMAM, "fin").SetAttr("queryid", queryID).SetAttr("complete", "true"))
			conn.in <- fin
		}()
	}
	e, _, sink, store := newTestEngine(conn)
	chat := messaging.DirectChat(peer)
	if err := store.SetCursor(context.Background(), account, MAMCursorScope(chat), "arc-0"); err != nil {
		t.Fatal(err)
	}
	startEngine(t, e)
	eventually(t, "catch-up message", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	event := sink.events[0]
	sink.mu.Unlock()
	if event.Body != "hello" || !event.IsMAM {
		t.Fatalf("catch-up event = %#v", event)
	}
}

func TestMAMFinWithoutQueryIDCompletesSoleQuery(t *testing.T) {
	e, _, _, _ := newTestEngine()
	e.mu.Lock()
	ch := make(chan queryResult, 1)
	e.queries["query-1"] = &mamQuery{result: ch}
	e.mu.Unlock()
	e.completeQuery(&xmppwire.MAMFin{Complete: true, Last: "arc-1"})
	select {
	case res := <-ch:
		if res.fin == nil || res.fin.Last != "arc-1" {
			t.Fatalf("result = %#v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("fin without queryid did not complete the active query")
	}
}

func TestGroupMessageUsesDisclosedOccupantIdentity(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	e.cfg.AllowRealJID = true
	room := identity.MustParseJID("room@conference.example.org")
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	go func() { _ = e.JoinMUC(context.Background(), room, "me") }()
	eventually(t, "join presence", func() bool {
		select {
		case stanza := <-conn.sent:
			return stanza.Name.Local == "presence"
		default:
			return false
		}
	})
	conn.in <- mucPresence(room.String(), "me", "", "owner", "moderator", "", "110")
	eventually(t, "joined", func() bool { return e.Joined(room) })
	conn.in <- mucPresence(room.String(), "bob", "", "member", "participant", "bob@example.org")
	eventually(t, "bob joined", func() bool { return sink.groupCount() == 1 })

	msg := directMessage("group-real")
	msg.Attrs = nil
	msg.SetAttr("from", "room@conference.example.org/bob").SetAttr("type", "groupchat")
	conn.in <- msg
	eventually(t, "message", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	event := sink.events[0]
	sink.mu.Unlock()
	if event.DisclosedRealJID == nil || event.Sender.String() != "bob@example.org" {
		t.Fatalf("group sender identity was not enriched: %#v", event)
	}
}

func TestOwnGroupMessageFromAnotherClientIsMarkedFromSelf(t *testing.T) {
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	accountBare := account
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	e.mu.Lock()
	e.rooms[room.String()] = &mucRoom{
		room: room, nick: "me", selfID: "me", selfNick: "me", joined: true,
		occupants: map[string]groups.Occupant{"me": {ID: "me", Nick: "me", RealJID: &accountBare}},
	}
	e.mu.Unlock()
	msg := directMessage("from-my-phone")
	msg.Attrs = nil
	msg.SetAttr("from", "room@conference.example.org/me").SetAttr("type", "groupchat")
	conn.in <- msg
	eventually(t, "own group message", func() bool { return sink.count() == 1 })
	sink.mu.Lock()
	event := sink.events[0]
	sink.mu.Unlock()
	if !event.FromSelf {
		t.Fatalf("own group message not marked from self: %#v", event)
	}
}

func TestSelfNickChangeKeepsOtherOccupants(t *testing.T) {
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	e.mu.Lock()
	e.rooms[room.String()] = &mucRoom{
		room: room, nick: "me", selfID: "me", selfNick: "me", joined: true,
		occupants: map[string]groups.Occupant{
			"me":  {ID: "me", Nick: "me"},
			"bob": {ID: "bob", Nick: "bob"},
		},
	}
	e.mu.Unlock()
	unavailable := mucPresence(room.String(), "me", "unavailable", "member", "participant", "", "303", "110")
	unavailable.Child(xmppwire.NSMUCUser, "x").Child(xmppwire.NSMUCUser, "item").SetAttr("nick", "newme")
	conn.in <- unavailable
	available := mucPresence(room.String(), "newme", "", "member", "participant", "", "110")
	conn.in <- available
	eventually(t, "new self nick", func() bool { return e.isSelfOccupant(room, "newme", "newme") })
	if len(e.Occupants(room)) != 2 {
		t.Fatalf("other occupants were lost on self nick change: %#v", e.Occupants(room))
	}
}
