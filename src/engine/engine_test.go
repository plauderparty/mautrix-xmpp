package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var (
	account = identity.MustParseJID("me@example.com")
	peer    = identity.MustParseJID("peer@example.org")
)

// parallelTest limits CPU-heavy crypto and reconnect tests while still
// allowing independent tests to use multiple cores.
func parallelTest(t *testing.T) {
	t.Helper()
	t.Parallel()
	testSlots <- struct{}{}
	t.Cleanup(func() { <-testSlots })
}

var testSlots = make(chan struct{}, max(1, min(runtime.GOMAXPROCS(0), 8)))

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
	if stanza != nil && stanza.Name.Local == "message" && f.sendErrs > 0 {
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
	} else if reply := autoBlockSyncReply(stanza); reply != nil {
		// Keep background XEP-0191 discovery out of tests that inspect the
		// sent stream for application stanzas. Blocking-specific tests install
		// their own onSend handler and exercise the full exchange.
		select {
		case f.in <- reply:
		default:
			go func() { f.in <- reply }()
		}
		return nil
	}
	f.sent <- stanza
	return nil
}

func autoBlockSyncReply(stanza *xmppwire.Element) *xmppwire.Element {
	if stanza == nil || stanza.Name.Local != "iq" || stanza.Attr("type") != "get" {
		return nil
	}
	id := stanza.Attr("id")
	if len(id) < len("disco-block-") || id[:len("disco-block-")] != "disco-block-" {
		return nil
	}
	resp := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
	resp.Add(xmppwire.New(xmppwire.NSDiscoInfo, "query"))
	return resp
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

func (f *fakeConn) snapshot() []*xmppwire.Element {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sent) == 0 {
		return nil
	}
	out := make([]*xmppwire.Element, 0, len(f.sent))
	for {
		select {
		case stanza := <-f.sent:
			out = append(out, stanza)
		default:
			return out
		}
	}
}

type countingStore struct {
	*reliability.MemoryStore
	claims atomic.Int64
}

func (s *countingStore) ClaimDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]reliability.Job, error) {
	s.claims.Add(1)
	return s.MemoryStore.ClaimDue(ctx, account, now, limit)
}

func TestIdleOutboxPollingBacksOffAndWakesOnEnqueue(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	store := &countingStore{MemoryStore: reliability.NewMemoryStore()}
	e := New(Config{
		Account: account, Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: 2 * time.Millisecond},
		ClaimInterval: 5 * time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}, &fakeDialer{conns: []Connection{conn}}, store, newSink(), zerolog.Nop())
	startEngine(t, e)
	waitConnected(t, e)
	eventually(t, "initial idle polls", func() bool { return store.claims.Load() >= 4 })
	before := store.claims.Load()
	time.Sleep(150 * time.Millisecond)
	if delta := store.claims.Load() - before; delta > 4 {
		t.Fatalf("idle polling did not back off: %d claims in 150ms", delta)
	}
	jobID, err := e.Enqueue(context.Background(), &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "idle-wake", Body: "wake", Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "enqueue wakes the idle outbox worker", func() bool {
		job, err := store.Get(context.Background(), jobID)
		return err == nil && job.State == reliability.JobSent
	})
}

func TestOutboundConcurrencyIsBounded(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, store := newTestEngine(conn)
	e.cfg.MaxConcurrentSends = 2
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseWorkers()
	var mu sync.Mutex
	active, peak := 0, 0
	entered := make(chan struct{}, 8)
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Name.Local != "message" {
			return
		}
		mu.Lock()
		active++
		if active > peak {
			peak = active
		}
		mu.Unlock()
		entered <- struct{}{}
		<-release
		mu.Lock()
		active--
		mu.Unlock()
	}
	startEngine(t, e)
	waitConnected(t, e)
	ids := make([]string, 0, 8)
	for i := 0; i < 8; i++ {
		recipient := identity.MustParseJID("peer" + strconv.Itoa(i) + "@example.org")
		id, err := e.Enqueue(context.Background(), &messaging.Event{
			Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(recipient),
			Sender: account, OriginID: "bounded-" + strconv.Itoa(i), Body: "message", Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("bounded send workers did not start")
		}
	}
	time.Sleep(25 * time.Millisecond)
	mu.Lock()
	if active > 2 || peak > 2 {
		mu.Unlock()
		t.Fatalf("outbound concurrency exceeded limit: active=%d peak=%d", active, peak)
	}
	mu.Unlock()
	releaseWorkers()
	for _, id := range ids {
		eventually(t, "queued job completion", func() bool {
			job, err := store.Get(context.Background(), id)
			return err == nil && job.State == reliability.JobSent
		})
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != 2 {
		t.Fatalf("expected both send slots to be used, peak=%d", peak)
	}
}

func TestNextIdlePollInterval(t *testing.T) {
	parallelTest(t)
	base := 500 * time.Millisecond
	if got := nextIdlePollInterval(base, 0); got != base {
		t.Fatalf("initial interval = %v, want %v", got, base)
	}
	if got := nextIdlePollInterval(base, base); got != 2*base {
		t.Fatalf("first backed-off interval = %v, want %v", got, 2*base)
	}
	if got := nextIdlePollInterval(base, 4*time.Second); got != maxIdlePollInterval {
		t.Fatalf("capped interval = %v, want %v", got, maxIdlePollInterval)
	}
	if got := nextIdlePollInterval(10*time.Second, 10*time.Second); got != 10*time.Second {
		t.Fatalf("long configured interval was shortened to %v", got)
	}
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
	echoEvents     []*messaging.Event
	typingEvents   []*messaging.Event
	groupPresences []*groups.Presence
	rosterPresence []rosterPresenceEvent
	userAvatars    []userAvatarEvent
	blockChanges   []BlockChange
	fail           int
	ch             chan struct{}
}

func newSink() *collectingSink { return &collectingSink{ch: make(chan struct{}, 32)} }

type rosterPresenceEvent struct {
	jid     string
	summary presence.Summary
}

func (s *collectingSink) HandleRosterPresence(_ context.Context, jid identity.JID, summary presence.Summary) error {
	s.mu.Lock()
	s.rosterPresence = append(s.rosterPresence, rosterPresenceEvent{jid: jid.Bare().String(), summary: summary})
	s.mu.Unlock()
	return nil
}

func (s *collectingSink) HandleBlocklistChanges(_ context.Context, changes []BlockChange) error {
	s.mu.Lock()
	s.blockChanges = append(s.blockChanges, changes...)
	s.mu.Unlock()
	return nil
}

func (s *collectingSink) blockCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.blockChanges)
}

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

func (s *collectingSink) HandleSuppressedEcho(_ context.Context, event *messaging.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.echoEvents = append(s.echoEvents, event)
}

func (s *collectingSink) echoCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.echoEvents)
}

func (s *collectingSink) HandleTyping(_ context.Context, event *messaging.Event) error {
	s.mu.Lock()
	s.typingEvents = append(s.typingEvents, event)
	s.mu.Unlock()
	return nil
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
	waitUntil(t, 5*time.Second, what, cond)
}

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	delay := time.Millisecond
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(delay)
		if delay < 10*time.Millisecond {
			delay *= 2
		}
	}
}

func directMessage(origin string) *xmppwire.Element {
	msg := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", "peer@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat").SetAttr("id", "raw-"+origin)
	msg.Add(xmppwire.WithText(xmppwire.NSClient, "body", "hello"))
	msg.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", origin))
	return msg
}

func TestInboundDirectAndCarbonAreDeliveredOnce(t *testing.T) {
	parallelTest(t)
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
	parallelTest(t)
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

func TestOutboxDrainsWhenStartedAfterEnqueue(t *testing.T) {
	parallelTest(t)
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
	startEngine(t, e)
	eventually(t, "queued job sent", func() bool {
		job, err := store.Get(ctx, jobID)
		return err == nil && job.State == reliability.JobSent && job.Attempts == 1
	})
	select {
	case stanza := <-conn.sent:
		if stanza.Attr("id") != "out-1" || stanza.Child(xmppwire.NSClient, "body").Text != "queued while offline" {
			t.Fatalf("unexpected stanza sent")
		}
	case <-time.After(time.Second):
		t.Fatal("outbox job was not sent")
	}
	// Enqueuing the same origin again must not create a second job.
	if again, err := e.Enqueue(ctx, event); err != nil || again != jobID {
		t.Fatalf("re-enqueue = %q, %v", again, err)
	}
}

func TestOutboxRetriesTransientSendFailure(t *testing.T) {
	parallelTest(t)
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
	eventually(t, "retried job sent", func() bool {
		job, err := e.store.Get(context.Background(), jobID)
		return err == nil && job.State == reliability.JobSent && job.Attempts == 2
	})
	select {
	case <-conn.sent:
	default:
		t.Fatal("retry never reached the wire")
	}
}

func TestBridgeOwnEchoIsSuppressed(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, _ := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	startEngine(t, e)
	waitConnected(t, e)
	// Reconnect processing resets joined state, so mark the room joined after
	// the connection is established but before exercising the live echo path.
	e.mu.Lock()
	e.rooms[room.String()] = &mucRoom{room: room, nick: "me", joined: true, occupants: map[string]groups.Occupant{}}
	e.mu.Unlock()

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
	echo.Add(xmppwire.New(xmppwire.NSStanzaID, "stanza-id").SetAttr("by", room.String()).SetAttr("id", "room-stanza"))
	conn.in <- echo
	eventually(t, "suppressed echo identifiers reach sink", func() bool { return sink.echoCount() == 1 })
	if sink.count() != 0 {
		t.Fatal("bridge's own MUC echo was delivered to Matrix")
	}
	sink.mu.Lock()
	echoEv := sink.echoEvents[0]
	sink.mu.Unlock()
	if len(echoEv.StanzaIDs) != 1 || echoEv.StanzaIDs[0].By != room.String() || echoEv.StanzaIDs[0].ID != "room-stanza" {
		t.Fatalf("echo identifiers = %#v", echoEv.StanzaIDs)
	}
}

func TestAutomaticReceiptOnlyForInboundRequest(t *testing.T) {
	parallelTest(t)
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

func mamFinResult(from, queryID string, complete bool, first, last, count string) *xmppwire.Element {
	iq := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", queryID)
	if from != "" {
		iq.SetAttr("from", from)
	}
	fin := xmppwire.New(xmppwire.NSMAM, "fin")
	if complete {
		fin.SetAttr("complete", "true")
	}
	if first != "" || last != "" || count != "" {
		set := xmppwire.New(xmppwire.NSMAMRSM, "set")
		if first != "" {
			set.Add(xmppwire.WithText(xmppwire.NSMAMRSM, "first", first))
		}
		if last != "" {
			set.Add(xmppwire.WithText(xmppwire.NSMAMRSM, "last", last))
		}
		if count != "" {
			set.Add(xmppwire.WithText(xmppwire.NSMAMRSM, "count", count))
		}
		fin.Add(set)
	}
	iq.Add(fin)
	return iq
}

func TestMAMPageDeliveredBeforeCompletionAndCursorStored(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, store := newTestEngine(conn)
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Child(xmppwire.NSMAM, "query") == nil {
			return
		}
		query := stanza.Child(xmppwire.NSMAM, "query")
		queryID := query.Attr("queryid")
		go func() {
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String())
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-1")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			inner := directMessage("mam-origin")
			inner.Attrs = nil
			inner.SetAttr("from", "peer@example.org/phone").SetAttr("to", "me@example.com").SetAttr("type", "chat")
			forwarded.Add(inner)
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			conn.in <- mamFinResult(account.String(), queryID, true, "arc-0", "arc-1", "1")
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
	parallelTest(t)
	e, _, _, _ := newTestEngine()
	if _, err := e.FetchMAM(context.Background(), messaging.DirectChat(peer), ""); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("error = %v", err)
	}
}

func TestUploadDiscoversServiceAndPutsFile(t *testing.T) {
	parallelTest(t)
	var uploaded []byte
	var gotAuth, gotType string
	sawSlotOnly := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotType = r.Header.Get("Content-Type")
		sawSlotOnly = r.Header.Get("X-Slot-Only") == "must-be-included"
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
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id).SetAttr("from", account.Domain)
			query := xmppwire.New(xmppwire.NSDiscoItems, "query")
			query.Add(xmppwire.New(xmppwire.NSDiscoItems, "item").SetAttr("jid", "upload.example.com"))
			reply.Add(query)
		case stanza.Child(xmppwire.NSDiscoInfo, "query") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id).SetAttr("from", "upload.example.com")
			query := xmppwire.New(xmppwire.NSDiscoInfo, "query")
			query.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", xmppwire.NSHTTPUpload))
			x := xmppwire.New(xmppwire.NSDataForm, "x").SetAttr("type", "result")
			x.Add(xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", "FORM_TYPE").
				Add(xmppwire.WithText(xmppwire.NSDataForm, "value", xmppwire.NSHTTPUpload)))
			x.Add(xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", "max-file-size").
				Add(xmppwire.WithText(xmppwire.NSDataForm, "value", "1024")))
			query.Add(x)
			reply.Add(query)
		case stanza.Child(xmppwire.NSHTTPUpload, "request") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id).SetAttr("from", "upload.example.com")
			slot := xmppwire.New(xmppwire.NSHTTPUpload, "slot")
			slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "put").SetAttr("url", server.URL+"/upload").
				Add(xmppwire.WithText(xmppwire.NSHTTPUpload, "header", "Bearer token").SetAttr("name", "Authorization"),
					xmppwire.WithText(xmppwire.NSHTTPUpload, "header", "image/x-required").SetAttr("name", "Content-Type"),
					xmppwire.WithText(xmppwire.NSHTTPUpload, "header", "must-be-included").SetAttr("name", "X-Slot-Only")))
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
	if url != server.URL+"/get/file" || string(uploaded) != "png-data" || gotAuth != "Bearer token" || gotType != "image/x-required" || !sawSlotOnly {
		t.Fatalf("upload result url=%q data=%q auth=%q type=%q slot_only=%v", url, uploaded, gotAuth, gotType, sawSlotOnly)
	}
}

func TestUploadRejectsEmptyFile(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, _ := newTestEngine(conn)
	e.cfg.UploadService = "upload.example.com"
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	if _, err := e.UploadFile(context.Background(), "empty", "text/plain", nil); err == nil {
		t.Fatal("empty upload accepted")
	}
}

func TestUploadRejectsOversizeBeforeRequestingSlot(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	var slotRequests atomic.Int64
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza.Name.Local != "iq" || stanza.Attr("type") != "get" {
			return
		}
		var reply *xmppwire.Element
		switch {
		case stanza.Child(xmppwire.NSDiscoItems, "query") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id")).SetAttr("from", account.Domain)
			reply.Add(xmppwire.New(xmppwire.NSDiscoItems, "query").
				Add(xmppwire.New(xmppwire.NSDiscoItems, "item").SetAttr("jid", "upload.example.com")))
		case stanza.Child(xmppwire.NSDiscoInfo, "query") != nil:
			reply = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id")).SetAttr("from", "upload.example.com")
			query := xmppwire.New(xmppwire.NSDiscoInfo, "query")
			query.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", xmppwire.NSHTTPUpload))
			x := xmppwire.New(xmppwire.NSDataForm, "x").SetAttr("type", "result")
			x.Add(xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", "FORM_TYPE").
				Add(xmppwire.WithText(xmppwire.NSDataForm, "value", xmppwire.NSHTTPUpload)))
			x.Add(xmppwire.New(xmppwire.NSDataForm, "field").SetAttr("var", "max-file-size").
				Add(xmppwire.WithText(xmppwire.NSDataForm, "value", "4")))
			query.Add(x)
			reply.Add(query)
		case stanza.Child(xmppwire.NSHTTPUpload, "request") != nil:
			slotRequests.Add(1)
			return
		default:
			return
		}
		conn.in <- reply
	}
	e, _, _, _ := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	_, err := e.UploadFile(context.Background(), "large.bin", "application/octet-stream", []byte("12345"))
	if !errors.Is(err, media.ErrFetchTooLarge) {
		t.Fatalf("oversize upload error = %v", err)
	}
	if slotRequests.Load() != 0 {
		t.Fatalf("oversize upload requested %d slot(s)", slotRequests.Load())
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
	parallelTest(t)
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

func TestLeaveMUCUnblocksPendingJoinAndRemovesSubscription(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	room := identity.MustParseJID("room@conference.example.org")

	joinDone := make(chan error, 1)
	go func() { joinDone <- e.JoinMUC(context.Background(), room, "me") }()
	eventually(t, "MUC join presence", func() bool {
		select {
		case stanza := <-conn.sent:
			return stanza.Name.Local == "presence" && stanza.Attr("to") == room.String()+"/me"
		default:
			return false
		}
	})
	if err := e.LeaveMUC(context.Background(), room); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-joinDone:
		if err == nil || !strings.Contains(err.Error(), "room left before join completed") {
			t.Fatalf("pending join result after leave = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending join was not released by leave")
	}
	eventually(t, "MUC leave presence", func() bool {
		select {
		case stanza := <-conn.sent:
			return stanza.Name.Local == "presence" && stanza.Attr("to") == room.String()+"/me" &&
				stanza.Attr("type") == "unavailable"
		default:
			return false
		}
	})
	eventually(t, "desired MUC removal", func() bool {
		subs, err := store.ListMUCs(context.Background(), account)
		return err == nil && len(subs) == 0
	})
	if e.Joined(room) {
		t.Fatal("left room remains joined")
	}
}

func TestJoinMUCErrorRemovesDesiredRoom(t *testing.T) {
	parallelTest(t)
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
	parallelTest(t)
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
	parallelTest(t)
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
	parallelTest(t)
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
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String())
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-9")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			forwarded.Add(directMessage("captured"))
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			conn.in <- mamFinResult(account.String(), queryID, true, "", "", "")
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
	parallelTest(t)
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
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String())
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-1")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			forwarded.Add(directMessage("missed"))
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			conn.in <- mamFinResult(account.String(), queryID, true, "", "", "")
		}()
	}
	e, _, sink, store := newTestEngine(conn)
	e.cfg.HistorySync = true
	chat := messaging.DirectChat(peer)
	if err := store.SetCursor(context.Background(), account, MAMCursorScope(chat), "arc-0"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCursor(context.Background(), account, accountArchiveCursor, "arc-0"); err != nil {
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

func TestGroupMessageUsesDisclosedOccupantIdentity(t *testing.T) {
	parallelTest(t)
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
	spoof := xmppwire.New(xmppwire.NSMUCUser, "x")
	spoof.Add(xmppwire.New(xmppwire.NSMUCUser, "item").SetAttr("id", "me").SetAttr("nick", "me").SetAttr("jid", "victim@example.net"))
	msg.Add(spoof)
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
	parallelTest(t)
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

func TestSelfUnavailableForgetsSubscription(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, _, store := newTestEngine(conn)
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
	conn.in <- mucPresence(room.String(), "me", "unavailable", "member", "participant", "", "110")
	eventually(t, "subscription removed", func() bool {
		subs, err := store.ListMUCs(context.Background(), account)
		return err == nil && len(subs) == 0 && !e.Joined(room)
	})
}

func TestExpiredInboxEventIsDropped(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, sink, store := newTestEngine(conn)
	sink.fail = 10
	created := time.Now().Add(-2 * reliability.InboxRetryMaxAge)
	if _, err := store.PutInbox(context.Background(), reliability.InboxItem{
		ID: "old-inbox", Account: account, Portal: "dm:peer@example.org", Payload: []byte(`{}`),
		CreatedAt: created, NextAttempt: created,
	}); err != nil {
		t.Fatal(err)
	}
	startEngine(t, e)
	eventually(t, "expired inbox removed", func() bool {
		items, err := store.ListInboxDue(context.Background(), account, time.Now(), 10)
		return err == nil && len(items) == 0
	})
}

func TestSelfNickChangeKeepsOtherOccupants(t *testing.T) {
	parallelTest(t)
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
	eventually(t, "new self nick", func() bool { return e.isSelfOccupant(room, "newme") })
	if len(e.Occupants(room)) != 2 {
		t.Fatalf("other occupants were lost on self nick change: %#v", e.Occupants(room))
	}
}

type ackingConn struct {
	*fakeConn
	mu    sync.Mutex
	acked []*xmppwire.Element
}

func (a *ackingConn) Acknowledge(stanza *xmppwire.Element) error {
	if stanza == nil || stanza.Name.Local != "message" {
		return nil
	}
	a.mu.Lock()
	a.acked = append(a.acked, stanza)
	a.mu.Unlock()
	return nil
}

func (a *ackingConn) ackCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.acked)
}

func TestInboundIsAcknowledgedOnlyAfterDurableSpool(t *testing.T) {
	parallelTest(t)
	base := newFakeConn()
	conn := &ackingConn{fakeConn: base}
	e, _, sink, _ := newTestEngine(conn)
	sink.fail = 1
	startEngine(t, e)
	conn.in <- directMessage("spool-1")
	eventually(t, "message is acknowledged before Matrix delivery", func() bool { return conn.ackCount() == 1 })
	// The failed sink attempt must not make the stanza replay necessary: the
	// inbox retries it independently of the XMPP acknowledgement.
	eventually(t, "spooled message is retried", func() bool { return sink.count() == 1 })
	if got := conn.ackCount(); got != 1 {
		t.Fatalf("message was acknowledged %d times", got)
	}
}

type ambiguousConn struct {
	*fakeConn
	sends int
}

func (a *ambiguousConn) Send(ctx context.Context, stanza *xmppwire.Element) error {
	if stanza != nil && stanza.Name.Local == "message" {
		a.sends++
		return xmppconn.ErrAmbiguousSend
	}
	return a.fakeConn.Send(ctx, stanza)
}

func TestAmbiguousSendIsNotRetried(t *testing.T) {
	parallelTest(t)
	conn := &ambiguousConn{fakeConn: newFakeConn()}
	dialer := &fakeDialer{conns: []Connection{conn}}
	store := reliability.NewMemoryStore()
	cfg := Config{
		Account: account, Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}
	e := New(cfg, dialer, store, newSink(), zerolog.Nop())
	startEngine(t, e)
	jobID, err := e.Enqueue(context.Background(), &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "ambiguous", Body: "once",
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "ambiguous job becomes terminal", func() bool {
		job, err := store.Get(context.Background(), jobID)
		return err == nil && job.State == reliability.JobUncertain
	})
	time.Sleep(20 * time.Millisecond)
	if conn.sends != 1 {
		t.Fatalf("ambiguous message was sent %d times", conn.sends)
	}
}

type blockingConn struct {
	*fakeConn
	blockBody string
	started   chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (b *blockingConn) Send(ctx context.Context, stanza *xmppwire.Element) error {
	if body := stanza.Child(xmppwire.NSClient, "body"); body != nil && body.Text == b.blockBody {
		b.once.Do(func() { close(b.started) })
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		case <-b.closed:
			return errors.New("closed")
		}
	}
	return b.fakeConn.Send(ctx, stanza)
}

func TestOneBlockedPortalDoesNotBlockAnother(t *testing.T) {
	parallelTest(t)
	conn := &blockingConn{fakeConn: newFakeConn(), blockBody: "slow", started: make(chan struct{}), release: make(chan struct{})}
	otherPeer := identity.MustParseJID("other@example.org")
	dialer := &fakeDialer{conns: []Connection{conn}}
	store := reliability.NewMemoryStore()
	e := New(Config{
		Account: account, Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}, dialer, store, newSink(), zerolog.Nop())
	startEngine(t, e)
	ctx := context.Background()
	if _, err := e.Enqueue(ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "slow-portal", Body: "slow",
	}); err != nil {
		t.Fatal(err)
	}
	<-conn.started
	if _, err := e.Enqueue(ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(otherPeer),
		Sender: account, OriginID: "fast-portal", Body: "fast",
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case stanza := <-conn.sent:
		if stanza.Attr("id") != "fast-portal" {
			t.Fatalf("unexpected first stanza %q", stanza.Attr("id"))
		}
	case <-time.After(time.Second):
		t.Fatal("second portal was blocked by the first")
	}
	close(conn.release)
}

type permanentDialer struct {
	done chan struct{}
}

func (d *permanentDialer) Dial(context.Context, identity.JID) (Connection, error) {
	close(d.done)
	return nil, xmppconn.Permanent("credentials", errors.New("rejected"))
}

func TestPermanentDialFailureStopsReconnect(t *testing.T) {
	parallelTest(t)
	dialer := &permanentDialer{done: make(chan struct{})}
	store := reliability.NewMemoryStore()
	e := New(Config{Account: account}, dialer, store, newSink(), zerolog.Nop())
	done := make(chan struct{})
	go func() {
		e.Run(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("permanent authentication failure kept retrying")
	}
}

type timeoutDialer struct{}

func (timeoutDialer) Dial(ctx context.Context, _ identity.JID) (Connection, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestDialAttemptHasBoundedTimeout(t *testing.T) {
	parallelTest(t)
	store := reliability.NewMemoryStore()
	e := New(Config{Account: account, ConnectTimeout: 20 * time.Millisecond, Reconnect: reliability.BackoffConfig{
		Base: time.Millisecond, Max: time.Millisecond,
	}}, timeoutDialer{}, store, newSink(), zerolog.Nop())
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	e.Run(ctx)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("dial timeout was not bounded: %v", elapsed)
	}
}

func TestGroupSendWaitsForConfirmedJoin(t *testing.T) {
	parallelTest(t)
	room := identity.MustParseJID("room@conference.example.org")
	conn := newFakeConn()
	dialer := &fakeDialer{conns: []Connection{conn}}
	store := reliability.NewMemoryStore()
	if err := store.PutMUC(context.Background(), account, reliability.MUCSubscription{Room: room, Nick: "me"}); err != nil {
		t.Fatal(err)
	}
	e := New(Config{
		Account: account, Reconnect: reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}, dialer, store, newSink(), zerolog.Nop())
	startEngine(t, e)
	select {
	case stanza := <-conn.sent:
		if stanza.Name.Local != "presence" || !strings.HasPrefix(stanza.Attr("to"), room.String()+"/") {
			t.Fatalf("expected join presence, got %s to %s", stanza.Name.Local, stanza.Attr("to"))
		}
	case <-time.After(time.Second):
		t.Fatal("join presence not sent")
	}
	if _, err := e.Enqueue(context.Background(), &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.GroupChat(room),
		Sender: account, OccupantID: "occupant", OccupantNick: "me", OriginID: "before-join", Body: "must wait",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(25 * time.Millisecond)
	for {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local == "message" {
				t.Fatalf("group message sent before join confirmation: %s", stanza.Attr("id"))
			}
		default:
			goto joined
		}
	}
joined:
	conn.in <- mucPresence(room.String(), "me", "", "owner", "moderator", "", "110")
	deadline := time.After(time.Second)
	for {
		select {
		case stanza := <-conn.sent:
			if stanza.Name.Local == "iq" {
				continue // room capability discovery is independent of the outbox
			}
			if stanza.Attr("id") != "before-join" {
				t.Fatalf("unexpected stanza after join: %q", stanza.Attr("id"))
			}
			return
		case <-deadline:
			t.Fatal("group message was not released after join confirmation")
		}
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestInboundLogsDoNotContainMessageBodies(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	var logs lockedBuffer
	log := zerolog.New(&logs).Level(zerolog.DebugLevel)
	store := reliability.NewMemoryStore()
	e := New(Config{
		Account: account, AutoReceipts: true,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}, &fakeDialer{conns: []Connection{conn}}, store, newSink(), log)
	startEngine(t, e)
	msg := directMessage("log-secret")
	if body := msg.Child(xmppwire.NSClient, "body"); body != nil {
		body.Text = "body-must-not-be-logged"
	}
	conn.in <- msg
	eventually(t, "message logged", func() bool { return strings.Contains(logs.String(), "Inbound XMPP event handed to bridgev2") })
	if strings.Contains(logs.String(), "body-must-not-be-logged") {
		t.Fatal("message body appeared in logs")
	}
}

func TestInfoLogsAreQuietAndExcludeMessageContent(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	var logs lockedBuffer
	log := zerolog.New(&logs).Level(zerolog.InfoLevel)
	store := reliability.NewMemoryStore()
	e := New(Config{
		Account: account, AutoReceipts: true,
		Reconnect:     reliability.BackoffConfig{Base: time.Millisecond, Max: time.Millisecond},
		ClaimInterval: time.Millisecond, Now: time.Now, RandomFloat: func() float64 { return 0.5 },
	}, &fakeDialer{conns: []Connection{conn}}, store, newSink(), log)
	startEngine(t, e)
	waitConnected(t, e)
	jobID, err := e.Enqueue(context.Background(), &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "info-quiet", Body: "info-secret-body", Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "message sent", func() bool {
		job, err := store.Get(context.Background(), jobID)
		return err == nil && job.State == reliability.JobSent
	})
	output := logs.String()
	if !strings.Contains(output, "Connected XMPP account") {
		t.Fatalf("info log missing connection lifecycle: %s", output)
	}
	for _, forbidden := range []string{"info-secret-body", "Queued XMPP outbox job", "Sending XMPP outbox job", "Prepared outbound XMPP message"} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("info log contained %q: %s", forbidden, output)
		}
	}
}

type subjectRecordingSink struct {
	*collectingSink
	mu       sync.Mutex
	subjects []string
}

func (s *subjectRecordingSink) HandleMUCSubject(_ context.Context, _ identity.JID, subject string) error {
	s.mu.Lock()
	s.subjects = append(s.subjects, subject)
	s.mu.Unlock()
	return nil
}

func (s *subjectRecordingSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.subjects...)
}

func TestInboundMUCSubjectOnlyForwardsJoinedRoomTransitions(t *testing.T) {
	parallelTest(t)
	conn := newFakeConn()
	e, _, baseSink, _ := newTestEngine(conn)
	sink := &subjectRecordingSink{collectingSink: baseSink}
	e.sink = sink
	room := identity.MustParseJID("room@conference.example.org")
	ctx := context.Background()
	subjectMessage := func(from, subject, origin string) *xmppwire.Element {
		msg := xmppwire.New(xmppwire.NSClient, "message").
			SetAttr("from", from).SetAttr("type", "groupchat").SetAttr("id", origin)
		msg.Add(xmppwire.WithText("", "subject", subject))
		return msg
	}
	if err := e.handleMessage(ctx, conn, subjectMessage(room.String()+"/bob", "before join", "subject-0")); err != nil {
		t.Fatal(err)
	}
	if got := sink.snapshot(); len(got) != 0 {
		t.Fatalf("unjoined room subject forwarded: %v", got)
	}
	e.mu.Lock()
	e.rooms[room.String()] = &mucRoom{
		room: room, nick: "me", joined: true, occupants: map[string]groups.Occupant{},
	}
	e.mu.Unlock()
	for _, stanza := range []*xmppwire.Element{
		subjectMessage(room.String()+"/bob", "First topic", "subject-1"),
		subjectMessage(room.String()+"/bob", "First topic", "subject-2"),
		subjectMessage(room.String()+"/bob", "", "subject-3"),
	} {
		if err := e.handleMessage(ctx, conn, stanza); err != nil {
			t.Fatal(err)
		}
	}
	got := sink.snapshot()
	if len(got) != 2 || got[0] != "First topic" || got[1] != "" {
		t.Fatalf("forwarded subjects = %q, want first topic then cleared", got)
	}
	if e.Subject(room) != "" {
		t.Fatalf("cleared subject = %q", e.Subject(room))
	}
}
