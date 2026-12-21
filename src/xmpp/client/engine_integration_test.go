package xmppclient

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "modernc.org/sqlite"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

type engineTestSink struct {
	events  chan *messaging.Event
	results chan engineTestResult
	states  chan engine.State
}

type engineTestResult struct {
	jobID string
	event *messaging.Event
	state reliability.JobState
	err   error
}

func newEngineTestSink() *engineTestSink {
	return &engineTestSink{
		events:  make(chan *messaging.Event, 8),
		results: make(chan engineTestResult, 8),
		states:  make(chan engine.State, 16),
	}
}

func (s *engineTestSink) HandleEvent(_ context.Context, ev *messaging.Event) error {
	s.events <- ev
	return nil
}

func (s *engineTestSink) HandleSendResult(_ context.Context, jobID string, ev *messaging.Event, state reliability.JobState, err error) {
	s.results <- engineTestResult{jobID: jobID, event: ev, state: state, err: err}
}

func (s *engineTestSink) HandleConnectionState(_ context.Context, state engine.State, _ error) {
	s.states <- state
}

func openEngineTestStore(t *testing.T) *store.SQLStore {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.db")
	raw, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	db, err := dbutil.NewWithDB(raw, "sqlite")
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s := store.New(db, zerolog.Nop())
	if err := s.Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func waitForChannel[T any](t *testing.T, ch <-chan T, timeout time.Duration, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(timeout):
		var zero T
		t.Fatalf("timed out waiting for %s", what)
		return zero
	}
}

func TestRealEngineSendsAndReceivesThroughRealMelliumSession(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 2 * time.Second
	dialer.Store = &memoryResumeStore{}
	account := identity.MustParseJID("me@example.com")
	peer := identity.MustParseJID("peer@example.org")
	sink := newEngineTestSink()
	eng := engine.New(engine.Config{
		Account: account, OutboundTimeout: 2 * time.Second,
	}, dialer, openEngineTestStore(t), sink, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan struct{})
	go func() {
		eng.Run(ctx)
		close(runDone)
	}()

	waitForChannel(t, sink.states, 3*time.Second, "initial connection attempt")
	waitForChannel(t, sink.states, 3*time.Second, "connected state") // Connected is the second state after Connecting.
	if !srv.waitFor(time.Second, func() bool { return srv.streamManagementEnabled() }) {
		t.Fatal("stream management did not enable")
	}

	outbound := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Sender: account,
		Chat: messaging.DirectChat(peer), OriginID: "engine-origin-1",
		Body: "sent through engine", Timestamp: time.Now().UTC(), Markable: true, ReceiptRequested: true,
	}
	if _, err := eng.Enqueue(context.Background(), outbound); err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	result := waitForChannel(t, sink.results, 3*time.Second, "outbound completion")
	if result.state != reliability.JobSent || result.err != nil {
		t.Fatalf("outbound result = %#v", result)
	}
	if !srv.waitFor(2*time.Second, func() bool {
		for _, node := range srv.receivedLocal("message") {
			if body := node.child("jabber:client", "body"); body != nil && body.Text == "sent through engine" {
				return true
			}
		}
		return false
	}) {
		t.Fatal("outbound message did not reach the XMPP server")
	}

	srv.sendMessage("incoming-1", peer.String()+"/phone", "from the server")
	inbound := waitForChannel(t, sink.events, 3*time.Second, "inbound event")
	if inbound.Kind != messaging.EventMessage || inbound.Body != "from the server" || inbound.RawID != "incoming-1" || inbound.RemoteID == "" {
		t.Fatalf("inbound event = %#v", inbound)
	}
	if !inbound.Sender.EqualBare(peer) {
		t.Fatalf("inbound sender = %v, want %v", inbound.Sender, peer)
	}
	if !srv.waitFor(2*time.Second, func() bool {
		acks := srv.incomingAcks()
		return len(acks) > 0 && acks[len(acks)-1] >= 1
	}) {
		t.Fatal("inbound message was not acknowledged after sink accepted it")
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("engine did not stop after cancellation")
	}
}

func TestRealEngineAnswersInboundIQSetExactlyOnce(t *testing.T) {
	srv := newScriptedXMPPServer(t, defaultPeerConfig())
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	dialer.AckTimeout = 2 * time.Second
	dialer.Store = &memoryResumeStore{}
	account := identity.MustParseJID("me@example.com")
	peer := identity.MustParseJID("peer@example.org")
	sink := newEngineTestSink()
	eng := engine.New(engine.Config{
		Account: account, OutboundTimeout: 2 * time.Second,
	}, dialer, openEngineTestStore(t), sink, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan struct{})
	go func() {
		eng.Run(ctx)
		close(runDone)
	}()
	waitForChannel(t, sink.states, 3*time.Second, "initial connection attempt")
	waitForChannel(t, sink.states, 3*time.Second, "connected state")
	if !srv.waitFor(time.Second, func() bool { return srv.streamManagementEnabled() }) {
		t.Fatal("stream management did not enable")
	}

	srv.sendRawStanza(`<iq xmlns='jabber:client' type='set' id='engine-set-1' from='example.com'><unknown xmlns='urn:example:test'/></iq>`)
	if !srv.waitFor(2*time.Second, func() bool {
		for _, node := range srv.receivedLocal("iq") {
			if node.attr("id") == "engine-set-1" {
				return true
			}
		}
		return false
	}) {
		t.Fatal("engine did not answer inbound IQ set")
	}
	// Give Mellium's former automatic response path time to produce a duplicate.
	time.Sleep(100 * time.Millisecond)
	var responses []peerNode
	for _, node := range srv.receivedLocal("iq") {
		if node.attr("id") == "engine-set-1" {
			responses = append(responses, node)
		}
	}
	if len(responses) != 1 {
		t.Fatalf("IQ set responses = %d, want exactly 1: %#v", len(responses), responses)
	}
	if responses[0].attr("type") != "error" {
		t.Fatalf("IQ set response type = %q, want error", responses[0].attr("type"))
	}

	// The counted response must keep the stream-management sequence aligned.
	outbound := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Sender: account,
		Chat: messaging.DirectChat(peer), OriginID: "after-engine-set",
		Body: "still connected", Timestamp: time.Now().UTC(), Markable: true,
	}
	if _, err := eng.Enqueue(context.Background(), outbound); err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	result := waitForChannel(t, sink.results, 3*time.Second, "outbound completion after IQ set")
	if result.state != reliability.JobSent || result.err != nil {
		t.Fatalf("outbound result after IQ set = %#v", result)
	}
	if srv.connectionCount() != 1 {
		t.Fatalf("connection attempts = %d, want 1", srv.connectionCount())
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("engine did not stop after cancellation")
	}
}

func TestEnginePermanentAuthFailureStopsWithoutReconnectStorm(t *testing.T) {
	cfg := defaultPeerConfig()
	cfg.password = "different"
	srv := newScriptedXMPPServer(t, cfg)
	dialer := srv.dialer("secret")
	dialer.PingInterval = time.Hour
	account := identity.MustParseJID("me@example.com")
	sink := newEngineTestSink()
	eng := engine.New(engine.Config{Account: account}, dialer, openEngineTestStore(t), sink, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		// Run returns when credentials are permanently rejected.
		eng.Run(ctx)
		done <- nil
	}()
	// Drain states until BadCredentials or timeout.
	deadline := time.After(3 * time.Second)
	for {
		select {
		case state := <-sink.states:
			if state == engine.StateBadCredentials {
				goto sawBad
			}
		case <-deadline:
			t.Fatal("engine did not report bad credentials")
		}
	}
sawBad:
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("engine kept running after permanent authentication failure")
	}
	if srv.connectionCount() != 1 {
		t.Fatalf("connection attempts = %d, want 1", srv.connectionCount())
	}
}
