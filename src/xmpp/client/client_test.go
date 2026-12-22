package xmppclient

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"mellium.im/sasl"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestDialerRejectsUnsafeOrMismatchedConfigBeforeNetwork(t *testing.T) {
	account := identity.MustParseJID("alice@example.org")
	d := &Dialer{Creds: Credentials{Account: account, Password: "secret"}}

	if _, err := d.Dial(context.Background(), identity.MustParseJID("bob@example.org")); err == nil {
		t.Fatal("mismatched account accepted")
	}
	d.Creds.Password = ""
	if _, err := d.Dial(context.Background(), account); err == nil {
		t.Fatal("empty password accepted")
	}
	d.Creds.Password = "secret"
	d.Creds.TLSConfig = &tls.Config{InsecureSkipVerify: true}
	if _, err := d.Dial(context.Background(), account); err == nil || !strings.Contains(err.Error(), "verification") {
		t.Fatalf("insecure TLS config error = %v", err)
	}
}

func TestPermanentAuthClassification(t *testing.T) {
	if !isPermanentAuthError(sasl.ErrAuthn) {
		t.Fatal("structured SASL authentication failure was not classified as permanent")
	}
	for _, err := range []error{
		errors.New("connection reset by peer"),
		errors.New("stream error: not-authorized"),
	} {
		if isPermanentAuthError(err) {
			t.Fatalf("non-SASL error %v was classified as a permanent authentication failure", err)
		}
	}
}

func TestOutboundAcknowledgementIsCumulativeAndMonotonic(t *testing.T) {
	c := &connection{smWaiters: make(map[uint64]chan struct{}), smSent: 3}
	w1, w2, w3 := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.smWaiters[1], c.smWaiters[2], c.smWaiters[3] = w1, w2, w3
	if !c.applyOutboundAck(2) {
		t.Fatal("valid acknowledgement was rejected")
	}
	for seq, ch := range map[uint64]chan struct{}{1: w1, 2: w2} {
		select {
		case <-ch:
		default:
			t.Fatalf("sequence %d was not acknowledged", seq)
		}
	}
	select {
	case <-w3:
		t.Fatal("sequence 3 was acknowledged too early")
	default:
	}
	if !c.applyOutboundAck(1) {
		t.Fatal("lower acknowledgement was rejected")
	}
	if len(c.smWaiters) != 1 {
		t.Fatalf("a delayed acknowledgement removed the wrong waiters: %v", c.smWaiters)
	}
	if c.applyOutboundAck(4) {
		t.Fatal("acknowledgement beyond the sent count was accepted")
	}
	c.applyOutboundAck(3)
	select {
	case <-w3:
	default:
		t.Fatal("sequence 3 was not acknowledged")
	}
}

type memoryResumeStore struct {
	mu      sync.Mutex
	session *xmppconn.ResumableSession
	saves   int
}

func cloneResumable(s *xmppconn.ResumableSession) *xmppconn.ResumableSession {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Unacked = append([]xmppconn.ResumableStanza(nil), s.Unacked...)
	return &cp
}

func (m *memoryResumeStore) LoadResumableSession(context.Context, identity.JID) (*xmppconn.ResumableSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneResumable(m.session), nil
}
func (m *memoryResumeStore) SaveResumableSession(_ context.Context, _ identity.JID, s xmppconn.ResumableSession) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.session = &s
	m.saves++
	return nil
}
func (m *memoryResumeStore) DeleteResumableSession(context.Context, identity.JID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.session = nil
	return nil
}
func (m *memoryResumeStore) current() *xmppconn.ResumableSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneResumable(m.session)
}

func TestAcknowledgementPersistsHandledCount(t *testing.T) {
	account := identity.MustParseJID("me@example.com")
	store := &memoryResumeStore{session: &xmppconn.ResumableSession{StreamID: "id", Account: account.String(), Inbound: 0}}
	c := &connection{
		account: account, resumeStore: store, resume: store.session,
		smWaiters: make(map[uint64]chan struct{}), inboundSeqs: make(map[*xmppwire.Element]uint64),
		inboundDone: make(map[uint64]bool), inboundAcked: 0,
	}
	el := xmppwire.New(xmppwire.NSClient, "message")
	c.inboundSeq = 1
	c.inboundSeqs[el] = 1
	if err := c.Acknowledge(el); err != nil {
		t.Fatal(err)
	}
	if saved := store.current(); saved == nil || saved.Inbound != 1 {
		t.Fatalf("persisted session = %#v", saved)
	}
	if c.inboundAcked != 1 {
		t.Fatalf("in-memory handled count = %d", c.inboundAcked)
	}
}

func TestInboundQueueAppliesBackpressure(t *testing.T) {
	c := &connection{
		eventNotify: make(chan struct{}, 1),
		eventSpace:  make(chan struct{}, 1),
		done:        make(chan struct{}),
	}
	first := xmppwire.New(xmppwire.NSClient, "message")
	first.Text = strings.Repeat("a", maxQueuedEventBytes/2+1024)
	second := xmppwire.New(xmppwire.NSClient, "message")
	second.Text = strings.Repeat("b", maxQueuedEventBytes/2+1024)
	if err := c.enqueueEvent(first); err != nil {
		t.Fatal(err)
	}
	enqueued := make(chan error, 1)
	go func() { enqueued <- c.enqueueEvent(second) }()
	select {
	case err := <-enqueued:
		t.Fatalf("queue did not apply backpressure: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	got, err := c.Next(context.Background())
	if err != nil || got != first {
		t.Fatalf("first event = %p, %v", got, err)
	}
	select {
	case err := <-enqueued:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("producer did not resume after queue space was freed")
	}
	got, err = c.Next(context.Background())
	if err != nil || got != second {
		t.Fatalf("second event = %p, %v", got, err)
	}
}

type failingResumeStore struct{ err error }

func (f failingResumeStore) LoadResumableSession(context.Context, identity.JID) (*xmppconn.ResumableSession, error) {
	return nil, nil
}

func (f failingResumeStore) SaveResumableSession(context.Context, identity.JID, xmppconn.ResumableSession) error {
	return f.err
}

func (f failingResumeStore) DeleteResumableSession(context.Context, identity.JID) error {
	return nil
}

func TestOutboundRegistrationRollsBackWhenPersistenceFails(t *testing.T) {
	account := identity.MustParseJID("me@example.com")
	saveErr := errors.New("disk full")
	c := &connection{
		account:     account,
		resumeStore: failingResumeStore{err: saveErr},
		resume:      &xmppconn.ResumableSession{StreamID: "stream"},
		smEnabled:   true, smUnacked: make(map[uint64]*xmppwire.Element),
		smWaiters: make(map[uint64]chan struct{}),
	}
	stanza := xmppwire.New(xmppwire.NSClient, "message")
	seq, wait, enabled, err := c.prepareOutboundLocked(stanza, true)
	if !errors.Is(err, saveErr) || !strings.Contains(err.Error(), "persist outbound XMPP stanza") {
		t.Fatalf("prepare error = %v", err)
	}
	if seq != 0 || wait != nil || enabled {
		t.Fatalf("failed preparation = seq %d wait %v enabled %v", seq, wait, enabled)
	}
	if c.smSent != 0 || len(c.smUnacked) != 0 || len(c.smWaiters) != 0 {
		t.Fatalf("registration was not rolled back: sent=%d unacked=%d waiters=%d",
			c.smSent, len(c.smUnacked), len(c.smWaiters))
	}
}
