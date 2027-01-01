package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type testOMEMOStore struct {
	*reliability.MemoryStore
	mu       sync.Mutex
	recs     map[string]omemo.StoredAccount
	prepared map[string][]byte
	chats    map[string]string
}

func newTestOMEMOStore() *testOMEMOStore {
	return &testOMEMOStore{
		MemoryStore: reliability.NewMemoryStore(),
		recs:        make(map[string]omemo.StoredAccount),
		prepared:    make(map[string][]byte),
		chats:       make(map[string]string),
	}
}

func copyOMEMORec(r omemo.StoredAccount) omemo.StoredAccount { return r }

func (s *testOMEMOStore) LoadOMEMOAccount(_ context.Context, account identity.JID) (*omemo.StoredAccount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.recs[account.Bare().String()]
	if !ok {
		return nil, nil
	}
	cp := copyOMEMORec(rec)
	return &cp, nil
}

func (s *testOMEMOStore) CreateOMEMOAccount(_ context.Context, rec omemo.StoredAccount) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.recs[rec.Account]; exists {
		return 0, omemo.ErrStoreConflict
	}
	rec.Revision = 1
	s.recs[rec.Account] = copyOMEMORec(rec)
	return 1, nil
}

func (s *testOMEMOStore) saveLocked(rec omemo.StoredAccount, expected uint64) (uint64, error) {
	old, ok := s.recs[rec.Account]
	if !ok || old.Revision != expected {
		return 0, omemo.ErrStoreConflict
	}
	if rec.Generation == old.Generation {
		rec.Notice = old.Notice
	}
	rec.Revision = expected + 1
	s.recs[rec.Account] = copyOMEMORec(rec)
	return rec.Revision, nil
}

func (s *testOMEMOStore) SaveOMEMOAccount(_ context.Context, rec omemo.StoredAccount, expected uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(rec, expected)
}

func (s *testOMEMOStore) SaveOMEMOAccountWithPrepared(_ context.Context, rec omemo.StoredAccount, expected uint64, jobID string, payload []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rev, err := s.saveLocked(rec, expected)
	if err != nil {
		return 0, err
	}
	s.prepared[jobID] = append([]byte(nil), payload...)
	return rev, nil
}

func (s *testOMEMOStore) SaveOMEMOAccountWithInbox(ctx context.Context, rec omemo.StoredAccount, expected uint64, item reliability.InboxItem) (uint64, bool, error) {
	s.mu.Lock()
	rev, err := s.saveLocked(rec, expected)
	s.mu.Unlock()
	if err != nil {
		return 0, false, err
	}
	inserted, err := s.PutInbox(ctx, item)
	if err != nil {
		return 0, false, err
	}
	return rev, inserted, nil
}

func (s *testOMEMOStore) LoadOMEMOPrepared(_ context.Context, jobID string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := s.prepared[jobID]
	if raw == nil {
		return nil, nil
	}
	return append([]byte(nil), raw...), nil
}

func (s *testOMEMOStore) DeleteOMEMOPrepared(_ context.Context, jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.prepared, jobID)
	return nil
}

func (s *testOMEMOStore) SetOMEMONoticeState(_ context.Context, account identity.JID, generation uint64, state string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.recs[account.Bare().String()]
	if !ok || rec.Generation != generation || rec.Notice != omemo.NoticePending {
		return omemo.ErrStoreConflict
	}
	rec.Notice = state
	s.recs[account.Bare().String()] = rec
	return nil
}

func (s *testOMEMOStore) SetOMEMOChatMode(_ context.Context, account identity.JID, chat, mode string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := account.Bare().String() + "\x00" + chat
	if mode == omemo.ChatAuto {
		delete(s.chats, key)
	} else {
		s.chats[key] = mode
	}
	return nil
}

func (s *testOMEMOStore) GetOMEMOChatMode(_ context.Context, account identity.JID, chat string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chats[account.Bare().String()+"\x00"+chat], nil
}

type omemoChatNotice struct {
	Account identity.JID
	Chat    messaging.Chat
}

type omemoTestSink struct {
	*collectingSink
	mu          sync.Mutex
	notices     []omemo.StoredAccount
	chatNotices []omemoChatNotice
	failNotices int
	attempts    int
	results     []omemoSendResult
}

type omemoSendResult struct {
	jobID string
	event *messaging.Event
	state reliability.JobState
	err   error
}

func (s *omemoTestSink) HandleSendResult(_ context.Context, jobID string, event *messaging.Event, state reliability.JobState, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var eventCopy messaging.Event
	if event != nil {
		eventCopy = *event
	}
	s.results = append(s.results, omemoSendResult{jobID: jobID, event: &eventCopy, state: state, err: err})
}

func (s *omemoTestSink) resultForJob(jobID string) (omemoSendResult, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, result := range s.results {
		if result.jobID == jobID {
			return result, true
		}
	}
	return omemoSendResult{}, false
}

func (s *omemoTestSink) HandleOMEMOChatEnabled(_ context.Context, account identity.JID, chat messaging.Chat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chatNotices = append(s.chatNotices, omemoChatNotice{Account: account.Bare(), Chat: chat})
	return nil
}

func (s *omemoTestSink) chatNoticeSnapshot() []omemoChatNotice {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]omemoChatNotice(nil), s.chatNotices...)
}

func (s *omemoTestSink) eventsSnapshot() []*messaging.Event {
	s.collectingSink.mu.Lock()
	defer s.collectingSink.mu.Unlock()
	return append([]*messaging.Event(nil), s.collectingSink.events...)
}

func (s *omemoTestSink) noticeAttempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

func (s *omemoTestSink) setNoticeFailures(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failNotices = n
}

func (s *omemoTestSink) HandleOMEMODisabled(_ context.Context, _ identity.JID, rec *omemo.StoredAccount) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	if s.failNotices > 0 {
		s.failNotices--
		return errors.New("matrix unavailable")
	}
	s.notices = append(s.notices, *rec)
	return nil
}

func (s *omemoTestSink) noticeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.notices)
}

// omemoTestServer is an in-memory XMPP server with per-account PEP storage.
type omemoTestServer struct {
	mu       sync.Mutex
	conns    map[string]*omemoTestConn
	nodes    map[string]map[string]map[string]*xmppwire.Element
	features map[string]map[string]bool
	omitFrom map[string]bool
	// uploadPutURL and uploadGetURL, when set, let tests exercise XEP-0363
	// uploads through the same fake connection.
	uploadPutURL  string
	uploadGetURL  string
	messages      []*xmppwire.Element
	closed        map[string]bool
	listFetches   map[string]int
	discoFailures map[string]int
}

func newOMEMOTestServer() *omemoTestServer {
	s := &omemoTestServer{
		conns:         make(map[string]*omemoTestConn),
		nodes:         make(map[string]map[string]map[string]*xmppwire.Element),
		features:      make(map[string]map[string]bool),
		omitFrom:      make(map[string]bool),
		closed:        make(map[string]bool),
		listFetches:   make(map[string]int),
		discoFailures: make(map[string]int),
	}
	return s
}

func (s *omemoTestServer) listFetchCount(account, node string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listFetches[account+"\x00"+node]
}

func (s *omemoTestServer) setOmitFrom(account string, omit bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.omitFrom[account] = omit
}

func (s *omemoTestServer) setDiscoFailures(account string, failures int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discoFailures[account] = failures
}

func (s *omemoTestServer) setSupported(account string, supported bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	features := make(map[string]bool)
	if supported {
		for _, f := range omemoRequiredPEPFeatures {
			features[f] = true
		}
	}
	s.features[account] = features
}

func (s *omemoTestServer) register(conn *omemoTestConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conns[conn.account] = conn
	if _, ok := s.features[conn.account]; !ok {
		s.setSupportedLocked(conn.account, true)
	}
}

func (s *omemoTestServer) setSupportedLocked(account string, supported bool) {
	features := make(map[string]bool)
	if supported {
		for _, f := range omemoRequiredPEPFeatures {
			features[f] = true
		}
	}
	s.features[account] = features
}

func (s *omemoTestServer) unregister(conn *omemoTestConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns[conn.account] == conn {
		delete(s.conns, conn.account)
	}
	s.closed[conn.account] = true
}

func iqErrorResponse(id, condition string) *xmppwire.Element {
	iq := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "error").SetAttr("id", id)
	errEl := xmppwire.New(xmppwire.NSClient, "error").SetAttr("type", "cancel")
	errEl.Add(xmppwire.New("urn:ietf:params:xml:ns:xmpp-stanzas", condition))
	iq.Add(errEl)
	return iq
}

func (s *omemoTestServer) handleIQ(conn *omemoTestConn, iq *xmppwire.Element) {
	id := iq.Attr("id")
	requestAccount := conn.account
	if to := iq.Attr("to"); to != "" {
		if parsed, err := identity.ParseJID(to); err == nil {
			requestAccount = parsed.Bare().String()
		}
	}
	var response *xmppwire.Element
	s.mu.Lock()
	account := requestAccount
	if query := iq.Child(xmppwire.NSDiscoInfo, "query"); query != nil {
		if s.discoFailures[account] > 0 {
			s.discoFailures[account]--
			response = iqErrorResponse(id, "timeout")
		} else {
			response = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
			q := xmppwire.New(xmppwire.NSDiscoInfo, "query")
			for feat, enabled := range s.features[account] {
				if enabled {
					q.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", feat))
				}
			}
			response.Add(q)
		}
	} else if iq.Child(xmppwire.NSHTTPUpload, "request") != nil && s.uploadPutURL != "" {
		response = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
		slot := xmppwire.New(xmppwire.NSHTTPUpload, "slot")
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "put").SetAttr("url", s.uploadPutURL))
		slot.Add(xmppwire.New(xmppwire.NSHTTPUpload, "get").SetAttr("url", s.uploadGetURL))
		response.Add(slot)
	} else if pubsub := iq.Child(xmppwire.NSPubSub, "pubsub"); pubsub != nil {
		response = s.handlePubSubLocked(account, id, pubsub)
	} else if owner := iq.Child(xmppwire.NSPubSubOwner, "pubsub"); owner != nil {
		if owner.Child(xmppwire.NSPubSubOwner, "configure") != nil {
			response = xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
		} else {
			response = iqErrorResponse(id, "feature-not-implemented")
		}
	} else {
		response = iqErrorResponse(id, "service-unavailable")
	}
	omitFrom := s.omitFrom[account]
	s.mu.Unlock()
	if response != nil {
		attrs := response.Attrs[:0]
		for _, attr := range response.Attrs {
			if attr.Name.Local != "from" {
				attrs = append(attrs, attr)
			}
		}
		response.Attrs = attrs
		if !omitFrom {
			response.SetAttr("from", account)
		}
		select {
		case conn.in <- response:
		default:
		}
	}
}

func (s *omemoTestServer) handlePubSubLocked(account, id string, pubsub *xmppwire.Element) *xmppwire.Element {
	okResult := func() *xmppwire.Element {
		return xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
	}
	if publish := pubsub.Child(xmppwire.NSPubSub, "publish"); publish != nil {
		node := publish.Attr("node")
		if node == "" {
			return iqErrorResponse(id, "bad-request")
		}
		item := publish.Child(xmppwire.NSPubSub, "item")
		if item == nil || item.Attr("id") == "" || len(item.Children) != 1 {
			return iqErrorResponse(id, "bad-request")
		}
		if s.nodes[account] == nil {
			s.nodes[account] = make(map[string]map[string]*xmppwire.Element)
		}
		if s.nodes[account][node] == nil {
			s.nodes[account][node] = make(map[string]*xmppwire.Element)
		}
		s.nodes[account][node][item.Attr("id")] = item.Children[0]
		return okResult()
	}
	if retract := pubsub.Child(xmppwire.NSPubSub, "retract"); retract != nil {
		node, itemID := retract.Attr("node"), ""
		if item := retract.Child(xmppwire.NSPubSub, "item"); item != nil {
			itemID = item.Attr("id")
		}
		delete(s.nodes[account][node], itemID)
		return okResult()
	}
	if items := pubsub.Child(xmppwire.NSPubSub, "items"); items != nil {
		node := items.Attr("node")
		if node == xmppwire.OMEMONodeDevices || node == xmppwire.LegacyNodeDevices {
			s.listFetches[account+"\x00"+node]++
		}
		stored := s.nodes[account][node]
		if len(stored) == 0 {
			return iqErrorResponse(id, "item-not-found")
		}
		wanted := make(map[string]struct{})
		for _, req := range items.ChildrenNamed(xmppwire.NSPubSub, "item") {
			if itemID := req.Attr("id"); itemID != "" {
				wanted[itemID] = struct{}{}
			}
		}
		response := okResult()
		ps := xmppwire.New(xmppwire.NSPubSub, "pubsub")
		itemsEl := xmppwire.New(xmppwire.NSPubSub, "items").SetAttr("node", node)
		found := false
		for itemID, payload := range stored {
			if len(wanted) > 0 {
				if _, ok := wanted[itemID]; !ok {
					continue
				}
			}
			found = true
			itemEl := xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", itemID)
			itemEl.Add(payload)
			itemsEl.Add(itemEl)
		}
		if !found {
			return iqErrorResponse(id, "item-not-found")
		}
		ps.Add(itemsEl)
		response.Add(ps)
		return response
	}
	return iqErrorResponse(id, "feature-not-implemented")
}

func (s *omemoTestServer) handleMessage(conn *omemoTestConn, stanza *xmppwire.Element) {
	// Route by bare JID to the connected account. The server adds a full from.
	to, err := identity.ParseJID(stanza.Attr("to"))
	if err != nil {
		return
	}
	copyStanza := cloneElementWithFrom(stanza, conn.account+"/bridge")
	s.mu.Lock()
	target := s.conns[to.Bare().String()]
	s.messages = append(s.messages, copyStanza)
	s.mu.Unlock()
	if target != nil {
		select {
		case target.in <- copyStanza:
		default:
		}
	}
}

func cloneElementWithFrom(el *xmppwire.Element, from string) *xmppwire.Element {
	// The message tree is only read by the receiving engine. Shallow copying
	// the root with adjusted attrs is sufficient; children are immutable.
	out := *el
	out.Attrs = make([]xml.Attr, 0, len(el.Attrs)+1)
	replaced := false
	for _, a := range el.Attrs {
		if a.Name.Local == "from" && a.Name.Space == "" {
			a.Value = from
			replaced = true
		}
		out.Attrs = append(out.Attrs, a)
	}
	if !replaced {
		out.Attrs = append(out.Attrs, xml.Attr{Name: xml.Name{Local: "from"}, Value: from})
	}
	return &out
}

type omemoTestConn struct {
	account string
	server  *omemoTestServer
	in      chan *xmppwire.Element
	closed  chan struct{}
	once    sync.Once
}

func newOMEMOTestConn(server *omemoTestServer, account string) *omemoTestConn {
	c := &omemoTestConn{account: account, server: server, in: make(chan *xmppwire.Element, 128), closed: make(chan struct{})}
	server.register(c)
	return c
}

func (c *omemoTestConn) Send(_ context.Context, stanza *xmppwire.Element) error {
	select {
	case <-c.closed:
		return errors.New("closed")
	default:
	}
	if stanza == nil {
		return errors.New("nil stanza")
	}
	switch stanza.Name.Local {
	case "iq":
		c.server.handleIQ(c, stanza)
	case "message":
		c.server.handleMessage(c, stanza)
	}
	return nil
}

func (c *omemoTestConn) Next(ctx context.Context) (*xmppwire.Element, error) {
	select {
	case el := <-c.in:
		return el, nil
	case <-c.closed:
		return nil, errors.New("closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *omemoTestConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
		c.server.unregister(c)
	})
	return nil
}

func testOMEMOBox(t *testing.T) *security.Box {
	t.Helper()
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = 0x5a
	}
	box, err := security.ParseKey(base64.StdEncoding.EncodeToString(raw))
	if err != nil {
		t.Fatal(err)
	}
	return box
}

func newOMEMOTestEngine(t *testing.T, account identity.JID, conns ...Connection) (*Engine, *testOMEMOStore, *omemoTestSink, *fakeDialer) {
	t.Helper()
	store := newTestOMEMOStore()
	sink := &omemoTestSink{collectingSink: newSink()}
	dialer := &fakeDialer{conns: conns}
	cfg := Config{
		Account: account, AutoReceipts: false, OMEMOBox: testOMEMOBox(t),
		Reconnect:     reliability.BackoffConfig{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond},
		ClaimInterval: 2 * time.Millisecond,
		MAMPageSize:   10,
		Now:           time.Now,
		RandomFloat:   func() float64 { return 0.5 },
	}
	eng := New(cfg, dialer, store, sink, zerolog.Nop())
	return eng, store, sink, dialer
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	// Leave generous headroom for the race detector and loaded CI runners.
	if timeout < 15*time.Second {
		timeout = 15 * time.Second
	}
	waitUntil(t, timeout, what, cond)
}

func clearOMEMO2DeviceLists(server *omemoTestServer, jids ...identity.JID) {
	server.mu.Lock()
	defer server.mu.Unlock()
	for _, jid := range jids {
		delete(server.nodes[jid.String()], xmppwire.OMEMONodeDevices)
	}
}

func publishedLegacyBundleXML(t *testing.T, server *omemoTestServer, jid identity.JID, device uint32) string {
	t.Helper()
	server.mu.Lock()
	defer server.mu.Unlock()
	node := server.nodes[jid.String()][xmppwire.LegacyBundleNode(device)]
	if node == nil || node["current"] == nil {
		return ""
	}
	raw, err := xmppwire.EncodeXML(node["current"])
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestOMEMODefaultEnablePublishesAndUnsupportedDisablesOnce(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(account.String(), true)
	server.setSupported(peer.String(), false)
	connA := newOMEMOTestConn(server, account.String())
	connB1 := newOMEMOTestConn(server, peer.String())

	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	// Status before setup is default-enabled pending.
	stBefore, err := engA.OMEMOStatus(context.Background())
	if err != nil || stBefore.Desired != omemo.DesiredEnabled || stBefore.Status != omemo.StatusPending {
		t.Fatalf("pre-setup status = %+v err=%v", stBefore, err)
	}
	startEngine(t, engA)
	var stA OMEMOStatus
	waitFor(t, 2*time.Second, "alice active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive
	})
	if stA.DeviceID == 0 || stA.Fingerprint == "" {
		t.Fatalf("active status missing device info: %+v", stA)
	}
	if sinkA.noticeCount() != 0 {
		t.Fatalf("unexpected notice for supported account: %d", sinkA.noticeCount())
	}
	// Verify our bundle and device list are actually stored in PEP.
	server.mu.Lock()
	bundles := server.nodes[account.String()][xmppwire.OMEMONodeBundles]
	devices := server.nodes[account.String()][xmppwire.OMEMONodeDevices]["current"]
	server.mu.Unlock()
	if len(bundles) != 1 || devices == nil {
		t.Fatalf("PEP not published: bundles=%d devices=%v", len(bundles), devices)
	}
	_ = storeA

	// Bob's server lacks PEP features: setup auto-disables and sends one notice.
	engB, storeB, sinkB, _ := newOMEMOTestEngine(t, peer, connB1)
	startEngine(t, engB)
	waitFor(t, 2*time.Second, "bob auto-disabled", func() bool {
		st, _ := engB.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported
	})
	if sinkB.noticeCount() != 1 {
		t.Fatalf("bob notices = %d, want 1", sinkB.noticeCount())
	}
	rec, _ := storeB.LoadOMEMOAccount(context.Background(), peer)
	if rec == nil || rec.Notice != omemo.NoticeSent || rec.Generation != 1 {
		t.Fatalf("bob record after notice = %+v", rec)
	}
	// Re-running setup leaves it disabled and does not notify again.
	if err := engB.bootstrapOMEMO(context.Background(), true); err != nil {
		t.Logf("bootstrap while disabled: %v", err)
	}
	if sinkB.noticeCount() != 1 {
		t.Fatalf("notice repeated while disabled: %d", sinkB.noticeCount())
	}
	// A command-initiated enable against the still-unsupported server fails
	// and reports through the return value, not as a second notice.
	if err := engB.EnableOMEMO(context.Background()); err == nil {
		t.Fatal("enable succeeded on unsupported server")
	}
	if sinkB.noticeCount() != 1 {
		t.Fatalf("command enable produced unexpected notice: %d", sinkB.noticeCount())
	}
	stB, _ := engB.OMEMOStatus(context.Background())
	if stB.Status != omemo.StatusDisabled || stB.Reason != omemo.ReasonUnsupported {
		t.Fatalf("bob status after failed enable = %+v", stB)
	}
}

func TestOMEMOSetupAllowsServerWithoutAccessOpenAdvertisement(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(account.String(), true)
	server.mu.Lock()
	delete(server.features[account.String()], "http://jabber.org/protocol/pubsub#access-open")
	server.mu.Unlock()
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	var st OMEMOStatus
	waitFor(t, 2*time.Second, "OMEMO active without access-open advertisement", func() bool {
		st, _ = eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive
	})
	if st.DeviceID == 0 || st.Reason != omemo.ReasonNone || st.Protocols != omemo.Protocol2+","+omemo.ProtocolLegacy {
		t.Fatalf("status = %+v", st)
	}
	if sink.noticeCount() != 0 {
		t.Fatalf("unexpected disable notices: %d", sink.noticeCount())
	}
	rec, _ := store.LoadOMEMOAccount(context.Background(), account)
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		t.Fatalf("record = %+v", rec)
	}
}

func TestOMEMOSetupRejectsMissingRequiredPEPFeature(t *testing.T) {
	parallelTest(t)
	for _, required := range omemoRequiredPEPFeatures {
		name := strings.TrimPrefix(required, "http://jabber.org/protocol/pubsub#")
		t.Run(name, func(t *testing.T) {
			server := newOMEMOTestServer()
			server.setSupported(account.String(), true)
			server.mu.Lock()
			delete(server.features[account.String()], required)
			server.mu.Unlock()
			conn := newOMEMOTestConn(server, account.String())
			eng, _, sink, _ := newOMEMOTestEngine(t, account, conn)
			startEngine(t, eng)
			var st OMEMOStatus
			waitFor(t, 2*time.Second, "OMEMO disabled for missing "+name, func() bool {
				st, _ = eng.OMEMOStatus(context.Background())
				return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported
			})
			if !strings.Contains(st.Detail, required) {
				t.Fatalf("detail = %q, want it to name %q", st.Detail, required)
			}
			if sink.noticeCount() != 1 {
				t.Fatalf("disable notices = %d, want 1", sink.noticeCount())
			}
		})
	}
}

func TestOMEMOSetupAcceptsMissingIQSenderFromOwnServer(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(account.String(), true)
	server.setOmitFrom(account.String(), true)
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	var st OMEMOStatus
	waitFor(t, 2*time.Second, "OMEMO active with omitted IQ sender", func() bool {
		st, _ = eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive
	})
	if st.DeviceID == 0 || st.Reason != omemo.ReasonNone {
		t.Fatalf("status = %+v", st)
	}
	if sink.noticeCount() != 0 {
		t.Fatalf("unexpected disable notices: %d", sink.noticeCount())
	}
	rec, _ := store.LoadOMEMOAccount(context.Background(), account)
	if rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		t.Fatalf("record = %+v", rec)
	}
	server.mu.Lock()
	bundles := len(server.nodes[account.String()][xmppwire.OMEMONodeBundles])
	server.mu.Unlock()
	if bundles != 1 {
		t.Fatalf("published bundles = %d, want 1", bundles)
	}
}

func encryptedTriggerStanza(namespace, id string) *xmppwire.Element {
	msg := xmppwire.New(xmppwire.NSClient, "message").
		SetAttr("from", peer.String()+"/phone").SetAttr("to", account.String()).
		SetAttr("type", "chat").SetAttr("id", "raw-"+id)
	msg.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", id))
	enc := xmppwire.New(namespace, "encrypted")
	enc.Add(xmppwire.New(namespace, "header").SetAttr("sid", "1"))
	msg.Add(enc)
	return msg
}

func TestOMEMOAutoRecoveryOnInboundOMEMO(t *testing.T) {
	parallelTest(t)
	for _, tc := range []struct {
		name      string
		namespace string
	}{
		{"omemo2", xmppwire.NSOMEMO2},
		{"legacy", xmppwire.NSLegacyOMEMO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newOMEMOTestServer()
			server.setSupported(account.String(), false)
			conn := newOMEMOTestConn(server, account.String())
			eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
			startEngine(t, eng)
			waitFor(t, 2*time.Second, "auto-disabled", func() bool {
				st, _ := eng.OMEMOStatus(context.Background())
				return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported
			})
			if sink.noticeCount() != 1 {
				t.Fatalf("initial notices = %d", sink.noticeCount())
			}
			server.setSupported(account.String(), true)
			conn.in <- encryptedTriggerStanza(tc.namespace, "trigger-1")
			waitFor(t, 3*time.Second, "automatic recovery", func() bool {
				st, _ := eng.OMEMOStatus(context.Background())
				return st.Status == omemo.StatusActive && st.DeviceID != 0
			})
			waitFor(t, 2*time.Second, "placeholder delivery", func() bool { return sink.count() == 1 })
			if sink.count() != 1 {
				t.Fatalf("placeholder delivery count = %d, want 1", sink.count())
			}
			if sink.noticeCount() != 1 {
				t.Fatalf("automatic recovery sent an extra disable notice: %d", sink.noticeCount())
			}
			waitFor(t, 2*time.Second, "chat-enabled notice", func() bool {
				return len(sink.chatNoticeSnapshot()) == 1
			})
			chatNotices := sink.chatNoticeSnapshot()
			if chatNotices[0].Account != account.Bare() || chatNotices[0].Chat.Kind != messaging.ChatDirect || !chatNotices[0].Chat.Peer.EqualBare(peer) {
				t.Fatalf("chat-enabled notice = %+v", chatNotices[0])
			}
			mode, err := store.GetOMEMOChatMode(context.Background(), account, messaging.DirectChat(peer).PortalID())
			if err != nil || mode != omemo.ChatEncrypted {
				t.Fatalf("chat mode = %q, err=%v", mode, err)
			}
		})
	}
}

func TestOMEMOAutoRecoveryRunsOncePerFailureGeneration(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(account.String(), false)
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	waitFor(t, 2*time.Second, "auto-disabled", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported
	})
	before, _ := store.LoadOMEMOAccount(context.Background(), account)
	conn.in <- encryptedTriggerStanza(xmppwire.NSOMEMO2, "trigger-1")
	waitFor(t, 3*time.Second, "first automatic attempt", func() bool {
		rec, _ := store.LoadOMEMOAccount(context.Background(), account)
		return rec != nil && rec.Revision > before.Revision && rec.Status == omemo.StatusDisabled
	})
	after, _ := store.LoadOMEMOAccount(context.Background(), account)
	conn.in <- encryptedTriggerStanza(xmppwire.NSOMEMO2, "trigger-2")
	waitFor(t, 2*time.Second, "second placeholder", func() bool { return sink.count() == 2 })
	time.Sleep(100 * time.Millisecond)
	again, _ := store.LoadOMEMOAccount(context.Background(), account)
	if again.Revision != after.Revision {
		t.Fatalf("automatic recovery retried in the same generation: revision %d->%d", after.Revision, again.Revision)
	}
	if sink.noticeCount() != 1 {
		t.Fatalf("disable notices = %d, want 1", sink.noticeCount())
	}
	// An explicit enable attempt clears the automatic guard so a later
	// inbound OMEMO message can try again after the server becomes usable.
	if err := eng.EnableOMEMO(context.Background()); err == nil {
		t.Fatal("explicit enable succeeded against unsupported server")
	}
	server.setSupported(account.String(), true)
	conn.in <- encryptedTriggerStanza(xmppwire.NSOMEMO2, "trigger-3")
	waitFor(t, 3*time.Second, "automatic recovery after explicit attempt", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive
	})
	if sink.noticeCount() != 1 {
		t.Fatalf("recovery after explicit attempt sent a notice: %d", sink.noticeCount())
	}
}

func TestOMEMOTransientSetupRetriesOnSameConnection(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setDiscoFailures(account.String(), 1)
	conn := newOMEMOTestConn(server, account.String())
	eng, _, sink, _ := newOMEMOTestEngine(t, account, conn)
	var waits atomic.Int64
	eng.retryWait = func(ctx context.Context, _ time.Duration) error {
		waits.Add(1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	startEngine(t, eng)
	waitFor(t, 3*time.Second, "OMEMO active after transient failure", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive && st.DeviceID != 0
	})
	if waits.Load() == 0 {
		t.Fatal("transient setup failure did not schedule a retry")
	}
	if sink.noticeCount() != 0 {
		t.Fatalf("transient setup failure emitted a disable notice: %d", sink.noticeCount())
	}
}

func TestOMEMOTransientRetryStopsOnCancellation(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	conn := newOMEMOTestConn(server, account.String())
	eng, _, _, _ := newOMEMOTestEngine(t, account, conn)
	eng.mu.Lock()
	eng.conn = conn
	eng.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	eng.retryWait = func(ctx context.Context, _ time.Duration) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan struct{})
	go func() {
		eng.retryOMEMOSetup(ctx, conn)
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("retry wait did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("retry loop did not stop after cancellation")
	}
}

func TestOMEMOTransientRetryStopsWhenConnectionChanges(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	conn := newOMEMOTestConn(server, account.String())
	eng, _, _, _ := newOMEMOTestEngine(t, account, conn)
	eng.mu.Lock()
	eng.conn = conn
	eng.mu.Unlock()
	var waits atomic.Int64
	eng.retryWait = func(context.Context, time.Duration) error {
		waits.Add(1)
		eng.mu.Lock()
		eng.conn = nil
		eng.mu.Unlock()
		return nil
	}
	done := make(chan struct{})
	go func() {
		eng.retryOMEMOSetup(context.Background(), conn)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("retry loop did not stop after connection changed")
	}
	if waits.Load() != 1 {
		t.Fatalf("retry waits = %d, want 1 after connection changed", waits.Load())
	}
}

func TestUnpublishOMEMORemovesOwnDeviceAndBundle(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	conn := newOMEMOTestConn(server, account.String())
	eng, _, _, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	var st OMEMOStatus
	waitFor(t, 3*time.Second, "OMEMO active", func() bool {
		st, _ = eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive && st.DeviceID != 0
	})
	eng.UnpublishOMEMO(context.Background())
	server.mu.Lock()
	devices := server.nodes[account.String()][xmppwire.OMEMONodeDevices]["current"]
	bundle := server.nodes[account.String()][xmppwire.OMEMONodeBundles][xmppwire.DeviceIDString(st.DeviceID)]
	server.mu.Unlock()
	if devices != nil && len(devices.Children) != 0 {
		t.Fatalf("OMEMO device list still contains devices after unpublish: %+v", devices)
	}
	if bundle != nil {
		t.Fatal("OMEMO bundle remained after unpublish")
	}
}

func TestOMEMOAutoRecoverySkipsUserDisabledAndIntegrityFailures(t *testing.T) {
	parallelTest(t)
	tests := []struct {
		name       string
		desired    string
		reason     string
		generation uint64
	}{
		{"user disabled", omemo.DesiredDisabled, omemo.ReasonUserDisabled, 0},
		{"integrity failure", omemo.DesiredEnabled, omemo.ReasonIntegrity, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := newOMEMOTestServer()
			conn := newOMEMOTestConn(server, account.String())
			eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
			_, err := store.CreateOMEMOAccount(context.Background(), omemo.StoredAccount{
				Account: account.String(), Desired: tc.desired, Status: omemo.StatusDisabled,
				Reason: tc.reason, Generation: tc.generation, Sealed: "v1:AAAA", UpdatedAt: time.Now().UTC(),
			})
			if err != nil {
				t.Fatal(err)
			}
			before, _ := store.LoadOMEMOAccount(context.Background(), account)
			startEngine(t, eng)
			waitFor(t, 2*time.Second, "connected", func() bool { return eng.connection() != nil })
			conn.in <- encryptedTriggerStanza(xmppwire.NSOMEMO2, "trigger")
			waitFor(t, 2*time.Second, "placeholder delivery", func() bool { return sink.count() == 1 })
			time.Sleep(100 * time.Millisecond)
			st, _ := eng.OMEMOStatus(context.Background())
			after, _ := store.LoadOMEMOAccount(context.Background(), account)
			if st.Status != omemo.StatusDisabled || st.Reason != tc.reason || after.Revision != before.Revision {
				t.Fatalf("ineligible account changed: status=%+v revision %d->%d",
					st, before.Revision, after.Revision)
			}
			if len(sink.chatNoticeSnapshot()) != 0 {
				t.Fatalf("ineligible account sent chat-enabled notice: %+v", sink.chatNoticeSnapshot())
			}
		})
	}
}

func TestOMEMODirectMessageRoundTripAndTrust(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	waitActive := func(e *Engine, jid identity.JID) OMEMOStatus {
		var out OMEMOStatus
		waitFor(t, 2*time.Second, "OMEMO active for "+jid.String(), func() bool {
			st, _ := e.OMEMOStatus(context.Background())
			out = st
			return st.Status == omemo.StatusActive && st.DeviceID != 0
		})
		return out
	}
	bobStatus := waitActive(engB, peer)
	_ = waitActive(engA, account)

	// First send discovers Bob's device, pins it as untrusted and fails closed.
	sendEvent := func(origin, body string) *messaging.Event {
		return &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: body, Timestamp: time.Now().UTC(),
		}
	}
	job1, err := engA.Enqueue(context.Background(), sendEvent("origin-1", "hello omemo"))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "first send dead-lettered for untrusted device", func() bool {
		job, err := engA.store.(*testOMEMOStore).Get(context.Background(), job1)
		return err == nil && job.State == reliability.JobBlocked && strings.Contains(job.LastError, "trust")
	})
	if sinkB.count() != 0 || sinkA.count() != 0 {
		t.Fatalf("message bridged before trust: bob=%d alice=%d", sinkB.count(), sinkA.count())
	}
	devicesA, err := engA.OMEMODevices(context.Background())
	if err != nil || len(devicesA) != 1 || devicesA[0].JID != peer.String() || devicesA[0].DeviceID != bobStatus.DeviceID || devicesA[0].State != omemo.TrustUnknown {
		t.Fatalf("alice pinned devices = %+v err=%v (bob status %+v)", devicesA, err, bobStatus)
	}
	// A stale answer must not pin a different fingerprint, and retrying a
	// decision that has already been applied must be harmless.
	fingerprint := devicesA[0].Fingerprint
	if got, err := engA.ApplyOMEMOTrustDecision(context.Background(), peer.String(), bobStatus.DeviceID, omemo.Protocol2, "not-"+fingerprint, omemo.TrustTrusted); err != nil || got != OMEMOTrustDecisionChanged {
		t.Fatalf("wrong-fingerprint decision = %q, err=%v", got, err)
	}
	if got, err := engA.ApplyOMEMOTrustDecision(context.Background(), peer.String(), bobStatus.DeviceID, omemo.Protocol2, fingerprint, omemo.TrustTrusted); err != nil || got != OMEMOTrustDecisionApplied {
		t.Fatalf("approval decision = %q, err=%v", got, err)
	}
	if got, err := engA.ApplyOMEMOTrustDecision(context.Background(), peer.String(), bobStatus.DeviceID, omemo.Protocol2, fingerprint, omemo.TrustTrusted); err != nil || got != OMEMOTrustDecisionAlreadyDecided {
		t.Fatalf("repeated approval decision = %q, err=%v", got, err)
	}
	if got, err := engA.ApplyOMEMOTrustDecision(context.Background(), peer.String(), bobStatus.DeviceID, omemo.Protocol2, fingerprint, omemo.TrustRejected); err != nil || got != OMEMOTrustDecisionConflict {
		t.Fatalf("stale rejection of approved device = %q, err=%v", got, err)
	}
	// Approve Bob and send again.
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), bobStatus.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	if _, err := engA.Enqueue(context.Background(), sendEvent("origin-2", "hello omemo")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob receives decrypted message", func() bool { return sinkB.count() == 1 })
	waitFor(t, 2*time.Second, "bob chat-enabled notice", func() bool { return len(sinkB.chatNoticeSnapshot()) == 1 })
	if got := sinkB.chatNoticeSnapshot()[0]; got.Account != peer.Bare() || got.Chat.Kind != messaging.ChatDirect || !got.Chat.Peer.EqualBare(account) {
		t.Fatalf("bob chat-enabled notice = %+v", got)
	}
	sinkB.mu.Lock()
	got := sinkB.events[0]
	sinkB.mu.Unlock()
	if got.Body != "hello omemo" || got.Chat.Peer.String() != account.String() {
		t.Fatalf("bob event = %+v", got)
	}
	if sinkA.count() != 0 {
		t.Fatalf("alice received own message echo: %d", sinkA.count())
	}
	// The wire message must not contain plaintext or a fallback body.
	server.mu.Lock()
	msgs := append([]*xmppwire.Element(nil), server.messages...)
	server.mu.Unlock()
	foundEncrypted := false
	for _, msg := range msgs {
		if msg.Child(xmppwire.NSOMEMO2, "encrypted") != nil {
			foundEncrypted = true
		}
		if msg.Child(xmppwire.NSClient, "body") != nil {
			t.Fatalf("encrypted send exposed a plaintext body: %+v", msg)
		}
	}
	if !foundEncrypted {
		t.Fatal("no encrypted message was sent")
	}
	// Bob now sees Alice as an unknown device (inbound pinned) and must trust
	// her before replying. Alice's active session should have been confirmed by
	// Bob's automatic empty ack.
	devicesB, err := engB.OMEMODevices(context.Background())
	if err != nil || len(devicesB) != 1 || devicesB[0].JID != account.String() {
		t.Fatalf("bob peer devices = %+v err=%v", devicesB, err)
	}
	if devicesB[0].State != omemo.TrustUnknown {
		t.Fatalf("inbound unknown device was auto-trusted: %+v", devicesB[0])
	}
	waitFor(t, 2*time.Second, "alice session confirmed by empty ack", func() bool {
		engA.omemoMu.Lock()
		defer engA.omemoMu.Unlock()
		rec, _ := engA.store.(OMEMOStore).LoadOMEMOAccount(context.Background(), account)
		if rec == nil || rec.Sealed == "" {
			return false
		}
		acct, err := engA.unsealOMEMOAccount(account, rec.Sealed)
		if err != nil {
			return false
		}
		sess := acct.Sessions[omemo.Protocol2+"\x00"+peer.String()+"\x00"+fmt.Sprint(bobStatus.DeviceID)]
		return sess != nil && sess.Confirmed && sess.Kex == nil
	})
	if err := engB.SetOMEMOTrust(context.Background(), account.String(), 0, omemo.TrustTrusted); err == nil {
		t.Fatal("trust with device id 0 accepted")
	}
	devicesAOnB := devicesB[0]
	if err := engB.SetOMEMOTrust(context.Background(), account.String(), devicesAOnB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	reply := &messaging.Event{
		Account: peer, Chat: messaging.DirectChat(account), Sender: peer,
		OriginID: "reply-1", Kind: messaging.EventMessage, Body: "reply encrypted", Timestamp: time.Now().UTC(),
	}
	if _, err := engB.Enqueue(context.Background(), reply); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "alice receives encrypted reply", func() bool { return sinkA.count() == 1 })
	if sinkA.events[0].Body != "reply encrypted" {
		t.Fatalf("alice reply body = %q", sinkA.events[0].Body)
	}

	// Duplicate delivery of the previous ciphertext must be silently ignored.
	server.mu.Lock()
	var encryptedMsgs []*xmppwire.Element
	for _, msg := range server.messages {
		if msg.Child(xmppwire.NSOMEMO2, "encrypted") != nil && msg.Attr("to") == peer.String() {
			encryptedMsgs = append(encryptedMsgs, msg)
		}
	}
	server.mu.Unlock()
	if len(encryptedMsgs) == 0 {
		t.Fatal("missing encrypted message for duplicate test")
	}
	server.mu.Lock()
	target := server.conns[peer.String()]
	server.mu.Unlock()
	select {
	case target.in <- encryptedMsgs[len(encryptedMsgs)-1]:
	default:
	}
	time.Sleep(100 * time.Millisecond)
	if sinkB.count() != 1 {
		t.Fatalf("duplicate delivered twice: %d", sinkB.count())
	}
	if len(sinkB.chatNoticeSnapshot()) != 1 || len(sinkA.chatNoticeSnapshot()) != 0 {
		t.Fatalf("chat notices after duplicate: bob=%+v alice=%+v", sinkB.chatNoticeSnapshot(), sinkA.chatNoticeSnapshot())
	}
}

func TestOMEMOLegacyDirectRoundTripAndPlaintextGuard(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	// Remove the OMEMO 2 device lists so both sides behave as legacy-only peers.
	server.mu.Lock()
	delete(server.nodes[account.String()], xmppwire.OMEMONodeDevices)
	delete(server.nodes[peer.String()], xmppwire.OMEMONodeDevices)
	server.mu.Unlock()

	ev := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-1", Kind: messaging.EventMessage, Body: "legacy secret", Timestamp: time.Now().UTC(),
	}
	job, err := engA.Enqueue(context.Background(), ev)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "legacy first send fails for untrusted device", func() bool {
		j, _ := engA.store.(*testOMEMOStore).Get(context.Background(), job)
		return j.State == reliability.JobBlocked
	})
	devicesA, err := engA.OMEMODevices(context.Background())
	if err != nil || len(devicesA) != 1 || devicesA[0].Protocol != omemo.ProtocolLegacy || devicesA[0].JID != peer.String() || devicesA[0].DeviceID != stB.DeviceID || devicesA[0].State != omemo.TrustUnknown {
		t.Fatalf("legacy devices on alice = %+v err=%v", devicesA, err)
	}
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	if _, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-2", Kind: messaging.EventMessage, Body: "legacy secret", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob decrypts legacy message", func() bool { return sinkB.count() == 1 })
	if sinkB.events[0].Body != "legacy secret" {
		t.Fatalf("legacy body = %q", sinkB.events[0].Body)
	}
	waitFor(t, 2*time.Second, "bob legacy chat-enabled notice", func() bool { return len(sinkB.chatNoticeSnapshot()) == 1 })
	server.mu.Lock()
	for _, msg := range server.messages {
		if msg.Child(xmppwire.NSLegacyOMEMO, "encrypted") != nil {
			if msg.Child(xmppwire.NSClient, "body") != nil {
				t.Fatalf("legacy encrypted message leaked plaintext body: %+v", msg)
			}
		}
	}
	server.mu.Unlock()

	devicesB, err := engB.OMEMODevices(context.Background())
	if err != nil || len(devicesB) != 1 || devicesB[0].Protocol != omemo.ProtocolLegacy || devicesB[0].State != omemo.TrustUnknown {
		t.Fatalf("legacy devices on bob = %+v err=%v", devicesB, err)
	}
	if err := engB.SetOMEMOTrust(context.Background(), account.String(), stA.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	if _, err := engB.Enqueue(context.Background(), &messaging.Event{
		Account: peer, Chat: messaging.DirectChat(account), Sender: peer,
		OriginID: "legacy-reply-1", Kind: messaging.EventMessage, Body: "legacy reply", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "alice decrypts legacy reply", func() bool { return sinkA.count() == 1 })
	if sinkA.events[0].Body != "legacy reply" {
		t.Fatalf("legacy reply body = %q", sinkA.events[0].Body)
	}
	// Legacy OMEMO cannot protect a reaction payload. Reactions are sent as
	// clear XEP-0444 metadata instead, without touching OMEMO state.
	beforeRec, err := storeA.LoadOMEMOAccount(context.Background(), account)
	if err != nil || beforeRec == nil {
		t.Fatalf("legacy OMEMO account before reaction = %+v, err=%v", beforeRec, err)
	}
	server.mu.Lock()
	before := len(server.messages)
	server.mu.Unlock()
	reactionJob, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-reaction", Kind: messaging.EventReactions, ReactsTo: "m-legacy-target",
		Reactions: []string{"👍"}, Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob receives legacy reaction", func() bool { return sinkB.count() == 2 })
	if result, ok := sinkA.resultForJob(reactionJob); !ok || result.state != reliability.JobSent {
		t.Fatalf("legacy reaction result = %+v, ok=%v", result, ok)
	}
	events := sinkB.eventsSnapshot()
	if len(events) != 2 || events[1].Kind != messaging.EventReactions ||
		events[1].ReactsTo != "m-legacy-target" || len(events[1].Reactions) != 1 || events[1].Reactions[0] != "👍" {
		t.Fatalf("inbound legacy reaction = %#v", events)
	}
	afterRec, err := storeA.LoadOMEMOAccount(context.Background(), account)
	if err != nil || afterRec == nil || afterRec.Revision != beforeRec.Revision {
		t.Fatalf("legacy reaction mutated OMEMO account: before=%+v after=%+v err=%v", beforeRec, afterRec, err)
	}
	server.mu.Lock()
	if len(server.messages) != before+1 {
		server.mu.Unlock()
		t.Fatalf("legacy reaction sent %d stanza(s), want 1", len(server.messages)-before)
	}
	reactionStanza := server.messages[len(server.messages)-1]
	if reactionStanza.Child(xmppwire.NSLegacyOMEMO, "encrypted") != nil {
		server.mu.Unlock()
		t.Fatalf("legacy reaction was encrypted: %+v", reactionStanza)
	}
	reactionsEl := reactionStanza.Child(xmppwire.NSReactions, "reactions")
	if reactionsEl == nil || reactionsEl.Attr("id") != "m-legacy-target" {
		server.mu.Unlock()
		t.Fatalf("legacy reaction stanza = %+v", reactionStanza)
	}
	reactionChildren := reactionsEl.ChildrenNamed(xmppwire.NSReactions, "reaction")
	if len(reactionChildren) != 1 || reactionChildren[0].Text != "👍" {
		server.mu.Unlock()
		t.Fatalf("legacy reaction children = %+v", reactionChildren)
	}
	if reactionStanza.Child(xmppwire.NSClient, "body") != nil {
		server.mu.Unlock()
		t.Fatalf("legacy reaction leaked a plaintext body: %+v", reactionStanza)
	}
	server.mu.Unlock()

	// Legacy OMEMO carries corrections by encrypting the replacement body and
	// placing only the XEP-0308 target outside the encrypted payload.
	editJob, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-edit", Replaces: "legacy-2", Kind: messaging.EventEdit,
		Body: "legacy edited secret", Timestamp: time.Now().UTC().Add(3 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "bob decrypts legacy edit", func() bool { return sinkB.count() == 3 })
	if result, ok := sinkA.resultForJob(editJob); !ok || result.state != reliability.JobSent {
		t.Fatalf("legacy edit result = %+v, ok=%v", result, ok)
	}
	events = sinkB.eventsSnapshot()
	edited := events[2]
	if edited.Kind != messaging.EventEdit || edited.Replaces != "legacy-2" || edited.Body != "legacy edited secret" {
		t.Fatalf("inbound legacy edit = %#v", edited)
	}
	editedRec, err := storeA.LoadOMEMOAccount(context.Background(), account)
	if err != nil || editedRec == nil || editedRec.Revision <= afterRec.Revision {
		t.Fatalf("legacy edit did not advance OMEMO state: before=%+v after=%+v err=%v", afterRec, editedRec, err)
	}
	server.mu.Lock()
	editStanza := server.messages[len(server.messages)-1]
	if editStanza.Child(xmppwire.NSLegacyOMEMO, "encrypted") == nil {
		server.mu.Unlock()
		t.Fatalf("legacy edit was not encrypted: %+v", editStanza)
	}
	replace := editStanza.Child(xmppwire.NSCorrection, "replace")
	if replace == nil || replace.Attr("id") != "legacy-2" {
		server.mu.Unlock()
		t.Fatalf("legacy edit correction metadata = %#v", replace)
	}
	if editStanza.Child(xmppwire.NSFallback, "fallback") != nil {
		server.mu.Unlock()
		t.Fatalf("legacy edit emitted an empty whole-body fallback: %+v", editStanza)
	}
	editRaw, err := xmppwire.EncodeXML(editStanza)
	if err != nil {
		server.mu.Unlock()
		t.Fatal(err)
	}
	if editStanza.Child(xmppwire.NSClient, "body") != nil || strings.Contains(string(editRaw), "legacy edited secret") {
		server.mu.Unlock()
		t.Fatalf("legacy edit leaked plaintext: %s", editRaw)
	}
	server.mu.Unlock()
}

func TestOMEMOLegacyRetractionIsSkippedWithoutEncryption(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, _, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	clearOMEMO2DeviceLists(server, account, peer)

	server.mu.Lock()
	before := len(server.messages)
	server.mu.Unlock()
	chat := messaging.DirectChat(peer)
	job, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: chat, Sender: account,
		OriginID: "legacy-retract", Kind: messaging.EventRetraction, Retracts: "legacy-target",
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var result omemoSendResult
	waitFor(t, 2*time.Second, "legacy retraction result", func() bool {
		var ok bool
		result, ok = sinkA.resultForJob(job)
		return ok
	})
	if result.state != reliability.JobDead || !errors.Is(result.err, ErrOMEMOUnsupportedContent) {
		t.Fatalf("legacy retraction result = state %q err %v", result.state, result.err)
	}
	stored, err := storeA.Get(context.Background(), job)
	if err != nil || stored.State != reliability.JobDead {
		t.Fatalf("stored legacy retraction job = %+v err=%v", stored, err)
	}
	server.mu.Lock()
	after := len(server.messages)
	server.mu.Unlock()
	if after != before {
		t.Fatalf("legacy retraction sent %d stanza(s)", after-before)
	}
	mode, err := storeA.GetOMEMOChatMode(context.Background(), account, chat.PortalID())
	if err != nil || mode != "" {
		t.Fatalf("legacy retraction changed chat mode to %q (err=%v)", mode, err)
	}
}

func TestOMEMOModernRetractionIsEncryptedAndDelivered(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})

	chat := messaging.DirectChat(peer)
	firstJob, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: chat, Sender: account,
		OriginID: "modern-1", Kind: messaging.EventMessage, Body: "first",
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "modern first send blocks for trust", func() bool {
		j, err := storeA.Get(context.Background(), firstJob)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	if _, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: chat, Sender: account,
		OriginID: "modern-2", Kind: messaging.EventMessage, Body: "second",
		Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "peer receives modern message", func() bool { return sinkB.count() == 1 })

	retractJob, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: chat, Sender: account,
		OriginID: "modern-retract", Kind: messaging.EventRetraction, Retracts: "modern-2",
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "modern retraction result", func() bool {
		result, ok := sinkA.resultForJob(retractJob)
		return ok && result.state == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "peer receives modern retraction", func() bool { return sinkB.count() == 2 })
	reactionJob, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: chat, Sender: account,
		OriginID: "modern-reaction", Kind: messaging.EventReactions, ReactsTo: "modern-2",
		Reactions: []string{"👍"}, Timestamp: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "modern reaction result", func() bool {
		result, ok := sinkA.resultForJob(reactionJob)
		return ok && result.state == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "peer receives modern reaction", func() bool { return sinkB.count() == 3 })
	events := sinkB.eventsSnapshot()
	if len(events) != 3 || events[1].Kind != messaging.EventRetraction || events[1].Retracts != "modern-2" ||
		events[2].Kind != messaging.EventReactions || events[2].ReactsTo != "modern-2" ||
		len(events[2].Reactions) != 1 || events[2].Reactions[0] != "👍" {
		t.Fatalf("inbound modern control events = %#v", events)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	for _, msg := range server.messages {
		if msg.Child(xmppwire.NSClient, "body") != nil || msg.Child(xmppwire.NSRetract1, "retract") != nil ||
			msg.Child(xmppwire.NSReactions, "reactions") != nil {
			t.Fatalf("modern OMEMO control event leaked clear content: %+v", msg)
		}
	}
}

func TestOMEMOLegacyDuplicateDoesNotBecomePlaceholder(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, _, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	clearOMEMO2DeviceLists(server, account, peer)
	legacyBundlePayload := func() string {
		return publishedLegacyBundleXML(t, server, peer, stB.DeviceID)
	}
	send := func(origin, body string) string {
		t.Helper()
		job, err := engA.Enqueue(context.Background(), &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: body, Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	initialBundle := legacyBundlePayload()
	firstJob := send("legacy-duplicate-1", "first legacy message")
	waitFor(t, 2*time.Second, "untrusted legacy device blocks first send", func() bool {
		j, err := storeA.Get(context.Background(), firstJob)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	send("legacy-duplicate-2", "first legacy message")
	waitFor(t, 3*time.Second, "bob decrypts first legacy message", func() bool { return sinkB.count() == 1 })
	// The prekey-triggered bootstrap republishes OMEMO 2 device lists. Wait
	// for it and force the follow-up messages back onto legacy OMEMO.
	waitFor(t, 3*time.Second, "legacy bundle refreshed after first prekey use", func() bool {
		return legacyBundlePayload() != initialBundle
	})
	if err := engB.bootstrapOMEMO(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	clearOMEMO2DeviceLists(server, account, peer)

	server.mu.Lock()
	var sent *xmppwire.Element
	for i := len(server.messages) - 1; i >= 0; i-- {
		if server.messages[i].Child(xmppwire.NSLegacyOMEMO, "encrypted") != nil &&
			server.messages[i].Attr("to") == peer.String() {
			sent = server.messages[i]
			break
		}
	}
	server.mu.Unlock()
	if sent == nil {
		t.Fatal("missing sent legacy OMEMO stanza")
	}
	raw, err := xmppwire.EncodeXML(sent)
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := xmppwire.ParseXML(raw)
	if err != nil {
		t.Fatal(err)
	}
	attrs := duplicate.Attrs[:0]
	for _, attr := range duplicate.Attrs {
		if attr.Name.Local != "id" {
			attrs = append(attrs, attr)
		}
	}
	duplicate.Attrs = attrs
	children := duplicate.Children[:0]
	for _, child := range duplicate.Children {
		if child.Name.Space != xmppwire.NSStanzaID {
			children = append(children, child)
		}
	}
	duplicate.Children = children
	select {
	case connB.in <- duplicate:
	default:
		t.Fatal("could not inject duplicate legacy stanza")
	}
	// Queue a fresh message behind the duplicate so the serial receive loop
	// proves the duplicate was processed without creating a placeholder.
	send("legacy-duplicate-3", "second legacy message")
	waitFor(t, 3*time.Second, "bob decrypts second legacy message", func() bool {
		for _, ev := range sinkB.eventsSnapshot() {
			if ev.Body == "second legacy message" {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)
	events := sinkB.eventsSnapshot()
	if len(events) != 2 {
		t.Fatalf("delivered events = %d, want 2: %+v", len(events), events)
	}
	for _, ev := range events {
		if len(ev.Unsupported) != 0 {
			t.Fatalf("duplicate produced unsupported placeholder: %+v", ev)
		}
	}
	if events[0].Body != "first legacy message" || events[1].Body != "second legacy message" {
		t.Fatalf("legacy bodies = %q, %q", events[0].Body, events[1].Body)
	}
}

func TestOMEMOLegacyReplacementSessionRepublishesPreKeys(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, _, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	clearOMEMO2DeviceLists(server, account, peer)
	publishedLegacyBundle := func() string {
		return publishedLegacyBundleXML(t, server, peer, stB.DeviceID)
	}
	send := func(origin, body string) string {
		t.Helper()
		job, err := engA.Enqueue(context.Background(), &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: body, Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	initialBundle := publishedLegacyBundle()
	if initialBundle == "" {
		t.Fatal("missing initial legacy bundle")
	}
	firstJob := send("legacy-rekey-1", "first legacy message")
	waitFor(t, 2*time.Second, "untrusted legacy device blocks first send", func() bool {
		j, err := storeA.Get(context.Background(), firstJob)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	send("legacy-rekey-2", "first legacy message")
	waitFor(t, 3*time.Second, "bob decrypts initial legacy message", func() bool { return sinkB.count() == 1 })
	waitFor(t, 3*time.Second, "initial legacy bundle refreshed after prekey use", func() bool {
		return publishedLegacyBundle() != initialBundle
	})
	if err := engB.bootstrapOMEMO(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	clearOMEMO2DeviceLists(server, account, peer)
	beforeReplacement := publishedLegacyBundle()

	// Force a fresh initiator session from the same sender device. The
	// receiver already has a legacy session, but this prekey establishes a
	// replacement session and consumes another one-time prekey.
	if err := engA.ResetOMEMODevice(context.Background(), peer.String(), stB.DeviceID); err != nil {
		t.Fatal(err)
	}
	replacementJob := send("legacy-rekey-3", "replacement legacy message")
	waitFor(t, 2*time.Second, "replacement session blocks until trusted again", func() bool {
		j, err := storeA.Get(context.Background(), replacementJob)
		return err == nil && j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	send("legacy-rekey-4", "replacement legacy message")
	waitFor(t, 3*time.Second, "bob decrypts replacement legacy session", func() bool { return sinkB.count() == 2 })
	waitFor(t, 3*time.Second, "legacy bundle republished after replacement session prekey use", func() bool {
		return publishedLegacyBundle() != beforeReplacement
	})
	events := sinkB.eventsSnapshot()
	if len(events) != 2 || events[0].Body != "first legacy message" || events[1].Body != "replacement legacy message" {
		t.Fatalf("legacy events = %+v", events)
	}
	for _, ev := range events {
		if len(ev.Unsupported) != 0 {
			t.Fatalf("replacement session produced placeholder: %+v", ev)
		}
	}
}

func TestOMEMOCopiesNotForUsSkippedButLiveShowsPlaceholder(t *testing.T) {
	parallelTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	conn := newFakeConn()
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	if _, err := store.CreateOMEMOAccount(ctx, omemo.StoredAccount{
		Account: account.String(), Desired: omemo.DesiredEnabled,
		Status: omemo.StatusActive, DeviceID: 4242, Sealed: "sealed",
	}); err != nil {
		t.Fatal(err)
	}
	eng.mu.Lock()
	eng.conn = conn
	eng.mu.Unlock()
	receiveDone := make(chan struct{})
	go func() {
		_ = eng.receiveLoop(ctx, conn)
		close(receiveDone)
	}()
	defer func() {
		cancel()
		_ = conn.Close()
		<-receiveDone
	}()

	inner := func(from, to, origin string) *xmppwire.Element {
		msg := xmppwire.New(xmppwire.NSClient, "message").
			SetAttr("from", from).SetAttr("to", to).
			SetAttr("type", "chat").SetAttr("id", "id-"+origin)
		msg.Add(xmppwire.New(xmppwire.NSStanzaID, "origin-id").SetAttr("id", origin))
		msg.Add(xmppwire.WithText(xmppwire.NSClient, "body", "fallback must not leak"))
		enc := xmppwire.New(xmppwire.NSLegacyOMEMO, "encrypted")
		header := xmppwire.New(xmppwire.NSLegacyOMEMO, "header").SetAttr("sid", "123456")
		header.Add(xmppwire.WithText(xmppwire.NSLegacyOMEMO, "key", "AA==").SetAttr("rid", "999999"))
		enc.Add(header)
		msg.Add(enc)
		return msg
	}
	// Exercise the actual XEP-0313 page path: a skipped result must not be
	// captured while the query still completes and advances its RSM cursor.
	conn.onSend = func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		queryID := query.Attr("queryid")
		go func() {
			result := xmppwire.New(xmppwire.NSClient, "message").SetAttr("from", account.String())
			res := xmppwire.New(xmppwire.NSMAM, "result").SetAttr("queryid", queryID).SetAttr("id", "arc-skip")
			forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
			forwarded.Add(inner(peer.String()+"/phone", account.String(), "archive-not-for-us"))
			res.Add(forwarded)
			result.Add(res)
			conn.in <- result
			conn.in <- mamFinResult(account.String(), queryID, true, "arc-skip", "arc-skip", "1")
		}()
	}
	before := ""
	events, page, err := eng.FetchMAMPage(ctx, messaging.DirectChat(peer), &before, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 || !page.Complete || page.Last != "arc-skip" {
		t.Fatalf("captured=%d page=%+v", len(events), page)
	}
	if count := sink.count(); count != 0 {
		t.Fatalf("archived OMEMO stanza not addressed to this device produced %d events", count)
	}
	// XEP-0280 received and sent carbon copies are both skipped, never using
	// their unauthenticated fallback body.
	for _, kind := range []string{"received", "sent"} {
		carbon := xmppwire.New(xmppwire.NSClient, "message").
			SetAttr("from", account.String()).SetAttr("to", account.String()+"/phone")
		wrapper := xmppwire.New(xmppwire.NSCarbons, kind)
		forwarded := xmppwire.New(xmppwire.NSForward, "forwarded")
		if kind == "received" {
			forwarded.Add(inner(peer.String()+"/phone", account.String(), "carbon-received-not-for-us"))
		} else {
			forwarded.Add(inner(account.String()+"/phone", peer.String()+"/phone", "carbon-sent-not-for-us"))
		}
		wrapper.Add(forwarded)
		carbon.Add(wrapper)
		if err := eng.handleMessage(ctx, conn, carbon); err != nil {
			t.Fatal(err)
		}
	}
	if count := sink.count(); count != 0 {
		t.Fatalf("carbon OMEMO stanzas not addressed to this device produced %d events", count)
	}

	live := inner(peer.String()+"/phone", account.String(), "live-not-for-us")
	if err := eng.handleMessage(ctx, conn, live); err != nil {
		t.Fatal(err)
	}
	if sink.count() != 1 {
		t.Fatalf("live OMEMO stanza not addressed to this device produced %d events", sink.count())
	}
	events = sink.eventsSnapshot()
	ev := events[0]
	if ev.Body != "" || len(ev.Unsupported) != 1 || ev.Unsupported[0] != legacyPlaceholderMarker {
		t.Fatalf("live unsupported placeholder = %+v", ev)
	}
}

func TestOMEMODisabledStateSurvivesReconnectWithoutSecondNotice(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(peer.String(), false)
	conn1 := newOMEMOTestConn(server, peer.String())
	conn2 := newOMEMOTestConn(server, peer.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, peer, conn1, conn2)
	startEngine(t, eng)
	waitFor(t, 2*time.Second, "auto-disabled", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported
	})
	if sink.noticeCount() != 1 {
		t.Fatalf("initial notices = %d", sink.noticeCount())
	}
	rec, _ := store.LoadOMEMOAccount(context.Background(), peer)
	if rec == nil || rec.Notice != omemo.NoticeSent {
		t.Fatalf("record after notice = %+v", rec)
	}
	// Force a disconnect; the engine reconnects on the second connection and
	// must keep the disabled state without notifying again.
	if err := conn1.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "reconnect", func() bool {
		_ = eng.connection()
		return sink.noticeCount() >= 1
	})
	time.Sleep(100 * time.Millisecond)
	if sink.noticeCount() != 1 {
		t.Fatalf("notices after reconnect = %d, want 1", sink.noticeCount())
	}
	st, _ := eng.OMEMOStatus(context.Background())
	if st.Status != omemo.StatusDisabled || st.Desired != omemo.DesiredEnabled {
		t.Fatalf("state after reconnect = %+v", st)
	}
}

func TestOMEMOIntegrityFailureDisablesWithoutRegenerating(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	// Run briefly to become active, then corrupt the sealed state at rest.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { eng.Run(ctx); close(done) }()
	waitFor(t, 2*time.Second, "active", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusActive
	})
	rec, _ := store.LoadOMEMOAccount(context.Background(), account)
	originalSealed := rec.Sealed
	rec.Sealed = "v1:AAAA"
	if _, err := store.SaveOMEMOAccount(context.Background(), *rec, rec.Revision); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
	// A fresh engine with the same store will fail to unseal the state at
	// startup, disable OMEMO, notify once and leave the corrupted state intact.
	eng2, store2, sink2, _ := newOMEMOTestEngine(t, account, newOMEMOTestConn(server, account.String()))
	// Point the second engine at the same store contents.
	store2.mu.Lock()
	store2.recs = store.recs
	store2.chats = store.chats
	store2.prepared = store.prepared
	store2.mu.Unlock()
	startEngine(t, eng2)
	waitFor(t, 2*time.Second, "integrity disabled", func() bool {
		st, _ := eng2.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonIntegrity
	})
	if sink2.noticeCount() != 1 || sink.noticeCount() != 0 {
		t.Fatalf("notices: new=%d old=%d", sink2.noticeCount(), sink.noticeCount())
	}
	after, _ := store2.LoadOMEMOAccount(context.Background(), account)
	if after.Sealed != "v1:AAAA" {
		t.Fatalf("integrity failure regenerated or replaced OMEMO state: %q", after.Sealed)
	}
	_ = originalSealed
}

func TestOMEMOPendingSetupNeverFallsBackToPlaintext(t *testing.T) {
	parallelTest(t)
	eng, store, _, _ := newOMEMOTestEngine(t, account)
	if _, err := store.CreateOMEMOAccount(context.Background(), omemo.StoredAccount{
		Account: account.String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusPending, UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "pending-1", Kind: messaging.EventMessage, Body: "must wait", Timestamp: time.Now().UTC(),
	}
	_, handled, err := eng.prepareOMEMOSend(context.Background(), nil, reliability.Job{ID: "job-pending"}, ev)
	if !handled || !errors.Is(err, ErrOMEMOSetupPending) {
		t.Fatalf("pending setup produced handled=%v err=%v, want setup-pending error", handled, err)
	}
}

func TestOMEMODisableAndReenableKeepsIdentity(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	var before OMEMOStatus
	waitFor(t, 2*time.Second, "active", func() bool {
		before, _ = eng.OMEMOStatus(context.Background())
		return before.Status == omemo.StatusActive
	})
	recBefore, _ := store.LoadOMEMOAccount(context.Background(), account)
	if err := eng.DisableOMEMO(context.Background()); err != nil {
		t.Fatal(err)
	}
	afterDisable, _ := eng.OMEMOStatus(context.Background())
	if afterDisable.Status != omemo.StatusDisabled || afterDisable.Reason != omemo.ReasonUserDisabled || afterDisable.Desired != omemo.DesiredDisabled {
		t.Fatalf("status after disable = %+v", afterDisable)
	}
	if sink.noticeCount() != 0 {
		t.Fatal("manual disable generated a notice")
	}
	recDisabled, _ := store.LoadOMEMOAccount(context.Background(), account)
	if recDisabled.Sealed != recBefore.Sealed {
		t.Fatal("manual disable discarded the encrypted OMEMO identity")
	}
	server.mu.Lock()
	if items := server.nodes[account.String()][xmppwire.OMEMONodeDevices]; len(items) > 0 {
		payload := items["current"]
		if payload != nil && len(payload.Children) != 0 {
			server.mu.Unlock()
			t.Fatalf("OMEMO2 device list still contains devices after disable: %+v", payload)
		}
	}
	if items := server.nodes[account.String()][xmppwire.LegacyNodeDevices]; len(items) > 0 {
		payload := items["current"]
		if payload != nil && len(payload.Children) != 0 {
			server.mu.Unlock()
			t.Fatalf("legacy device list still contains devices after disable: %+v", payload)
		}
	}
	server.mu.Unlock()
	// Re-enable while connected: same device id, PEP restored, still no notice.
	if err := eng.EnableOMEMO(context.Background()); err != nil {
		t.Fatal(err)
	}
	afterEnable, _ := eng.OMEMOStatus(context.Background())
	if afterEnable.Status != omemo.StatusActive || afterEnable.DeviceID != before.DeviceID || afterEnable.Fingerprint != before.Fingerprint {
		t.Fatalf("status after re-enable = %+v (before %+v)", afterEnable, before)
	}
	if sink.noticeCount() != 0 {
		t.Fatal("successful manual re-enable generated a notice")
	}
	server.mu.Lock()
	items := server.nodes[account.String()][xmppwire.OMEMONodeDevices]["current"]
	server.mu.Unlock()
	devices, err := xmppwire.DecodeOMEMODeviceList(wrapTestPubSub(xmppwire.OMEMONodeDevices, items))
	if err != nil || len(devices) != 1 || devices[0].ID != before.DeviceID {
		t.Fatalf("device list after re-enable = %+v err=%v", devices, err)
	}
}

func wrapTestPubSub(node string, payload *xmppwire.Element) *xmppwire.Element {
	iq := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", "x")
	items := xmppwire.New(xmppwire.NSPubSub, "items").SetAttr("node", node)
	if payload != nil {
		items.Add(xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", "current").Add(payload))
	}
	iq.Add(xmppwire.New(xmppwire.NSPubSub, "pubsub").Add(items))
	return iq
}

func TestOMEMONoticeRetriesAfterDeliveryFailure(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	server.setSupported(account.String(), false)
	conn := newOMEMOTestConn(server, account.String())
	eng, store, sink, _ := newOMEMOTestEngine(t, account, conn)
	sink.setNoticeFailures(100)
	startEngine(t, eng)
	waitFor(t, 2*time.Second, "disabled with failed notice attempts", func() bool {
		st, _ := eng.OMEMOStatus(context.Background())
		return st.Status == omemo.StatusDisabled && st.Reason == omemo.ReasonUnsupported && sink.noticeAttempts() >= 2
	})
	if sink.noticeCount() != 0 {
		t.Fatal("failed notice delivery was counted as delivered")
	}
	rec, _ := store.LoadOMEMOAccount(context.Background(), account)
	if rec == nil || rec.Notice != omemo.NoticePending {
		t.Fatalf("notice state after failed delivery = %+v", rec)
	}
	time.Sleep(30 * time.Millisecond) // let the startup flush goroutine finish failing
	sink.setNoticeFailures(0)
	eng.FlushOMEMONotice(context.Background())
	if sink.noticeCount() != 1 {
		t.Fatalf("flush produced %d notices", sink.noticeCount())
	}
	rec, _ = store.LoadOMEMOAccount(context.Background(), account)
	if rec.Notice != omemo.NoticeSent {
		t.Fatalf("notice state after flush = %+v", rec)
	}
	eng.FlushOMEMONotice(context.Background())
	if sink.noticeCount() != 1 {
		t.Fatalf("notice was delivered more than once: %d", sink.noticeCount())
	}
}

func TestPreparedStanzaJSONPreservesWireXML(t *testing.T) {
	parallelTest(t)
	ev := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "prepared-1", Kind: messaging.EventMessage, Body: "x", Timestamp: time.Now().UTC(),
	}
	msg2, err := xmppwire.BuildOMEMO2Message(ev, 1, []xmppwire.OMEMO2Key{{JID: peer.String(), Device: 2, Data: []byte("k"), Kex: true}}, []byte("ct"), true)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := xmppwire.BuildLegacyMessage(ev, 1, make([]byte, 12), []xmppwire.LegacyKey{{Device: 2, Data: []byte("k"), PreKey: true}}, []byte("ct"), true)
	if err != nil {
		t.Fatal(err)
	}
	for name, orig := range map[string]*xmppwire.Element{"omemo2": msg2, "legacy": legacy} {
		raw, err := encodePreparedStanza(orig)
		if err != nil {
			t.Fatalf("%s encode: %v", name, err)
		}
		decoded, err := decodePreparedStanza(raw)
		if err != nil {
			t.Fatalf("%s decode: %v", name, err)
		}
		origXML, _ := xmppwire.EncodeXML(orig)
		decodedXML, _ := xmppwire.EncodeXML(decoded)
		if string(origXML) != string(decodedXML) {
			t.Fatalf("%s wire XML changed across prepared roundtrip:\n%s\n%s", name, origXML, decodedXML)
		}
	}
	if _, err := decodePreparedStanza([]byte("not-json")); err == nil {
		t.Fatal("corrupt prepared payload accepted")
	}
}

func TestExplicitPlaintextChatOverridesAutomaticOMEMO(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	store := newTestOMEMOStore()
	eng := New(Config{Account: account, OMEMOBox: testOMEMOBox(t)}, &fakeDialer{}, store, newSink(), zerolog.Nop())
	chat := messaging.DirectChat(peer)
	if err := eng.SetOMEMOChatMode(ctx, chat, omemo.ChatPlaintext); err != nil {
		t.Fatal(err)
	}
	plan, err := eng.resolveOMEMOOutbound(ctx, store, chat)
	if err != nil || plan != nil {
		t.Fatalf("plaintext plan = %#v, %v", plan, err)
	}
	if _, changed, err := eng.ensureOMEMOChatEncrypted(ctx, store, chat); err != nil || changed {
		t.Fatalf("inbound encrypted changed explicit plaintext chat: changed=%v err=%v", changed, err)
	}
	if mode, err := eng.OMEMOChatMode(ctx, chat); err != nil || mode != omemo.ChatPlaintext {
		t.Fatalf("mode after inbound encryption = %q, %v", mode, err)
	}
	if err := eng.SetOMEMOChatMode(ctx, chat, omemo.ChatEncrypted); err != nil {
		t.Fatal(err)
	}
	if _, changed, err := eng.ensureOMEMOChatEncrypted(ctx, store, chat); err != nil || changed {
		t.Fatalf("required chat was marked again: changed=%v err=%v", changed, err)
	}
	if err := eng.SetOMEMOChatMode(ctx, messaging.GroupChat(peer), omemo.ChatPlaintext); err == nil {
		t.Fatal("group chat accepted a direct-chat encryption policy")
	}
}

func TestOMEMOOwnOtherDevicesAreAutoTrusted(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(ctx)
		stB, _ = engB.OMEMOStatus(ctx)
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	const ownOtherDevice = 515151
	other, err := omemo.NewAccount(ownOtherDevice, time.Now().UTC(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherBundle, err := other.Bundle()
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	if server.nodes[account.String()] == nil {
		server.nodes[account.String()] = make(map[string]map[string]*xmppwire.Element)
	}
	if server.nodes[account.String()][xmppwire.OMEMONodeBundles] == nil {
		server.nodes[account.String()][xmppwire.OMEMONodeBundles] = make(map[string]*xmppwire.Element)
	}
	server.nodes[account.String()][xmppwire.OMEMONodeBundles][xmppwire.DeviceIDString(ownOtherDevice)] = xmppwire.BuildOMEMOBundle(otherBundle)
	server.nodes[account.String()][xmppwire.OMEMONodeDevices] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildOMEMODeviceList([]xmppwire.OMEMODevice{{ID: stA.DeviceID}, {ID: ownOtherDevice}}),
	}
	server.mu.Unlock()
	// Simulate a PEP change notification for the externally added own device.
	engA.clearOMEMODeviceCache()

	send := func(origin string) string {
		t.Helper()
		jobID, err := engA.Enqueue(ctx, &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: "own device test", Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return jobID
	}
	// The first send pins the peer's device but must auto-trust our own other
	// device instead of asking the user to approve it.
	first := send("own-device-1")
	waitFor(t, 2*time.Second, "peer device blocks first send", func() bool {
		job, err := engA.store.(*testOMEMOStore).Get(ctx, first)
		return err == nil && job.State == reliability.JobBlocked
	})
	firstJob, _ := engA.store.(*testOMEMOStore).Get(ctx, first)
	if !strings.Contains(firstJob.LastError, peer.String()) || strings.Contains(firstJob.LastError, account.String()) {
		t.Fatalf("first send error mentioned wrong devices: %q", firstJob.LastError)
	}
	states := make(map[string]string)
	devices, err := engA.OMEMODevices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, device := range devices {
		states[fmt.Sprintf("%s/%d", device.JID, device.DeviceID)] = device.State
	}
	if got := states[fmt.Sprintf("%s/%d", account.String(), ownOtherDevice)]; got != omemo.TrustTrusted {
		t.Fatalf("own OMEMO2 device state = %q, devices=%+v", got, devices)
	}
	if got := states[fmt.Sprintf("%s/%d", peer.String(), stB.DeviceID)]; got != omemo.TrustUnknown {
		t.Fatalf("peer OMEMO2 device state = %q, devices=%+v", got, devices)
	}
	// A previously pinned but still unknown own device is promoted on the
	// next send as well, rather than blocking behind a trust prompt.
	if err := engA.SetOMEMOTrust(ctx, account.String(), ownOtherDevice, omemo.TrustUnknown); err != nil {
		t.Fatal(err)
	}
	if err := engA.SetOMEMOTrust(ctx, peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	second := send("own-device-2")
	waitFor(t, 3*time.Second, "message with own device succeeds", func() bool {
		job, err := engA.store.(*testOMEMOStore).Get(ctx, second)
		return err == nil && job.State == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "peer receives OMEMO message", func() bool { return sinkB.count() == 1 })
	if sinkA.count() != 0 {
		t.Fatalf("own message echoed unexpectedly: %d", sinkA.count())
	}
	devices, _ = engA.OMEMODevices(ctx)
	for _, device := range devices {
		if device.JID == account.String() && device.DeviceID == ownOtherDevice && device.State != omemo.TrustTrusted {
			t.Fatalf("own OMEMO2 device was not promoted: %+v", device)
		}
	}
}

func TestOMEMOLegacyOwnOtherDeviceIsAutoTrusted(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, _, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(ctx)
		stB, _ = engB.OMEMOStatus(ctx)
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	// Force the legacy protocol by removing the peer's OMEMO 2 device list.
	server.mu.Lock()
	delete(server.nodes[peer.String()], xmppwire.OMEMONodeDevices)
	server.mu.Unlock()

	const ownOtherDevice = 616161
	other, err := omemo.NewAccount(ownOtherDevice, time.Now().UTC(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.EnsureLegacy(time.Now().Unix(), 30*24*time.Hour, rand.Reader); err != nil {
		t.Fatal(err)
	}
	legacyBundle, err := other.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	if server.nodes[account.String()] == nil {
		server.nodes[account.String()] = make(map[string]map[string]*xmppwire.Element)
	}
	server.nodes[account.String()][xmppwire.LegacyBundleNode(ownOtherDevice)] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildLegacyBundle(legacyBundle),
	}
	server.nodes[account.String()][xmppwire.LegacyNodeDevices] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildLegacyDeviceList([]uint32{stA.DeviceID, ownOtherDevice}),
	}
	server.mu.Unlock()
	// Simulate a PEP change notification for the externally added own device.
	engA.clearOMEMODeviceCache()

	send := func(origin string) string {
		t.Helper()
		jobID, err := engA.Enqueue(ctx, &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: "legacy own device test", Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return jobID
	}
	first := send("legacy-own-1")
	waitFor(t, 2*time.Second, "peer legacy device blocks first send", func() bool {
		job, err := engA.store.(*testOMEMOStore).Get(ctx, first)
		return err == nil && job.State == reliability.JobBlocked
	})
	firstJob, _ := engA.store.(*testOMEMOStore).Get(ctx, first)
	if !strings.Contains(firstJob.LastError, peer.String()) || strings.Contains(firstJob.LastError, account.String()) {
		t.Fatalf("legacy first send error mentioned wrong devices: %q", firstJob.LastError)
	}
	if err := engA.SetOMEMOTrust(ctx, peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	devices, err := engA.OMEMODevices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, device := range devices {
		if device.JID == account.String() && device.DeviceID == ownOtherDevice &&
			device.Protocol == omemo.ProtocolLegacy && device.State != omemo.TrustTrusted {
			t.Fatalf("own legacy device was not auto-trusted: %+v", device)
		}
	}
	// Re-pin the own device as unknown to exercise promotion of a record that
	// was pinned earlier by an inbound message or another path.
	if err := engA.SetOMEMOTrust(ctx, account.String(), ownOtherDevice, omemo.TrustUnknown); err != nil {
		t.Fatal(err)
	}
	second := send("legacy-own-2")
	waitFor(t, 3*time.Second, "legacy message with own device succeeds", func() bool {
		job, err := engA.store.(*testOMEMOStore).Get(ctx, second)
		return err == nil && job.State == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "peer receives legacy OMEMO message", func() bool { return sinkB.count() == 1 })
	devices, _ = engA.OMEMODevices(ctx)
	for _, device := range devices {
		if device.JID == account.String() && device.DeviceID == ownOtherDevice &&
			device.Protocol == omemo.ProtocolLegacy && device.State != omemo.TrustTrusted {
			t.Fatalf("own legacy device was not promoted: %+v", device)
		}
	}
}

func TestApplyOMEMOTrustDecisionsIsAtomic(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	server.setSupported(account.String(), true)
	conn := newOMEMOTestConn(server, account.String())
	eng, store, _, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	waitFor(t, 2*time.Second, "OMEMO active", func() bool {
		st, _ := eng.OMEMOStatus(ctx)
		return st.Status == omemo.StatusActive
	})

	eng.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, account)
	if err != nil || rec == nil {
		eng.omemoMu.Unlock()
		t.Fatalf("load account = %#v, err=%v", rec, err)
	}
	acct, err := eng.unsealOMEMOAccount(account, rec.Sealed)
	if err != nil {
		eng.omemoMu.Unlock()
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for i, device := range []uint32{201, 202} {
		key := bytes.Repeat([]byte{byte(0x30 + i)}, 32)
		if _, _, err := acct.RecordPeer(omemo.Protocol2, peer.String(), device, key, fmt.Sprintf("Device %d", device), now); err != nil {
			eng.omemoMu.Unlock()
			t.Fatal(err)
		}
	}
	sealed, err := eng.sealOMEMOAccount(account, acct)
	if err != nil {
		eng.omemoMu.Unlock()
		t.Fatal(err)
	}
	rec.Sealed = sealed
	if _, err := store.SaveOMEMOAccount(ctx, *rec, rec.Revision); err != nil {
		eng.omemoMu.Unlock()
		t.Fatal(err)
	}
	eng.omemoMu.Unlock()

	devices, err := eng.OMEMODevices(ctx)
	if err != nil || len(devices) != 2 {
		t.Fatalf("seeded devices = %+v, err=%v", devices, err)
	}
	targets := make([]OMEMOTrustTarget, 0, len(devices))
	for _, device := range devices {
		targets = append(targets, OMEMOTrustTarget{
			JID: device.JID, DeviceID: device.DeviceID, Protocol: device.Protocol,
			ExpectedFingerprint: device.Fingerprint,
		})
	}
	bad := append([]OMEMOTrustTarget(nil), targets...)
	bad[1].ExpectedFingerprint = "stale"
	if result, err := eng.ApplyOMEMOTrustDecisions(ctx, bad, omemo.TrustTrusted); err != nil || result != OMEMOTrustDecisionChanged {
		t.Fatalf("stale batch result = %q, err=%v", result, err)
	}
	devices, _ = eng.OMEMODevices(ctx)
	for _, device := range devices {
		if device.State != omemo.TrustUnknown {
			t.Fatalf("stale batch partially changed device %d: %+v", device.DeviceID, device)
		}
	}
	if result, err := eng.ApplyOMEMOTrustDecisions(ctx, targets, omemo.TrustTrusted); err != nil || result != OMEMOTrustDecisionApplied {
		t.Fatalf("batch approval = %q, err=%v", result, err)
	}
	devices, _ = eng.OMEMODevices(ctx)
	for _, device := range devices {
		if device.State != omemo.TrustTrusted {
			t.Fatalf("batch approval left device %d untrusted: %+v", device.DeviceID, device)
		}
	}
	if result, err := eng.ApplyOMEMOTrustDecisions(ctx, targets, omemo.TrustTrusted); err != nil || result != OMEMOTrustDecisionAlreadyDecided {
		t.Fatalf("repeated batch approval = %q, err=%v", result, err)
	}
	if result, err := eng.ApplyOMEMOTrustDecisions(ctx, targets, omemo.TrustRejected); err != nil || result != OMEMOTrustDecisionConflict {
		t.Fatalf("conflicting batch rejection = %q, err=%v", result, err)
	}
	devices, _ = eng.OMEMODevices(ctx)
	for _, device := range devices {
		if device.State != omemo.TrustTrusted {
			t.Fatalf("conflicting batch partially changed device %d: %+v", device.DeviceID, device)
		}
	}
	if _, err := eng.ApplyOMEMOTrustDecisions(ctx, nil, omemo.TrustTrusted); err == nil {
		t.Fatal("empty batch was accepted")
	}
}

func TestOMEMODeviceListCacheAvoidsRepeatedPEPFetches(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	server.setSupported(account.String(), true)
	server.setSupported(peer.String(), true)
	conn := newOMEMOTestConn(server, account.String())
	eng, _, _, _ := newOMEMOTestEngine(t, account, conn)
	startEngine(t, eng)
	waitFor(t, 2*time.Second, "OMEMO active", func() bool {
		st, _ := eng.OMEMOStatus(ctx)
		return st.Status == omemo.StatusActive
	})
	eng.clearOMEMODeviceCache()
	for i := 0; i < 3; i++ {
		if devices, err := eng.omemoFetchDevicesCached(ctx, peer); err != nil || len(devices) != 0 {
			t.Fatalf("cached peer OMEMO 2 devices = %v, %v", devices, err)
		}
		if devs, err := eng.omemoFetchLegacyDevicesCached(ctx, peer); err != nil || len(devs) != 0 {
			t.Fatalf("cached peer legacy devices = %v, %v", devs, err)
		}
	}
	if got := server.listFetchCount(peer.String(), xmppwire.OMEMONodeDevices); got != 1 {
		t.Fatalf("OMEMO 2 device list fetches = %d, want 1", got)
	}
	if got := server.listFetchCount(peer.String(), xmppwire.LegacyNodeDevices); got != 1 {
		t.Fatalf("legacy device list fetches = %d, want 1", got)
	}
	// An inbound authenticated message from an unknown device invalidates only
	// that protocol's cached list so the next send refreshes it.
	eng.invalidateOMEMODeviceIfUnknown(peer, false, 4242)
	if _, ok := eng.cachedOMEMODevices(peer); ok {
		t.Fatal("OMEMO 2 cache was not invalidated for unknown sender device")
	}
	if _, ok := eng.cachedLegacyDevices(peer); !ok {
		t.Fatal("legacy cache was invalidated by OMEMO 2 device event")
	}
}

func addPeerSecondOMEMO2Device(t *testing.T, server *omemoTestServer, peerJID string, known, second uint32) {
	t.Helper()
	other, err := omemo.NewAccount(second, time.Now().UTC(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := other.Bundle()
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.nodes[peerJID] == nil {
		server.nodes[peerJID] = make(map[string]map[string]*xmppwire.Element)
	}
	if server.nodes[peerJID][xmppwire.OMEMONodeBundles] == nil {
		server.nodes[peerJID][xmppwire.OMEMONodeBundles] = make(map[string]*xmppwire.Element)
	}
	server.nodes[peerJID][xmppwire.OMEMONodeBundles][xmppwire.DeviceIDString(second)] = xmppwire.BuildOMEMOBundle(bundle)
	server.nodes[peerJID][xmppwire.OMEMONodeDevices] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildOMEMODeviceList([]xmppwire.OMEMODevice{{ID: known}, {ID: second}}),
	}
}

func addPeerSecondLegacyOMEMODevice(t *testing.T, server *omemoTestServer, peerJID string, known, second uint32) {
	t.Helper()
	other, err := omemo.NewAccount(second, time.Now().UTC(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.EnsureLegacy(time.Now().Unix(), 30*24*time.Hour, rand.Reader); err != nil {
		t.Fatal(err)
	}
	bundle, err := other.LegacyBundle()
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.nodes[peerJID] == nil {
		server.nodes[peerJID] = make(map[string]map[string]*xmppwire.Element)
	}
	server.nodes[peerJID][xmppwire.LegacyBundleNode(second)] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildLegacyBundle(bundle),
	}
	server.nodes[peerJID][xmppwire.LegacyNodeDevices] = map[string]*xmppwire.Element{
		"current": xmppwire.BuildLegacyDeviceList([]uint32{known, second}),
	}
}

func TestOMEMOPartialTrustSendsOnlyToTrustedPeerDevices(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stB OMEMOStatus
	waitFor(t, 3*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ := engA.OMEMOStatus(ctx)
		stB, _ = engB.OMEMOStatus(ctx)
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	const secondPeerDevice = 525252
	addPeerSecondOMEMO2Device(t, server, peer.String(), stB.DeviceID, secondPeerDevice)
	engA.clearOMEMODeviceCache()

	send := func(origin string) string {
		t.Helper()
		job, err := engA.Enqueue(ctx, &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: "partial trust", Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	first := send("partial-1")
	waitFor(t, 2*time.Second, "two unknown peer devices block send", func() bool {
		job, err := storeA.Get(ctx, first)
		return err == nil && job.State == reliability.JobBlocked
	})
	firstJob, _ := storeA.Get(ctx, first)
	for _, want := range []string{peer.String() + "/" + fmt.Sprint(stB.DeviceID), peer.String() + "/" + fmt.Sprint(secondPeerDevice)} {
		if !strings.Contains(firstJob.LastError, want) {
			t.Fatalf("blocked send error %q does not mention %s", firstJob.LastError, want)
		}
	}
	// Approving one device must let messages through to that device while the
	// other unknown device remains untrusted and is skipped.
	if err := engA.SetOMEMOTrust(ctx, peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	second := send("partial-2")
	waitFor(t, 3*time.Second, "trusted peer device receives message", func() bool {
		job, err := storeA.Get(ctx, second)
		return err == nil && job.State == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "bob decrypts message encrypted only for trusted device", func() bool { return sinkB.count() == 1 })
	if sinkA.count() != 0 {
		t.Fatalf("own send echoed unexpectedly: %d", sinkA.count())
	}
	devices, err := engA.OMEMODevices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var foundSecond bool
	for _, device := range devices {
		if device.JID == peer.String() && device.DeviceID == secondPeerDevice && device.Protocol == omemo.Protocol2 {
			foundSecond = true
			if device.State != omemo.TrustUnknown {
				t.Fatalf("unapproved peer device state changed to %q", device.State)
			}
		}
	}
	if !foundSecond {
		t.Fatalf("second peer device was not pinned: %+v", devices)
	}
}

func TestOMEMOLegacyPartialTrustSendsOnlyToTrustedPeerDevices(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, storeA, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stB OMEMOStatus
	waitFor(t, 3*time.Second, "both legacy OMEMO accounts active", func() bool {
		stA, _ := engA.OMEMOStatus(ctx)
		stB, _ = engB.OMEMOStatus(ctx)
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	clearOMEMO2DeviceLists(server, peer)
	const secondPeerDevice = 525253
	addPeerSecondLegacyOMEMODevice(t, server, peer.String(), stB.DeviceID, secondPeerDevice)
	engA.clearOMEMODeviceCache()

	send := func(origin string) string {
		t.Helper()
		job, err := engA.Enqueue(ctx, &messaging.Event{
			Account: account, Chat: messaging.DirectChat(peer), Sender: account,
			OriginID: origin, Kind: messaging.EventMessage, Body: "legacy partial trust", Timestamp: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	first := send("legacy-partial-1")
	waitFor(t, 2*time.Second, "two unknown legacy devices block send", func() bool {
		job, err := storeA.Get(ctx, first)
		return err == nil && job.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(ctx, peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	second := send("legacy-partial-2")
	waitFor(t, 3*time.Second, "trusted legacy peer device receives message", func() bool {
		job, err := storeA.Get(ctx, second)
		return err == nil && job.State == reliability.JobSent
	})
	waitFor(t, 3*time.Second, "bob decrypts legacy message", func() bool { return sinkB.count() == 1 })
	if sinkA.count() != 0 {
		t.Fatalf("own legacy send echoed unexpectedly: %d", sinkA.count())
	}
	devices, err := engA.OMEMODevices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var foundSecond bool
	for _, device := range devices {
		if device.JID == peer.String() && device.DeviceID == secondPeerDevice && device.Protocol == omemo.ProtocolLegacy {
			foundSecond = true
			if device.State != omemo.TrustUnknown {
				t.Fatalf("unapproved legacy peer device state changed to %q", device.State)
			}
		}
	}
	if !foundSecond {
		t.Fatalf("second legacy peer device was not pinned: %+v", devices)
	}
}

func TestOMEMOLegacyReplyMetadataOutsideEncryption(t *testing.T) {
	parallelTest(t)
	server := newOMEMOTestServer()
	connA := newOMEMOTestConn(server, account.String())
	connB := newOMEMOTestConn(server, peer.String())
	engA, _, sinkA, _ := newOMEMOTestEngine(t, account, connA)
	engB, _, sinkB, _ := newOMEMOTestEngine(t, peer, connB)
	startEngine(t, engA)
	startEngine(t, engB)
	var stA, stB OMEMOStatus
	waitFor(t, 2*time.Second, "both OMEMO accounts active", func() bool {
		stA, _ = engA.OMEMOStatus(context.Background())
		stB, _ = engB.OMEMOStatus(context.Background())
		return stA.Status == omemo.StatusActive && stB.Status == omemo.StatusActive
	})
	// Force the legacy-only protocol for both peers.
	server.mu.Lock()
	delete(server.nodes[account.String()], xmppwire.OMEMONodeDevices)
	delete(server.nodes[peer.String()], xmppwire.OMEMONodeDevices)
	server.mu.Unlock()

	// Establish and trust legacy sessions in both directions.
	seed := &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-reply-seed-1", Kind: messaging.EventMessage, Body: "seed one", Timestamp: time.Now().UTC(),
	}
	job, err := engA.Enqueue(context.Background(), seed)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "first send waits for trust", func() bool {
		j, _ := engA.store.(*testOMEMOStore).Get(context.Background(), job)
		return j.State == reliability.JobBlocked
	})
	if err := engA.SetOMEMOTrust(context.Background(), peer.String(), stB.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}
	if _, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-reply-seed-2", Kind: messaging.EventMessage, Body: "seed two", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "legacy seed delivered", func() bool { return sinkB.count() == 1 })
	if err := engB.SetOMEMOTrust(context.Background(), account.String(), stA.DeviceID, omemo.TrustTrusted); err != nil {
		t.Fatal(err)
	}

	// Gajim-shaped legacy reply: reply metadata outside encryption and the
	// quoted fallback inside the encrypted body.
	if _, err := engB.Enqueue(context.Background(), &messaging.Event{
		Account: peer, Chat: messaging.DirectChat(account), Sender: peer,
		OriginID: "legacy-quoted-reply", Kind: messaging.EventMessage,
		ReplyTo: "original-from-bridge", ReplyToJID: account,
		Body: "> original text\nlegacy answer", Timestamp: time.Now().UTC().Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "legacy quoted reply decrypted", func() bool { return sinkA.count() == 1 })
	inbound := sinkA.events[0]
	if inbound.ReplyTo != "original-from-bridge" || inbound.ReplyToJID.String() != account.String() {
		t.Fatalf("inbound legacy reply metadata = %q / %q", inbound.ReplyTo, inbound.ReplyToJID)
	}
	if len(inbound.ReplyFallback) != 1 {
		t.Fatalf("inbound legacy fallback = %#v", inbound.ReplyFallback)
	}
	if got := inbound.WithoutReplyFallback().Body; got != "legacy answer" {
		t.Fatalf("inbound legacy fallback cleanup = %q", got)
	}

	// The encrypted stanza carries reply metadata outside <encrypted> and no
	// plaintext body.
	server.mu.Lock()
	var quotedStanza *xmppwire.Element
	for _, msg := range server.messages {
		if msg.Attr("id") == "legacy-quoted-reply" {
			quotedStanza = msg
			break
		}
	}
	server.mu.Unlock()
	if quotedStanza == nil {
		t.Fatal("quoted legacy stanza was not sent")
	}
	if quotedStanza.Child(xmppwire.NSLegacyOMEMO, "encrypted") == nil || quotedStanza.Child(xmppwire.NSClient, "body") != nil {
		t.Fatalf("legacy stanza = %+v", quotedStanza)
	}
	replyEl := quotedStanza.Child(xmppwire.NSReply, "reply")
	if replyEl == nil || replyEl.Attr("id") != "original-from-bridge" || replyEl.Attr("to") != account.String() {
		t.Fatalf("legacy outer reply = %#v", replyEl)
	}

	// Reply in the other direction: Matrix-style legacy event sent to the
	// peer still includes reply metadata with no fallback body.
	if _, err := engA.Enqueue(context.Background(), &messaging.Event{
		Account: account, Chat: messaging.DirectChat(peer), Sender: account,
		OriginID: "legacy-outbound-reply", Kind: messaging.EventMessage,
		ReplyTo: "peer-original", ReplyToJID: peer, Body: "answer text", Timestamp: time.Now().UTC().Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "legacy outbound reply delivered", func() bool { return sinkB.count() == 2 })
	outbound := sinkB.events[1]
	if outbound.ReplyTo != "peer-original" || outbound.ReplyToJID.String() != peer.String() || outbound.Body != "answer text" {
		t.Fatalf("outbound legacy reply = %+v", outbound)
	}
}

func TestApplyOuterReplyMetadataPrefersAuthenticatedReply(t *testing.T) {
	parallelTest(t)
	inner, err := xmppwire.ParseXML([]byte(`<message xmlns="jabber:client" from="peer@example.org" to="me@example.com"><encrypted xmlns="eu.siacs.conversations.axolotl"/><reply xmlns="urn:xmpp:reply:0" to="me@example.com" id="outer-target"/><fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="2"/></fallback></message>`))
	if err != nil {
		t.Fatal(err)
	}
	enc := &xmppwire.EncryptedInbound{Inner: inner}

	unmatched := &messaging.Event{
		Kind: messaging.EventMessage, Body: "> quoted\nreply",
		ReplyTo: "authenticated-inner", ReplyToJID: identity.MustParseJID("peer@example.org"),
	}
	applyOuterReplyMetadata(unmatched, enc)
	if unmatched.ReplyTo != "authenticated-inner" || len(unmatched.ReplyFallback) != 0 {
		t.Fatalf("outer metadata overrode authenticated reply: %+v", unmatched)
	}

	empty := &messaging.Event{Kind: messaging.EventMessage, Body: "> quoted\nreply"}
	applyOuterReplyMetadata(empty, enc)
	if empty.ReplyTo != "outer-target" || empty.ReplyToJID.String() != "me@example.com" || len(empty.ReplyFallback) != 1 {
		t.Fatalf("outer metadata not applied: %+v", empty)
	}
	if got := empty.WithoutReplyFallback().Body; got != "quoted\nreply" {
		// fallback range 0..2 removes "> " only; verify bounded range was kept.
		t.Fatalf("bounded outer fallback cleanup = %q", got)
	}

	outerOnly := &messaging.Event{Kind: messaging.EventMessage, Body: "> quoted\nreply", ReplyTo: "outer-target"}
	applyOuterReplyMetadata(outerOnly, enc)
	if len(outerOnly.ReplyFallback) != 1 {
		t.Fatalf("matching authenticated id did not receive outer fallback: %+v", outerOnly)
	}
}
