package engine

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	xep0191 "github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking/xep0191"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

type blockingTestServer struct {
	mu                sync.Mutex
	supported         bool
	blocks            map[string]identity.JID
	blocklistGate     <-chan struct{}
	blocklistStarted  chan struct{}
	blocklistRequests int
	startedOnce       sync.Once
}

func newBlockingTestServer(supported bool) *blockingTestServer {
	return &blockingTestServer{supported: supported, blocks: make(map[string]identity.JID)}
}

func (s *blockingTestServer) has(jid identity.JID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.blocks[jid.String()]
	return ok
}

func (s *blockingTestServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.blocks)
}

func (s *blockingTestServer) blocklistFetches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blocklistRequests
}

func (s *blockingTestServer) apply(container *xmppwire.Element, block bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, child := range container.Children {
		if child.Name.Space != xep0191.NSBlocking || child.Name.Local != "item" {
			continue
		}
		jid, err := identity.ParseJID(child.Attr("jid"))
		if err != nil {
			continue
		}
		if block {
			s.blocks[jid.String()] = jid
		} else {
			delete(s.blocks, jid.String())
		}
	}
}

func newBlockingTestConn(supported bool) (*fakeConn, *blockingTestServer) {
	server := newBlockingTestServer(supported)
	conn := newFakeConn()
	conn.onSend = func(stanza *xmppwire.Element) {
		if stanza == nil || stanza.Name.Local != "iq" {
			return
		}
		typ := stanza.Attr("type")
		if typ != "get" && typ != "set" {
			return
		}
		id := stanza.Attr("id")
		if id == "" {
			return
		}
		reply := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", id)
		switch {
		case stanza.Child(xmppwire.NSDiscoInfo, "query") != nil:
			query := xmppwire.New(xmppwire.NSDiscoInfo, "query")
			if server.supported {
				query.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", string(xep0191.NSBlocking)))
			}
			reply.Add(query)
		case stanza.Child(xep0191.NSBlocking, "blocklist") != nil:
			server.mu.Lock()
			server.blocklistRequests++
			gate := server.blocklistGate
			started := server.blocklistStarted
			keys := make([]string, 0, len(server.blocks))
			for key := range server.blocks {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			list := xmppwire.New(xep0191.NSBlocking, "blocklist")
			for _, key := range keys {
				list.Add(xmppwire.New(xep0191.NSBlocking, "item").SetAttr("jid", server.blocks[key].String()))
			}
			server.mu.Unlock()
			if started != nil {
				server.startedOnce.Do(func() { close(started) })
			}
			if gate != nil {
				<-gate
			}
			reply.Add(list)
		case stanza.Child(xep0191.NSBlocking, "block") != nil:
			server.apply(stanza.Child(xep0191.NSBlocking, "block"), true)
		case stanza.Child(xep0191.NSBlocking, "unblock") != nil:
			server.apply(stanza.Child(xep0191.NSBlocking, "unblock"), false)
		default:
			return
		}
		select {
		case conn.in <- reply:
		default:
			go func() { conn.in <- reply }()
		}
	}
	return conn, server
}

func hasSent(stanzas []*xmppwire.Element, id, typ string) bool {
	for _, stanza := range stanzas {
		if stanza.Attr("id") == id && stanza.Attr("type") == typ {
			return true
		}
	}
	return false
}

func TestSetBlockedSynchronizesWithXEP0191(t *testing.T) {
	parallelTest(t)
	conn, server := newBlockingTestConn(true)
	e, _, _, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.SetBlocked(ctx, peer, true); err != nil {
		t.Fatalf("block peer: %v", err)
	}
	blocked, err := e.IsBlocked(ctx, peer)
	if err != nil || !blocked {
		t.Fatalf("IsBlocked(block) = %v, %v", blocked, err)
	}
	eventually(t, "block synchronized to server", func() bool { return server.has(peer) })
	eventually(t, "block marked clean", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 1 && entries[0].Blocked && !entries[0].Dirty
	})
	entries, err := store.ListBlockStates(ctx, account)
	if err != nil || len(entries) != 1 || !entries[0].Blocked || entries[0].Dirty {
		t.Fatalf("block store after block = %#v, %v", entries, err)
	}

	if err := e.SetBlocked(ctx, peer, false); err != nil {
		t.Fatalf("unblock peer: %v", err)
	}
	if blocked, err := e.IsBlocked(ctx, peer); err != nil || blocked {
		t.Fatalf("IsBlocked(unblock) = %v, %v", blocked, err)
	}
	eventually(t, "unblock synchronized to server", func() bool { return !server.has(peer) })
	eventually(t, "unblock state cleared", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 0
	})
}

func TestBlockMatchingIncludesDomainAndFullJID(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	e, _, _, store := newTestEngine()
	domain := identity.MustParseJID("blocked.example")
	full := identity.MustParseJID("peer@example.org/phone")
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: domain, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: full, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	check := func(raw string, want bool) {
		t.Helper()
		got, err := e.IsBlocked(ctx, identity.MustParseJID(raw))
		if err != nil || got != want {
			t.Fatalf("IsBlocked(%s) = %v, %v; want %v", raw, got, err, want)
		}
	}
	check("blocked.example", true)
	check("anyone@blocked.example", true)
	check("peer@example.org/phone", true)
	check("peer@example.org", false)
	check("peer@example.org/tablet", false)
}

func TestBlockedInboundDroppedAndOutboundDeadLettered(t *testing.T) {
	parallelTest(t)
	conn, server := newBlockingTestConn(true)
	e, _, sink, store := newTestEngine(conn)
	ctx := context.Background()
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: peer, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	server.blocks[peer.String()] = peer
	server.mu.Unlock()
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })

	msg := directMessage("blocked-1")
	msg.Add(xmppwire.New(xmppwire.NSReceipts, "request"))
	conn.in <- msg
	time.Sleep(30 * time.Millisecond)
	if sink.count() != 0 {
		t.Fatalf("blocked inbound delivered %d events", sink.count())
	}

	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account, Chat: messaging.DirectChat(peer),
		Sender: account, OriginID: "blocked-out", Body: "should not send",
		Timestamp: time.Now().UTC(),
	}
	jobID, err := e.Enqueue(ctx, event)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "dead-lettered outbound", func() bool {
		job, err := store.Get(ctx, jobID)
		return err == nil && job.State == reliability.JobDead
	})
	job, _ := store.Get(ctx, jobID)
	if job.LastError != ErrRecipientBlocked.Error() {
		t.Fatalf("dead job cause = %q", job.LastError)
	}
	for _, stanza := range conn.snapshot() {
		if stanza.Name.Local == "message" {
			t.Fatalf("outbound message stanza sent to blocked peer: %#v", stanza)
		}
	}

	ctx2, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := e.SetBlocked(ctx2, peer, false); err != nil {
		t.Fatal(err)
	}
	eventually(t, "unblock synced to server", func() bool { return !server.has(peer) })
	eventually(t, "unblocked inbound", func() bool {
		conn.in <- directMessage("allowed-1")
		return true
	})
	eventually(t, "unblocked inbound delivered", func() bool { return sink.count() == 1 })
}

func TestSyncBlocksReplaysDirtyStateAndExternalChanges(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, sink, store := newTestEngine(conn)
	// One pending block that the server does not have yet, and one clean block
	// that another client removed while offline.
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: peer, Blocked: true, Dirty: true}); err != nil {
		t.Fatal(err)
	}
	other := identity.MustParseJID("other@example.org")
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: other, Blocked: true, Dirty: false}); err != nil {
		t.Fatal(err)
	}
	startEngine(t, e)
	eventually(t, "dirty block replayed", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 1 && entries[0].JID.EqualBare(peer) && !entries[0].Dirty && server.has(peer)
	})
	if server.has(other) {
		t.Fatal("server received a block for an externally unblocked user")
	}
	if sink.blockCount() != 1 || sink.blockChanges[0].JID.String() != other.String() || sink.blockChanges[0].Blocked {
		t.Fatalf("external unblock notifications = %#v", sink.blockChanges)
	}
	blocked, err := e.IsBlocked(ctx, other)
	if err != nil || blocked {
		t.Fatalf("externally unblocked user still blocked = %v, %v", blocked, err)
	}
}

func TestSyncBlocksImportsServerBlockWithoutLocalState(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, sink, _ := newTestEngine(conn)
	// No local rows exist yet: a block created by another XMPP client must
	// still be imported on the first connection.
	imported := identity.MustParseJID("imported@example.org")
	server.mu.Lock()
	server.blocks[imported.String()] = imported
	server.mu.Unlock()
	startEngine(t, e)
	eventually(t, "server block imported", func() bool {
		blocked, err := e.IsBlocked(ctx, imported)
		return err == nil && blocked && sink.blockCount() == 1 && sink.blockChanges[0].Blocked
	})
}

func TestSetBlockedIsLocalFirstWhileSyncUsesNetwork(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	gate := make(chan struct{})
	started := make(chan struct{})
	server.mu.Lock()
	server.blocklistGate = gate
	server.blocklistStarted = started
	server.mu.Unlock()
	e, _, sink, _ := newTestEngine(conn)
	startEngine(t, e)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("initial block-list sync did not start")
	}
	// The initial fetch is deliberately blocked in the transport. A Matrix
	// block must still persist and return promptly.
	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	if err := e.SetBlocked(callCtx, peer, true); err != nil {
		t.Fatalf("SetBlocked while sync is active: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("SetBlocked waited %s for background network I/O", elapsed)
	}
	if blocked, err := e.IsBlocked(ctx, peer); err != nil || !blocked {
		t.Fatalf("local block not active immediately: %v, %v", blocked, err)
	}
	if sink.blockCount() != 1 || !sink.blockChanges[0].Blocked || sink.blockChanges[0].Source != BlockSourceMatrix {
		t.Fatalf("local block notification = %#v", sink.blockChanges)
	}
	close(gate)
	eventually(t, "pending block synchronized after initial fetch", func() bool {
		return server.has(peer)
	})
}

func TestDeferredMUCPrivateMessageUsesRecordedRealJID(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	e, _, _, _ := newTestEngine()
	if err := e.SetBlocked(ctx, peer, true); err != nil {
		t.Fatal(err)
	}
	room := identity.MustParseJID("room@conference.example.org")
	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account,
		Chat: messaging.PrivateChat(room, "occ-1"), DisclosedRealJID: &peer,
	}
	blocked, err := e.eventBlocked(ctx, event)
	if err != nil || !blocked {
		t.Fatalf("deferred PM blocked = %v, %v", blocked, err)
	}
}

func TestMUCPrivateMessageToBlockedOccupantIsDeadLettered(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, _, store := newTestEngine(conn)
	room := identity.MustParseJID("room@conference.example.org")
	real := peer
	server.mu.Lock()
	server.blocks[peer.String()] = peer
	server.mu.Unlock()
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: peer, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	eventually(t, "block reconciled", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 1 && !entries[0].Dirty
	})
	// Install the joined room after reconnect handling has run its initial
	// join/presence reset.
	e.mu.Lock()
	e.rooms[room.String()] = &mucRoom{
		room: room, nick: "me", selfID: "me", joined: true,
		occupants: map[string]groups.Occupant{
			"me":    {ID: "me", Nick: "me"},
			"occ-1": {ID: "occ-1", Nick: "Alice", RealJID: &real},
		},
	}
	e.mu.Unlock()
	event := &messaging.Event{
		Kind: messaging.EventMessage, Account: account,
		Chat: messaging.PrivateChat(room, "occ-1"), Sender: account,
		OriginID: "blocked-pm", Body: "should not send",
	}
	jobID, err := e.Enqueue(ctx, event)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "blocked PM dead-lettered", func() bool {
		job, err := store.Get(ctx, jobID)
		return err == nil && job.State == reliability.JobDead
	})
	job, _ := store.Get(ctx, jobID)
	if job.LastError != ErrRecipientBlocked.Error() {
		t.Fatalf("dead PM cause = %q", job.LastError)
	}
	for _, stanza := range conn.snapshot() {
		if stanza.Name.Local == "message" {
			t.Fatalf("private message to blocked occupant was sent: %#v", stanza)
		}
	}
}

func TestPushConflictWithPendingUnblockReconcilesAgain(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, _, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "initial block-list sync", func() bool { return server.blocklistFetches() >= 1 })
	// Establish a pending local unblock while the server still reports a
	// block, then deliver a block push that conflicts with that pending state.
	server.mu.Lock()
	server.blocks[peer.String()] = peer
	server.mu.Unlock()
	e.blockNotifyMu.Lock()
	e.blockMu.Lock()
	e.blocks[peer.String()] = blocking.Entry{JID: peer, Blocked: false, Dirty: true}
	e.blockVersion++
	e.blockMu.Unlock()
	e.blockNotifyMu.Unlock()
	push := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", "push-conflict").
		SetAttr("from", account.Bare().String())
	blockEl := xmppwire.New(xep0191.NSBlocking, "block")
	blockEl.Add(xmppwire.New(xep0191.NSBlocking, "item").SetAttr("jid", peer.String()))
	push.Add(blockEl)
	conn.in <- push
	eventually(t, "conflicting push acknowledged", func() bool {
		return hasSent(conn.snapshot(), "push-conflict", "result")
	})
	// Reconciliation wakes from the conflict, applies the pending unblock to
	// the server and clears the tombstone, converging on unblocked state.
	eventually(t, "pending unblock resolved", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 0 && !server.has(peer)
	})
}

func TestSyncBlocksSendsPendingUnblock(t *testing.T) {
	parallelTest(t)
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, _, store := newTestEngine(conn)
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: peer, Blocked: false, Dirty: true}); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	server.blocks[peer.String()] = peer
	server.mu.Unlock()
	startEngine(t, e)
	eventually(t, "pending unblock synced", func() bool {
		entries, err := store.ListBlockStates(ctx, account)
		return err == nil && len(entries) == 0 && !server.has(peer)
	})
}

func TestUnsupportedServerKeepsLocalBlockDirty(t *testing.T) {
	parallelTest(t)
	conn, server := newBlockingTestConn(false)
	e, _, _, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.SetBlocked(ctx, peer, true); err != nil {
		t.Fatal(err)
	}
	blocked, err := e.IsBlocked(ctx, peer)
	if err != nil || !blocked {
		t.Fatalf("local block = %v, %v", blocked, err)
	}
	if server.count() != 0 {
		t.Fatal("block was sent despite unsupported XEP-0191 server")
	}
	entries, err := store.ListBlockStates(ctx, account)
	if err != nil || len(entries) != 1 || !entries[0].Blocked || !entries[0].Dirty {
		t.Fatalf("local-only block state = %#v, %v", entries, err)
	}
}

func TestXEP0191ServerPushUpdatesBlockState(t *testing.T) {
	parallelTest(t)
	conn, _ := newBlockingTestConn(true)
	e, _, sink, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })
	ctx := context.Background()

	makePush := func(id string, block bool) *xmppwire.Element {
		iq := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", id).
			SetAttr("from", account.Bare().String())
		action := "unblock"
		if block {
			action = "block"
		}
		el := xmppwire.New(xep0191.NSBlocking, action)
		el.Add(xmppwire.New(xep0191.NSBlocking, "item").SetAttr("jid", peer.String()))
		iq.Add(el)
		return iq
	}
	conn.in <- makePush("push-block", true)
	eventually(t, "push block applied", func() bool {
		blocked, err := e.IsBlocked(ctx, peer)
		return err == nil && blocked && sink.blockCount() == 1
	})
	eventually(t, "push block acknowledged", func() bool {
		return hasSent(conn.snapshot(), "push-block", "result")
	})
	entries, err := store.ListBlockStates(ctx, account)
	if err != nil || len(entries) != 1 || !entries[0].Blocked || entries[0].Dirty {
		t.Fatalf("pushed block state = %#v, %v", entries, err)
	}

	conn.in <- makePush("push-unblock", false)
	eventually(t, "push unblock applied", func() bool {
		blocked, err := e.IsBlocked(ctx, peer)
		return err == nil && !blocked && sink.blockCount() == 2
	})
	eventually(t, "push unblock acknowledged", func() bool {
		return hasSent(conn.snapshot(), "push-unblock", "result")
	})
	if entries, err := store.ListBlockStates(ctx, account); err != nil || len(entries) != 0 {
		t.Fatalf("pushed unblock state = %#v, %v", entries, err)
	}

	// A push from another user must be rejected and must not mutate state.
	bad := makePush("push-bad", true)
	bad.Attrs = nil
	bad.SetAttr("type", "set").SetAttr("id", "push-bad").SetAttr("from", "evil@example.net")
	conn.in <- bad
	eventually(t, "unauthorized push rejected", func() bool {
		return hasSent(conn.snapshot(), "push-bad", "error")
	})
	if blocked, err := e.IsBlocked(ctx, peer); err != nil || blocked {
		t.Fatalf("unauthorized push changed block state = %v, %v", blocked, err)
	}
}
