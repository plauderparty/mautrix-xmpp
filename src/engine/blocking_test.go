package engine

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

type blockingTestServer struct {
	mu        sync.Mutex
	supported bool
	blocks    map[string]identity.JID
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

func (s *blockingTestServer) apply(container *xmppwire.Element, block bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, child := range container.Children {
		if child.Name.Space != xmppwire.NSBlocking || child.Name.Local != "item" {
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
				query.Add(xmppwire.New(xmppwire.NSDiscoInfo, "feature").SetAttr("var", string(xmppwire.NSBlocking)))
			}
			reply.Add(query)
		case stanza.Child(xmppwire.NSBlocking, "blocklist") != nil:
			server.mu.Lock()
			keys := make([]string, 0, len(server.blocks))
			for key := range server.blocks {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			list := xmppwire.New(xmppwire.NSBlocking, "blocklist")
			for _, key := range keys {
				list.Add(xmppwire.New(xmppwire.NSBlocking, "item").SetAttr("jid", server.blocks[key].String()))
			}
			server.mu.Unlock()
			reply.Add(list)
		case stanza.Child(xmppwire.NSBlocking, "block") != nil:
			server.apply(stanza.Child(xmppwire.NSBlocking, "block"), true)
		case stanza.Child(xmppwire.NSBlocking, "unblock") != nil:
			server.apply(stanza.Child(xmppwire.NSBlocking, "unblock"), false)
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
	conn, server := newBlockingTestConn(true)
	e, _, _, store := newTestEngine(conn)
	startEngine(t, e)
	eventually(t, "connection", func() bool { return e.connection() != nil })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := e.SetBlocked(ctx, peer, true); err != nil {
		t.Fatalf("block peer: %v", err)
	}
	if !server.has(peer) {
		t.Fatal("block was not sent to the XEP-0191 server")
	}
	blocked, err := e.IsBlocked(ctx, peer)
	if err != nil || !blocked {
		t.Fatalf("IsBlocked(block) = %v, %v", blocked, err)
	}
	entries, err := store.ListBlockStates(ctx, account)
	if err != nil || len(entries) != 1 || !entries[0].Blocked || entries[0].Dirty {
		t.Fatalf("block store after block = %#v, %v", entries, err)
	}

	if err := e.SetBlocked(ctx, peer, false); err != nil {
		t.Fatalf("unblock peer: %v", err)
	}
	if server.has(peer) {
		t.Fatal("unblock was not sent to the XEP-0191 server")
	}
	if entries, err := store.ListBlockStates(ctx, account); err != nil || len(entries) != 0 {
		t.Fatalf("block store after unblock = %#v, %v", entries, err)
	}
}

func TestBlockedInboundDroppedAndOutboundDeadLettered(t *testing.T) {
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
	eventually(t, "unblocked inbound", func() bool {
		conn.in <- directMessage("allowed-1")
		return true
	})
	eventually(t, "unblocked inbound delivered", func() bool { return sink.count() == 1 })
}

func TestSyncBlocksReplaysDirtyStateAndExternalChanges(t *testing.T) {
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

func TestSyncBlocksImportsServerBlockAndNotifiesSink(t *testing.T) {
	ctx := context.Background()
	conn, server := newBlockingTestConn(true)
	e, _, sink, store := newTestEngine(conn)
	// A local entry is required to opt into background block-list sync.
	local := identity.MustParseJID("local@example.org")
	imported := identity.MustParseJID("imported@example.org")
	if err := store.PutBlockState(ctx, account, blocking.Entry{JID: local, Blocked: true, Dirty: false}); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	server.blocks[local.String()] = local
	server.blocks[imported.String()] = imported
	server.mu.Unlock()
	startEngine(t, e)
	eventually(t, "server block imported", func() bool {
		blocked, err := e.IsBlocked(ctx, imported)
		return err == nil && blocked && sink.blockCount() == 1 && sink.blockChanges[0].Blocked
	})
}

func TestSyncBlocksSendsPendingUnblock(t *testing.T) {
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
		el := xmppwire.New(xmppwire.NSBlocking, action)
		el.Add(xmppwire.New(xmppwire.NSBlocking, "item").SetAttr("jid", peer.String()))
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
