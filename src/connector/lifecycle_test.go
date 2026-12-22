package connector

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

func lifecycleWait(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func memberEvent(room id.RoomID, user, sender id.UserID, membership event.Membership) *event.Event {
	key := string(user)
	return &event.Event{
		RoomID: room, Sender: sender, StateKey: &key, Type: event.StateMember,
		Content: event.Content{Parsed: &event.MemberEventContent{Membership: membership}},
	}
}

func TestPersonalSpaceReinvitesOwnerAfterSelfLeave(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	space := id.RoomID("!space:test")
	login.SpaceRoom = space
	if err := login.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.EnsureSpace(tb.ctx, string(login.ID), string(space)); err != nil {
		t.Fatal(err)
	}
	tb.connector.handleMatrixMember(tb.ctx, memberEvent(space, login.UserMXID, login.UserMXID, event.MembershipJoin))
	tb.connector.handleMatrixMember(tb.ctx, memberEvent(space, login.UserMXID, login.UserMXID, event.MembershipLeave))
	lifecycleWait(t, "personal space re-invite", func() bool {
		tb.matrix.mu.Lock()
		defer tb.matrix.mu.Unlock()
		return len(tb.matrix.invites) > 0
	})
	st, err := tb.connector.Store.GetSpace(tb.ctx, string(login.ID))
	if err != nil || st == nil {
		t.Fatalf("space state = %#v, %v", st, err)
	}
	if !st.InviteSent || st.Rejoin {
		t.Fatalf("space state after invite = %#v", st)
	}
}

func TestRejectedPersonalSpaceInviteDoesNotLoop(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	space := id.RoomID("!space:test")
	login.SpaceRoom = space
	if err := login.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tb.connector.Store.MutateSpace(tb.ctx, string(login.ID), string(space), func(st *store.SpaceState) {
		st.EverJoined, st.InviteSent = true, true
	}); err != nil {
		t.Fatal(err)
	}
	tb.connector.handleMatrixMember(tb.ctx, memberEvent(space, login.UserMXID, login.UserMXID, event.MembershipLeave))
	st, err := tb.connector.Store.GetSpace(tb.ctx, string(login.ID))
	if err != nil || st == nil || st.Rejoin || st.InviteSent || !st.InviteRejected {
		t.Fatalf("rejected invite state = %#v, want no re-invite", st)
	}
	tb.matrix.mu.Lock()
	tb.matrix.members = map[id.RoomID]map[id.UserID]*event.MemberEventContent{
		space: {login.UserMXID: {Membership: event.MembershipLeave}},
	}
	tb.matrix.mu.Unlock()
	tb.connector.reconcileSpaces(tb.ctx)
	st, _ = tb.connector.Store.GetSpace(tb.ctx, string(login.ID))
	if st != nil && (st.Rejoin || st.InviteSent) {
		t.Fatalf("reconciliation re-armed rejected invite = %#v", st)
	}
}

func TestRemovingDirectChannelRevokesContactAndReopensRequest(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	login.SpaceRoom = "!space:test"
	if err := login.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.EnsureSpace(tb.ctx, string(login.ID), string(login.SpaceRoom)); err != nil {
		t.Fatal(err)
	}
	peer := identity.MustParseJID("bob@example.net")
	key := portalKey(login.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = "!dm:test"
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.getEngine().AcceptContact(tb.ctx, peer); err != nil {
		t.Fatal(err)
	}
	spaceKey := "!dm:test"
	evt := &event.Event{
		RoomID: "!space:test", Sender: login.UserMXID, StateKey: &spaceKey,
		Type: event.StateSpaceChild, Content: event.Content{Raw: map[string]any{}},
	}
	tb.connector.handleMatrixSpaceChild(tb.ctx, evt)
	fresh, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil || fresh == nil {
		t.Fatalf("portal = %#v, %v", fresh, err)
	}
	if !fresh.MessageRequest {
		t.Fatal("removing a direct channel did not reopen the message request")
	}
	rec, err := tb.connector.Store.GetContact(tb.ctx, identity.MustParseJID("alice@example.org"), peer)
	if err != nil || rec == nil || rec.Accepted || !rec.NeedsRevoke {
		t.Fatalf("contact after channel removal = %#v, %v", rec, err)
	}
}

func TestLogoutCleanupDeletesChannelsThenSpace(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	login.SpaceRoom = "!space:test"
	if err := login.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	peer := identity.MustParseJID("bob@example.net")
	key := portalKey(login.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = "!dm:test"
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.enqueueLogoutCleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	lifecycleWait(t, "logout cleanup", func() bool {
		done, _ := tb.connector.Store.HasCleanupJob(context.Background(), string(login.ID))
		return !done
	})
	tb.matrix.mu.Lock()
	deleted := append([]id.RoomID(nil), tb.matrix.deletedRooms...)
	tb.matrix.mu.Unlock()
	want := map[id.RoomID]bool{"!dm:test": false, "!space:test": false}
	for _, room := range deleted {
		if _, ok := want[room]; ok {
			want[room] = true
		}
	}
	if !want["!dm:test"] || !want["!space:test"] {
		t.Fatalf("deleted rooms = %v, want direct channel and personal space", deleted)
	}
	if existing, err := tb.bridge.GetExistingPortalByKey(context.Background(), key); err != nil || existing != nil {
		t.Fatalf("portal after cleanup = %#v, %v", existing, err)
	}
}

func TestLogoutCleanupRetriesFailedMatrixDeletion(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	peer := identity.MustParseJID("bob@example.net")
	key := portalKey(login.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = "!dm:test"
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	tb.matrix.mu.Lock()
	tb.matrix.failDeletes = 1
	tb.matrix.mu.Unlock()
	if err := client.enqueueLogoutCleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		tb.matrix.mu.Lock()
		defer tb.matrix.mu.Unlock()
		return tb.matrix.deleteAttempts >= 1
	}, "first failed logout cleanup attempt")
	// The queued retry is due immediately in tests; wake the lifecycle worker
	// explicitly instead of waiting for its periodic cleanup ticker.
	tb.connector.wakeLifecycle()
	waitForCondition(t, 3*time.Second, func() bool {
		done, _ := tb.connector.Store.HasCleanupJob(context.Background(), string(login.ID))
		return !done
	}, "retried logout cleanup")
	tb.matrix.mu.Lock()
	deleted := append([]id.RoomID(nil), tb.matrix.deletedRooms...)
	tb.matrix.mu.Unlock()
	found := false
	for _, room := range deleted {
		if room == "!dm:test" {
			found = true
		}
	}
	if !found {
		tb.matrix.mu.Lock()
		attempts, remaining := tb.matrix.deleteAttempts, tb.matrix.failDeletes
		tb.matrix.mu.Unlock()
		t.Fatalf("deleted rooms = %v attempts=%d remaining=%d, want retried direct channel", deleted, attempts, remaining)
	}
}

func TestAcceptingMessageRequestAlsoAcceptsXMPPContact(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	peer := identity.MustParseJID("bob@example.net")
	key := portalKey(login.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MessageRequest = true
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.HandleMatrixAcceptMessageRequest(tb.ctx, &bridgev2.MatrixAcceptMessageRequest{Portal: portal}); err != nil {
		t.Fatal(err)
	}
	rec, err := tb.connector.Store.GetContact(tb.ctx, identity.MustParseJID("alice@example.org"), peer)
	if err != nil || rec == nil || !rec.Accepted || !rec.NeedsSubscribe {
		t.Fatalf("contact after accepting request = %#v, %v", rec, err)
	}
}

func TestStaleCleanupDoesNotDeleteRoomReusedByNewLogin(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	if meta, ok := login.Metadata.(*UserLoginMetadata); ok {
		meta.LifecycleID = "new-login"
		if err := login.Save(tb.ctx); err != nil {
			t.Fatal(err)
		}
	}
	peer := identity.MustParseJID("bob@example.net")
	key := portalKey(login.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = "!reused:test"
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	payload := cleanupPayload{
		LifecycleID: "old-login",
		Channels:    []cleanupChannel{{PortalID: string(key.ID), Receiver: string(key.Receiver), RoomID: "!reused:test"}},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	tb.connector.processCleanupJob(tb.ctx, store.CleanupJob{ID: "stale-job", LoginID: string(login.ID), Payload: raw})
	tb.matrix.mu.Lock()
	deleted := append([]id.RoomID(nil), tb.matrix.deletedRooms...)
	tb.matrix.mu.Unlock()
	for _, room := range deleted {
		if room == "!reused:test" {
			t.Fatal("stale logout cleanup deleted a room reused by a newer login")
		}
	}
	if existing, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key); err != nil || existing == nil {
		t.Fatalf("reused portal was deleted: %#v, %v", existing, err)
	}
}

func TestReconciliationWaitsForQueuedMembershipEvents(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	space := id.RoomID("!space:test")
	if _, err := tb.connector.Store.MutateSpace(tb.ctx, string(login.ID), string(space), func(st *store.SpaceState) {
		st.EverJoined, st.InviteSent = true, true
	}); err != nil {
		t.Fatal(err)
	}
	tb.matrix.mu.Lock()
	tb.matrix.members = map[id.RoomID]map[id.UserID]*event.MemberEventContent{
		space: {login.UserMXID: {Membership: event.MembershipLeave}},
	}
	tb.matrix.mu.Unlock()
	// Seeing a left membership while the bridge has an outstanding invite must
	// not itself be classified as a rejection; the event stream still owns that
	// transition. Once events are processed, join then leave re-arms the guard.
	tb.connector.reconcileSpaces(tb.ctx)
	st, err := tb.connector.Store.GetSpace(tb.ctx, string(login.ID))
	if err != nil || st == nil || !st.InviteSent || st.InviteRejected || st.Rejoin {
		t.Fatalf("state before events = %#v, %v", st, err)
	}
	login.SpaceRoom = space
	tb.connector.handleMatrixMember(tb.ctx, memberEvent(space, login.UserMXID, login.UserMXID, event.MembershipJoin))
	tb.connector.handleMatrixMember(tb.ctx, memberEvent(space, login.UserMXID, login.UserMXID, event.MembershipLeave))
	st, _ = tb.connector.Store.GetSpace(tb.ctx, string(login.ID))
	if st == nil || !st.Rejoin || st.InviteSent {
		t.Fatalf("state after join then leave = %#v, want rejoin", st)
	}
}

func TestLogoutCleanupRetryDelayBacksOffAndCaps(t *testing.T) {
	parallelTest(t)
	cases := map[int]time.Duration{
		-1:  time.Second,
		0:   time.Second,
		1:   time.Second,
		2:   2 * time.Second,
		3:   4 * time.Second,
		9:   256 * time.Second,
		10:  5 * time.Minute,
		100: 5 * time.Minute,
	}
	for attempt, want := range cases {
		if got := cleanupRetryDelay(attempt); got != want {
			t.Errorf("cleanupRetryDelay(%d) = %s, want %s", attempt, got, want)
		}
	}
}

func TestStaleCleanupDoesNotDeleteSpaceReusedByNewLogin(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "alice@example.org", "secret", "Alice")
	login := client.UserLogin
	const currentSpace = id.RoomID("!current-space:test")
	meta, ok := login.Metadata.(*UserLoginMetadata)
	if !ok {
		t.Fatalf("login metadata = %T", login.Metadata)
	}
	meta.LifecycleID = "new-login"
	login.SpaceRoom = currentSpace
	if err := login.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	payload := cleanupPayload{LifecycleID: "old-login", SpaceRoom: string(currentSpace)}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	tb.connector.processCleanupJob(tb.ctx, store.CleanupJob{ID: "stale-space-job", LoginID: string(login.ID), Payload: raw})
	tb.matrix.mu.Lock()
	deleted := append([]id.RoomID(nil), tb.matrix.deletedRooms...)
	tb.matrix.mu.Unlock()
	for _, room := range deleted {
		if room == currentSpace {
			t.Fatal("stale logout cleanup deleted a personal space reused by a newer login")
		}
	}
}
