package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/provisionutil"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func insertExistingDirectPortal(t *testing.T, tb *testBridge, client *XMPPClient, chat messaging.Chat, roomID id.RoomID) *database.Portal {
	t.Helper()
	portal := &database.Portal{
		PortalKey:      portalKey(client.UserLogin.ID, chat),
		MXID:           roomID,
		RoomType:       database.RoomTypeDM,
		MessageRequest: true,
		UserBlocked:    true,
	}
	if chat.Kind == messaging.ChatDirect && !chat.Peer.EqualBare(client.Account) {
		portal.OtherUserID = networkid.UserID(identity.UserID(chat.Peer))
	}
	if err := tb.bridge.DB.Portal.Insert(tb.ctx, portal); err != nil {
		t.Fatal(err)
	}
	return portal
}

func setFakeMembers(tb *testBridge, roomID id.RoomID, members map[id.UserID]event.Membership) {
	tb.matrix.mu.Lock()
	defer tb.matrix.mu.Unlock()
	if tb.matrix.members == nil {
		tb.matrix.members = make(map[id.RoomID]map[id.UserID]*event.MemberEventContent)
	}
	tb.matrix.members[roomID] = make(map[id.UserID]*event.MemberEventContent, len(members))
	for userID, membership := range members {
		tb.matrix.members[roomID][userID] = &event.MemberEventContent{Membership: membership}
	}
}

func setFakeState(t *testing.T, tb *testBridge, roomID id.RoomID, eventType event.Type, stateKey string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	tb.matrix.mu.Lock()
	tb.matrix.putStateLocked(roomID, eventType, stateKey, raw)
	tb.matrix.mu.Unlock()
}

func setFakeRawState(tb *testBridge, roomID id.RoomID, eventType event.Type, stateKey string, raw json.RawMessage) {
	tb.matrix.mu.Lock()
	tb.matrix.putStateLocked(roomID, eventType, stateKey, raw)
	tb.matrix.mu.Unlock()
}

func membershipOf(t *testing.T, tb *testBridge, roomID id.RoomID, userID id.UserID) event.Membership {
	t.Helper()
	members, err := tb.matrix.GetMembers(tb.ctx, roomID)
	if err != nil {
		t.Fatal(err)
	}
	if member := members[userID]; member != nil {
		return member.Membership
	}
	return ""
}

func recordedMemberEvents(tb *testBridge, roomID id.RoomID) []recordedMatrixEvent {
	var events []recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID == roomID && evt.Type == event.StateMember {
			events = append(events, evt)
		}
	}
	return events
}

func functionalMembers(t *testing.T, tb *testBridge, roomID id.RoomID) []id.UserID {
	t.Helper()
	evt, err := tb.matrix.GetStateEvent(tb.ctx, roomID, event.StateElementFunctionalMembers, "")
	if err != nil {
		t.Fatalf("get functional members: %v", err)
	}
	content, ok := evt.Content.Parsed.(*event.ElementFunctionalMembersContent)
	if !ok || content == nil {
		t.Fatalf("functional members content = %#v", evt.Content)
	}
	return append([]id.UserID(nil), content.ServiceMembers...)
}

func hasUserID(ids []id.UserID, want id.UserID) bool {
	for _, value := range ids {
		if value == want {
			return true
		}
	}
	return false
}

func TestDirectPortalRepairRemovesOnlySelfGhostAndPreservesMetadata(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	roomID := id.RoomID("!existing_repaired:test")
	portal := insertExistingDirectPortal(t, tb, client, chat, roomID)

	owner := client.UserLogin.UserMXID
	bot := tb.matrix.BotIntent().GetMXID()
	peerGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(peer)))
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	otherUser := id.UserID("@bob:test")
	otherBot := id.UserID("@otherbot:test")
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		owner:     event.MembershipJoin,
		peerGhost: event.MembershipJoin,
		selfGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
		otherUser: event.MembershipJoin,
	})
	setFakeState(t, tb, roomID, event.StateElementFunctionalMembers, "", event.ElementFunctionalMembersContent{
		ServiceMembers: []id.UserID{otherBot, bot},
	})

	tb.connector.queueDirectPortalRepair()
	waitForCondition(t, 3*time.Second, func() bool {
		return membershipOf(t, tb, roomID, selfGhost) == event.MembershipLeave
	}, "stale self-ghost removal")

	if got := membershipOf(t, tb, roomID, owner); got != event.MembershipJoin {
		t.Fatalf("owner membership = %q, want join", got)
	}
	if got := membershipOf(t, tb, roomID, peerGhost); got != event.MembershipJoin {
		t.Fatalf("peer ghost membership = %q, want join", got)
	}
	if got := membershipOf(t, tb, roomID, bot); got != event.MembershipJoin {
		t.Fatalf("bridge bot membership = %q, want join", got)
	}
	if got := membershipOf(t, tb, roomID, otherUser); got != event.MembershipJoin {
		t.Fatalf("unrelated Matrix user membership = %q, want join", got)
	}
	for _, evt := range recordedMemberEvents(tb, roomID) {
		var member event.MemberEventContent
		if err := json.Unmarshal(evt.Content, &member); err != nil {
			t.Fatalf("decode member event: %v", err)
		}
		if member.Membership == event.MembershipLeave && id.UserID(evt.StateKey) != selfGhost {
			t.Fatalf("repair removed non-self member %q", evt.StateKey)
		}
	}

	services := functionalMembers(t, tb, roomID)
	if !hasUserID(services, otherBot) || !hasUserID(services, bot) {
		t.Fatalf("functional members = %v, want existing other bot and bridge bot preserved", services)
	}
	livePortal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portal.PortalKey)
	if err != nil || livePortal == nil {
		t.Fatalf("load repaired portal = %#v, %v", livePortal, err)
	}
	if tb.connector.ensureDirectFunctionalMember(tb.ctx, livePortal) {
		t.Fatal("functional members repair was not idempotent")
	}

	stored, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, portal.PortalKey)
	if err != nil || stored == nil {
		t.Fatalf("stored portal = %#v, %v", stored, err)
	}
	if !stored.MessageRequest || !stored.UserBlocked {
		t.Fatalf("repair changed message request/blocked metadata: %#v", stored)
	}
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID == roomID && evt.Type == event.EventMessage {
			t.Fatalf("repair sent a visible room notice: %#v", evt)
		}
	}
}

func TestDirectPortalRepairReconcilesActualRoomAvatarState(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	ghostID := networkid.UserID(identity.UserID(peer))
	ghost, err := tb.bridge.GetGhostByID(tb.ctx, ghostID)
	if err != nil {
		t.Fatal(err)
	}
	avatar := connectorPNG(t)
	ghost.UpdateInfo(tb.ctx, &bridgev2.UserInfo{Avatar: bridgeUserAvatar(avatarContentID(avatar), avatar)})
	ghostAvatarID, ghostMXC := ghostAvatarSnapshot(tb, ghostID)
	if ghostMXC == "" {
		t.Fatal("peer ghost avatar was not uploaded")
	}

	roomID := id.RoomID("!existing_avatar_drift:test")
	portalRow := insertExistingDirectPortal(t, tb, client, chat, roomID)
	// Simulate a portal cache that believes the avatar is already set while
	// the actual Matrix room state points elsewhere.
	portalRow.AvatarID = ghostAvatarID
	portalRow.AvatarMXC = ghostMXC
	portalRow.AvatarSet = true
	if err := tb.bridge.DB.Portal.Update(tb.ctx, portalRow); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portalRow.PortalKey)
	if err != nil || portal == nil {
		t.Fatalf("load repair portal = %#v, %v", portal, err)
	}
	owner := client.UserLogin.UserMXID
	bot := tb.matrix.BotIntent().GetMXID()
	peerGhost := tb.matrix.FormatGhostMXID(ghostID)
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		owner:     event.MembershipJoin,
		peerGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
	})
	setFakeState(t, tb, roomID, event.StateRoomAvatar, "", event.RoomAvatarEventContent{
		URL: "mxc://test/stale-room-avatar",
	})
	setFakeState(t, tb, roomID, event.StateElementFunctionalMembers, "", event.ElementFunctionalMembersContent{
		ServiceMembers: []id.UserID{bot},
	})

	tb.connector.queueDirectPortalRepair()
	waitForCondition(t, 3*time.Second, func() bool {
		evt, err := tb.matrix.GetStateEvent(tb.ctx, roomID, event.StateRoomAvatar, "")
		if err != nil || evt == nil {
			return false
		}
		content, ok := evt.Content.Parsed.(*event.RoomAvatarEventContent)
		return ok && content.URL == ghostMXC
	}, "direct room avatar state reconciliation")

	if tb.connector.reconcileDirectRoomAvatar(tb.ctx, portal) {
		t.Fatal("matching direct room avatar state was rewritten")
	}
	stored, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, portal.PortalKey)
	if err != nil || stored == nil || !stored.MessageRequest || !stored.UserBlocked {
		t.Fatalf("avatar repair changed portal metadata: %#v, %v", stored, err)
	}
}

func TestDirectPortalRepairDoesNotOverwriteMalformedFunctionalMembers(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	roomID := id.RoomID("!existing_malformed:test")
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(identity.MustParseJID("peer@example.org"))))
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = roomID
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	malformed := json.RawMessage(`{"service_members":`)
	setFakeRawState(tb, roomID, event.StateElementFunctionalMembers, "", malformed)
	if tb.connector.ensureDirectFunctionalMember(tb.ctx, portal) {
		t.Fatal("malformed functional members state was overwritten")
	}
	tb.matrix.mu.Lock()
	raw := append(json.RawMessage(nil), tb.matrix.state[roomID][fakeStateKey(event.StateElementFunctionalMembers, "")]...)
	tb.matrix.mu.Unlock()
	if string(raw) != string(malformed) {
		t.Fatalf("functional members state = %s, want unchanged %s", raw, malformed)
	}
}

func TestDirectPortalRepairLeavesGroupRoomsAlone(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	roomJID := identity.MustParseJID("room@conference.example.org")
	groupChat := messaging.GroupChat(roomJID)
	roomID := id.RoomID("!existing_group:test")
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, groupChat))
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = roomID
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	owner := client.UserLogin.UserMXID
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	bot := tb.matrix.BotIntent().GetMXID()
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		owner:     event.MembershipJoin,
		selfGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
	})
	tb.connector.repairExistingDirectPortals(tb.ctx)
	time.Sleep(25 * time.Millisecond)
	if got := membershipOf(t, tb, roomID, selfGhost); got != event.MembershipJoin {
		t.Fatalf("group self-ghost membership = %q, want join", got)
	}
	for _, evt := range recordedMemberEvents(tb, roomID) {
		t.Fatalf("group room received member repair event: %#v", evt)
	}
	if _, err := tb.matrix.GetStateEvent(tb.ctx, roomID, event.StateElementFunctionalMembers, ""); err == nil {
		t.Fatal("group room received functional members state during direct repair")
	}
}

func TestDirectPortalRepairSelfChatRemovesExtraGhostOnly(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	roomID := id.RoomID("!existing_self_chat:test")
	chat := messaging.DirectChat(client.Account)
	_ = insertExistingDirectPortal(t, tb, client, chat, roomID)
	owner := client.UserLogin.UserMXID
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	bot := tb.matrix.BotIntent().GetMXID()
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		owner:     event.MembershipJoin,
		selfGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
	})
	tb.connector.queueDirectPortalRepair()
	waitForCondition(t, 3*time.Second, func() bool {
		return membershipOf(t, tb, roomID, selfGhost) == event.MembershipLeave
	}, "self-chat extra ghost removal")
	if got := membershipOf(t, tb, roomID, owner); got != event.MembershipJoin {
		t.Fatalf("self-chat owner membership = %q, want join", got)
	}
}

func TestDirectPortalRepairInvitesMissingOwnerWithoutSelfGhost(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	roomID := id.RoomID("!existing_missing_owner:test")
	_ = insertExistingDirectPortal(t, tb, client, chat, roomID)
	owner := client.UserLogin.UserMXID
	bot := tb.matrix.BotIntent().GetMXID()
	peerGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(peer)))
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		peerGhost: event.MembershipJoin,
		selfGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
	})
	tb.connector.queueDirectPortalRepair()
	waitForCondition(t, 3*time.Second, func() bool {
		membership := membershipOf(t, tb, roomID, owner)
		return membership.IsInviteOrJoin() && membershipOf(t, tb, roomID, selfGhost) == event.MembershipLeave
	}, "missing owner invite and self-ghost removal")
	for _, evt := range recordedMemberEvents(tb, roomID) {
		if id.UserID(evt.StateKey) == selfGhost {
			var member event.MemberEventContent
			if err := json.Unmarshal(evt.Content, &member); err != nil {
				t.Fatal(err)
			}
			if member.Membership != event.MembershipLeave {
				t.Fatalf("self-ghost member event = %q, want leave", member.Membership)
			}
		}
	}
}

func TestDirectChatCreationWithDoublePuppetOmitsSelfGhost(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	tb.matrix.setDoublePuppet(true)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	resp, err := provisionutil.ResolveIdentifier(tb.ctx, client.UserLogin, peer.String(), true)
	if err != nil || resp == nil || resp.Portal == nil || resp.Portal.MXID == "" {
		t.Fatalf("ResolveIdentifier = %#v, %v", resp, err)
	}
	owner := client.UserLogin.UserMXID
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	peerGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(peer)))
	if got := membershipOf(t, tb, resp.Portal.MXID, selfGhost); got != "" && got != event.MembershipLeave {
		t.Fatalf("double-puppeted DM included self-ghost membership %q", got)
	}
	for _, evt := range recordedMemberEvents(tb, resp.Portal.MXID) {
		if id.UserID(evt.StateKey) == selfGhost {
			t.Fatalf("double-puppeted DM sent member event for self-ghost: %#v", evt)
		}
	}
	if got := membershipOf(t, tb, resp.Portal.MXID, owner); !got.IsInviteOrJoin() {
		t.Fatalf("double-puppeted DM owner membership = %q", got)
	}
	if got := membershipOf(t, tb, resp.Portal.MXID, peerGhost); !got.IsInviteOrJoin() {
		t.Fatalf("double-puppeted DM peer ghost membership = %q", got)
	}
}

func TestConnectRepairsLegacyDirectRoomAndFetchesUnknownAvatar(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	if _, err := tb.connector.Store.MutateContact(tb.ctx, client.Account, peer, func(rec *contacts.Record) {
		rec.Accepted = true
	}); err != nil {
		t.Fatal(err)
	}
	roomID := id.RoomID("!existing_connect_repair:test")
	portal := insertExistingDirectPortal(t, tb, client, messaging.DirectChat(peer), roomID)
	owner := client.UserLogin.UserMXID
	bot := tb.matrix.BotIntent().GetMXID()
	peerGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(peer)))
	selfGhost := tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(client.Account)))
	setFakeMembers(tb, roomID, map[id.UserID]event.Membership{
		owner:     event.MembershipJoin,
		peerGhost: event.MembershipJoin,
		selfGhost: event.MembershipJoin,
		bot:       event.MembershipJoin,
	})
	setFakeState(t, tb, roomID, event.StateElementFunctionalMembers, "", event.ElementFunctionalMembersContent{
		ServiceMembers: []id.UserID{bot},
	})

	avatar := connectorPNG(t)
	conn := newTestEngineConnection()
	client.setEngine(newEngineForTest(tb, client, conn))
	server := newConnectorAvatarServer(conn)
	server.mu.Lock()
	server.vcardData = avatar
	server.vcardMime = "image/png"
	server.mu.Unlock()

	runCtx, cancel := context.WithCancel(tb.ctx)
	client.Connect(runCtx)
	t.Cleanup(func() {
		cancel()
		client.Disconnect()
	})
	waitForCondition(t, 3*time.Second, func() bool {
		return client.connected.Load() && membershipOf(t, tb, roomID, selfGhost) == event.MembershipLeave
	}, "connect-triggered direct repair")
	waitForCondition(t, 3*time.Second, func() bool {
		urls := roomAvatarEvents(tb, roomID)
		if len(urls) == 0 || urls[len(urls)-1] == "" {
			return false
		}
		tb.matrix.mu.Lock()
		uploaded := append([]byte(nil), tb.matrix.uploads[string(urls[len(urls)-1])]...)
		tb.matrix.mu.Unlock()
		return bytes.Equal(uploaded, avatar)
	}, "connect-triggered unknown peer avatar refresh")
	for _, userID := range []id.UserID{owner, peerGhost, bot} {
		if got := membershipOf(t, tb, roomID, userID); got != event.MembershipJoin {
			t.Fatalf("member %s membership = %q, want join", userID, got)
		}
	}
	stored, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, portal.PortalKey)
	if err != nil || stored == nil || !stored.MessageRequest || !stored.UserBlocked {
		t.Fatalf("repair changed portal metadata: %#v, %v", stored, err)
	}
}
