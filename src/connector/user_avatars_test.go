package connector

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/provisionutil"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func connectorPNG(t *testing.T) []byte {
	t.Helper()
	data, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func ghostAvatarSnapshot(tb *testBridge, id networkid.UserID) (networkid.AvatarID, id.ContentURIString) {
	tb.t.Helper()
	ghost, err := tb.bridge.DB.Ghost.GetByID(tb.ctx, id)
	if err != nil || ghost == nil {
		return "", ""
	}
	return ghost.AvatarID, ghost.AvatarMXC
}

type connectorAvatarServer struct {
	mu           sync.Mutex
	conn         *testEngineConnection
	vcardData    []byte
	vcardMime    string
	pepData      []byte
	pepMime      string
	pepHash      string
	vcardSets    [][]byte
	pepPublishes []string
}

func newConnectorAvatarServer(conn *testEngineConnection) *connectorAvatarServer {
	s := &connectorAvatarServer{conn: conn}
	conn.setSendHook(s.handleSend)
	return s
}

func (s *connectorAvatarServer) handleSend(stanza *xmppwire.Element) {
	if stanza == nil || stanza.Name.Local != "iq" || stanza.Attr("type") == "result" || stanza.Attr("type") == "error" {
		return
	}
	reply := s.handleIQ(stanza)
	if reply != nil {
		s.conn.enqueue(reply)
	}
}

func (s *connectorAvatarServer) baseReply(stanza *xmppwire.Element) *xmppwire.Element {
	reply := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", stanza.Attr("id")).SetAttr("to", "me@example.com/phone")
	if from := stanza.Attr("to"); from != "" {
		reply.SetAttr("from", from)
	}
	return reply
}

func (s *connectorAvatarServer) errorReply(stanza *xmppwire.Element) *xmppwire.Element {
	reply := s.baseReply(stanza)
	reply.SetAttr("type", "error")
	reply.Add(xmppwire.New("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable"))
	return reply
}

func (s *connectorAvatarServer) handleIQ(stanza *xmppwire.Element) *xmppwire.Element {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stanza.Attr("type") == "get" {
		if stanza.Child(xmppwire.NSVCard, "vCard") != nil {
			reply := s.baseReply(stanza)
			vc := xmppwire.New(xmppwire.NSVCard, "vCard")
			if len(s.vcardData) > 0 {
				photo := xmppwire.New(xmppwire.NSVCard, "PHOTO")
				photo.Add(xmppwire.WithText(xmppwire.NSVCard, "TYPE", s.vcardMime))
				photo.Add(xmppwire.WithText(xmppwire.NSVCard, "BINVAL", base64.StdEncoding.EncodeToString(s.vcardData)))
				vc.Add(photo)
			}
			reply.Add(vc)
			return reply
		}
		if pubsub := stanza.Child(xmppwire.NSPubSub, "pubsub"); pubsub != nil {
			reply := s.baseReply(stanza)
			ps := xmppwire.New(xmppwire.NSPubSub, "pubsub")
			if items := pubsub.Child(xmppwire.NSPubSub, "items"); items != nil {
				node := items.Attr("node")
				out := xmppwire.New(xmppwire.NSPubSub, "items").SetAttr("node", node)
				if len(s.pepData) > 0 && s.pepHash != "" {
					switch node {
					case xmppwire.NSUserAvatarMetadata:
						out.Add(xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", s.pepHash).
							Add(xmppwire.BuildAvatarMetadata(s.pepData, s.pepMime)))
					case xmppwire.NSUserAvatarData:
						out.Add(xmppwire.New(xmppwire.NSPubSub, "item").SetAttr("id", s.pepHash).
							Add(xmppwire.BuildAvatarData(s.pepData)))
					}
				}
				ps.Add(out)
			}
			reply.Add(ps)
			return reply
		}
		if stanza.Child(xmppwire.NSDiscoInfo, "query") != nil {
			reply := s.baseReply(stanza)
			reply.Add(xmppwire.New(xmppwire.NSDiscoInfo, "query"))
			return reply
		}
	}
	if stanza.Attr("type") == "set" {
		if vcard := stanza.Child(xmppwire.NSVCard, "vCard"); vcard != nil {
			photo := vcard.Child(xmppwire.NSVCard, "PHOTO")
			if photo == nil {
				s.vcardSets = append(s.vcardSets, nil)
				s.vcardData = nil
				s.vcardMime = ""
			} else {
				raw, _ := base64.StdEncoding.DecodeString(photo.Child(xmppwire.NSVCard, "BINVAL").Text)
				s.vcardData = raw
				s.vcardMime = photo.Child(xmppwire.NSVCard, "TYPE").Text
				s.vcardSets = append(s.vcardSets, append([]byte(nil), raw...))
			}
			return s.baseReply(stanza)
		}
		if pubsub := stanza.Child(xmppwire.NSPubSub, "pubsub"); pubsub != nil {
			if publish := pubsub.Child(xmppwire.NSPubSub, "publish"); publish != nil {
				node := publish.Attr("node")
				s.pepPublishes = append(s.pepPublishes, node)
				item := publish.Child(xmppwire.NSPubSub, "item")
				switch node {
				case xmppwire.NSUserAvatarData:
					raw, _ := base64.StdEncoding.DecodeString(item.Child(xmppwire.NSUserAvatarData, "data").Text)
					s.pepData = raw
					s.pepMime = "image/png"
					s.pepHash = xmppwire.SHA1Hex(raw)
				case xmppwire.NSUserAvatarMetadata:
					meta := item.Child(xmppwire.NSUserAvatarMetadata, "metadata")
					if meta != nil && len(meta.Children) == 0 {
						s.pepData = nil
						s.pepMime = ""
						s.pepHash = ""
					}
				}
				return s.baseReply(stanza)
			}
			if pubsub.Child(xmppwire.NSPubSubOwner, "configure") != nil {
				return s.baseReply(stanza)
			}
		}
	}
	return s.errorReply(stanza)
}

func (s *connectorAvatarServer) hasVCard(data []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Equal(s.vcardData, data)
}

func (s *connectorAvatarServer) vcardSnapshot() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.vcardData...)
}

func (s *connectorAvatarServer) presenceHasHash(hash string) bool {
	for _, stanza := range s.conn.snapshot() {
		if stanza.Name.Local != "presence" {
			continue
		}
		update, err := xmppwire.DecodePresenceVCardUpdate(stanza)
		if err == nil && update.HasPhoto && update.PhotoHash == hash {
			return true
		}
	}
	return false
}

func TestMatrixProfileAvatarSyncsAllLoginsAndMatrixWins(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	matrixAvatar := connectorPNG(t)
	secondMatrixAvatar, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNgYAAAAAMAASsJTYQAAAAASUVORK5CYII=")
	externalAvatar, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=")
	thirdExternal, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8z8AARQ8BAQAAAAAAAAAABJRU5ErkJggg==")

	tb.matrix.mu.Lock()
	tb.matrix.downloads["mxc://test/matrix-avatar"] = matrixAvatar
	tb.matrix.downloads["mxc://test/matrix-avatar-2"] = secondMatrixAvatar
	tb.matrix.mu.Unlock()
	tb.matrix.enableProfiles(map[id.UserID]id.ContentURIString{"@alice:test": "mxc://test/matrix-avatar"})

	first := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	second := tb.createLogin("@alice:test", "other@example.com", "secret", "other")
	ownGhost, err := tb.bridge.GetGhostByID(tb.ctx, networkid.UserID(identity.UserID(first.Account)))
	if err != nil {
		t.Fatal(err)
	}
	conn1 := newTestEngineConnection()
	conn2 := newTestEngineConnection()
	// Start both with a stale XMPP-side avatar: Matrix must overwrite it on
	// initial reconciliation.
	first.setEngine(newEngineForTest(tb, first, conn1))
	second.setEngine(newEngineForTest(tb, second, conn2))
	server1 := newConnectorAvatarServer(conn1)
	server2 := newConnectorAvatarServer(conn2)
	server1.vcardData = externalAvatar
	server1.vcardMime = "image/png"
	server1.pepData = externalAvatar
	server1.pepMime = "image/png"
	server1.pepHash = xmppwire.SHA1Hex(externalAvatar)
	server2.vcardData = externalAvatar
	server2.vcardMime = "image/png"

	for _, client := range []*XMPPClient{first, second} {
		runCtx, cancel := context.WithCancel(tb.ctx)
		client.Connect(runCtx)
		c := client
		t.Cleanup(func() {
			cancel()
			c.Disconnect()
		})
		waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return server1.hasVCard(matrixAvatar) && server2.hasVCard(matrixAvatar)
	}, "Matrix avatar synced to both XMPP accounts")
	waitForCondition(t, 3*time.Second, func() bool {
		avatarID, _ := ghostAvatarSnapshot(tb, ownGhost.ID)
		return avatarID == networkid.AvatarID(avatarContentID(matrixAvatar))
	}, "own ghost fallback avatar updated without double puppeting")
	waitForCondition(t, 3*time.Second, func() bool {
		hash := xmppwire.SHA1Hex(matrixAvatar)
		return server1.presenceHasHash(hash) && server2.presenceHasHash(hash)
	}, "both XMPP presences advertise Matrix avatar hash")

	// A Matrix profile change is observed and pushed to every login.
	tb.matrix.mu.Lock()
	tb.matrix.avatarURLs["@alice:test"] = "mxc://test/matrix-avatar-2"
	tb.matrix.mu.Unlock()
	stateKey := "@alice:test"
	tb.connector.handleMatrixProfileMember(tb.ctx, &event.Event{
		Type: event.StateMember, StateKey: &stateKey, Sender: "@alice:test",
		Content: event.Content{Parsed: &event.MemberEventContent{
			Membership: event.MembershipJoin, AvatarURL: "mxc://test/matrix-avatar-2",
		}},
	})
	waitForCondition(t, 3*time.Second, func() bool {
		return server1.hasVCard(secondMatrixAvatar) && server2.hasVCard(secondMatrixAvatar)
	}, "changed Matrix avatar synced to all XMPP accounts")
	waitForCondition(t, 3*time.Second, func() bool {
		avatarID, _ := ghostAvatarSnapshot(tb, ownGhost.ID)
		return avatarID == networkid.AvatarID(avatarContentID(secondMatrixAvatar))
	}, "own ghost fallback avatar updated on Matrix profile change")

	// Without double puppeting an external XMPP avatar change is rejected and
	// Matrix stays authoritative.
	if err := first.HandleUserAvatar(tb.ctx, first.Account, externalAvatar, "image/png", false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if !server1.hasVCard(secondMatrixAvatar) || !server2.hasVCard(secondMatrixAvatar) {
		t.Fatalf("XMPP avatar overwrote Matrix without double puppeting: %x / %x", server1.vcardSnapshot(), server2.vcardSnapshot())
	}

	// With double puppeting the XMPP-side change updates the real Matrix user
	// profile, then reaches every login.
	tb.matrix.setDoublePuppet(true)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	user.LogoutDoublePuppet(tb.ctx)
	if err := first.HandleUserAvatar(tb.ctx, first.Account, externalAvatar, "image/png", false); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return server1.hasVCard(externalAvatar) && server2.hasVCard(externalAvatar)
	}, "XMPP avatar propagated to Matrix and all logins")
	gotURL := tb.matrix.avatarURL("@alice:test")
	if gotURL == "" {
		t.Fatal("Matrix profile avatar was not updated through double puppeting")
	}
	tb.matrix.mu.Lock()
	uploaded := append([]byte(nil), tb.matrix.uploads[string(gotURL)]...)
	tb.matrix.mu.Unlock()
	if !bytes.Equal(uploaded, externalAvatar) {
		t.Fatalf("Matrix double-puppet avatar upload = %x, want XMPP avatar", uploaded)
	}

	// If the Matrix profile changes at the same time as an XMPP-side change,
	// Matrix wins and overwrites all XMPP accounts.
	third := connectorPNG(t)
	tb.matrix.mu.Lock()
	tb.matrix.downloads["mxc://test/matrix-avatar-3"] = third
	tb.matrix.avatarURLs["@alice:test"] = "mxc://test/matrix-avatar-3"
	tb.matrix.mu.Unlock()
	if err := first.HandleUserAvatar(tb.ctx, first.Account, thirdExternal, "image/png", false); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return server1.hasVCard(third) && server2.hasVCard(third)
	}, "Matrix wins conflict over XMPP avatar change")
}

func newEngineForTest(tb *testBridge, client *XMPPClient, conn *testEngineConnection) *engine.Engine {
	tb.t.Helper()
	return engine.New(engine.Config{
		Account: client.Account, AllowRealJID: tb.connector.Config.AllowRealJID,
		AutoReceipts: true, OutboundTimeout: time.Second,
		MAMPageSize: 10, AllowPrivateHTTP: true, OMEMOBox: tb.connector.omemoBox,
	}, &testEngineDialer{conn: conn}, tb.connector.Store, client, zerolog.Nop())
}

func TestContactAvatarPresenceUpdatesGhostAndGetUserInfo(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	conn := newTestEngineConnection()
	client.setEngine(newEngineForTest(tb, client, conn))
	server := newConnectorAvatarServer(conn)
	avatar := connectorPNG(t)
	server.mu.Lock()
	server.vcardData = avatar
	server.vcardMime = "image/png"
	server.mu.Unlock()
	peer := identity.MustParseJID("peer@example.org")
	if _, err := tb.connector.Store.MutateContact(tb.ctx, client.Account, peer, func(rec *contacts.Record) {
		rec.Accepted = true
	}); err != nil {
		t.Fatal(err)
	}
	ghostID := networkid.UserID(identity.UserID(peer))
	ghost, err := tb.bridge.GetGhostByID(tb.ctx, ghostID)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(tb.ctx)
	client.Connect(runCtx)
	t.Cleanup(func() {
		cancel()
		client.Disconnect()
	})
	waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")

	presence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(presence, xmppwire.SHA1Hex(avatar), true)
	conn.enqueue(presence)
	waitForCondition(t, 3*time.Second, func() bool {
		avatarID, mxc := ghostAvatarSnapshot(tb, ghostID)
		return avatarID == networkid.AvatarID(avatarContentID(avatar)) && mxc != ""
	}, "contact avatar delivered to ghost")
	_, ghostMXC := ghostAvatarSnapshot(tb, ghostID)
	tb.matrix.mu.Lock()
	uploaded := append([]byte(nil), tb.matrix.uploads[string(ghostMXC)]...)
	tb.matrix.mu.Unlock()
	if !bytes.Equal(uploaded, avatar) {
		t.Fatalf("ghost Matrix avatar upload = %x, want %x", uploaded, avatar)
	}
	info, err := client.GetUserInfo(tb.ctx, ghost)
	if err != nil || info.Avatar == nil || info.Avatar.ID != networkid.AvatarID(avatarContentID(avatar)) {
		t.Fatalf("GetUserInfo avatar = %#v, %v", info, err)
	}
	got, err := info.Avatar.Get(tb.ctx)
	if err != nil || !bytes.Equal(got, avatar) {
		t.Fatalf("GetUserInfo avatar Get = %x, %v", got, err)
	}

	// Removal from presence clears both the cache and the Matrix ghost avatar.
	server.mu.Lock()
	server.vcardData = nil
	server.vcardMime = ""
	server.mu.Unlock()
	removal := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", peer.String()+"/phone")
	xmppwire.AddVCardUpdatePresence(removal, "", true)
	conn.enqueue(removal)
	waitForCondition(t, 3*time.Second, func() bool {
		avatarID, mxc := ghostAvatarSnapshot(tb, ghostID)
		return avatarID == "" && mxc == ""
	}, "contact avatar removal clears ghost")
}

func roomAvatarEvents(tb *testBridge, roomID id.RoomID) []id.ContentURIString {
	tb.t.Helper()
	var urls []id.ContentURIString
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID || evt.Type != event.StateRoomAvatar {
			continue
		}
		var content event.RoomAvatarEventContent
		if err := json.Unmarshal(evt.Content, &content); err != nil {
			tb.t.Fatalf("decode room avatar event: %v", err)
		}
		urls = append(urls, content.URL)
	}
	return urls
}

func TestDirectPortalRoomAvatarTracksPeerAvatar(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "avatar-room-1", RawID: "raw-avatar-room-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil || portal == nil || portal.MXID == "" {
		t.Fatalf("portal = %#v, %v", portal, err)
	}

	avatar := connectorPNG(t)
	tb.connector.processContactAvatarUpdate(tb.ctx, contactAvatarUpdate{
		client: client, jid: peer, data: avatar, mime: "image/png",
	})
	waitForCondition(t, 3*time.Second, func() bool {
		urls := roomAvatarEvents(tb, portal.MXID)
		if len(urls) == 0 || urls[len(urls)-1] == "" {
			return false
		}
		tb.matrix.mu.Lock()
		uploaded := append([]byte(nil), tb.matrix.uploads[string(urls[len(urls)-1])]...)
		tb.matrix.mu.Unlock()
		return bytes.Equal(uploaded, avatar)
	}, "direct portal room avatar from peer avatar")

	ghostID := networkid.UserID(identity.UserID(peer))
	avatarID, _ := ghostAvatarSnapshot(tb, ghostID)
	if avatarID != networkid.AvatarID(avatarContentID(avatar)) {
		t.Fatalf("peer ghost avatar = %q, want %q", avatarID, avatarContentID(avatar))
	}

	// Explicit removal clears the room avatar as well.
	tb.connector.processContactAvatarUpdate(tb.ctx, contactAvatarUpdate{
		client: client, jid: peer, remove: true,
	})
	waitForCondition(t, 3*time.Second, func() bool {
		urls := roomAvatarEvents(tb, portal.MXID)
		return len(urls) >= 2 && urls[len(urls)-1] == ""
	}, "direct portal room avatar removal")
}

func TestDirectChatCreationUsesPeerRoomAvatar(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	ghostID := networkid.UserID(identity.UserID(peer))
	ghost, err := tb.bridge.GetGhostByID(tb.ctx, ghostID)
	if err != nil {
		t.Fatal(err)
	}
	avatar := connectorPNG(t)
	ghost.UpdateInfo(tb.ctx, &bridgev2.UserInfo{Avatar: bridgeUserAvatar(avatarContentID(avatar), avatar)})
	_, ghostMXC := ghostAvatarSnapshot(tb, ghostID)
	if ghostMXC == "" {
		t.Fatal("peer ghost avatar was not uploaded")
	}

	resp, err := provisionutil.ResolveIdentifier(tb.ctx, client.UserLogin, peer.String(), true)
	if err != nil || resp == nil || resp.Portal == nil || resp.Portal.MXID == "" {
		t.Fatalf("ResolveIdentifier = %#v, %v", resp, err)
	}
	rooms := tb.matrix.snapshotCreatedRooms()
	if len(rooms) != 1 {
		t.Fatalf("created rooms = %d, want 1", len(rooms))
	}
	var initialAvatar id.ContentURIString
	for _, evt := range rooms[0].InitialState {
		if evt.Type == event.StateRoomAvatar {
			if content, ok := evt.Content.Parsed.(*event.RoomAvatarEventContent); ok {
				initialAvatar = content.URL
			}
		}
	}
	if initialAvatar != ghostMXC {
		t.Fatalf("initial room avatar = %q, want %q", initialAvatar, ghostMXC)
	}
}

func TestDirectChatAvatarUnknownDoesNotClearExisting(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := &XMPPClient{
		Account: identity.MustParseJID("me@example.com"),
		Main:    tb.connector,
	}
	peer := identity.MustParseJID("peer@example.org")
	if avatar := client.directChatAvatar(tb.ctx, peer); avatar != nil {
		t.Fatalf("unknown peer avatar = %#v, want nil", avatar)
	}
	ghost, err := tb.bridge.GetGhostByID(tb.ctx, networkid.UserID(identity.UserID(peer)))
	if err != nil {
		t.Fatal(err)
	}
	if ghost.AvatarSet {
		t.Fatal("fresh ghost unexpectedly has AvatarSet")
	}
	if avatar := client.directChatAvatar(tb.ctx, peer); avatar != nil {
		t.Fatalf("fresh ghost avatar = %#v, want nil", avatar)
	}
}

func TestPeerAvatarUpdatesAllDirectPortalLogins(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	first := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	second := tb.createLogin("@alice:test", "other@example.com", "secret", "other")
	peer := identity.MustParseJID("peer@example.org")
	var portalRooms []id.RoomID
	for _, client := range []*XMPPClient{first, second} {
		chat := messaging.DirectChat(peer)
		if err := client.HandleEvent(tb.ctx, &messaging.Event{
			Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
			RemoteID: "multi-login-" + string(client.UserLogin.ID), RawID: "multi-raw-" + string(client.UserLogin.ID),
			Body: "hello", Timestamp: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
		if err != nil || portal == nil || portal.MXID == "" {
			t.Fatalf("portal = %#v, %v", portal, err)
		}
		portalRooms = append(portalRooms, portal.MXID)
	}
	avatar := connectorPNG(t)
	tb.connector.processContactAvatarUpdate(tb.ctx, contactAvatarUpdate{
		client: first, jid: peer, data: avatar, mime: "image/png",
	})
	for _, roomID := range portalRooms {
		roomID := roomID
		waitForCondition(t, 3*time.Second, func() bool {
			urls := roomAvatarEvents(tb, roomID)
			if len(urls) == 0 || urls[len(urls)-1] == "" {
				return false
			}
			tb.matrix.mu.Lock()
			uploaded := append([]byte(nil), tb.matrix.uploads[string(urls[len(urls)-1])]...)
			tb.matrix.mu.Unlock()
			return bytes.Equal(uploaded, avatar)
		}, "peer avatar update for direct portal "+string(roomID))
	}
}
