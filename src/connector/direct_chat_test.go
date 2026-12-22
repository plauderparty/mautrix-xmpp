package connector

import (
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestDirectChatNamePrecedenceAndTopic(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	sameServer := identity.MustParseJID("bob@example.com")
	otherServer := identity.MustParseJID("bob@other.example")
	tests := []struct {
		name       string
		peer       identity.JID
		roster     string
		advertised string
		want       string
	}{
		{name: "same server local part", peer: sameServer, want: "bob"},
		{name: "other server full JID", peer: otherServer, want: "bob@other.example"},
		{name: "roster name wins", peer: sameServer, roster: "  Roster   Bob ", advertised: "Nick", want: "Roster Bob"},
		{name: "advertised nickname fallback", peer: otherServer, advertised: "Nick", want: "Nick"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := directChatName(account, test.peer, test.roster, test.advertised); got != test.want {
				t.Fatalf("name = %q, want %q", got, test.want)
			}
			if got := directChatTopic(test.peer, ""); got != "XMPP private chat with "+test.peer.String() {
				t.Fatalf("topic = %q", got)
			}
		})
	}
}

func TestDirectChatTopicIncludesAndClearsProfileStatus(t *testing.T) {
	parallelTest(t)
	peer := identity.MustParseJID("peer@example.com")
	if got, want := directChatTopic(peer, "  At   lunch\nnow "), "At lunch now\n\nXMPP private chat with peer@example.com"; got != want {
		t.Fatalf("topic = %q, want %q", got, want)
	}
	if got := directChatTopic(peer, "  "); got != "XMPP private chat with peer@example.com" {
		t.Fatalf("empty status topic = %q", got)
	}
}

func TestBridgeDirectChatUsesDisplayNameAndFullAddressTopic(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.com")
	if _, err := tb.connector.Store.MutateContact(tb.ctx, client.Account, peer, func(rec *contacts.Record) {
		*rec = contacts.NewFromRoster(peer)
		rec.SetRosterName("Peer Roster")
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := client.ResolveIdentifier(tb.ctx, peer.String(), true)
	if err != nil {
		t.Fatal(err)
	}
	if resp == nil || resp.Chat == nil || resp.Chat.PortalInfo == nil {
		t.Fatalf("resolve response = %#v", resp)
	}
	info := resp.Chat.PortalInfo
	if info.Name == nil || *info.Name != "Peer Roster" {
		t.Fatalf("room name = %v", info.Name)
	}
	if info.Topic == nil || *info.Topic != "XMPP private chat with peer@example.com" {
		t.Fatalf("room topic = %v", info.Topic)
	}
}

func TestBridgeDirectChatRenamesWhenNicknameChanges(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.com")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	key := portalKey(client.UserLogin.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
	if err != nil || portal == nil {
		t.Fatalf("portal = %#v, %v", portal, err)
	}
	roomID := portal.MXID
	if err := client.HandleContactProfile(tb.ctx, peer, "Peer Roster", "Peer Nick", ""); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		name, _ := directChatRoomMeta(tb, roomID)
		return name == "Peer Roster"
	}, "direct chat rename to roster name")
	if err := client.HandleContactProfile(tb.ctx, peer, "", "Peer Nick", ""); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		name, _ := directChatRoomMeta(tb, roomID)
		return name == "Peer Nick"
	}, "direct chat rename to advertised nickname")
	if err := client.HandleContactProfile(tb.ctx, peer, "", "Peer Nick", "Available to chat"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		_, topic := directChatRoomMeta(tb, roomID)
		return topic == "Available to chat\n\nXMPP private chat with peer@example.com"
	}, "direct chat profile status topic")
	if err := client.HandleContactProfile(tb.ctx, peer, "", "", ""); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		name, _ := directChatRoomMeta(tb, roomID)
		return name == "peer"
	}, "direct chat fallback name")
}

func directChatRoomMeta(tb *testBridge, roomID id.RoomID) (name, topic string) {
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID {
			continue
		}
		switch evt.Type {
		case event.StateRoomName:
			var content event.RoomNameEventContent
			if json.Unmarshal(evt.Content, &content) == nil {
				name = content.Name
			}
		case event.StateTopic:
			var content event.TopicEventContent
			if json.Unmarshal(evt.Content, &content) == nil {
				topic = content.Topic
			}
		}
	}
	return name, topic
}

func TestDirectChatCustomNameSurvivesContactUpdates(t *testing.T) {
	parallelTest(t)
	client := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	update := contactProfileUpdate{jid: identity.MustParseJID("peer@example.com"), rosterName: "Peer Roster"}
	info := contactProfileChatInfo(client, true, update)
	if info.Name != nil {
		t.Fatalf("custom direct chat was renamed to %q", *info.Name)
	}
	if info.Topic == nil || *info.Topic != "XMPP private chat with peer@example.com" {
		t.Fatalf("custom direct chat topic = %v", info.Topic)
	}
	info = contactProfileChatInfo(client, false, update)
	if info.Name == nil || *info.Name != "Peer Roster" {
		t.Fatalf("automatic direct chat name = %v", info.Name)
	}
}

func TestBridgeDirectChatCustomNameCanBeSetAndCleared(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.com")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	key := portalKey(client.UserLogin.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
	if err != nil || portal == nil {
		t.Fatalf("portal = %#v, %v", portal, err)
	}
	rename := func(name string) {
		t.Helper()
		handled, err := client.HandleMatrixRoomName(tb.ctx, &bridgev2.MatrixRoomName{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomNameEventContent]{
				Portal: portal, Content: &event.RoomNameEventContent{Name: name},
			},
		})
		if err != nil || !handled {
			t.Fatalf("HandleMatrixRoomName(%q) = %v, %v", name, handled, err)
		}
	}
	rename("My Custom Chat")
	if !portalMetadata(portal).CustomName || portal.Name != "My Custom Chat" || !portal.NameSet {
		t.Fatalf("custom name state = %#v, %q", portal.Metadata, portal.Name)
	}
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, key)
	if err != nil || stored == nil {
		t.Fatalf("stored portal = %#v, %v", stored, err)
	}
	if meta, ok := stored.Metadata.(*PortalMetadata); !ok || meta == nil || !meta.CustomName {
		t.Fatalf("stored custom name metadata = %#v", stored.Metadata)
	}
	rename("")
	if portalMetadata(portal).CustomName || portal.Name != "peer" || !portal.NameSet {
		t.Fatalf("cleared custom name state = %#v, %q", portal.Metadata, portal.Name)
	}
}
