package connector

import (
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestDirectChatNamePrecedenceAndTopic(t *testing.T) {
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
			if got := directChatTopic(test.peer); got != "XMPP private chat with "+test.peer.String() {
				t.Fatalf("topic = %q", got)
			}
		})
	}
}

func TestBridgeDirectChatUsesDisplayNameAndFullAddressTopic(t *testing.T) {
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
	if portal.Name != "peer" {
		t.Fatalf("initial portal name = %q", portal.Name)
	}
	portal.Topic = ""
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.HandleContactName(tb.ctx, peer, "", ""); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		current, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
		return err == nil && current != nil && current.Topic == "XMPP private chat with peer@example.com"
	}, "direct chat topic repair")
	if err := client.HandleContactName(tb.ctx, peer, "Peer Roster", "Peer Nick"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		current, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
		return err == nil && current != nil && current.Name == "Peer Roster"
	}, "direct chat rename to roster name")
	if err := client.HandleContactName(tb.ctx, peer, "", "Peer Nick"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		current, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
		return err == nil && current != nil && current.Name == "Peer Nick"
	}, "direct chat rename to advertised nickname")
	if err := client.HandleContactName(tb.ctx, peer, "", ""); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		current, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
		return err == nil && current != nil && current.Name == "peer"
	}, "direct chat fallback name")
	current, err := tb.bridge.GetExistingPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if current.Topic != "XMPP private chat with peer@example.com" {
		t.Fatalf("topic changed during rename: %q", current.Topic)
	}
}
