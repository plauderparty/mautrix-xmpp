package connector

import (
	"context"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
	xmppwire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func connectInviteTestClient(t *testing.T, tb *testBridge, client *XMPPClient) *testEngineConnection {
	t.Helper()
	conn := tb.replaceEngineWithTestConnection(client)
	runCtx, cancel := context.WithCancel(tb.ctx)
	client.Connect(runCtx)
	t.Cleanup(func() {
		cancel()
		client.Disconnect()
	})
	waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")
	return conn
}

func selfMUCJoinPresence(room identity.JID, nick string) *xmppwire.Element {
	presence := xmppwire.New(xmppwire.NSClient, "presence").SetAttr("from", room.String()+"/"+nick)
	x := xmppwire.New(xmppwire.NSMUCUser, "x")
	x.Add(xmppwire.New(xmppwire.NSMUCUser, "item").SetAttr("affiliation", "member").SetAttr("role", "participant"))
	x.Add(xmppwire.New(xmppwire.NSMUCUser, "status").SetAttr("code", "110"))
	presence.Add(x)
	return presence
}

func TestBridgeProtectedInviteAcceptJoinsWithPasswordAndClearsInvite(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "Alice")
	conn := connectInviteTestClient(t, tb, client)
	room := identity.MustParseJID("private@conference.example.org")
	inviter := identity.MustParseJID("inviter@example.org")
	sealed, err := tb.connector.box.Seal([]byte("room-pass"), security.InviteAAD(client.Account.Bare().String(), room.String()))
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.SaveInvite(tb.ctx, store.PendingInvite{
		Login: string(client.UserLogin.ID), Room: room, Inviter: inviter, Password: sealed,
		RemoteID: "invite-1", CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := client.HandleMatrixMembership(tb.ctx, &bridgev2.MatrixMembershipChange{
			MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
				MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{
					Event: &event.Event{ID: "$invite-accept:test"}, Portal: portal,
					Content: &event.MemberEventContent{Membership: event.MembershipJoin},
				},
			},
			Type: bridgev2.AcceptInvite,
		})
		done <- err
	}()
	waitForCondition(t, 3*time.Second, func() bool {
		for _, stanza := range conn.snapshot() {
			if stanza.Name.Local != "presence" || stanza.Attr("to") != room.String()+"/Alice" {
				continue
			}
			x := stanza.Child(xmppwire.NSMUC, "x")
			if x == nil {
				continue
			}
			password := x.Child(xmppwire.NSMUC, "password")
			return password != nil && password.Text == "room-pass"
		}
		return false
	}, "protected join presence with password")
	conn.enqueue(selfMUCJoinPresence(room, "Alice"))
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("accept protected invite: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("protected invite accept did not complete")
	}
	if !client.getEngine().Joined(room) {
		t.Fatal("protected room not marked joined")
	}
	if invite, err := tb.connector.Store.GetInvite(tb.ctx, string(client.UserLogin.ID), room); err != nil || invite != nil {
		t.Fatalf("invite after successful join = %#v, %v", invite, err)
	}
	subs, err := tb.connector.Store.ListMUCs(tb.ctx, client.Account)
	if err != nil || len(subs) != 1 || subs[0].Room.String() != room.String() {
		t.Fatalf("desired MUC after join = %#v, %v", subs, err)
	}
	// The join request carried the password; persisted desired-room state does
	// not contain it.
	if subs[0].Nick != "Alice" {
		t.Fatalf("desired MUC nick = %q", subs[0].Nick)
	}
}

func TestBridgeProtectedInviteAcceptFailsClosedOnUndecryptablePassword(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "Alice")
	conn := connectInviteTestClient(t, tb, client)
	room := identity.MustParseJID("private@conference.example.org")
	if err := tb.connector.Store.SaveInvite(tb.ctx, store.PendingInvite{
		Login: string(client.UserLogin.ID), Room: room, Inviter: identity.MustParseJID("inviter@example.org"),
		Password: "not-a-sealed-password", RemoteID: "invite-2", CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.HandleMatrixMembership(tb.ctx, &bridgev2.MatrixMembershipChange{
		MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{
				Event: &event.Event{ID: "$invite-bad:test"}, Portal: portal,
				Content: &event.MemberEventContent{Membership: event.MembershipJoin},
			},
		},
		Type: bridgev2.AcceptInvite,
	})
	if err == nil {
		t.Fatal("accept succeeded with an undecryptable invite password")
	}
	if invite, getErr := tb.connector.Store.GetInvite(tb.ctx, string(client.UserLogin.ID), room); getErr != nil || invite == nil {
		t.Fatalf("failed accept removed invite: %#v, %v", invite, getErr)
	}
	if client.getEngine().Joined(room) {
		t.Fatal("failed accept marked room joined")
	}
	for _, stanza := range conn.snapshot() {
		if stanza.Name.Local == "presence" && stanza.Attr("to") == room.String()+"/Alice" {
			t.Fatalf("failed decrypt still sent join presence: %#v", stanza)
		}
	}
}
