package connector

import (
	"context"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestMatrixProfileTextSyncsToAllXMPPLogins(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	tb.matrix.mu.Lock()
	tb.matrix.profileConfigured = true
	tb.matrix.displayNames[id.UserID("@alice:test")] = "Alice Matrix"
	tb.matrix.userPresence[id.UserID("@alice:test")] = &mautrix.RespPresence{
		Presence: event.PresenceOnline, StatusMsg: "Matrix status",
	}
	tb.matrix.mu.Unlock()

	first := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	second := tb.createLogin("@alice:test", "other@example.com", "secret", "other")
	conn1, conn2 := newTestEngineConnection(), newTestEngineConnection()
	first.setEngine(newEngineForTest(tb, first, conn1))
	second.setEngine(newEngineForTest(tb, second, conn2))
	for _, client := range []*XMPPClient{first, second} {
		runCtx, cancel := context.WithCancel(tb.ctx)
		client.Connect(runCtx)
		c := client
		t.Cleanup(func() { cancel(); c.Disconnect() })
		waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")
	}
	tb.connector.setMatrixPresenceState(tb.ctx, first.UserLogin.User, matrixStateFromPresence("online", "Matrix status"))
	stateKey := "@alice:test"
	tb.connector.handleMatrixProfileMember(tb.ctx, &event.Event{
		Type: event.StateMember, StateKey: &stateKey, Sender: "@alice:test",
		Content: event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipJoin, Displayname: "Alice Matrix"}},
	})
	hasPresence := func(conn *testEngineConnection, wantNick, wantStatus string) bool {
		for _, stanza := range conn.snapshot() {
			if stanza.Name.Local != "presence" {
				continue
			}
			nick := stanza.Child(wire.NSNick, "nick")
			status := stanza.Child(wire.NSClient, "status")
			if nick != nil && nick.Text == wantNick && status != nil && status.Text == wantStatus {
				return true
			}
		}
		return false
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return hasPresence(conn1, "Alice Matrix", "Matrix status") &&
			hasPresence(conn2, "Alice Matrix", "Matrix status")
	}, "Matrix nickname and status applied to both XMPP accounts")
}
