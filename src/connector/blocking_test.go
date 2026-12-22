package connector

import (
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func TestBlocklistNoticeBodyStatesWhatHappened(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	peer := identity.MustParseJID("peer@example.org")
	localBlock := blocklistNoticeBodyForLanguage("en", account, peer, true, engine.BlockSourceMatrix)
	if !strings.Contains(localBlock, "now blocked by the bridge") || !strings.Contains(localBlock, "Synchronization with the XMPP server runs in the background") {
		t.Fatalf("matrix block notice = %q", localBlock)
	}
	serverUnblock := blocklistNoticeBodyForLanguage("en", account, peer, false, engine.BlockSourcePush)
	if !strings.Contains(serverUnblock, "no longer blocked by this entry") || strings.Contains(serverUnblock, "now blocked by the bridge") {
		t.Fatalf("server unblock notice = %q", serverUnblock)
	}
}

func TestBlocklistBatchNoticeIsBounded(t *testing.T) {
	parallelTest(t)
	account := identity.MustParseJID("me@example.com")
	changes := make([]engine.BlockChange, 0, 13)
	for i := 0; i < 12; i++ {
		changes = append(changes, engine.BlockChange{
			JID: identity.MustParseJID("user" + string(rune('a'+i)) + "@example.org"), Blocked: true,
		})
	}
	changes = append(changes, engine.BlockChange{
		JID: identity.MustParseJID("removed@example.org"), Blocked: false,
	})
	body := blocklistChangesNoticeBodyForLanguage("en", account, changes)
	if !strings.Contains(body, "12 entries added, 1 entry removed") {
		t.Fatalf("batch summary missing counts: %q", body)
	}
	if !strings.Contains(body, "... and 2 more") {
		t.Fatalf("batch summary did not bound the added list: %q", body)
	}
	if got := strings.Count(body, "user"); got != blocklistNoticeMaxJIDs {
		t.Fatalf("batch listed %d added JIDs, want %d: %q", got, blocklistNoticeMaxJIDs, body)
	}
}

func TestBridgeBatchBlocklistEventSendsOneNotice(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	changes := []engine.BlockChange{
		{JID: identity.MustParseJID("one@example.org"), Blocked: true, Source: engine.BlockSourceReconcile},
		{JID: identity.MustParseJID("two@example.org"), Blocked: true, Source: engine.BlockSourceReconcile},
		{JID: identity.MustParseJID("three@example.org"), Blocked: false, Source: engine.BlockSourceReconcile},
	}
	if err := client.HandleBlocklistChanges(tb.ctx, changes); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var notices []recordedMatrixEvent
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage {
				notices = append(notices, evt)
			}
		}
		if len(notices) > 0 {
			if len(notices) != 1 {
				t.Fatalf("batch generated %d notices, want 1", len(notices))
			}
			if !strings.HasPrefix(notices[0].TxnID, "xmpp-block-") {
				t.Fatalf("notice transaction ID = %q", notices[0].TxnID)
			}
			if !strings.Contains(string(notices[0].Content), "2 entries added, 1 entry removed") {
				t.Fatalf("batch notice content = %s", notices[0].Content)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("batch block-list notice was not delivered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestContactSubscriptionRequestQueuesUserNotice(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")
	account := identity.MustParseJID("other@example.com")
	peer := identity.MustParseJID("stranger@example.org")
	if err := client.HandleContactSubscriptionRequest(tb.ctx, account, peer); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage && strings.Contains(string(evt.Content), account.String()) &&
				strings.Contains(string(evt.Content), peer.String()) &&
				strings.Contains(string(evt.Content), "contact request") {
				return true
			}
		}
		return false
	}, "contact request notice")
}
