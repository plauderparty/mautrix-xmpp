package connector

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func reactionCleanupPortal(t *testing.T, tb *testBridge, client *XMPPClient, peer identity.JID, roomID id.RoomID) *bridgev2.Portal {
	t.Helper()
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = roomID
	portal.RoomType = database.RoomTypeDM
	portal.OtherUserID = networkid.UserID(identity.UserID(peer))
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	return portal
}

func putReactionRow(t *testing.T, tb *testBridge, client *XMPPClient, portal *bridgev2.Portal, messageID, emoji, eventID string) *database.Reaction {
	t.Helper()
	row := &database.Reaction{
		BridgeID: tb.bridge.ID, Room: portal.PortalKey, MessageID: networkid.MessageID(messageID),
		SenderID: client.GetUserID(), SenderMXID: client.UserLogin.User.MXID,
		EmojiID: networkid.EmojiID(emoji), Emoji: emoji, MXID: id.EventID(eventID), Timestamp: time.Now().UTC(),
	}
	if err := tb.bridge.DB.Reaction.Upsert(tb.ctx, row); err != nil {
		t.Fatal(err)
	}
	return row
}

func failedReactionEvent(client *XMPPClient, chat messaging.Chat, eventID string) *messaging.Event {
	return &messaging.Event{
		Kind: messaging.EventReactions, Account: client.Account, Chat: chat, Sender: client.Account,
		OriginID: "reaction-origin", MatrixEventID: eventID, ReactsTo: "remote-target",
		Reactions: []string{"👍"}, Timestamp: time.Now().UTC(),
	}
}

func waitReactionRedactions(t *testing.T, tb *testBridge, count int) []recordedMatrixEvent {
	t.Helper()
	waitForCondition(t, 3*time.Second, func() bool {
		return len(snapshotRedactions(tb)) == count
	}, "failed reaction redaction")
	return snapshotRedactions(tb)
}

func TestFailedMatrixReactionDeadIsRedactedAndRowRemoved(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-dead:test")
	row := putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-fail:test")

	ev := failedReactionEvent(client, chat, "$reaction-fail:test")
	client.processSendResult(sendResult{event: ev, state: reliability.JobDead, err: errors.New("delivery failed")})

	redactions := waitReactionRedactions(t, tb, 1)
	redaction := redactions[0]
	if redaction.RoomID != portal.MXID || redaction.Sender != client.UserLogin.User.MXID ||
		redaction.Type != event.EventRedaction {
		t.Fatalf("reaction redaction = %#v", redaction)
	}
	var content struct {
		Redacts id.EventID `json:"redacts"`
	}
	if err := json.Unmarshal(redaction.Content, &content); err != nil {
		t.Fatal(err)
	}
	if content.Redacts != id.EventID("$reaction-fail:test") {
		t.Fatalf("redaction target = %q", content.Redacts)
	}
	if want := reactionCleanupTransactionID(client.Account, chat, "$reaction-fail:test"); redaction.TxnID != want {
		t.Fatalf("redaction transaction ID = %q, want %q", redaction.TxnID, want)
	}
	if got, err := tb.bridge.DB.Reaction.GetByMXID(tb.ctx, row.MXID); err != nil || got != nil {
		t.Fatalf("reaction row after cleanup = %#v, err=%v", got, err)
	}
	if statuses := tb.matrix.snapshotStatuses(); len(statuses) != 0 {
		t.Fatalf("redacted reaction emitted statuses: %#v", statuses)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("failed reaction cleanup queued XMPP jobs: %#v, err=%v", jobs, err)
	}

	// Simulate a reaction row appearing after cleanup (the framework upsert
	// racing the first failure result). The echoed redaction must be ignored
	// instead of queueing a reaction-remove XMPP job.
	putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-fail:test")
	remove := &bridgev2.MatrixReactionRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event:   &event.Event{ID: "$cleanup-redaction:test", Sender: client.UserLogin.User.MXID, RoomID: portal.MXID},
			Content: &event.RedactionEventContent{},
			Portal:  portal,
		},
		TargetReaction: row,
	}
	if err := client.HandleMatrixReactionRemove(tb.ctx, remove); err != nil {
		t.Fatalf("HandleMatrixReactionRemove for cleanup echo: %v", err)
	}
	jobs, err = tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("cleanup echo queued XMPP jobs: %#v, err=%v", jobs, err)
	}
}

func TestFailedMatrixReactionBlockedIsRedacted(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-blocked:test")
	row := putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-blocked:test")

	event := failedReactionEvent(client, chat, "$reaction-blocked:test")
	client.processSendResult(sendResult{event: event, state: reliability.JobBlocked, err: errors.New("approval needed")})

	redactions := waitReactionRedactions(t, tb, 1)
	if len(redactions) != 1 {
		t.Fatalf("blocked reaction redactions = %#v", redactions)
	}
	if got, err := tb.bridge.DB.Reaction.GetByMXID(tb.ctx, row.MXID); err != nil || got != nil {
		t.Fatalf("blocked reaction row after cleanup = %#v, err=%v", got, err)
	}
}

func TestFailedMatrixReactionKeepsNewerRowForSameEmoji(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-newer:test")
	newer := putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-newer:test")

	event := failedReactionEvent(client, chat, "$reaction-older:test")
	client.processSendResult(sendResult{event: event, state: reliability.JobDead, err: errors.New("delivery failed")})

	redactions := waitReactionRedactions(t, tb, 1)
	if len(redactions) != 1 {
		t.Fatalf("redactions = %#v", redactions)
	}
	var content struct {
		Redacts id.EventID `json:"redacts"`
	}
	if err := json.Unmarshal(redactions[0].Content, &content); err != nil {
		t.Fatal(err)
	}
	if content.Redacts != id.EventID("$reaction-older:test") {
		t.Fatalf("redaction target = %q, want older reaction", content.Redacts)
	}
	if got, err := tb.bridge.DB.Reaction.GetByMXID(tb.ctx, newer.MXID); err != nil || got == nil {
		t.Fatalf("newer reaction row was removed: %#v, err=%v", got, err)
	}
}

func TestFailedMatrixReactionUncertainIsNotRedacted(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-uncertain:test")
	row := putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-uncertain:test")

	ev := failedReactionEvent(client, chat, "$reaction-uncertain:test")
	client.processSendResult(sendResult{event: ev, state: reliability.JobUncertain, err: errors.New("send outcome unknown")})

	statuses := tb.matrix.snapshotStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusRetriable {
		t.Fatalf("uncertain reaction statuses = %#v", statuses)
	}
	time.Sleep(100 * time.Millisecond)
	if redactions := snapshotRedactions(tb); len(redactions) != 0 {
		t.Fatalf("uncertain reaction was redacted: %#v", redactions)
	}
	if got, err := tb.bridge.DB.Reaction.GetByMXID(tb.ctx, row.MXID); err != nil || got == nil {
		t.Fatalf("uncertain reaction row was removed: %#v, err=%v", got, err)
	}
}

func TestFailedMatrixReactionRemoveIsNotRedacted(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-remove-fail:test")
	row := putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-keep:test")

	ev := failedReactionEvent(client, chat, "$reaction-remove-event:test")
	ev.ReactionRemove = true
	client.processSendResult(sendResult{event: ev, state: reliability.JobDead, err: errors.New("delivery failed")})

	statuses := tb.matrix.snapshotStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusFail {
		t.Fatalf("failed reaction removal statuses = %#v", statuses)
	}
	time.Sleep(100 * time.Millisecond)
	if redactions := snapshotRedactions(tb); len(redactions) != 0 {
		t.Fatalf("failed reaction removal triggered redaction: %#v", redactions)
	}
	if got, err := tb.bridge.DB.Reaction.GetByMXID(tb.ctx, row.MXID); err != nil || got == nil {
		t.Fatalf("reaction row was removed: %#v, err=%v", got, err)
	}
}

func TestFailedReactionRedactionRetriesAndFallsBackToBot(t *testing.T) {
	parallelTest(t)
	t.Run("retries user intent", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		chat := messaging.DirectChat(peer)
		portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-retry:test")
		putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-retry:test")
		tb.matrix.setRedactFailures(1)

		event := failedReactionEvent(client, chat, "$reaction-retry:test")
		client.processSendResult(sendResult{event: event, state: reliability.JobDead, err: errors.New("delivery failed")})
		redactions := waitReactionRedactions(t, tb, 1)
		if redactions[0].Sender != client.UserLogin.User.MXID {
			t.Fatalf("retried redaction sender = %s, want user", redactions[0].Sender)
		}
	})
	t.Run("falls back to bridge bot", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		chat := messaging.DirectChat(peer)
		portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-bot:test")
		putReactionRow(t, tb, client, portal, "target-message", "👍", "$reaction-bot:test")
		tb.matrix.setRedactFailures(matrixRedactionAttempts)

		event := failedReactionEvent(client, chat, "$reaction-bot:test")
		client.processSendResult(sendResult{event: event, state: reliability.JobDead, err: errors.New("delivery failed")})
		redactions := waitReactionRedactions(t, tb, 1)
		if redactions[0].Sender != id.UserID("@xmppbot:test") {
			t.Fatalf("fallback redaction sender = %s, want bridge bot", redactions[0].Sender)
		}
	})
}

func TestHandleMatrixReactionEnqueueFailureRedactsReaction(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	portal := reactionCleanupPortal(t, tb, client, peer, "!reaction-sync-fail:test")
	reaction := &bridgev2.MatrixReaction{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{
			Event: &event.Event{
				ID: "$reaction-sync-fail:test", Sender: client.UserLogin.User.MXID,
				RoomID: portal.MXID, Type: event.EventReaction,
			},
			Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: "👍"}},
			Portal:  portal,
		},
		TargetMessage: &database.Message{Room: portal.PortalKey},
	}
	pre, err := client.PreHandleMatrixReaction(tb.ctx, reaction)
	if err != nil {
		t.Fatal(err)
	}
	reaction.PreHandleResp = &pre
	if _, err := client.HandleMatrixReaction(tb.ctx, reaction); err == nil {
		t.Fatal("reaction without a remote target succeeded")
	}
	redactions := waitReactionRedactions(t, tb, 1)
	var content struct {
		Redacts id.EventID `json:"redacts"`
	}
	if err := json.Unmarshal(redactions[0].Content, &content); err != nil {
		t.Fatal(err)
	}
	if content.Redacts != id.EventID("$reaction-sync-fail:test") {
		t.Fatalf("sync failure redaction target = %q", content.Redacts)
	}
}
