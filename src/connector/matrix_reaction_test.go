package connector

import (
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

func TestReactionValueSetNormalizesLegacyRows(t *testing.T) {
	t.Parallel()
	rows := []*database.Reaction{
		nil,
		{EmojiID: "👍"},
		{Emoji: "🎉"},
		{EmojiID: "❤️", Emoji: "❤️"},
		{},
	}
	set := reactionValueSet(rows, "❤️")
	if len(set) != 2 || set["👍"] != "👍" || set["🎉"] != "🎉" {
		t.Fatalf("normalized reaction set = %#v, want legacy and emoji-only rows", set)
	}
	if got := sortedReactionValues(set); len(got) != 2 {
		t.Fatalf("sorted reaction values = %#v", got)
	}
	if set := reactionValueSet(rows, "👍"); len(set) != 2 || set["❤️"] != "❤️" || set["🎉"] != "🎉" {
		t.Fatalf("reaction set excluding legacy row = %#v", set)
	}
}

func TestMatrixReactionIdentityFallbacks(t *testing.T) {
	t.Parallel()
	plain := &bridgev2.MatrixReaction{}
	plain.Content = &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: "👍"}}
	emoji, emojiID := matrixReactionIdentity(plain)
	if emoji != "👍" || emojiID != "👍" {
		t.Fatalf("content fallback identity = %q, %q", emoji, emojiID)
	}
	prehandled := &bridgev2.MatrixReaction{PreHandleResp: &bridgev2.MatrixReactionPreResponse{Emoji: "🎉", EmojiID: "custom-id"}}
	emoji, emojiID = matrixReactionIdentity(prehandled)
	if emoji != "🎉" || emojiID != "custom-id" {
		t.Fatalf("pre-handled identity = %q, %q", emoji, emojiID)
	}
	if emoji, emojiID = matrixReactionIdentity(&bridgev2.MatrixReaction{}); emoji != "" || emojiID != "" {
		t.Fatalf("empty reaction identity = %q, %q", emoji, emojiID)
	}
}

func insertReactionTarget(t *testing.T, tb *testBridge, client *XMPPClient, portal *bridgev2.Portal) *database.Message {
	t.Helper()
	now := time.Now().UTC()
	target := &database.Message{
		BridgeID: tb.bridge.ID, ID: "target-message", Room: portal.PortalKey,
		SenderID: client.GetUserID(), SenderMXID: client.UserLogin.User.MXID, MXID: "$target:test",
		Timestamp: now, Metadata: &MessageMetadata{RemoteID: "remote-target"},
	}
	if err := tb.bridge.DB.Message.Insert(tb.ctx, target); err != nil {
		t.Fatal(err)
	}
	return target
}

func upsertReactionForTest(t *testing.T, tb *testBridge, client *XMPPClient, portal *bridgev2.Portal, target *database.Message, emojiID networkid.EmojiID, emoji string, mxid string, ts time.Time) *database.Reaction {
	t.Helper()
	row := &database.Reaction{
		BridgeID: tb.bridge.ID, Room: portal.PortalKey, MessageID: target.ID,
		SenderID: client.GetUserID(), SenderMXID: client.UserLogin.User.MXID,
		EmojiID: emojiID, Emoji: emoji, MXID: id.EventID(mxid), Timestamp: ts,
	}
	if err := tb.bridge.DB.Reaction.Upsert(tb.ctx, row); err != nil {
		t.Fatal(err)
	}
	return row
}

func matrixReactionForTest(portal *bridgev2.Portal, target *database.Message, eventID, key string) *bridgev2.MatrixReaction {
	return &bridgev2.MatrixReaction{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{
			Event:   &event.Event{ID: id.EventID(eventID)},
			Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: key}},
			Portal:  portal,
		},
		TargetMessage: target,
	}
}

func claimReactionEvent(t *testing.T, tb *testBridge, client *XMPPClient) messaging.Event {
	t.Helper()
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("claimed jobs = %d, want 1", len(jobs))
	}
	var ev messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &ev); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.Complete(tb.ctx, jobs[0].ID, jobs[0].Attempts, "test"); err != nil {
		t.Fatal(err)
	}
	return ev
}

func assertReactionList(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("reactions = %#v, want %#v", got, want)
	}
	counts := make(map[string]int, len(got))
	for _, emoji := range got {
		counts[emoji]++
	}
	for _, emoji := range want {
		if counts[emoji] != 1 {
			t.Fatalf("reactions = %#v, want each of %#v once", got, want)
		}
	}
}

func TestMatrixReactionAddHandlesLegacyRowAndPersistsEmoji(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	portal := reactionCleanupPortal(t, tb, client, peer, "!matrix-reaction-add:test")
	target := insertReactionTarget(t, tb, client, portal)
	now := time.Now().UTC()
	upsertReactionForTest(t, tb, client, portal, target, "👍", "", "$react-legacy:test", now)

	reaction := matrixReactionForTest(portal, target, "$react-new:test", "🎉")
	pre, err := client.PreHandleMatrixReaction(tb.ctx, reaction)
	if err != nil {
		t.Fatal(err)
	}
	reaction.PreHandleResp = &pre
	row, err := client.HandleMatrixReaction(tb.ctx, reaction)
	if err != nil {
		t.Fatalf("HandleMatrixReaction failed with legacy row: %v", err)
	}
	if row == nil || row.Emoji != "🎉" || row.EmojiID != "🎉" {
		t.Fatalf("returned reaction row = %#v, want both Emoji and EmojiID", row)
	}
	ev := claimReactionEvent(t, tb, client)
	if ev.Kind != messaging.EventReactions || ev.ReactsTo != "remote-target" || ev.ReactionRemove {
		t.Fatalf("queued reaction = %#v", ev)
	}
	assertReactionList(t, ev.Reactions, "👍", "🎉")
	if redactions := snapshotRedactions(tb); len(redactions) != 0 {
		t.Fatalf("successful reaction add queued redactions: %#v", redactions)
	}
}

func TestMatrixReactionRemoveKeepsLegacyEmojiRows(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	portal := reactionCleanupPortal(t, tb, client, peer, "!matrix-reaction-remove:test")
	target := insertReactionTarget(t, tb, client, portal)
	now := time.Now().UTC()
	legacy := upsertReactionForTest(t, tb, client, portal, target, "👍", "", "$react-legacy:test", now)
	heart := upsertReactionForTest(t, tb, client, portal, target, "❤️", "❤️", "$react-heart:test", now.Add(time.Second))
	upsertReactionForTest(t, tb, client, portal, target, "🎉", "🎉", "$react-party:test", now.Add(2*time.Second))

	remove := &bridgev2.MatrixReactionRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event:   &event.Event{ID: "$unreact-heart:test"},
			Content: &event.RedactionEventContent{},
			Portal:  portal,
		},
		TargetReaction: heart,
	}
	if err := client.HandleMatrixReactionRemove(tb.ctx, remove); err != nil {
		t.Fatalf("HandleMatrixReactionRemove failed with legacy row: %v", err)
	}
	ev := claimReactionEvent(t, tb, client)
	if ev.Kind != messaging.EventReactions || ev.ReactsTo != "remote-target" || !ev.ReactionRemove {
		t.Fatalf("queued reaction removal = %#v", ev)
	}
	assertReactionList(t, ev.Reactions, "👍", "🎉")

	// The framework deletes the removed reaction row after the handler returns.
	if err := tb.bridge.DB.Reaction.Delete(tb.ctx, heart); err != nil {
		t.Fatal(err)
	}
	remove = &bridgev2.MatrixReactionRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event:   &event.Event{ID: "$unreact-legacy:test"},
			Content: &event.RedactionEventContent{},
			Portal:  portal,
		},
		TargetReaction: legacy,
	}
	if err := client.HandleMatrixReactionRemove(tb.ctx, remove); err != nil {
		t.Fatalf("removing legacy reaction failed: %v", err)
	}
	ev = claimReactionEvent(t, tb, client)
	assertReactionList(t, ev.Reactions, "🎉")
	if redactions := snapshotRedactions(tb); len(redactions) != 0 {
		t.Fatalf("reaction removal queued redactions: %#v", redactions)
	}
}
