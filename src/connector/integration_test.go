package connector

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/provisionutil"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBridgeInboundDirectMessageCreatesPortalAndDeliversOnce(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	now := time.Now().UTC().Truncate(time.Millisecond)
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello from XMPP",
		Timestamp: now,
	}
	if err := client.HandleEvent(tb.ctx, ev); err != nil {
		t.Fatalf("HandleEvent failed: %v", err)
	}
	events := tb.matrix.snapshotEvents()
	var messages []recordedMatrixEvent
	for _, matrixEvent := range events {
		if matrixEvent.Type == event.EventMessage {
			messages = append(messages, matrixEvent)
		}
	}
	if len(messages) != 1 {
		t.Fatalf("delivered messages = %d, want 1; all events: %#v", len(messages), events)
	}
	var content event.MessageEventContent
	if err := json.Unmarshal(messages[0].Content, &content); err != nil {
		t.Fatalf("invalid delivered content %s: %v", messages[0].Content, err)
	}
	if content.MsgType != event.MsgText || content.Body != "hello from XMPP" {
		t.Fatalf("delivered content = %#v", content)
	}
	if messages[0].Sender == id.UserID("") {
		t.Fatal("delivered message has no sender")
	}
}

func TestBridgeOutboundMessageIsPersistedBeforePendingCompletion(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil {
		t.Fatal(err)
	}
	matrixEvent := &event.Event{
		ID: "$send1:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.EventMessage, Timestamp: time.Now().UnixMilli(),
	}
	content := &event.MessageEventContent{
		MsgType: event.MsgText, Body: "to XMPP", Format: event.FormatHTML, FormattedBody: "<b>to XMPP</b>",
	}
	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: matrixEvent, Content: content, Portal: portal,
		},
	}
	resp, err := client.HandleMatrixMessage(tb.ctx, msg)
	if err != nil {
		t.Fatalf("HandleMatrixMessage failed: %v", err)
	}
	if resp == nil || !resp.Pending {
		t.Fatalf("response = %#v, want pending", resp)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("outbox jobs = %d, want 1", len(jobs))
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	if queued.Body != "to XMPP" || queued.Formatting == nil || queued.OriginID == "" || queued.MatrixEventID != "$send1:test" {
		t.Fatalf("queued event = %#v", queued)
	}
	if queued.Chat.Kind != messaging.ChatDirect || !queued.Chat.Peer.EqualBare(peer) {
		t.Fatalf("queued chat = %#v", queued.Chat)
	}
	if _, ok := client.pending[pendingKey(client.Account.Bare().String(), queued.Chat, queued.OriginID)]; !ok {
		t.Fatal("pending entry was not registered")
	}

	client.processSendResult(sendResult{event: &queued, state: reliability.JobDead, err: errors.New("server rejected")})
	statuses := tb.matrix.snapshotStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusFail || statuses[0].RoomID != portal.MXID {
		t.Fatalf("failure statuses = %#v", statuses)
	}
	if len(client.pending) != 0 {
		t.Fatalf("pending entry remained after terminal result: %#v", client.pending)
	}
}

func TestBridgePendingSendSuccessDoesNotDuplicateMatrixEvent(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil {
		t.Fatal(err)
	}
	matrixEvent := &event.Event{
		ID: "$send-success:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.EventMessage, Timestamp: time.Now().UnixMilli(),
	}
	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   matrixEvent,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "outgoing"},
			Portal:  portal,
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, msg); err != nil {
		t.Fatal(err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("queued jobs = %#v, %v", jobs, err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	before := 0
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			before++
		}
	}
	client.processSendResult(sendResult{event: &queued, state: reliability.JobSent})
	after := 0
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			after++
		}
	}
	if after != before {
		t.Fatalf("successful pending completion posted a duplicate Matrix message: %d -> %d", before, after)
	}
	for _, status := range tb.matrix.snapshotStatuses() {
		if status.Status != event.MessageStatusSuccess {
			t.Fatalf("successful pending completion reported %#v", status)
		}
	}
}

func TestBridgeDomainAndFullJIDBlocksUseEffectivePortalState(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.Permissions = bridgeconfig.PermissionConfig{"*": &bridgeconfig.PermissionLevelAdmin}
	})
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	domain := identity.MustParseJID("blocked.example")
	full := identity.MustParseJID("peer@example.org/phone")
	peers := []identity.JID{
		identity.MustParseJID("bob@blocked.example"),
		identity.MustParseJID("carol@blocked.example"),
		identity.MustParseJID("peer@example.org"),
	}
	for i, peer := range peers {
		key := portalKey(client.UserLogin.ID, messaging.DirectChat(peer))
		portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		portal.MXID = id.RoomID(fmt.Sprintf("!domainblock%d:test", i))
		portal.RoomType = database.RoomTypeDM
		portal.OtherUserID = networkid.UserID(identity.UserID(peer))
		if err := portal.Save(tb.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := tb.connector.Store.PutBlockState(tb.ctx, client.Account, blocking.Entry{JID: domain, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.PutBlockState(tb.ctx, client.Account, blocking.Entry{JID: full, Blocked: true}); err != nil {
		t.Fatal(err)
	}
	// Loading the cache now sees the two server-originated entries.
	if blocked, err := client.getEngine().IsBlocked(tb.ctx, identity.MustParseJID("any@blocked.example")); err != nil || !blocked {
		t.Fatalf("domain block state = %v, %v", blocked, err)
	}
	waitPortalBlocked := func(peer identity.JID, want bool) {
		t.Helper()
		key := portalKey(client.UserLogin.ID, messaging.DirectChat(peer))
		deadline := time.Now().Add(2 * time.Second)
		for {
			portal, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, key)
			if err == nil && portal.UserBlocked == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("portal %s UserBlocked did not become %v: %#v, %v", peer, want, portal, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if err := client.HandleBlocklistChanges(tb.ctx, []engine.BlockChange{{JID: domain, Blocked: true, Source: engine.BlockSourcePush}}); err != nil {
		t.Fatal(err)
	}
	waitPortalBlocked(peers[0], true)
	waitPortalBlocked(peers[1], true)
	// A full-resource block does not make the bare peer's direct portal blocked.
	if err := client.HandleBlocklistChanges(tb.ctx, []engine.BlockChange{{JID: full, Blocked: true, Source: engine.BlockSourcePush}}); err != nil {
		t.Fatal(err)
	}
	waitPortalBlocked(peers[2], false)
	// Removing bob's bare entry while the domain block remains must leave the
	// portal blocked; the engine notification and its notice are asynchronous.
	noticeCount := func() int {
		count := 0
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage {
				count++
			}
		}
		return count
	}
	beforeNotices := noticeCount()
	if err := client.getEngine().SetBlocked(tb.ctx, peers[0], true); err != nil {
		t.Fatal(err)
	}
	if err := client.getEngine().SetBlocked(tb.ctx, peers[0], false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for noticeCount() < beforeNotices+2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if noticeCount() < beforeNotices+2 {
		t.Fatalf("block and unblock notices not delivered: before=%d after=%d", beforeNotices, noticeCount())
	}
	waitPortalBlocked(peers[0], true)

	// A Matrix "unblock" removes no bare entry when only the domain entry is
	// present. bridgev2 writes false from the raw event, so the connector must
	// restore the effective true state after the handler returns.
	bobKey := portalKey(client.UserLogin.ID, messaging.DirectChat(peers[0]))
	bobPortal, err := tb.bridge.GetPortalByKey(tb.ctx, bobKey)
	if err != nil {
		t.Fatal(err)
	}
	unblockReq := &event.Event{
		ID: "$domain-unblock:test", Sender: "@alice:test", RoomID: bobPortal.MXID,
		Type: event.BeeperBlockUser, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.BeeperBlockUserEventContent{Block: false}},
	}
	res := tb.bridge.QueueMatrixEvent(tb.ctx, unblockReq)
	if !res.Success || res.Ignored {
		t.Fatalf("Matrix unblock of domain-blocked peer failed: %#v", res)
	}
	waitPortalBlocked(peers[0], true)
	deadline = time.Now().Add(2 * time.Second)
	stillBlockedNotified := false
	for time.Now().Before(deadline) {
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage && strings.Contains(string(evt.Content), "still blocks bob@blocked.example") {
				stillBlockedNotified = true
				break
			}
		}
		if stillBlockedNotified {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !stillBlockedNotified {
		var contents []string
		for _, evt := range tb.matrix.snapshotEvents() {
			contents = append(contents, string(evt.Content))
		}
		t.Fatalf("unblocking a bare entry did not explain that a domain block still applies; events=%v", contents)
	}
}

func TestBridgeInboundRichEventsResolveTargetsAndReachMatrix(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	baseTime := time.Now().UTC().Add(-time.Minute)
	base := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m1", RawID: "raw-m1", Body: "original",
		Formatting: &formatting.Document{Blocks: []formatting.Block{{Kind: formatting.Paragraph, Spans: []formatting.Span{{Text: "bold", Style: formatting.Bold}}}}},
		Timestamp:  baseTime,
	}
	if err := client.HandleEvent(tb.ctx, base); err != nil {
		t.Fatalf("base HandleEvent: %v", err)
	}
	edit := &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m2", Body: "edited", Replaces: "raw-m1", Timestamp: baseTime.Add(time.Second),
	}
	if err := client.HandleEvent(tb.ctx, edit); err != nil {
		t.Fatalf("edit HandleEvent: %v", err)
	}
	reaction := &messaging.Event{
		Kind: messaging.EventReactions, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m3", ReactsTo: "raw-m1", Reactions: []string{"👍"}, Timestamp: baseTime.Add(2 * time.Second),
	}
	if err := client.HandleEvent(tb.ctx, reaction); err != nil {
		t.Fatalf("reaction HandleEvent: %v", err)
	}
	retraction := &messaging.Event{
		Kind: messaging.EventRetraction, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m4", Retracts: "raw-m1", Timestamp: baseTime.Add(3 * time.Second),
	}
	if err := client.HandleEvent(tb.ctx, retraction); err != nil {
		t.Fatalf("retraction HandleEvent: %v", err)
	}

	events := tb.matrix.snapshotEvents()
	var messages, edits, reactions, redactions int
	for _, evt := range events {
		switch evt.Type {
		case event.EventMessage:
			var content map[string]any
			_ = json.Unmarshal(evt.Content, &content)
			if relates, _ := content["m.relates_to"].(map[string]any); relates["rel_type"] == "m.replace" {
				edits++
				if content["body"] != "* edited" && content["body"] != "edited" {
					t.Fatalf("edit body = %#v", content["body"])
				}
			} else {
				messages++
				if content["body"] != "original" {
					t.Fatalf("message body = %#v", content["body"])
				}
				if formatted, _ := content["formatted_body"].(string); !strings.Contains(formatted, "bold") {
					t.Fatalf("formatted body = %#v", content["formatted_body"])
				}
			}
		case event.EventReaction:
			reactions++
		case event.EventRedaction:
			redactions++
		}
	}
	if messages != 1 || edits != 1 || reactions != 1 || redactions != 1 {
		t.Fatalf("matrix events: messages=%d edits=%d reactions=%d redactions=%d; all=%#v", messages, edits, reactions, redactions, events)
	}
}

func TestBridgeRejectsEditAndRetractionFromDifferentSender(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: client.Account,
		RemoteID: "own-1", RawID: "raw-own", Body: "mine", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []*messaging.Event{
		{Kind: messaging.EventEdit, Account: client.Account, Chat: chat, Sender: peer,
			RemoteID: "edit-1", Body: "hijacked", Replaces: "raw-own", Timestamp: now.Add(time.Second)},
		{Kind: messaging.EventRetraction, Account: client.Account, Chat: chat, Sender: peer,
			RemoteID: "retract-1", Retracts: "raw-own", Timestamp: now.Add(2 * time.Second)},
	} {
		if err := client.HandleEvent(tb.ctx, event); err != nil {
			t.Fatalf("HandleEvent(%s): %v", event.Kind, err)
		}
	}
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventRedaction {
			t.Fatal("peer retracted another sender's message")
		}
		if evt.Type == event.EventMessage {
			var content map[string]any
			_ = json.Unmarshal(evt.Content, &content)
			if relates, _ := content["m.relates_to"].(map[string]any); relates["rel_type"] == "m.replace" {
				t.Fatal("peer edited another sender's message")
			}
		}
	}
}

func TestBridgeUnsolicitedDMCreatesMessageRequestPortal(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "request-1", RawID: "raw-request-1", Body: "hello stranger", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil || portal == nil {
		t.Fatalf("portal after unsolicited DM = %#v, %v", portal, err)
	}
	if !portal.MessageRequest {
		t.Fatal("unsolicited DM portal was not marked as a message request")
	}
	if portal.UserBlocked {
		t.Fatal("new unsolicited DM portal is blocked")
	}
	info, err := client.GetChatInfo(tb.ctx, portal)
	if err != nil || info.MessageRequest == nil || !*info.MessageRequest || info.UserBlocked == nil || *info.UserBlocked {
		t.Fatalf("DM chat info = %#v, %v", info, err)
	}
	messages := 0
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			messages++
		}
	}
	if messages != 1 {
		t.Fatalf("unsolicited DM delivered %d messages, want 1", messages)
	}
}

func TestBridgeAcceptMessageRequestAndMessageAutoAccepts(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.Permissions = bridgeconfig.PermissionConfig{"*": &bridgeconfig.PermissionLevelAdmin}
	})
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	sendFrom := func(peer identity.JID, id, body string) {
		t.Helper()
		if err := client.HandleEvent(tb.ctx, &messaging.Event{
			Kind: messaging.EventMessage, Account: client.Account, Chat: messaging.DirectChat(peer),
			Sender: peer, RemoteID: id, RawID: "raw-" + id, Body: body, Timestamp: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	peer := identity.MustParseJID("peer@example.org")
	sendFrom(peer, "req-1", "first")
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil || !portal.MessageRequest {
		t.Fatalf("portal message request = %#v, %v", portal, err)
	}
	accept := &event.Event{
		ID: "$accept:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.BeeperAcceptMessageRequest, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.BeeperAcceptMessageRequestEventContent{}},
	}
	if res := tb.bridge.QueueMatrixEvent(tb.ctx, accept); !res.Success {
		t.Fatalf("accept message request failed: %#v", res)
	}
	fresh, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil || fresh.MessageRequest {
		t.Fatalf("portal after explicit accept = %#v, %v", fresh, err)
	}

	// Sending a Matrix message in another request room implicitly accepts it.
	peer2 := identity.MustParseJID("peer2@example.org")
	sendFrom(peer2, "req-2", "hello")
	portal2, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer2)))
	if err != nil || !portal2.MessageRequest {
		t.Fatalf("second portal message request = %#v, %v", portal2, err)
	}
	reply := &event.Event{
		ID: "$reply:test", Sender: "@alice:test", RoomID: portal2.MXID,
		Type: event.EventMessage, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "reply"}},
	}
	if res := tb.bridge.QueueMatrixEvent(tb.ctx, reply); !res.Success {
		t.Fatalf("reply in message request failed: %#v", res)
	}
	fresh2, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer2)))
	if err != nil || fresh2.MessageRequest {
		t.Fatalf("portal after reply auto-accept = %#v, %v", fresh2, err)
	}

	// Replying from another XMPP client also accepts a pending request.
	peer3 := identity.MustParseJID("peer3@example.org")
	sendFrom(peer3, "req-3", "hello")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: messaging.DirectChat(peer3),
		Sender: client.Account, RemoteID: "own-reply", RawID: "raw-own-reply", OriginID: "origin-own-reply",
		Body: "reply from phone", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	fresh3, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer3)))
	if err != nil || fresh3.MessageRequest {
		t.Fatalf("portal after own XMPP reply = %#v, %v", fresh3, err)
	}
}

func TestBridgeBlockUserFiltersInboundOutboundAndUpdatesPortal(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.Permissions = bridgeconfig.PermissionConfig{"*": &bridgeconfig.PermissionLevelAdmin}
	})
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	client.UserLogin.User.ManagementRoom = "!management:test"
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "before-block", RawID: "raw-before-block", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	countMessages := func(roomID id.RoomID) int {
		count := 0
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage && evt.RoomID == roomID {
				count++
			}
		}
		return count
	}
	noticeBodies := func() []string {
		var bodies []string
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type != event.EventMessage || evt.RoomID != "!management:test" {
				continue
			}
			var content event.MessageEventContent
			if json.Unmarshal(evt.Content, &content) == nil {
				bodies = append(bodies, content.Body)
			}
		}
		return bodies
	}
	waitForNotice := func(want string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			for _, body := range noticeBodies() {
				if strings.Contains(body, want) {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("notice %q not sent; notices=%v", want, noticeBodies())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	beforeMessages := countMessages(portal.MXID)

	blockReq := &event.Event{
		ID: "$block:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.BeeperBlockUser, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.BeeperBlockUserEventContent{Block: true}},
	}
	if res := tb.bridge.QueueMatrixEvent(tb.ctx, blockReq); !res.Success {
		t.Fatalf("block event failed: %#v", res)
	}
	fresh, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil || !fresh.UserBlocked {
		t.Fatalf("portal after block = %#v, %v", fresh, err)
	}
	if blocked, err := client.getEngine().IsBlocked(tb.ctx, peer); err != nil || !blocked {
		t.Fatalf("engine block state = %v, %v", blocked, err)
	}
	waitForNotice("XMPP block entry added for account me@example.com: peer@example.org")
	info, err := client.GetChatInfo(tb.ctx, fresh)
	if err != nil || info.UserBlocked == nil || !*info.UserBlocked {
		t.Fatalf("blocked chat info = %#v, %v", info, err)
	}
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "while-blocked", RawID: "raw-while-blocked", Body: "blocked", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := countMessages(portal.MXID); got != beforeMessages {
		t.Fatalf("blocked inbound created %d new Matrix messages", got-beforeMessages)
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$blocked-send:test", Sender: "@alice:test", RoomID: portal.MXID},
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "not allowed"},
			Portal:  fresh,
		},
	}); err == nil {
		t.Fatal("outbound message to blocked peer was accepted")
	}

	unblockReq := &event.Event{
		ID: "$unblock:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.BeeperBlockUser, Timestamp: time.Now().UnixMilli(),
		Content: event.Content{Parsed: &event.BeeperBlockUserEventContent{Block: false}},
	}
	if res := tb.bridge.QueueMatrixEvent(tb.ctx, unblockReq); !res.Success {
		t.Fatalf("unblock event failed: %#v", res)
	}
	fresh, err = tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil || fresh.UserBlocked {
		t.Fatalf("portal after unblock = %#v, %v", fresh, err)
	}
	waitForNotice("XMPP block entry removed for account me@example.com: peer@example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "after-unblock", RawID: "raw-after-unblock", Body: "back", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := countMessages(portal.MXID); got != beforeMessages+1 {
		t.Fatalf("post-unblock messages = %d, want %d", got, beforeMessages+1)
	}
	var bodies []string
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage || evt.RoomID != portal.MXID {
			continue
		}
		var content event.MessageEventContent
		_ = json.Unmarshal(evt.Content, &content)
		bodies = append(bodies, content.Body)
	}
	foundBack := false
	for _, body := range bodies {
		if body == "back" {
			foundBack = true
		}
	}
	if !foundBack {
		t.Fatalf("post-unblock message not delivered; bodies=%v", bodies)
	}

	// Simulate a block entry arriving from the engine's persisted state (a
	// server push or reconnect reconciliation) and verify both Matrix state
	// and the bot notice follow it.
	beforeExternalNotice := len(noticeBodies())
	if err := client.getEngine().SetBlocked(tb.ctx, peer, true); err != nil {
		t.Fatal(err)
	}
	waitBlocked := func(want bool) {
		t.Helper()
		key := portalKey(client.UserLogin.ID, chat)
		deadline := time.Now().Add(2 * time.Second)
		for {
			stored, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, key)
			if err == nil && stored.UserBlocked == want {
				// Fetching through the bridge after the database update returns
				// the completed cached value without racing the event worker.
				if _, err := tb.bridge.GetPortalByKey(tb.ctx, key); err != nil {
					t.Fatal(err)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("portal UserBlocked did not become %v: %#v, %v", want, stored, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitBlocked(true)
	// External pushes are delivered off the engine loop; wait for the notice
	// before triggering the inverse change so the assertions are unambiguous.
	waitForNoticeCount := beforeExternalNotice + 1
	deadline := time.Now().Add(2 * time.Second)
	for len(noticeBodies()) < waitForNoticeCount && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(noticeBodies()) < waitForNoticeCount {
		t.Fatalf("external block notice not sent; notices=%v", noticeBodies())
	}
	if err := client.getEngine().SetBlocked(tb.ctx, peer, false); err != nil {
		t.Fatal(err)
	}
	waitBlocked(false)
	deadline = time.Now().Add(2 * time.Second)
	for len(noticeBodies()) < waitForNoticeCount+1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(noticeBodies()) < waitForNoticeCount+1 {
		t.Fatalf("external unblock notice not sent; notices=%v", noticeBodies())
	}

	dmCaps := client.GetCapabilities(tb.ctx, portal)
	if !dmCaps.BlockUser || dmCaps.MessageRequest == nil || dmCaps.MessageRequest.AcceptWithMessage != event.CapLevelPartialSupport {
		t.Fatalf("DM block/message-request capabilities = %#v", dmCaps)
	}
	group := identity.MustParseJID("room@conference.example.org")
	groupPortal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(group)))
	if err != nil {
		t.Fatal(err)
	}
	groupCaps := client.GetCapabilities(tb.ctx, groupPortal)
	if groupCaps.BlockUser || groupCaps.MessageRequest != nil {
		t.Fatalf("group portal advertised direct-only capabilities: %#v", groupCaps)
	}
}

func TestBridgeMatrixControlsQueueTypedOutboundEvents(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	target := &database.Message{ID: "msg1", Metadata: &MessageMetadata{RemoteID: "remote-m1"}}
	nextQueued := func() messaging.Event {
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

	edit := &bridgev2.MatrixEdit{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: "$edit:test"}, Portal: portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "new text"},
		},
		EditTarget: target,
	}
	if err := client.HandleMatrixEdit(tb.ctx, edit); err != nil {
		t.Fatalf("HandleMatrixEdit: %v", err)
	}
	ev := nextQueued()
	if ev.Kind != messaging.EventEdit || ev.Replaces != "remote-m1" || ev.Body != "new text" {
		t.Fatalf("queued edit = %#v", ev)
	}

	remove := &bridgev2.MatrixMessageRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event: &event.Event{ID: "$remove:test"}, Portal: portal,
			Content: &event.RedactionEventContent{},
		},
		TargetMessage: target,
	}
	if err := client.HandleMatrixMessageRemove(tb.ctx, remove); err != nil {
		t.Fatalf("HandleMatrixMessageRemove: %v", err)
	}
	ev = nextQueued()
	if ev.Kind != messaging.EventRetraction || ev.Retracts != "remote-m1" {
		t.Fatalf("queued retraction = %#v", ev)
	}

	reaction := &bridgev2.MatrixReaction{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{
			Event: &event.Event{ID: "$reaction:test"}, Portal: portal,
			Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: "👍"}},
		},
		TargetMessage: target,
	}
	pre, err := client.PreHandleMatrixReaction(tb.ctx, reaction)
	if err != nil {
		t.Fatal(err)
	}
	reaction.PreHandleResp = &pre
	if _, err := client.HandleMatrixReaction(tb.ctx, reaction); err != nil {
		t.Fatalf("HandleMatrixReaction: %v", err)
	}
	ev = nextQueued()
	if ev.Kind != messaging.EventReactions || ev.ReactsTo != "remote-m1" || len(ev.Reactions) != 1 || ev.Reactions[0] != "👍" {
		t.Fatalf("queued reaction = %#v", ev)
	}

	if err := client.HandleMatrixReadReceipt(tb.ctx, &bridgev2.MatrixReadReceipt{
		Portal: portal, EventID: "$read:test", ExactMessage: target, ReadUpTo: time.Now(),
	}); err != nil {
		t.Fatalf("HandleMatrixReadReceipt: %v", err)
	}
	ev = nextQueued()
	if ev.Kind != messaging.EventReadMarker || ev.ReceiptFor != "remote-m1" {
		t.Fatalf("queued read marker = %#v", ev)
	}

	if err := client.HandleMatrixTyping(tb.ctx, &bridgev2.MatrixTyping{Portal: portal, IsTyping: true}); err != nil {
		t.Fatalf("HandleMatrixTyping: %v", err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 {
		t.Fatalf("typing entered the durable outbox: %d job(s)", len(jobs))
	}

	room := identity.MustParseJID("room@conference.example.org")
	group, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	handled, err := client.HandleMatrixRoomTopic(tb.ctx, &bridgev2.MatrixRoomTopic{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.TopicEventContent]{
			Event: &event.Event{ID: "$topic:test"}, Portal: group,
			Content: &event.TopicEventContent{Topic: "New topic"},
		},
	})
	if err != nil || !handled {
		t.Fatalf("HandleMatrixRoomTopic = %v, %v", handled, err)
	}
	ev = nextQueued()
	if ev.Kind != messaging.EventSubject || ev.Body != "New topic" {
		t.Fatalf("queued topic = %#v", ev)
	}
	handled, err = client.HandleMatrixRoomTopic(tb.ctx, &bridgev2.MatrixRoomTopic{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.TopicEventContent]{
			Event: &event.Event{ID: "$topic-dm:test"}, Portal: portal,
			Content: &event.TopicEventContent{Topic: "ignored"},
		},
	})
	if err != nil || handled {
		t.Fatalf("topic on DM = %v, %v; want unhandled", handled, err)
	}
}

func TestEncryptedSessionStoreRoundTripTamperAndDelete(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	store := &encryptedSessionStore{main: tb.connector}
	account := identity.MustParseJID("me@example.com")
	other := identity.MustParseJID("other@example.com")
	expiry := time.Now().UTC().Add(10 * time.Minute).Truncate(time.Second)
	queued := xmppwire.New(xmppwire.NSClient, "message").SetAttr("to", "peer@example.org").SetAttr("type", "chat")
	queued.Add(xmppwire.WithText(xmppwire.NSClient, "body", "unacknowledged-secret-body"))
	original := xmppconn.ResumableSession{
		StreamID: "secret-stream-id", Account: account.String(), Server: account.Domain,
		Resource: "phone", Inbound: 7, Sent: 1,
		Unacked:   []xmppconn.ResumableStanza{{Seq: 1, Stanza: queued}},
		ExpiresAt: expiry, Lifetime: 10 * time.Minute,
	}
	if err := store.SaveResumableSession(tb.ctx, account, original); err != nil {
		t.Fatal(err)
	}
	sealed, storedExpiry, err := tb.connector.Store.LoadStreamSession(tb.ctx, account.String(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if sealed == "" || strings.Contains(sealed, "secret-stream-id") || strings.Contains(sealed, "unacknowledged-secret-body") {
		t.Fatalf("stream session was not encrypted at rest: %q", sealed)
	}
	if storedExpiry.Unix() != expiry.Unix() {
		t.Fatalf("stored expiry = %v, want %v", storedExpiry, expiry)
	}
	loaded, err := store.LoadResumableSession(tb.ctx, account)
	if err != nil || loaded == nil {
		t.Fatalf("LoadResumableSession = %#v, %v", loaded, err)
	}
	if loaded.StreamID != original.StreamID || loaded.Inbound != original.Inbound || loaded.Resource != original.Resource ||
		loaded.Sent != 1 || len(loaded.Unacked) != 1 || loaded.Unacked[0].Seq != 1 ||
		loaded.Unacked[0].Stanza == nil || loaded.Unacked[0].Stanza.Child(xmppwire.NSClient, "body") == nil {
		t.Fatalf("loaded session = %#v, want %#v", loaded, original)
	}
	if loaded.ExpiresAt.Unix() != expiry.Unix() {
		t.Fatalf("loaded expiry = %v, want %v", loaded.ExpiresAt, expiry)
	}
	if otherSession, err := store.LoadResumableSession(tb.ctx, other); err != nil || otherSession != nil {
		t.Fatalf("other account loaded session = %#v, %v", otherSession, err)
	}

	// Copy one account's sealed value under another account: AAD must reject it
	// and the unusable row must be removed rather than retried forever.
	if err := tb.connector.Store.SaveStreamSession(tb.ctx, other.String(), sealed, expiry); err != nil {
		t.Fatal(err)
	}
	if session, err := store.LoadResumableSession(tb.ctx, other); err == nil || session != nil {
		t.Fatalf("cross-account session was accepted: %#v, %v", session, err)
	}
	if raw, _, _ := tb.connector.Store.LoadStreamSession(tb.ctx, other.String(), time.Now().UTC()); raw != "" {
		t.Fatal("undecryptable session row was not deleted")
	}

	// A validly authenticated but malformed payload is also discarded.
	badPayload, err := tb.connector.box.Seal([]byte("not-json"), store.aad(account))
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.SaveStreamSession(tb.ctx, account.String(), badPayload, expiry); err != nil {
		t.Fatal(err)
	}
	if session, err := store.LoadResumableSession(tb.ctx, account); err == nil || session != nil {
		t.Fatalf("malformed stored session was accepted: %#v, %v", session, err)
	}
	if err := store.DeleteResumableSession(tb.ctx, account); err != nil {
		t.Fatal(err)
	}
	if raw, _, _ := tb.connector.Store.LoadStreamSession(tb.ctx, account.String(), time.Now().UTC()); raw != "" {
		t.Fatal("DeleteResumableSession left the row behind")
	}

	noKey := &encryptedSessionStore{main: &Connector{Store: tb.connector.Store}}
	if err := noKey.SaveResumableSession(tb.ctx, account, original); err == nil {
		t.Fatal("SaveResumableSession worked without an encryption key")
	}
	if err := store.SaveResumableSession(tb.ctx, account, original); err != nil {
		t.Fatal(err)
	}
	if _, err := noKey.LoadResumableSession(tb.ctx, account); err == nil {
		t.Fatal("LoadResumableSession ignored a missing encryption key")
	}
}

func TestLoadUserLoginHandlesCredentialsAndNeverNeedsNetwork(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	account := identity.MustParseJID("me@example.com")

	// Wrong login ID shape is rejected during loading.
	if _, err := user.NewLogin(tb.ctx, &database.UserLogin{ID: "not-a-jid"}, nil); err == nil {
		t.Fatal("invalid login ID was accepted")
	}

	// Missing credentials leave an unauthenticated client instead of failing or
	// initiating network activity.
	ul, err := user.NewLogin(tb.ctx, &database.UserLogin{ID: "nopass@example.com", RemoteName: "nopass@example.com"}, nil)
	if err != nil {
		t.Fatalf("NewLogin without credentials failed: %v", err)
	}
	client := ul.Client.(*XMPPClient)
	if client.IsLoggedIn() || client.getEngine() != nil {
		t.Fatalf("login without credentials is active: loggedIn=%v engine=%v", client.IsLoggedIn(), client.getEngine())
	}
	client.Connect(tb.ctx)
	client.Disconnect()

	// A credential encrypted for another account must not decrypt.
	wrongAAD, err := tb.connector.box.Seal([]byte("secret"), loginAAD(identity.MustParseJID("other@example.com")))
	if err != nil {
		t.Fatal(err)
	}
	ul, err = user.NewLogin(tb.ctx, &database.UserLogin{
		ID: "wrong@example.com", RemoteName: "wrong@example.com",
		Metadata: &UserLoginMetadata{Password: wrongAAD},
	}, nil)
	if err != nil {
		t.Fatalf("NewLogin with undecryptable credentials failed: %v", err)
	}
	if ul.Client.(*XMPPClient).IsLoggedIn() {
		t.Fatal("client with cross-account ciphertext was marked logged in")
	}

	// A valid credential decrypts, preserves a valid nickname and falls back to
	// the localpart for an invalid one.
	sealed, err := tb.connector.box.Seal([]byte("secret"), loginAAD(account))
	if err != nil {
		t.Fatal(err)
	}
	ul, err = user.NewLogin(tb.ctx, &database.UserLogin{
		ID: networkid.UserLoginID(identity.AccountID(account)), RemoteName: account.String(),
		Metadata: &UserLoginMetadata{Password: sealed, MUCNick: "Alice"},
	}, nil)
	if err != nil {
		t.Fatalf("NewLogin with valid credentials failed: %v", err)
	}
	client = ul.Client.(*XMPPClient)
	if !client.IsLoggedIn() || client.getEngine() == nil || client.MUCNick != "Alice" {
		t.Fatalf("loaded client: loggedIn=%v engine=%v nick=%q", client.IsLoggedIn(), client.getEngine() != nil, client.MUCNick)
	}

	account2 := identity.MustParseJID("second@example.com")
	sealed2, err := tb.connector.box.Seal([]byte("secret"), loginAAD(account2))
	if err != nil {
		t.Fatal(err)
	}
	ul, err = user.NewLogin(tb.ctx, &database.UserLogin{
		ID: networkid.UserLoginID(identity.AccountID(account2)), RemoteName: account2.String(),
		Metadata: &UserLoginMetadata{Password: sealed2, MUCNick: "bad nick"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := ul.Client.(*XMPPClient).MUCNick; got != "second" {
		t.Fatalf("invalid stored MUC nick did not fall back to localpart: %q", got)
	}
}

func TestLogoutRemotePurgesOnlyTheAccountAndEndsSessionState(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	other := identity.MustParseJID("other@example.com")
	now := time.Now().UTC()
	if err := tb.connector.Store.PutMUC(tb.ctx, client.Account, reliability.MUCSubscription{
		Room: identity.MustParseJID("room@conference.example.org"), Nick: "me",
	}); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.PutMUC(tb.ctx, other, reliability.MUCSubscription{
		Room: identity.MustParseJID("other@conference.example.org"), Nick: "other",
	}); err != nil {
		t.Fatal(err)
	}
	sessionStore := &encryptedSessionStore{main: tb.connector}
	if err := sessionStore.SaveResumableSession(tb.ctx, client.Account, xmppconn.ResumableSession{
		StreamID: "s1", Account: client.Account.String(), ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	client.LogoutRemote(tb.ctx)
	if client.IsLoggedIn() {
		t.Fatal("client remained logged in after LogoutRemote")
	}
	if mucs, err := tb.connector.Store.ListMUCs(tb.ctx, client.Account); err != nil || len(mucs) != 0 {
		t.Fatalf("account MUCs after logout = %#v, %v", mucs, err)
	}
	if mucs, err := tb.connector.Store.ListMUCs(tb.ctx, other); err != nil || len(mucs) != 1 {
		t.Fatalf("other account MUCs after logout = %#v, %v", mucs, err)
	}
	if session, err := sessionStore.LoadResumableSession(tb.ctx, client.Account); err != nil || session != nil {
		t.Fatalf("resumable session after logout = %#v, %v", session, err)
	}
}

func TestPasswordLoginPersistsEncryptedLoginAndStartsConnection(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	var probedAccount, probedPassword string
	tb.connector.probeXMPPFunc = func(_ context.Context, account, password string) error {
		probedAccount, probedPassword = account, password
		return nil
	}
	var started *XMPPClient
	tb.connector.connectLogin = func(client *XMPPClient) { started = client }

	if _, err := tb.connector.CreateLogin(tb.ctx, user, "unknown"); !errors.Is(err, bridgev2.ErrInvalidLoginFlowID) {
		t.Fatalf("unknown flow error = %v", err)
	}
	flow, err := tb.connector.CreateLogin(tb.ctx, user, loginFlowPassword)
	if err != nil {
		t.Fatal(err)
	}
	submitter, ok := flow.(bridgev2.LoginProcessUserInput)
	if !ok {
		t.Fatalf("login flow %T does not accept user input", flow)
	}
	start, err := flow.Start(tb.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if start.Type != bridgev2.LoginStepTypeUserInput || start.StepID != loginStepIDPassword || start.UserInputParams == nil {
		t.Fatalf("start step = %#v", start)
	}
	var nickField *bridgev2.LoginInputDataField
	for i := range start.UserInputParams.Fields {
		if start.UserInputParams.Fields[i].ID == "muc_nick" {
			nickField = &start.UserInputParams.Fields[i]
		}
	}
	if nickField == nil || nickField.Optional || nickField.Validate == nil {
		t.Fatalf("nickname field = %#v, want required field with validator", nickField)
	}
	if got, err := nickField.Validate(" - "); err != nil || got != "-" {
		t.Fatalf("nickname field dash validation = %q, %v", got, err)
	}
	if _, err := nickField.Validate("   "); err == nil {
		t.Fatal("nickname field accepted blank input")
	}
	if _, err := nickField.Validate("bad nick"); err == nil {
		t.Fatal("nickname field accepted internal whitespace")
	}
	flow.Cancel()

	input := map[string]string{"jid": " Me@Example.com ", "password": "login-secret", "muc_nick": " Alice "}
	complete, err := submitter.SubmitUserInput(tb.ctx, input)
	if err != nil {
		t.Fatalf("SubmitUserInput failed: %v", err)
	}
	if input["password"] != "" {
		t.Fatal("password was not cleared from the request input")
	}
	if probedAccount != "me@example.com" || probedPassword != "login-secret" {
		t.Fatalf("probe got account=%q password=%q", probedAccount, probedPassword)
	}
	if complete.Type != bridgev2.LoginStepTypeComplete || complete.CompleteParams == nil || complete.CompleteParams.UserLogin == nil {
		t.Fatalf("complete step = %#v", complete)
	}
	if started == nil || started != complete.CompleteParams.UserLogin.Client {
		t.Fatal("successful login did not start the new XMPP client")
	}
	meta, ok := complete.CompleteParams.UserLogin.Metadata.(*UserLoginMetadata)
	if !ok || meta.Password == "" || strings.Contains(meta.Password, "login-secret") {
		t.Fatalf("stored credentials = %#v", complete.CompleteParams.UserLogin.Metadata)
	}
	account := identity.MustParseJID("me@example.com")
	plain, err := tb.connector.box.Open(meta.Password, loginAAD(account))
	if err != nil || string(plain) != "login-secret" {
		t.Fatalf("decrypted login password = %q, %v", plain, err)
	}
	if meta.MUCNick != "Alice" {
		t.Fatalf("normalized MUC nick = %q", meta.MUCNick)
	}
	if rooms := tb.matrix.snapshotCreatedRooms(); len(rooms) != 0 {
		t.Fatalf("disabled personal spaces still created %d rooms", len(rooms))
	}
}

func passwordLoginForTest(tb *testBridge, mxid id.UserID, account, password, nick string) (*bridgev2.LoginStep, error) {
	tb.t.Helper()
	tb.connector.probeXMPPFunc = func(context.Context, string, string) error { return nil }
	tb.connector.connectLogin = func(*XMPPClient) {}
	user, err := tb.bridge.GetUserByMXID(tb.ctx, mxid)
	if err != nil {
		return nil, err
	}
	flow, err := tb.connector.CreateLogin(tb.ctx, user, loginFlowPassword)
	if err != nil {
		return nil, err
	}
	if _, err := flow.Start(tb.ctx); err != nil {
		return nil, err
	}
	submitter, ok := flow.(bridgev2.LoginProcessUserInput)
	if !ok {
		tb.t.Fatalf("login flow %T does not accept user input", flow)
	}
	return submitter.SubmitUserInput(tb.ctx, map[string]string{
		"jid": account, "password": password, "muc_nick": nick,
	})
}

func TestPasswordLoginCreatesPersonalSpaceWhenEnabled(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	complete, err := passwordLoginForTest(tb, "@alice:test", "kalle@arkon.space", "secret", "-")
	if err != nil {
		t.Fatalf("password login failed: %v", err)
	}
	if complete == nil || complete.CompleteParams == nil || complete.CompleteParams.UserLogin == nil {
		t.Fatalf("incomplete login step: %#v", complete)
	}
	login := complete.CompleteParams.UserLogin
	if login.SpaceRoom == "" {
		t.Fatal("login did not persist a personal filtering space")
	}
	rooms := tb.matrix.snapshotCreatedRooms()
	if len(rooms) != 1 {
		t.Fatalf("login created %d rooms, want 1", len(rooms))
	}
	req := rooms[0]
	if req.Visibility != "private" {
		t.Fatalf("space visibility = %q, want private", req.Visibility)
	}
	if req.Name != "XMPP (kalle@arkon.space)" {
		t.Fatalf("space name = %q", req.Name)
	}
	if req.CreationContent["type"] != event.RoomTypeSpace {
		t.Fatalf("created room type = %#v, want %q", req.CreationContent["type"], event.RoomTypeSpace)
	}
	if req.BeeperLocalRoomID == "" {
		t.Fatal("space has no deterministic room ID")
	}
	invited := false
	for _, userID := range req.Invite {
		if userID == "@alice:test" {
			invited = true
			break
		}
	}
	if !invited {
		t.Fatalf("space invite list %v does not contain the login owner", req.Invite)
	}
	icon := tb.connector.networkIcon.get()
	if !validNetworkIcon(icon) {
		t.Fatalf("connector network icon was not uploaded: %q", icon)
	}
	avatarFound := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != login.SpaceRoom || evt.Type != event.StateRoomAvatar || evt.StateKey != "" {
			continue
		}
		var content event.RoomAvatarEventContent
		if err := json.Unmarshal(evt.Content, &content); err != nil {
			t.Fatalf("decode space avatar event: %v", err)
		}
		if content.URL == icon {
			avatarFound = true
			break
		}
	}
	if !avatarFound {
		t.Fatalf("personal space %s did not receive uploaded network icon %q", login.SpaceRoom, icon)
	}

	again, err := passwordLoginForTest(tb, "@alice:test", "kalle@arkon.space", "secret", "-")
	if err != nil {
		t.Fatalf("second login failed: %v", err)
	}
	if again.CompleteParams.UserLogin.SpaceRoom != login.SpaceRoom {
		t.Fatalf("second login changed space room: got %q want %q",
			again.CompleteParams.UserLogin.SpaceRoom, login.SpaceRoom)
	}
	if got := len(tb.matrix.snapshotCreatedRooms()); got != 1 {
		t.Fatalf("second login created another room: total %d", got)
	}
}

func TestPersonalSpaceCreationFailureDoesNotFailLogin(t *testing.T) {
	parallelTest(t)
	tb := newTestBridgeWithOptions(t, nil, func(cfg *bridgeconfig.BridgeConfig) {
		cfg.PersonalFilteringSpaces = true
	})
	tb.matrix.setCreateRoomError(errors.New("homeserver unavailable"))
	complete, err := passwordLoginForTest(tb, "@alice:test", "kalle@arkon.space", "secret", "-")
	if err != nil {
		t.Fatalf("space creation failure rejected the login: %v", err)
	}
	if complete == nil || complete.CompleteParams == nil || complete.CompleteParams.UserLogin == nil {
		t.Fatalf("incomplete login step: %#v", complete)
	}
	if complete.CompleteParams.UserLogin.SpaceRoom != "" {
		t.Fatalf("failed space creation persisted room ID %q", complete.CompleteParams.UserLogin.SpaceRoom)
	}
	if got := len(tb.matrix.snapshotCreatedRooms()); got != 1 {
		t.Fatalf("space creation attempts = %d, want 1", got)
	}
}

func TestLoginCommandNicknameSentinelFlow(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	tb.bridge.Commands = commands.NewProcessor(tb.bridge)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	user.Permissions = bridgeconfig.PermissionLevelUser
	user.ManagementRoom = "!management:test"

	var probedAccount, probedPassword string
	tb.connector.probeXMPPFunc = func(_ context.Context, account, password string) error {
		probedAccount, probedPassword = account, password
		return nil
	}
	started := false
	tb.connector.connectLogin = func(*XMPPClient) { started = true }

	eventCounter := 0
	send := func(message string) {
		t.Helper()
		eventCounter++
		tb.bridge.Commands.Handle(
			tb.ctx,
			"!management:test",
			id.EventID(fmt.Sprintf("$login%d:test", eventCounter)),
			user,
			message,
			"",
		)
	}
	notices := func() []string {
		var bodies []string
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type != event.EventMessage {
				continue
			}
			var content event.MessageEventContent
			if err := json.Unmarshal(evt.Content, &content); err != nil {
				t.Fatalf("decode bot notice %s: %v", evt.Content, err)
			}
			bodies = append(bodies, content.Body)
		}
		return bodies
	}
	lastNotice := func() string {
		t.Helper()
		bodies := notices()
		if len(bodies) == 0 {
			t.Fatal("bridge bot sent no notice")
		}
		return bodies[len(bodies)-1]
	}

	send("login")
	if got := lastNotice(); !strings.Contains(got, "Please enter your XMPP address") {
		t.Fatalf("initial login prompt = %q", got)
	}

	send("kalle@arkon.space")
	nickPrompt := lastNotice()
	if !strings.Contains(nickPrompt, "Group chat nickname") ||
		!strings.Contains(nickPrompt, "Enter `-` to use the JID localpart.") ||
		strings.Contains(strings.ToLower(nickPrompt), "skip") {
		t.Fatalf("nickname prompt = %q", nickPrompt)
	}

	send("bad nick")
	if got := lastNotice(); !strings.Contains(got, "Invalid value:") {
		t.Fatalf("invalid nickname reply = %q", got)
	}

	send("-")
	if got := lastNotice(); !strings.Contains(got, "Please enter your Password") {
		t.Fatalf("password prompt after dash = %q", got)
	}

	send("secret")
	for _, notice := range notices() {
		if strings.Contains(notice, "Unknown command") {
			t.Fatalf("login flow produced unknown-command reply: %q", notice)
		}
	}
	if got := lastNotice(); !strings.Contains(got, "XMPP account connected: kalle@arkon.space") {
		t.Fatalf("completion notice = %q", got)
	}
	if probedAccount != "kalle@arkon.space" || probedPassword != "secret" {
		t.Fatalf("probe got account=%q password=%q", probedAccount, probedPassword)
	}
	if !started {
		t.Fatal("successful login did not start the new XMPP client")
	}
	login, err := tb.bridge.GetExistingUserLoginByID(tb.ctx, networkid.UserLoginID("kalle@arkon.space"))
	if err != nil {
		t.Fatal(err)
	}
	if login == nil {
		t.Fatal("successful login was not saved")
	}
	meta, ok := login.Metadata.(*UserLoginMetadata)
	if !ok || meta.MUCNick != "kalle" {
		t.Fatalf("stored MUC nick = %#v, want default localpart", login.Metadata)
	}
}

func TestPasswordLoginProbeFailureIsSanitizedAndDoesNotSaveLogin(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	tb.connector.probeXMPPFunc = func(context.Context, string, string) error {
		return errors.New("server echoed secret-password from alice@example.com")
	}
	flow, err := tb.connector.CreateLogin(tb.ctx, user, loginFlowPassword)
	if err != nil {
		t.Fatal(err)
	}
	submitter, ok := flow.(bridgev2.LoginProcessUserInput)
	if !ok {
		t.Fatal("login flow does not accept user input")
	}
	_, err = submitter.SubmitUserInput(tb.ctx, map[string]string{
		"jid": "alice@example.com", "password": "secret-password", "muc_nick": "-",
	})
	if err == nil {
		t.Fatal("failed authentication probe accepted the login")
	}
	if strings.Contains(err.Error(), "secret-password") || !strings.Contains(err.Error(), "XMPP authentication failed") {
		t.Fatalf("login error was not sanitized: %v", err)
	}
	login, err := tb.bridge.GetExistingUserLoginByID(tb.ctx, networkid.UserLoginID("alice@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if login != nil {
		t.Fatal("failed login probe saved a user login")
	}
}

func TestPasswordLoginRejectsInvalidInputBeforeProbe(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	probeCalls := 0
	tb.connector.probeXMPPFunc = func(context.Context, string, string) error {
		probeCalls++
		return nil
	}
	flow, err := tb.connector.CreateLogin(tb.ctx, user, loginFlowPassword)
	if err != nil {
		t.Fatal(err)
	}
	submitter, ok := flow.(bridgev2.LoginProcessUserInput)
	if !ok {
		t.Fatal("login flow does not accept user input")
	}
	for _, input := range []map[string]string{
		{},
		{"jid": "alice@example.com", "password": "secret"},
		{"jid": "alice@example.com", "password": "", "muc_nick": "-"},
		{"jid": "alice@example.com/resource", "password": "secret", "muc_nick": "-"},
		{"jid": "alice@example.com", "password": strings.Repeat("x", 4097), "muc_nick": "-"},
		{"jid": "alice@example.com", "password": "secret", "muc_nick": ""},
		{"jid": "alice@example.com", "password": "secret", "muc_nick": "   "},
		{"jid": "alice@example.com", "password": "secret", "muc_nick": "bad nick"},
		{"jid": "alice@example.com", "password": "secret", "muc_nick": "bad/nick"},
		{"jid": "alice@example.com", "password": "secret", "muc_nick": strings.Repeat("x", 65)},
	} {
		if _, err := submitter.SubmitUserInput(tb.ctx, input); err == nil {
			t.Fatalf("invalid input %v was accepted", input)
		}
	}
	if probeCalls != 0 {
		t.Fatalf("probe called %d times for invalid input", probeCalls)
	}

	tb.connector.box = nil
	if _, err := submitter.SubmitUserInput(tb.ctx, map[string]string{
		"jid": "alice@example.com", "password": "secret", "muc_nick": "-",
	}); err == nil {
		t.Fatal("login succeeded without credential encryption")
	}
	if probeCalls != 0 {
		t.Fatalf("probe called %d times without credential encryption", probeCalls)
	}
}

func requireChatMember(t *testing.T, info *bridgev2.ChatInfo, sender networkid.UserID, wantSelf bool, wantLogin networkid.UserLoginID) bridgev2.ChatMember {
	t.Helper()
	if info == nil || info.Members == nil {
		t.Fatalf("chat info has no member list: %#v", info)
	}
	member, ok := info.Members.MemberMap[sender]
	if !ok {
		t.Fatalf("member %q missing from %#v", sender, info.Members.MemberMap)
	}
	if member.IsFromMe != wantSelf {
		t.Fatalf("member %q IsFromMe = %v, want %v", sender, member.IsFromMe, wantSelf)
	}
	if wantSelf && member.SenderLogin != wantLogin {
		t.Fatalf("member %q SenderLogin = %q, want %q", sender, member.SenderLogin, wantLogin)
	}
	if member.Membership != event.MembershipJoin {
		t.Fatalf("member %q membership = %q, want join", sender, member.Membership)
	}
	return member
}

func requireDirectOwnerMember(t *testing.T, info *bridgev2.ChatInfo, wantLogin networkid.UserLoginID) bridgev2.ChatMember {
	t.Helper()
	if info == nil || info.Members == nil {
		t.Fatalf("chat info has no member list: %#v", info)
	}
	var found *bridgev2.ChatMember
	for _, member := range info.Members.MemberMap {
		if !member.IsFromMe {
			continue
		}
		if found != nil {
			t.Fatalf("multiple owner members in direct chat: %#v", info.Members.MemberMap)
		}
		copied := member
		found = &copied
	}
	if found == nil || found.Sender != "" || found.SenderLogin != wantLogin || found.Membership != event.MembershipJoin {
		t.Fatalf("direct owner member = %#v, members = %#v", found, info.Members.MemberMap)
	}
	for _, member := range info.Members.MemberMap {
		if member.Sender != "" && member.IsFromMe {
			t.Fatalf("direct chat owner used ghost sender: %#v", member)
		}
	}
	return *found
}

func TestBridgeIdentityChatAndCapabilityViews(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	dm, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	info, err := client.GetChatInfo(tb.ctx, dm)
	if err != nil || info.Name == nil || *info.Name != "peer@example.org" || info.Type == nil || *info.Type != database.RoomTypeDM {
		t.Fatalf("DM chat info = %#v, %v", info, err)
	}
	if info.Members == nil || len(info.Members.MemberMap) != 2 {
		t.Fatalf("DM members = %#v", info.Members)
	}
	requireDirectOwnerMember(t, info, client.UserLogin.ID)
	requireChatMember(t, info, networkid.UserID(identity.UserID(peer)), false, "")
	if _, ok := info.Members.MemberMap[client.GetUserID()]; ok {
		t.Fatalf("DM included own XMPP ghost: %#v", info.Members)
	}

	pmChat := messaging.PrivateChat(identity.MustParseJID("room@conference.example.org"), "occupant")
	pmPortal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, pmChat))
	if err != nil {
		t.Fatal(err)
	}
	pmInfo, err := client.GetChatInfo(tb.ctx, pmPortal)
	if err != nil {
		t.Fatalf("MUC PM chat info failed: %v", err)
	}
	if pmInfo.Members == nil || len(pmInfo.Members.MemberMap) != 2 {
		t.Fatalf("MUC PM members = %#v", pmInfo.Members)
	}
	requireDirectOwnerMember(t, pmInfo, client.UserLogin.ID)
	requireChatMember(t, pmInfo, networkid.UserID(mucPMGhostID(pmChat)), false, "")
	if _, ok := pmInfo.Members.MemberMap[client.GetUserID()]; ok {
		t.Fatalf("MUC PM included own XMPP ghost: %#v", pmInfo.Members)
	}

	dmCaps := client.GetCapabilities(tb.ctx, dm)
	if dmCaps.DeleteChat || dmCaps.Edit != event.CapLevelFullySupported || dmCaps.Reaction != event.CapLevelFullySupported {
		t.Fatalf("DM capabilities = %#v", dmCaps)
	}
	room := identity.MustParseJID("room@conference.example.org")
	group, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	groupCaps := client.GetCapabilities(tb.ctx, group)
	if !groupCaps.DeleteChat {
		t.Fatalf("group DeleteChat capability = %v", groupCaps.DeleteChat)
	}
	if client.GetCapabilities(tb.ctx, nil).DeleteChat {
		t.Fatal("nil portal advertised DeleteChat")
	}
	groupInfo, err := client.GetChatInfo(tb.ctx, group)
	if err != nil || groupInfo.Name == nil || *groupInfo.Name != "room" {
		t.Fatalf("group chat info = %#v, %v", groupInfo, err)
	}
	if groupInfo.Members == nil || len(groupInfo.Members.MemberMap) != 1 {
		t.Fatalf("empty group members = %#v", groupInfo.Members)
	}
	requireChatMember(t, groupInfo, client.GetUserID(), true, client.UserLogin.ID)

	for ghostID, wantName := range map[string]string{
		identity.UserID(identity.MustParseJID("bob@example.org")): "bob",
		"muc:room@conference.example.org/occupant%20name":         "occupant name",
		"mucpm:room@conference.example.org/occupant%20name":       "occupant name",
	} {
		info, err := client.GetUserInfo(tb.ctx, &bridgev2.Ghost{Ghost: &database.Ghost{ID: networkid.UserID(ghostID)}})
		if err != nil || info.Name == nil || *info.Name != wantName {
			t.Fatalf("user info for %q = %#v, %v", ghostID, info, err)
		}
	}
	for _, bad := range []string{"unknown:id", "xmpp:not a jid", "muc:missing-occupant"} {
		if _, err := client.GetUserInfo(tb.ctx, &bridgev2.Ghost{Ghost: &database.Ghost{ID: networkid.UserID(bad)}}); err == nil {
			t.Fatalf("invalid ghost ID %q was accepted", bad)
		}
	}
	if !client.IsThisUser(tb.ctx, networkid.UserID(identity.UserID(client.Account))) || client.IsThisUser(tb.ctx, "xmpp:someone@example.org") {
		t.Fatal("IsThisUser does not match the account identity")
	}
}

func TestBridgeResolveIdentifierCreatesAccountScopedPortal(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	resp, err := client.ResolveIdentifier(tb.ctx, "Bob@Example.org", false)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Chat != nil || resp.UserID != networkid.UserID(identity.UserID(identity.MustParseJID("bob@example.org"))) || resp.Ghost == nil {
		t.Fatalf("resolve without chat = %#v", resp)
	}
	resp, err = client.ResolveIdentifier(tb.ctx, "Bob@Example.org", true)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Chat == nil || resp.Chat.PortalKey.Receiver != client.UserLogin.ID || resp.Chat.PortalKey.ID != "dm:bob@example.org" {
		t.Fatalf("resolve with chat = %#v", resp)
	}
	if resp.Chat.PortalInfo == nil || resp.Chat.PortalInfo.MessageRequest == nil || *resp.Chat.PortalInfo.MessageRequest {
		t.Fatalf("explicit chat portal info should not be a message request: %#v", resp.Chat.PortalInfo)
	}
	if resp.Chat.PortalInfo.Members == nil || len(resp.Chat.PortalInfo.Members.MemberMap) != 2 {
		t.Fatalf("resolved chat members = %#v", resp.Chat.PortalInfo.Members)
	}
	requireDirectOwnerMember(t, resp.Chat.PortalInfo, client.UserLogin.ID)
	requireChatMember(t, resp.Chat.PortalInfo, resp.UserID, false, "")
	if _, ok := resp.Chat.PortalInfo.Members.MemberMap[client.GetUserID()]; ok {
		t.Fatalf("resolved chat included own XMPP ghost: %#v", resp.Chat.PortalInfo.Members)
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, resp.Chat.PortalKey)
	if err != nil || portal == nil || portal.OtherUserID != resp.UserID {
		t.Fatalf("saved resolved portal = %#v, %v", portal, err)
	}
	if _, err := client.ResolveIdentifier(tb.ctx, "not a jid", false); err == nil {
		t.Fatal("invalid JID was resolved")
	}
	if _, err := client.ResolveIdentifier(tb.ctx, "muc:bad", false); err == nil {
		t.Fatal("invalid MUC identifier was resolved")
	}
	if _, err := client.ResolveIdentifier(tb.ctx, "muc-new:bad", false); err == nil {
		t.Fatal("invalid new MUC identifier was resolved")
	}
}

func TestBridgeStartChatCommandInvitesOwnerToCreatedRoom(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	tb.bridge.Commands = commands.NewProcessor(tb.bridge)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	user := client.UserLogin.User
	user.Permissions = bridgeconfig.PermissionLevelUser
	user.ManagementRoom = "!management:test"

	tb.bridge.Commands.Handle(tb.ctx, "!management:test", "$start-chat:test", user, "start-chat bob@example.org", "")

	var reply string
	for _, body := range matrixEventBodies(t, tb, "!management:test") {
		if strings.Contains(body, "Created chat with") {
			reply = body
		}
	}
	if reply == "" {
		t.Fatalf("start-chat sent no creation reply: %v", matrixEventBodies(t, tb, "!management:test"))
	}
	rooms := tb.matrix.snapshotCreatedRooms()
	if len(rooms) != 1 {
		t.Fatalf("start-chat created %d Matrix rooms, want 1", len(rooms))
	}
	if !rooms[0].IsDirect {
		t.Fatal("start-chat created a room that is not marked as a DM")
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(identity.MustParseJID("bob@example.org"))))
	if err != nil || portal == nil || portal.MXID == "" {
		t.Fatalf("start-chat portal = %#v, %v", portal, err)
	}
	invited := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != portal.MXID || evt.Type != event.StateMember || id.UserID(evt.StateKey) != "@alice:test" {
			continue
		}
		var member event.MemberEventContent
		if err := json.Unmarshal(evt.Content, &member); err != nil {
			t.Fatalf("decode owner membership event: %v", err)
		}
		if member.Membership == event.MembershipInvite || member.Membership == event.MembershipJoin {
			invited = true
		}
	}
	if !invited {
		t.Fatalf("owner was not invited to created portal room %s: %#v", portal.MXID, tb.matrix.snapshotEvents())
	}
}

func TestBridgeStartChatRepairsMissingOwnerInvite(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("bob@example.org")
	key := portalKey(client.UserLogin.ID, messaging.DirectChat(peer))
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = "!existing:test"
	portal.RoomType = database.RoomTypeDM
	portal.OtherUserID = networkid.UserID(identity.UserID(peer))
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	tb.matrix.mu.Lock()
	tb.matrix.members = map[id.RoomID]map[id.UserID]*event.MemberEventContent{
		portal.MXID: {
			"@xmppbot:test": {Membership: event.MembershipJoin},
		},
	}
	tb.matrix.mu.Unlock()

	resp, err := provisionutil.ResolveIdentifier(tb.ctx, client.UserLogin, peer.String(), true)
	if err != nil {
		t.Fatalf("start-chat repair failed: %v", err)
	}
	if resp.JustCreated || resp.Portal == nil || resp.Portal.MXID != portal.MXID {
		t.Fatalf("existing portal was not reused after repair: %#v", resp)
	}
	invites := tb.matrix.snapshotInvites()
	if len(invites) != 1 || invites[0] != "@alice:test" {
		t.Fatalf("repair invitations = %v, want one invitation for @alice:test", invites)
	}
	if rooms := tb.matrix.snapshotCreatedRooms(); len(rooms) != 0 {
		t.Fatalf("repair recreated %d rooms, want 0", len(rooms))
	}
}

func TestBridgeEnsurePortalOwnerInviteIsIdempotent(t *testing.T) {
	parallelTest(t)
	for _, membership := range []event.Membership{event.MembershipInvite, event.MembershipJoin} {
		t.Run(string(membership), func(t *testing.T) {
			tb := newTestBridge(t, nil)
			client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
			portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(identity.MustParseJID("bob@example.org"))))
			if err != nil {
				t.Fatal(err)
			}
			portal.MXID = "!existing:test"
			if err := portal.Save(tb.ctx); err != nil {
				t.Fatal(err)
			}
			tb.matrix.mu.Lock()
			tb.matrix.members = map[id.RoomID]map[id.UserID]*event.MemberEventContent{
				portal.MXID: {
					client.UserLogin.UserMXID: {Membership: membership},
				},
			}
			tb.matrix.mu.Unlock()
			if err := client.ensurePortalOwnerInvited(tb.ctx, portal); err != nil {
				t.Fatalf("membership %s repair failed: %v", membership, err)
			}
			if invites := tb.matrix.snapshotInvites(); len(invites) != 0 {
				t.Fatalf("membership %s sent duplicate invitations: %v", membership, invites)
			}
		})
	}
}

func TestBridgeDeleteChatCleansOnlyThatPortal(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	chat := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	otherChat := messaging.DirectChat(identity.MustParseJID("other@example.org"))
	now := time.Now().UTC()
	for i, c := range []messaging.Chat{chat, otherChat} {
		origin := fmt.Sprintf("origin-%d", i+1)
		job := reliability.Job{
			ID: "echo-" + origin, Account: client.Account, Kind: "message", DedupKey: origin,
			Portal: c.PortalID(), State: reliability.JobQueued, CreatedAt: now, NextAttempt: now, UpdatedAt: now,
		}
		if err := tb.connector.Store.EnqueueWithEcho(tb.ctx, job, client.Account, c.PortalID(), origin); err != nil {
			t.Fatal(err)
		}
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.HandleMatrixDeleteChat(tb.ctx, nil); err != nil {
		t.Fatalf("nil delete request failed: %v", err)
	}
	if err := client.HandleMatrixDeleteChat(tb.ctx, &bridgev2.MatrixDeleteChat{Portal: portal}); err != nil {
		t.Fatalf("DM delete failed: %v", err)
	}
	if marked, err := tb.connector.Store.IsBridgeOrigin(tb.ctx, client.Account, chat.PortalID(), "origin-1"); err != nil || marked {
		t.Fatalf("deleted portal marker remains: %v, %v", marked, err)
	}
	if marked, err := tb.connector.Store.IsBridgeOrigin(tb.ctx, client.Account, otherChat.PortalID(), "origin-2"); err != nil || !marked {
		t.Fatalf("unrelated portal marker was removed: %v, %v", marked, err)
	}
	invalid := &bridgev2.Portal{Portal: &database.Portal{ID: "invalid"}}
	if err := client.HandleMatrixDeleteChat(tb.ctx, &bridgev2.MatrixDeleteChat{Portal: invalid}); err == nil {
		t.Fatal("delete with invalid portal ID succeeded")
	}
}

func TestBridgeInboundAttachmentDownloadsAndUploadsToMatrix(t *testing.T) {
	parallelTest(t)
	content := networkIconPNG
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(content)
	}))
	defer server.Close()
	tb := newTestBridge(t, func(c *Config) {
		c.AllowHTTPAttachments = true
	})
	// The test server listens on loopback; production keeps AllowPrivate off.
	// The retrieval and upload path is still the real connector implementation.
	tb.connector.fetcher = media.NewFetcher(media.FetchPolicy{AllowHTTP: true, AllowPrivate: true, MaxBytes: media.DefaultMaxFileSize, Timeout: 5 * time.Second})
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "media-1", Body: "caption",
		Attachments: []media.Attachment{{
			URL: server.URL + "/download", Filename: "../photo.png", MIMEType: "image/png", Size: int64(len(content)), Width: 32, Height: 32,
		}},
		Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("HandleEvent with attachment failed: %v", err)
	}
	var delivered []recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			delivered = append(delivered, evt)
		}
	}
	if len(delivered) != 1 {
		t.Fatalf("delivered attachment events = %d, want 1", len(delivered))
	}
	var msg event.MessageEventContent
	if err := json.Unmarshal(delivered[0].Content, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.MsgType != event.MsgImage || msg.FileName != "photo.png" || msg.URL == "" || msg.Info == nil || msg.Info.Size != len(content) {
		t.Fatalf("attachment content = %#v", msg)
	}
	tb.matrix.mu.Lock()
	uploaded := tb.matrix.uploads[string(msg.URL)]
	tb.matrix.mu.Unlock()
	if string(uploaded) != string(content) {
		t.Fatalf("uploaded bytes differ: got %d bytes, want %d", len(uploaded), len(content))
	}
}

func TestBridgeGroupPresenceCreatesPortalAndAppliesIdentityPolicy(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	realJID := identity.MustParseJID("bob@example.org")
	occupant := groups.Occupant{
		ID: "occ-1", Nick: "Bob", RealJID: &realJID,
		Affiliation: groups.AffiliationMember, Role: groups.RoleModerator,
	}
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{
		Room: room, Occupant: occupant, Action: groups.PresenceJoin,
	}); err != nil {
		t.Fatalf("HandleGroupPresence failed: %v", err)
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil || portal == nil || portal.MXID == "" {
		t.Fatalf("group portal = %#v, %v", portal, err)
	}
	var memberEvents []recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.StateMember {
			memberEvents = append(memberEvents, evt)
		}
	}
	if len(memberEvents) == 0 {
		t.Fatal("group presence did not produce a Matrix membership state event")
	}
	wantGhost := id.UserID(tb.matrix.FormatGhostMXID(networkid.UserID(occupant.GhostID(room, true))))
	found := false
	for _, evt := range memberEvents {
		if id.UserID(evt.StateKey) == wantGhost {
			var member event.MemberEventContent
			if err := json.Unmarshal(evt.Content, &member); err != nil {
				t.Fatal(err)
			}
			if member.Membership == event.MembershipJoin || member.Membership == event.MembershipInvite {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("membership event for disclosed ghost %s not found in %#v", wantGhost, memberEvents)
	}

	tb.connector.Config.AllowRealJID = false
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{
		Room: room, Occupant: occupant, Action: groups.PresenceUpdate,
	}); err != nil {
		t.Fatal(err)
	}
	hiddenGhost := id.UserID(tb.matrix.FormatGhostMXID(networkid.UserID(occupant.GhostID(room, false))))
	foundHidden := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.StateMember && id.UserID(evt.StateKey) == hiddenGhost {
			foundHidden = true
		}
	}
	if !foundHidden {
		t.Fatal("hidden-JID policy did not use the room-scoped occupant ghost")
	}
}

func TestBridgeMUCSubjectAndAvatarReachMatrix(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{
		Room: room, Occupant: groups.Occupant{ID: "occ-1", Nick: "Alice"}, Action: groups.PresenceJoin,
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.HandleMUCSubject(tb.ctx, room, "Room topic"); err != nil {
		t.Fatalf("HandleMUCSubject failed: %v", err)
	}
	if err := client.HandleMUCRoomName(tb.ctx, room, "Room Name"); err != nil {
		t.Fatalf("HandleMUCRoomName failed: %v", err)
	}
	if err := client.HandleMUCAvatar(tb.ctx, room, networkIconPNG, "image/png", false); err != nil {
		t.Fatalf("HandleMUCAvatar failed: %v", err)
	}
	if err := client.HandleMUCAvatar(tb.ctx, room, []byte("not an image"), "image/png", false); err == nil {
		t.Fatal("invalid room avatar was accepted")
	}
	if err := client.HandleMUCAvatar(tb.ctx, identity.MustParseJID("missing@conference.example.org"), networkIconPNG, "image/png", false); err != nil {
		t.Fatalf("avatar for unknown portal should be ignored: %v", err)
	}
	events := tb.matrix.snapshotEvents()
	var topic, name, avatar bool
	for _, evt := range events {
		switch evt.Type {
		case event.StateTopic:
			var content event.TopicEventContent
			_ = json.Unmarshal(evt.Content, &content)
			if content.Topic == "Room topic" {
				topic = true
			}
		case event.StateRoomName:
			var content event.RoomNameEventContent
			_ = json.Unmarshal(evt.Content, &content)
			if content.Name == "Room Name" {
				name = true
			}
		case event.StateRoomAvatar:
			var content event.RoomAvatarEventContent
			_ = json.Unmarshal(evt.Content, &content)
			if content.URL != "" {
				avatar = true
			}
		}
	}
	if !topic || !name || !avatar {
		t.Fatalf("group metadata events: topic=%v name=%v avatar=%v; all=%#v", topic, name, avatar, events)
	}
}

func TestBridgeMatrixInviteHandlingPersistsAndRejects(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventInvite, Account: client.Account, Chat: messaging.GroupChat(room),
		Inviter: identity.MustParseJID("inviter@example.org"), InvitePassword: "sealed-password",
		RemoteID: "invite-1", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("HandleEvent invite failed: %v", err)
	}
	pending, err := tb.connector.Store.GetInvite(tb.ctx, string(client.UserLogin.ID), room)
	if err != nil || pending == nil || pending.Password != "sealed-password" {
		t.Fatalf("stored invite = %#v, %v", pending, err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil || portal.MXID == "" {
		t.Fatalf("invite portal = %#v, %v", portal, err)
	}
	tb.matrix.mu.Lock()
	invited := len(tb.matrix.invites)
	tb.matrix.mu.Unlock()
	if invited != 1 {
		t.Fatalf("Matrix invitation calls = %d, want 1", invited)
	}
	change := &bridgev2.MatrixMembershipChange{
		MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{
				Event: &event.Event{ID: "$membership:test"}, Portal: portal,
				Content: &event.MemberEventContent{Membership: event.MembershipJoin},
			},
		},
		Type: bridgev2.AcceptInvite,
	}
	if _, err := client.HandleMatrixMembership(tb.ctx, change); err == nil {
		t.Fatal("accepting an invite succeeded without an XMPP connection")
	}
	if pending, err := tb.connector.Store.GetInvite(tb.ctx, string(client.UserLogin.ID), room); err != nil || pending == nil {
		t.Fatalf("failed accept deleted pending invite: %#v, %v", pending, err)
	}
	change.Type = bridgev2.RejectInvite
	if _, err := client.HandleMatrixMembership(tb.ctx, change); err != nil {
		t.Fatalf("rejecting invite failed: %v", err)
	}
	if pending, err := tb.connector.Store.GetInvite(tb.ctx, string(client.UserLogin.ID), room); err != nil || pending != nil {
		t.Fatalf("reject left pending invite: %#v, %v", pending, err)
	}
	if _, err := client.HandleMatrixMembership(tb.ctx, nil); err != nil {
		t.Fatalf("nil membership change failed: %v", err)
	}
}

func TestBridgeOutboundMessageCompletesThroughEngineWithoutDuplicate(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "remote-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	conn := tb.replaceEngineWithTestConnection(client)
	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	waitDeadline := time.Now().Add(3 * time.Second)
	for !client.connected.Load() && time.Now().Before(waitDeadline) {
		time.Sleep(time.Millisecond)
	}
	if !client.connected.Load() {
		t.Fatal("engine did not reach connected state")
	}

	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$full-send:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "through the engine"},
		},
	}
	resp, err := client.HandleMatrixMessage(tb.ctx, msg)
	if err != nil || resp == nil || !resp.Pending {
		t.Fatalf("HandleMatrixMessage = %#v, %v", resp, err)
	}
	var stanza *xmppwire.Element
	waitDeadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		for _, candidate := range conn.snapshot() {
			if candidate.Name.Local == "message" {
				stanza = candidate
				break
			}
		}
		if stanza != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if stanza == nil {
		t.Fatal("engine did not send the queued XMPP message")
	}
	if body := stanza.Child(xmppwire.NSClient, "body"); body == nil || body.Text != "through the engine" {
		t.Fatalf("outbound stanza = %#v", stanza)
	}
	waitDeadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		client.pendingMu.Lock()
		pending := len(client.pending)
		client.pendingMu.Unlock()
		if pending == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	client.pendingMu.Lock()
	remaining := len(client.pending)
	client.pendingMu.Unlock()
	if remaining != 0 {
		t.Fatal("pending send did not complete")
	}
	messages := 0
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			messages++
		}
	}
	if messages != 1 {
		t.Fatalf("Matrix messages = %d, want only the original inbound message", messages)
	}
}

func TestBridgeSmallLifecycleAndMetadataHelpers(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")

	client.HandleConnectionState(tb.ctx, engine.StateConnected, nil)
	if !client.connected.Load() {
		t.Fatal("connected state not recorded")
	}
	client.HandleConnectionState(tb.ctx, engine.StateDisconnected, errors.New("bye"))
	if client.connected.Load() {
		t.Fatal("disconnected state not recorded")
	}
	client.HandleConnectionState(tb.ctx, engine.StateBadCredentials, errors.New("bad"))
	client.HandleConnectionState(tb.ctx, engine.StateConnecting, nil)
	client.HandleConnectionState(tb.ctx, engine.State("unknown"), nil)
	if client.connected.Load() {
		t.Fatal("connecting/unknown states should not mark connected")
	}

	src := &MessageMetadata{RemoteID: "remote", OriginID: "origin"}
	dst := &MessageMetadata{RemoteID: "old", OriginID: "keep"}
	dst.CopyFrom(src)
	if dst.RemoteID != "remote" || dst.OriginID != "origin" {
		t.Fatalf("message metadata CopyFrom = %#v", dst)
	}
	dst.CopyFrom(&struct{}{})
	if dst.RemoteID != "remote" || dst.OriginID != "origin" {
		t.Fatal("CopyFrom with unrelated type changed message metadata")
	}
	dst.CopyFrom((*MessageMetadata)(nil))
	if dst.RemoteID != "remote" {
		t.Fatal("nil CopyFrom changed message metadata")
	}

	if info, caps := tb.connector.GetBridgeInfoVersion(); info <= 0 || caps <= 0 {
		t.Fatalf("bridge info version = %d, %d", info, caps)
	}
	example, data, upgrader := tb.connector.GetConfig()
	if example == "" || data == nil || upgrader == nil {
		t.Fatal("GetConfig returned incomplete configuration metadata")
	}
	if err := tb.connector.ValidateConfig(); err != nil {
		t.Fatalf("ValidateConfig failed: %v", err)
	}
	flows := tb.connector.GetLoginFlows()
	if len(flows) != 1 || flows[0].ID != loginFlowPassword {
		t.Fatalf("login flows = %#v", flows)
	}
	if err := tb.connector.probeXMPP(tb.ctx, "not-a-jid", "secret"); err == nil {
		t.Fatal("probeXMPP accepted an invalid JID")
	}
}

func TestBridgeMatrixMediaAndAvatarErrorPaths(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	emptyMedia := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: "$media-empty:test"}, Portal: portal,
			Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "image"},
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, emptyMedia); err == nil {
		t.Fatal("media message without URL was accepted")
	}
	missingDownload := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: "$media-missing:test"}, Portal: portal,
			Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "image", URL: "mxc://test/missing"},
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, missingDownload); err == nil {
		t.Fatal("media message with unavailable download was accepted")
	}
	tb.matrix.mu.Lock()
	tb.matrix.downloads["mxc://test/empty"] = nil
	tb.matrix.downloads["mxc://test/data"] = []byte("some attachment data")
	tb.matrix.mu.Unlock()
	emptyData := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: "$media-zero:test"}, Portal: portal,
			Content: &event.MessageEventContent{MsgType: event.MsgFile, Body: "file", URL: "mxc://test/empty"},
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, emptyData); err == nil {
		t.Fatal("empty Matrix attachment was accepted")
	}
	noConnection := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event: &event.Event{ID: "$media-noconn:test"}, Portal: portal,
			Content: &event.MessageEventContent{
				MsgType: event.MsgFile, Body: "file", URL: "mxc://test/data", FileName: "file.bin",
				Info: &event.FileInfo{MimeType: "application/octet-stream"},
			},
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, noConnection); err == nil {
		t.Fatal("Matrix attachment uploaded while XMPP transport was disconnected")
	}

	room := identity.MustParseJID("room@conference.example.org")
	group, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	if handled, err := client.HandleMatrixRoomAvatar(tb.ctx, nil); err != nil || handled {
		t.Fatalf("nil avatar change = %v, %v", handled, err)
	}
	if handled, err := client.HandleMatrixRoomAvatar(tb.ctx, &bridgev2.MatrixRoomAvatar{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomAvatarEventContent]{
			Portal: portal, Content: &event.RoomAvatarEventContent{URL: "mxc://test/avatar"},
		},
	}); err != nil || handled {
		t.Fatalf("DM room avatar = %v, %v; want ignored", handled, err)
	}
	if handled, err := client.HandleMatrixRoomName(tb.ctx, &bridgev2.MatrixRoomName{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomNameEventContent]{
			Portal: portal, Content: &event.RoomNameEventContent{Name: "Custom DM name"},
		},
	}); err != nil || !handled {
		t.Fatalf("DM room name = %v, %v; want custom name recorded", handled, err)
	}
	if !portalMetadata(portal).CustomName || portal.Name != "Custom DM name" {
		t.Fatalf("custom DM room name state = %#v, %q", portal.Metadata, portal.Name)
	}
	tb.matrix.mu.Lock()
	tb.matrix.downloads["mxc://test/not-image"] = []byte("plain text")
	tb.matrix.mu.Unlock()
	if handled, err := client.HandleMatrixRoomAvatar(tb.ctx, &bridgev2.MatrixRoomAvatar{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomAvatarEventContent]{
			Event: &event.Event{ID: "$avatar:test"}, Portal: group,
			Content: &event.RoomAvatarEventContent{URL: "mxc://test/not-image"},
		},
	}); err == nil || handled {
		t.Fatalf("invalid room avatar = %v, %v; want validation error", handled, err)
	}
}

func TestBridgeAutomaticHistorySyncCreatesRecentConversation(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	conn := newTestEngineConnection()
	client.setEngine(engine.New(engine.Config{
		Account:                client.Account,
		MAMPageSize:            2,
		HistorySync:            true,
		HistoryRecentUsers:     20,
		HistoryInitialMessages: 2,
		HistoryScanInterval:    time.Hour,
		AllowPrivateHTTP:       true,
	}, &testEngineDialer{conn: conn}, tb.connector.Store, client, zerolog.Nop()))
	conn.setSendHook(func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		queryID := query.Attr("queryid")
		// One incoming message and one reply from the account make the peer a
		// recently contacted conversation and exercise message-request clearing.
		resultXML := fmt.Sprintf(
			`<message xmlns='jabber:client' from='%s' to='me@example.com'><result xmlns='urn:xmpp:mam:2' queryid='%s' id='arc-old'><forwarded xmlns='urn:xmpp:forward:0'><message xmlns='jabber:client' from='%s/phone' to='me@example.com' type='chat'><body>hello from history</body></message></forwarded></result></message>`,
			client.Account, queryID, peer,
		)
		conn.enqueue(mustParseTestElement(t, resultXML))
		resultXML = fmt.Sprintf(
			`<message xmlns='jabber:client' from='%s' to='me@example.com'><result xmlns='urn:xmpp:mam:2' queryid='%s' id='arc-reply'><forwarded xmlns='urn:xmpp:forward:0'><message xmlns='jabber:client' from='me@example.com' to='%s' type='chat'><body>reply from history</body></message></forwarded></result></message>`,
			client.Account, queryID, peer,
		)
		conn.enqueue(mustParseTestElement(t, resultXML))
		finXML := fmt.Sprintf(
			`<iq xmlns='jabber:client' type='result' id='%s' from='%s'><fin xmlns='urn:xmpp:mam:2' complete='true'><set xmlns='http://jabber.org/protocol/rsm'><first>arc-old</first><last>arc-reply</last><count>2</count></set></fin></iq>`,
			queryID, client.Account,
		)
		conn.enqueue(mustParseTestElement(t, finXML))
	})

	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	key := portalKey(client.UserLogin.ID, chat)
	waitForCondition(t, 3*time.Second, func() bool {
		portal, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, key)
		if err != nil || portal == nil || portal.MXID == "" || portal.MessageRequest {
			return false
		}
		count := 0
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.Type == event.EventMessage {
				count++
			}
		}
		return count == 2
	}, "automatically imported history")
	portal, err := tb.bridge.DB.Portal.GetByKey(tb.ctx, key)
	if err != nil || portal == nil {
		t.Fatalf("portal = %#v, %v", portal, err)
	}
	if portal.MessageRequest {
		t.Fatal("historical reply did not clear message-request state")
	}
}

func TestBridgeFetchMessagesEarlyReturnsAndCursorlessForward(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.GroupChat(room)))
	if err != nil {
		t.Fatal(err)
	}
	tb.connector.Config.BackfillCount = 0
	if resp, err := client.FetchMessages(tb.ctx, bridgev2.FetchMessagesParams{Portal: portal}); err != nil || len(resp.Messages) != 0 {
		t.Fatalf("disabled backfill = %#v, %v", resp, err)
	}
	tb.connector.Config.BackfillCount = 20
	invalid := &bridgev2.Portal{Portal: &database.Portal{ID: "invalid"}}
	if _, err := client.FetchMessages(tb.ctx, bridgev2.FetchMessagesParams{Portal: invalid}); err == nil {
		t.Fatal("backfill accepted invalid portal ID")
	}
	if resp, err := client.FetchMessages(tb.ctx, bridgev2.FetchMessagesParams{Portal: portal, Forward: true}); err != nil || len(resp.Messages) != 0 {
		t.Fatalf("cursorless forward backfill = %#v, %v", resp, err)
	}
	if _, err := client.FetchMessages(tb.ctx, bridgev2.FetchMessagesParams{Portal: portal}); err == nil {
		t.Fatal("backfill without an XMPP connection succeeded")
	}
}

func TestBridgeBackfillFetchesMAMPageAndStoresCursor(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	// Portal needs a non-empty MXID only if a converted message creates Matrix
	// state; backfill conversion itself reads Bot as the media intent.
	portal.MXID = "!backfill:test"
	conn := tb.replaceEngineWithTestConnection(client)
	var respondOnce sync.Once
	conn.setSendHook(func(stanza *xmppwire.Element) {
		query := stanza.Child(xmppwire.NSMAM, "query")
		if query == nil {
			return
		}
		respondOnce.Do(func() {
			queryID := stanza.Attr("id")
			resultXML := fmt.Sprintf(
				`<message xmlns='jabber:client' from='%s' to='me@example.com'><result xmlns='urn:xmpp:mam:2' queryid='%s' id='archive-1'><forwarded xmlns='urn:xmpp:forward:0'><delay xmlns='urn:xmpp:delay' stamp='2023-11-14T22:13:20Z'/><message xmlns='jabber:client' from='%s/phone' to='me@example.com' type='chat'><body>Archived message</body></message></forwarded></result></message>`,
				client.Account, queryID, peer.String(),
			)
			conn.enqueue(mustParseTestElement(t, resultXML))
			finXML := fmt.Sprintf(
				`<iq xmlns='jabber:client' type='result' id='%s' from='%s'><fin xmlns='urn:xmpp:mam:2' complete='true'><set xmlns='http://jabber.org/protocol/rsm'><first>archive-1</first><last>archive-1</last><count>1</count></set></fin></iq>`,
				queryID, client.Account,
			)
			conn.enqueue(mustParseTestElement(t, finXML))
		})
	})
	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")

	resp, err := client.FetchMessages(tb.ctx, bridgev2.FetchMessagesParams{Portal: portal, Count: 20})
	if err != nil {
		t.Fatalf("FetchMessages failed: %v", err)
	}
	if len(resp.Messages) != 1 {
		t.Fatalf("backfill messages = %d, want 1", len(resp.Messages))
	}
	backfilled := resp.Messages[0]
	if backfilled.ConvertedMessage == nil || len(backfilled.ConvertedMessage.Parts) != 1 {
		t.Fatalf("backfill message = %#v", backfilled)
	}
	part := backfilled.ConvertedMessage.Parts[0]
	var content event.MessageEventContent
	if err := json.Unmarshal(mustJSON(t, part.Content), &content); err != nil {
		t.Fatal(err)
	}
	if content.Body != "Archived message" || backfilled.ID == "" || resp.Cursor != "archive-1" || resp.HasMore {
		t.Fatalf("backfilled content = %#v, id=%q cursor=%q hasMore=%v", content, backfilled.ID, resp.Cursor, resp.HasMore)
	}
	cursor, ok, err := tb.connector.Store.GetCursor(tb.ctx, client.Account, engine.MAMCursorScope(chat))
	if err != nil || !ok || cursor != "archive-1" {
		t.Fatalf("stored MAM cursor = %q, %v, %v", cursor, ok, err)
	}
}

func mustParseTestElement(t *testing.T, raw string) *xmppwire.Element {
	t.Helper()
	decoder := xml.NewDecoder(strings.NewReader(raw))
	for {
		tok, err := decoder.Token()
		if err != nil {
			t.Fatalf("parse test element: %v", err)
		}
		if start, ok := tok.(xml.StartElement); ok {
			el, err := xmppwire.ParseElement(decoder, start)
			if err != nil {
				t.Fatalf("parse test element: %v", err)
			}
			return el
		}
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func waitForCondition(t *testing.T, timeout time.Duration, check func() bool, what string) {
	t.Helper()
	// Leave generous headroom for the race detector and loaded CI runners.
	if timeout < 10*time.Second {
		timeout = 10 * time.Second
	}
	deadline := time.Now().Add(timeout)
	delay := time.Millisecond
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(delay)
		if delay < 10*time.Millisecond {
			delay *= 2
		}
	}
}

func TestBridgeInboundGroupMessageNeverLeaksHiddenRealJID(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	realJID := identity.MustParseJID("bob@example.org")
	occupant := groups.Occupant{ID: "occ-bob", Nick: "Bob", RealJID: &realJID}
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{Room: room, Occupant: occupant, Action: groups.PresenceJoin}); err != nil {
		t.Fatal(err)
	}
	tb.connector.Config.AllowRealJID = false
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: messaging.GroupChat(room),
		Sender: realJID, OccupantID: occupant.ID, OccupantNick: occupant.Nick,
		DisclosedRealJID: &realJID, RemoteID: "group-m1", Body: "group hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("HandleEvent group message failed: %v", err)
	}
	var groupMessages []recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventMessage {
			groupMessages = append(groupMessages, evt)
		}
	}
	if len(groupMessages) != 1 {
		t.Fatalf("group messages = %d, want 1", len(groupMessages))
	}
	wantHidden := id.UserID(tb.matrix.FormatGhostMXID(networkid.UserID(occupant.GhostID(room, false))))
	wantReal := id.UserID(tb.matrix.FormatGhostMXID(networkid.UserID(occupant.GhostID(room, true))))
	if groupMessages[0].Sender != wantHidden || groupMessages[0].Sender == wantReal {
		t.Fatalf("sender = %s, want hidden occupant ghost %s (real %s)", groupMessages[0].Sender, wantHidden, wantReal)
	}
	var content event.MessageEventContent
	if err := json.Unmarshal(groupMessages[0].Content, &content); err != nil || content.Body != "group hello" {
		t.Fatalf("group message content = %#v, %v", content, err)
	}
	if err := client.HandleGroupPresence(tb.ctx, nil); err != nil {
		t.Fatalf("nil presence should be ignored: %v", err)
	}
}

func TestBridgeMatrixReactionRemoveQueuesRemainingSet(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	target := &database.Message{
		BridgeID: tb.bridge.ID, ID: "target-message", Room: portal.PortalKey,
		SenderID: client.GetUserID(), SenderMXID: "@alice:test", MXID: "$target:test",
		Timestamp: now, Metadata: &MessageMetadata{RemoteID: "remote-target"},
	}
	if err := tb.bridge.DB.Message.Insert(tb.ctx, target); err != nil {
		t.Fatal(err)
	}
	reactions := []*database.Reaction{
		{
			BridgeID: tb.bridge.ID, Room: portal.PortalKey, MessageID: target.ID,
			SenderID: client.GetUserID(), SenderMXID: "@alice:test",
			EmojiID: "👍", Emoji: "👍", MXID: "$react-thumb:test", Timestamp: now,
		},
		{
			BridgeID: tb.bridge.ID, Room: portal.PortalKey, MessageID: target.ID,
			SenderID: client.GetUserID(), SenderMXID: "@alice:test",
			EmojiID: "❤️", Emoji: "❤️", MXID: "$react-heart:test", Timestamp: now.Add(time.Second),
		},
	}
	for _, reaction := range reactions {
		if err := tb.bridge.DB.Reaction.Upsert(tb.ctx, reaction); err != nil {
			t.Fatal(err)
		}
	}
	msg := &bridgev2.MatrixReactionRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event: &event.Event{ID: "$unreact:test"}, Portal: portal,
			Content: &event.RedactionEventContent{},
		},
		TargetReaction: reactions[0],
	}
	if err := client.HandleMatrixReactionRemove(tb.ctx, msg); err != nil {
		t.Fatalf("HandleMatrixReactionRemove failed: %v", err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("queued jobs = %#v, %v", jobs, err)
	}
	var ev messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Kind != messaging.EventReactions || ev.ReactsTo != "remote-target" || len(ev.Reactions) != 1 || ev.Reactions[0] != "❤️" || !ev.ReactionRemove {
		t.Fatalf("queued reaction removal = %#v", ev)
	}
	if err := client.HandleMatrixReactionRemove(tb.ctx, &bridgev2.MatrixReactionRemove{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{
			Event: &event.Event{ID: "$unreact-missing:test"}, Portal: portal,
		},
	}); err == nil {
		t.Fatal("reaction removal without target reaction succeeded")
	}
}

func TestBridgeSendFailureNoticePostedInChat(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil || portal.MXID == "" {
		t.Fatalf("portal = %#v, err=%v", portal, err)
	}
	matrixEvent := &event.Event{
		ID: "$send-fail:test", Sender: "@alice:test", RoomID: portal.MXID,
		Type: event.EventMessage, Timestamp: time.Now().UnixMilli(),
	}
	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   matrixEvent,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "outgoing"},
			Portal:  portal,
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, msg); err != nil {
		t.Fatal(err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("queued jobs = %#v, err=%v", jobs, err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	cause := fmt.Errorf("%w: approve legacy OMEMO device(s) first: %s/2073030849", omemo.ErrUntrusted, peer.String())
	client.processSendResult(sendResult{event: &queued, state: reliability.JobDead, err: cause})

	noticeFor := func() *recordedMatrixEvent {
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.RoomID != portal.MXID || evt.Type != event.EventMessage {
				continue
			}
			var content struct {
				MsgType string `json:"msgtype"`
				Body    string `json:"body"`
			}
			if json.Unmarshal(evt.Content, &content) == nil && content.MsgType == string(event.MsgNotice) {
				copy := evt
				return &copy
			}
		}
		return nil
	}
	deadline := time.Now().Add(3 * time.Second)
	var notice *recordedMatrixEvent
	for time.Now().Before(deadline) && notice == nil {
		notice = noticeFor()
		if notice == nil {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if notice == nil {
		t.Fatal("send failure notice was not posted in the chat")
	}
	var content struct {
		MsgType string `json:"msgtype"`
		Body    string `json:"body"`
	}
	if err := json.Unmarshal(notice.Content, &content); err != nil {
		t.Fatal(err)
	}
	if content.MsgType != string(event.MsgNotice) || !strings.Contains(content.Body, "Could not send the message because") {
		t.Fatalf("send failure notice = %#v", content)
	}
	if notice.Sender != id.UserID("@xmppbot:test") {
		t.Fatalf("send failure notice sender = %s, want bridge bot", notice.Sender)
	}
	wantTxn := sendFailureNoticeTransactionID(client.Account, queued.Chat, queued.OriginID, reliability.JobDead)
	if notice.TxnID != wantTxn {
		t.Fatalf("send failure notice transaction ID = %q, want %q", notice.TxnID, wantTxn)
	}
	for _, forbidden := range []string{client.Account.String(), peer.String(), "2073030849", "fingerprint", "trust", "device"} {
		if strings.Contains(strings.ToLower(content.Body), strings.ToLower(forbidden)) {
			t.Fatalf("send failure notice leaked %q: %s", forbidden, content.Body)
		}
	}
	statuses := tb.matrix.snapshotStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusFail || statuses[0].RoomID != portal.MXID {
		t.Fatalf("failure statuses = %#v", statuses)
	}
}

func TestBridgeIgnoresUnsupportedRetractionOutcome(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = id.RoomID("!retract-outcome:test")
	portal.RoomType = database.RoomTypeDM
	portal.OtherUserID = networkid.UserID(identity.UserID(peer))
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Kind: messaging.EventRetraction, Account: client.Account, Chat: chat, Sender: client.Account,
		OriginID: "retract-origin", MatrixEventID: "$redact:test", Retracts: "remote-1",
		Timestamp: time.Now().UTC(),
	}
	cause := fmt.Errorf("%w: legacy OMEMO only supports plain text messages", engine.ErrOMEMOUnsupportedContent)
	beforeEvents := len(tb.matrix.snapshotEvents())
	beforeStatuses := len(tb.matrix.snapshotStatuses())
	client.processSendResult(sendResult{event: ev, state: reliability.JobDead, err: cause})
	client.queueSendFailureNotice(ev, reliability.JobDead, cause)
	client.deliverSendFailureNotice(ev, reliability.JobDead, cause)
	if got := len(tb.matrix.snapshotEvents()); got != beforeEvents {
		t.Fatalf("unsupported retraction posted %d Matrix event(s)", got-beforeEvents)
	}
	if got := len(tb.matrix.snapshotStatuses()); got != beforeStatuses {
		t.Fatalf("unsupported retraction posted %d Matrix status(es)", got-beforeStatuses)
	}
}

func TestBridgeStillShowsUnsupportedEditFailure(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	portal.MXID = id.RoomID("!edit-outcome:test")
	portal.RoomType = database.RoomTypeDM
	portal.OtherUserID = networkid.UserID(identity.UserID(peer))
	if err := portal.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	ev := &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: chat, Sender: client.Account,
		OriginID: "edit-origin", MatrixEventID: "$edit:test", Replaces: "remote-1", Body: "edited",
		Timestamp: time.Now().UTC(),
	}
	cause := fmt.Errorf("%w: legacy OMEMO only supports plain text messages", engine.ErrOMEMOUnsupportedContent)
	client.processSendResult(sendResult{event: ev, state: reliability.JobDead, err: cause})
	waitForCondition(t, 3*time.Second, func() bool {
		for _, evt := range tb.matrix.snapshotEvents() {
			if evt.RoomID != portal.MXID || evt.Type != event.EventMessage {
				continue
			}
			var content struct {
				MsgType string `json:"msgtype"`
			}
			if json.Unmarshal(evt.Content, &content) == nil && content.MsgType == string(event.MsgNotice) {
				return true
			}
		}
		return false
	}, "unsupported edit failure notice")
	statuses := tb.matrix.snapshotStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusFail || statuses[0].RoomID != portal.MXID {
		t.Fatalf("unsupported edit statuses = %#v", statuses)
	}
}

func TestSendFailureNoticeWording(t *testing.T) {
	parallelTest(t)
	uncertain := sendFailureNoticeBodyForLanguage("en", reliability.JobUncertain, errors.New("ambiguous"))
	if !strings.Contains(uncertain, "Could not confirm whether the message was sent") {
		t.Fatalf("uncertain notice = %q", uncertain)
	}
	blocked := sendFailureNoticeBodyForLanguage("en", reliability.JobDead, engine.ErrRecipientBlocked)
	if !strings.Contains(blocked, "blocked this contact") {
		t.Fatalf("blocked notice = %q", blocked)
	}
	generic := sendFailureNoticeBodyForLanguage("en", reliability.JobDead, errors.New("network broke"))
	if !strings.Contains(generic, "Could not send the message because") {
		t.Fatalf("generic notice = %q", generic)
	}
}

func TestResolveReceiptTargetScopedToTargetSender(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	loginID := string(client.UserLogin.ID)
	portalID := chat.PortalID()
	// Deliberately insert the peer's reference last so an unscoped latest-row
	// lookup would choose the wrong message.
	if err := tb.connector.Store.PutRef(tb.ctx, loginID, portalID, "shared-id", client.Account.Bare().String(), "mine"); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.PutRef(tb.ctx, loginID, portalID, "shared-id", peer.Bare().String(), "theirs"); err != nil {
		t.Fatal(err)
	}
	base := &messaging.Event{
		Kind: messaging.EventReceipt, Account: client.Account, Chat: chat,
		Sender: peer, ReceiptFor: "shared-id",
	}
	target, err := client.resolveReceiptTarget(tb.ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if target != "mine" {
		t.Fatalf("receipt target = %q, want account message", target)
	}
	marker := *base
	marker.Kind = messaging.EventReadMarker
	marker.ReceiptFor = "peer-only"
	if err := tb.connector.Store.PutRef(tb.ctx, loginID, portalID, "peer-only", peer.Bare().String(), "theirs"); err != nil {
		t.Fatal(err)
	}
	target, err = client.resolveReceiptTarget(tb.ctx, &marker)
	if err != nil {
		t.Fatal(err)
	}
	if target != "theirs" {
		t.Fatalf("marker fallback target = %q, want sender message", target)
	}
	missing := *base
	missing.ReceiptFor = "unknown"
	target, err = client.resolveReceiptTarget(tb.ctx, &missing)
	if err != nil || target != "" {
		t.Fatalf("unknown receipt target = %q, %v", target, err)
	}
}

func TestInboundTypingForUnknownContactDoesNotCreatePortal(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	client.loggedIn.Store(true)
	peer := identity.MustParseJID("stranger@example.org")
	if err := client.HandleTyping(tb.ctx, &messaging.Event{
		Kind: messaging.EventTyping, Account: client.Account, Chat: messaging.DirectChat(peer),
		Sender: peer, Typing: true, Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetExistingPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil {
		t.Fatal(err)
	}
	if portal != nil {
		t.Fatalf("typing created portal %#v", portal)
	}
}
