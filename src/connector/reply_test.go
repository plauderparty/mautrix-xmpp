package connector

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBridgeInboundReplyResolvesTargetAndStripsFallback(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	now := time.Now().UTC()

	base := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m-base", RawID: "raw-base", OriginID: "origin-base",
		Body: "ja, alles super xD", Timestamp: now,
	}
	if err := client.HandleEvent(tb.ctx, base); err != nil {
		t.Fatalf("base HandleEvent: %v", err)
	}
	baseMsg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "m-base")
	if err != nil || baseMsg == nil {
		t.Fatalf("base message not stored: %#v, %v", baseMsg, err)
	}
	baseMXID := baseMsg.MXID

	reply := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m-reply", RawID: "raw-reply", OriginID: "origin-reply",
		ReplyTo: "origin-base", ReplyToJID: peer,
		ReplyFallback: []messaging.TextRange{{Start: 0, End: 20}},
		Body:          "> ja, alles super xD\ntest123", Timestamp: now.Add(time.Second),
	}
	if err := client.HandleEvent(tb.ctx, reply); err != nil {
		t.Fatalf("reply HandleEvent: %v", err)
	}
	replyMsg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "m-reply")
	if err != nil || replyMsg == nil {
		t.Fatalf("reply message not stored: %#v, %v", replyMsg, err)
	}
	var content event.MessageEventContent
	found := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var candidate event.MessageEventContent
		if json.Unmarshal(evt.Content, &candidate) != nil {
			continue
		}
		if candidate.Body == "test123" || candidate.Body == reply.Body {
			content = candidate
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("delivered reply not found in %#v", tb.matrix.snapshotEvents())
	}
	if content.Body != "test123" {
		t.Fatalf("delivered reply body = %q, want fallback removed", content.Body)
	}
	if got := content.RelatesTo.GetReplyTo(); got != baseMXID {
		t.Fatalf("reply target = %q, want %q", got, baseMXID)
	}
	if strings.Contains(content.FormattedBody, "&gt; ja") || strings.Contains(content.FormattedBody, "> ja") {
		t.Fatalf("formatted reply retained fallback quote: %q", content.FormattedBody)
	}
}

func TestBridgeInboundReplyWithoutTargetKeepsFallbackQuote(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m-original", OriginID: "origin-original", Body: "original", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	reply := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m-unresolved", OriginID: "origin-unresolved",
		ReplyTo: "missing-target", ReplyToJID: peer,
		ReplyFallback: []messaging.TextRange{{Start: 0, End: 8}},
		Body:          "> quoted\nreply", Timestamp: now.Add(time.Second),
	}
	if err := client.HandleEvent(tb.ctx, reply); err != nil {
		t.Fatal(err)
	}
	seen := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var content event.MessageEventContent
		if json.Unmarshal(evt.Content, &content) == nil && content.Body == "> quoted\nreply" {
			seen = true
			if content.RelatesTo.GetReplyTo() != "" {
				t.Fatalf("unresolved reply unexpectedly linked: %#v", content.RelatesTo)
			}
		}
	}
	if !seen {
		t.Fatalf("unresolved reply did not retain quoted fallback: %#v", tb.matrix.snapshotEvents())
	}
}

func TestBridgeMatrixReplyUsesOriginIDAuthorAndTrimsMatrixFallback(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "m-base", RawID: "raw-base", OriginID: "origin-base",
		Body: "original", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	target, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "m-base")
	if err != nil || target == nil {
		t.Fatalf("target message = %#v, %v", target, err)
	}
	content := &event.MessageEventContent{
		MsgType: event.MsgText, Format: event.FormatHTML,
		FormattedBody: "<mx-reply><blockquote>original</blockquote></mx-reply><strong>answer</strong>",
		Body:          "> <@ghost_peer:test> original\n\nanswer",
	}
	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$reply:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: content,
		},
		ReplyTo: target,
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, msg); err != nil {
		t.Fatalf("HandleMatrixMessage: %v", err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %#v, %v", jobs, err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	if queued.ReplyTo != "origin-base" || queued.ReplyToJID.String() != peer.String() {
		t.Fatalf("reply target = %q / %q, want origin-base / %s", queued.ReplyTo, queued.ReplyToJID, peer)
	}
	if queued.Body != "answer" {
		t.Fatalf("queued body = %q, want Matrix fallback trimmed", queued.Body)
	}
	if queued.Formatting == nil || len(queued.Formatting.Blocks) != 1 {
		t.Fatalf("queued formatting retained reply fallback: %#v", queued.Formatting)
	}
	if got := queued.Formatting.Blocks[0].Spans; len(got) != 1 || got[0].Text != "answer" || got[0].Style&formatting.Bold == 0 {
		t.Fatalf("queued formatting = %#v", queued.Formatting.Blocks)
	}
}

func TestBridgeMatrixReplyToGroupUsesRoomStanzaID(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	occupant := groups.Occupant{ID: "occ-bob", Nick: "Bob"}
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{Room: room, Occupant: occupant, Action: groups.PresenceJoin}); err != nil {
		t.Fatal(err)
	}
	chat := messaging.GroupChat(room)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: occupant.ID, OccupantNick: occupant.Nick,
		RemoteID: "g-base", RawID: "raw-base", OriginID: "origin-base",
		StanzaIDs: []messaging.StanzaID{{By: room.String(), ID: "room-stanza-base"}},
		Body:      "group original", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	target, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "g-base")
	if err != nil || target == nil {
		t.Fatalf("group target = %#v, %v", target, err)
	}
	meta, _ := target.Metadata.(*MessageMetadata)
	if meta == nil || len(meta.StanzaIDs) != 1 || meta.StanzaIDs[0].ID != "room-stanza-base" || meta.AuthorJID != room.String()+"/"+occupant.Nick {
		t.Fatalf("stored group metadata = %#v", meta)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	msg := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$reply:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "group answer"},
		},
		ReplyTo: target,
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, msg); err != nil {
		t.Fatal(err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %#v, %v", jobs, err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	if queued.ReplyTo != "room-stanza-base" || queued.ReplyToJID.String() != room.String()+"/"+occupant.Nick {
		t.Fatalf("queued group reply = %q / %q", queued.ReplyTo, queued.ReplyToJID)
	}
	stanza, err := xmppwire.BuildMessage(&queued)
	if err != nil {
		t.Fatal(err)
	}
	replyEl := stanza.Child(xmppwire.NSReply, "reply")
	if replyEl == nil || replyEl.Attr("id") != "room-stanza-base" || replyEl.Attr("to") != room.String()+"/"+occupant.Nick {
		t.Fatalf("built group reply = %#v", replyEl)
	}
}

func TestBridgeSuppressedEchoStoresGroupStanzaIDForMatrixReplies(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	occupant := groups.Occupant{ID: "occ-bob", Nick: "Bob"}
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{Room: room, Occupant: occupant, Action: groups.PresenceJoin}); err != nil {
		t.Fatal(err)
	}
	chat := messaging.GroupChat(room)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: occupant.ID, OccupantNick: occupant.Nick,
		RemoteID: "g-seed", Body: "seed", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
	if err != nil {
		t.Fatal(err)
	}
	send := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$own-send:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "my own group message"},
		},
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, send); err != nil {
		t.Fatal(err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %#v, %v", jobs, err)
	}
	if err := tb.connector.Store.Complete(tb.ctx, jobs[0].ID, jobs[0].Attempts, "own-origin"); err != nil {
		t.Fatal(err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	// Complete pending completion so the message row exists in bridgev2.
	client.processSendResult(sendResult{event: &queued, state: reliability.JobSent})
	bridgeID := client.outboundBridgeID(chat, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool {
		msg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, bridgeID)
		return err == nil && msg != nil
	}, "outgoing group message row")

	echo := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		Sender: client.Account, OccupantID: "me", OccupantNick: "me", FromSelf: true,
		OriginID: queued.OriginID, RawID: queued.OriginID,
		StanzaIDs: []messaging.StanzaID{{By: room.String(), ID: "room-stanza-own"}},
		Timestamp: time.Now().UTC(),
	}
	client.HandleSuppressedEcho(tb.ctx, echo)
	waitForCondition(t, 3*time.Second, func() bool {
		msg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, bridgeID)
		if err != nil || msg == nil {
			return false
		}
		meta, _ := msg.Metadata.(*MessageMetadata)
		return meta != nil && len(meta.StanzaIDs) == 1 && meta.StanzaIDs[0].ID == "room-stanza-own"
	}, "echo stanza-id persisted in message metadata")
	target, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, bridgeID)
	if err != nil || target == nil {
		t.Fatalf("target = %#v, %v", target, err)
	}
	reply := &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$own-reply:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "reply to own"},
		},
		ReplyTo: target,
	}
	if _, err := client.HandleMatrixMessage(tb.ctx, reply); err != nil {
		t.Fatal(err)
	}
	jobs, err = tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("reply jobs = %#v, %v", jobs, err)
	}
	var replyEvent messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &replyEvent); err != nil {
		t.Fatal(err)
	}
	if replyEvent.ReplyTo != "room-stanza-own" || replyEvent.ReplyToJID.String() != room.String()+"/me" {
		t.Fatalf("reply event target = %q / %q", replyEvent.ReplyTo, replyEvent.ReplyToJID)
	}
}

func TestBridgeMetadataCopyAndReplyTargetFallbacks(t *testing.T) {
	parallelTest(t)
	meta := &MessageMetadata{RemoteID: "raw", OriginID: "origin", StanzaIDs: []messaging.StanzaID{{By: "room@conference.example.org", ID: "s1"}}, AuthorJID: "peer@example.org"}
	copied := &MessageMetadata{}
	copied.CopyFrom(meta)
	if copied.RemoteID != meta.RemoteID || copied.OriginID != meta.OriginID || copied.AuthorJID != meta.AuthorJID || len(copied.StanzaIDs) != 1 {
		t.Fatalf("copied metadata = %#v", copied)
	}
	// Ensure uniqueness on repeated merges.
	copied.CopyFrom(meta)
	if len(copied.StanzaIDs) != 1 {
		t.Fatalf("duplicate stanza IDs merged: %#v", copied.StanzaIDs)
	}
	client := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	direct := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	target := &database.Message{Metadata: &MessageMetadata{RemoteID: "raw-only"}}
	id, to := client.outboundReplyTarget(direct, target)
	if id != "raw-only" || to.String() != "peer@example.org" {
		t.Fatalf("legacy direct target = %q / %q", id, to)
	}
	target = &database.Message{Metadata: &MessageMetadata{OriginID: "origin-only", AuthorJID: "peer@example.org/phone"}}
	id, to = client.outboundReplyTarget(direct, target)
	if id != "origin-only" || to.String() != "peer@example.org/phone" {
		t.Fatalf("author target = %q / %q", id, to)
	}
}

func TestBridgeInboundGroupReplyUsesAuthorOccupantOverCollidingRawID(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	alice := groups.Occupant{ID: "occ-a", Nick: "Alice"}
	bob := groups.Occupant{ID: "occ-b", Nick: "Bob"}
	for _, occ := range []groups.Occupant{alice, bob} {
		occ := occ
		if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{Room: room, Occupant: occ, Action: groups.PresenceJoin}); err != nil {
			t.Fatal(err)
		}
	}
	chat := messaging.GroupChat(room)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: alice.ID, OccupantNick: alice.Nick,
		RemoteID: "ga", RawID: "dup-raw", OriginID: "origin-a", Body: "from Alice", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: bob.ID, OccupantNick: bob.Nick,
		RemoteID: "gb", RawID: "dup-raw", OriginID: "origin-b", Body: "from Bob", Timestamp: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	aliceMsg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "ga")
	if err != nil || aliceMsg == nil {
		t.Fatalf("Alice message = %#v, %v", aliceMsg, err)
	}
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: bob.ID, OccupantNick: bob.Nick,
		RemoteID: "gr", RawID: "raw-reply", OriginID: "origin-reply",
		ReplyTo: "dup-raw", ReplyToJID: identity.MustParseJID(room.String() + "/" + alice.Nick),
		Body: "reply to Alice", Timestamp: now.Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	var replyContent event.MessageEventContent
	found := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var content event.MessageEventContent
		if json.Unmarshal(evt.Content, &content) == nil && content.Body == "reply to Alice" {
			replyContent, found = content, true
			break
		}
	}
	if !found {
		t.Fatalf("group reply not delivered: %#v", tb.matrix.snapshotEvents())
	}
	if got := replyContent.RelatesTo.GetReplyTo(); got != aliceMsg.MXID {
		t.Fatalf("group reply target = %q, want Alice's %q", got, aliceMsg.MXID)
	}
}
