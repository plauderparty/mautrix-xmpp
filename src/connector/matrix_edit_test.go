package connector

import (
	"encoding/json"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestBridgeMatrixEditUsesSenderAssignedTargetID(t *testing.T) {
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
	edit := &bridgev2.MatrixEdit{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$edit:test", Sender: "@alice:test", RoomID: portal.MXID},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "edited text"},
		},
		EditTarget: target,
	}
	if err := client.HandleMatrixEdit(tb.ctx, edit); err != nil {
		t.Fatalf("HandleMatrixEdit: %v", err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claimed jobs = %#v, %v", jobs, err)
	}
	var queued messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &queued); err != nil {
		t.Fatal(err)
	}
	if queued.Kind != messaging.EventEdit || queued.Replaces != "origin-base" {
		t.Fatalf("queued edit = %#v, want sender origin as replacement target", queued)
	}
	stanza, err := xmppwire.BuildMessage(&queued)
	if err != nil {
		t.Fatal(err)
	}
	replace := stanza.Child(xmppwire.NSCorrection, "replace")
	if replace == nil || replace.Attr("id") != "origin-base" {
		t.Fatalf("correction element = %#v", replace)
	}
	if fallback := stanza.Child(xmppwire.NSFallback, "fallback"); fallback == nil || fallback.Attr("for") != xmppwire.NSCorrection {
		t.Fatalf("correction fallback = %#v", fallback)
	}
}

func TestOutboundCorrectionTargetSelection(t *testing.T) {
	client := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	direct := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	room := identity.MustParseJID("room@conference.example.org")
	group := messaging.GroupChat(room)
	stanzaID := []messaging.StanzaID{{By: room.String(), ID: "room-stanza"}}
	cases := []struct {
		name   string
		chat   messaging.Chat
		meta   *MessageMetadata
		target string
	}{
		{
			name:   "direct prefers origin over raw",
			chat:   direct,
			meta:   &MessageMetadata{OriginID: "origin", RemoteID: "raw"},
			target: "origin",
		},
		{
			name:   "direct legacy raw fallback",
			chat:   direct,
			meta:   &MessageMetadata{RemoteID: "raw"},
			target: "raw",
		},
		{
			name:   "group correction uses sender origin not room stanza",
			chat:   group,
			meta:   &MessageMetadata{OriginID: "origin", RemoteID: "raw", StanzaIDs: stanzaID},
			target: "origin",
		},
		{
			name:   "group sender raw id beats room stanza",
			chat:   group,
			meta:   &MessageMetadata{RemoteID: "raw", StanzaIDs: stanzaID},
			target: "raw",
		},
		{
			name:   "legacy group metadata fallback",
			chat:   group,
			meta:   &MessageMetadata{StanzaIDs: stanzaID},
			target: "room-stanza",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := &database.Message{Metadata: tc.meta}
			if got := client.outboundCorrectionTargetID(tc.chat, target); got != tc.target {
				t.Fatalf("outboundCorrectionTargetID = %q, want %q", got, tc.target)
			}
		})
	}
}

func TestOutboundStanzaTargetSelection(t *testing.T) {
	client := &XMPPClient{Account: identity.MustParseJID("me@example.com")}
	direct := messaging.DirectChat(identity.MustParseJID("peer@example.org"))
	room := identity.MustParseJID("room@conference.example.org")
	group := messaging.GroupChat(room)
	stanzaID := []messaging.StanzaID{{By: room.String(), ID: "room-stanza"}}
	cases := []struct {
		name   string
		chat   messaging.Chat
		meta   *MessageMetadata
		target string
	}{
		{
			name:   "group prefer room stanza",
			chat:   group,
			meta:   &MessageMetadata{OriginID: "origin", RemoteID: "raw", StanzaIDs: stanzaID},
			target: "room-stanza",
		},
		{
			name:   "group fallback origin without room stanza",
			chat:   group,
			meta:   &MessageMetadata{OriginID: "origin", RemoteID: "raw"},
			target: "origin",
		},
		{
			name:   "group fallback raw without origin",
			chat:   group,
			meta:   &MessageMetadata{RemoteID: "raw"},
			target: "raw",
		},
		{
			name:   "direct prefer origin",
			chat:   direct,
			meta:   &MessageMetadata{OriginID: "origin", RemoteID: "raw"},
			target: "origin",
		},
		{
			name:   "direct fallback raw",
			chat:   direct,
			meta:   &MessageMetadata{RemoteID: "raw"},
			target: "raw",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := &database.Message{Metadata: tc.meta}
			if got := client.outboundStanzaTargetID(tc.chat, target); got != tc.target {
				t.Fatalf("outboundStanzaTargetID = %q, want %q", got, tc.target)
			}
		})
	}
}

func TestBridgeInboundGroupEditResolvesSenderAliases(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	bobReal := identity.MustParseJID("bob@example.org")
	bob := groups.Occupant{ID: "occ-bob", Nick: "Bob", RealJID: &bobReal}
	if err := client.HandleGroupPresence(tb.ctx, &groups.Presence{Room: room, Occupant: bob, Action: groups.PresenceJoin}); err != nil {
		t.Fatal(err)
	}
	chat := messaging.GroupChat(room)
	now := time.Now().UTC()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		OccupantID: bob.ID, OccupantNick: bob.Nick, DisclosedRealJID: &bobReal,
		RemoteID: "g-base", RawID: "raw-base", OriginID: "origin-base",
		StanzaIDs: []messaging.StanzaID{{By: room.String(), ID: "room-stanza-base"}},
		Body:      "original group message", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	base, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, "g-base")
	if err != nil || base == nil {
		t.Fatalf("base message = %#v, %v", base, err)
	}

	// The occupant ID migrated after capability discovery, but the nick alias
	// stored with the original message still resolves the same author.
	edit := &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: chat,
		OccupantID: "occ-migrated", OccupantNick: bob.Nick, DisclosedRealJID: &bobReal,
		RemoteID: "g-edit", RawID: "raw-edit", OriginID: "origin-edit",
		Replaces: "origin-base", Body: "edited group message", Timestamp: now.Add(time.Second),
	}
	if err := client.HandleEvent(tb.ctx, edit); err != nil {
		t.Fatalf("group edit HandleEvent: %v", err)
	}
	found := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var content event.MessageEventContent
		if json.Unmarshal(evt.Content, &content) != nil {
			continue
		}
		if content.RelatesTo == nil || content.RelatesTo.GetReplaceID() != base.MXID {
			continue
		}
		if content.NewContent == nil || content.NewContent.Body != "edited group message" {
			t.Fatalf("edit content = %#v", content)
		}
		found = true
	}
	if !found {
		t.Fatalf("group edit did not target the original Matrix event %s; events=%#v", base.MXID, tb.matrix.snapshotEvents())
	}

	// A correction that cites the room's XEP-0359 stanza-id resolves too.
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: chat,
		OccupantID: bob.ID, OccupantNick: bob.Nick, DisclosedRealJID: &bobReal,
		RemoteID: "g-edit-2", RawID: "raw-edit-2", OriginID: "origin-edit-2",
		Replaces: "room-stanza-base", Body: "edited via room id", Timestamp: now.Add(2 * time.Second),
	}); err != nil {
		t.Fatalf("stanza-id edit HandleEvent: %v", err)
	}
	found = false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var content event.MessageEventContent
		if json.Unmarshal(evt.Content, &content) != nil {
			continue
		}
		if content.RelatesTo != nil && content.RelatesTo.GetReplaceID() == base.MXID &&
			content.NewContent != nil && content.NewContent.Body == "edited via room id" {
			found = true
		}
	}
	if !found {
		t.Fatalf("stanza-id edit did not target original event; events=%#v", tb.matrix.snapshotEvents())
	}
}

func TestBridgeSuppressedEchoIndexesOwnGroupMessageForEdits(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	room := identity.MustParseJID("room@conference.example.org")
	occupant := groups.Occupant{ID: "me", Nick: "me"}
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
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "my group message"},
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
	client.processSendResult(sendResult{event: &queued, state: reliability.JobSent})
	bridgeID := client.outboundBridgeID(chat, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool {
		msg, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, bridgeID)
		return err == nil && msg != nil
	}, "outgoing group message row")

	echo := &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat,
		Sender: client.Account, OccupantID: occupant.ID, OccupantNick: occupant.Nick, FromSelf: true,
		OriginID: queued.OriginID, RawID: queued.OriginID,
		StanzaIDs: []messaging.StanzaID{{By: room.String(), ID: "room-stanza-own"}},
		Timestamp: time.Now().UTC(),
	}
	client.HandleSuppressedEcho(tb.ctx, echo)
	waitForCondition(t, 3*time.Second, func() bool {
		id, err := tb.connector.Store.ResolveRef(tb.ctx, string(client.UserLogin.ID), chat.PortalID(), "room-stanza-own", room.String()+"/"+occupant.ID)
		return err == nil && id == string(bridgeID)
	}, "own group message echo reference under occupant key")

	target, err := tb.bridge.DB.Message.GetFirstPartByID(tb.ctx, client.UserLogin.ID, bridgeID)
	if err != nil || target == nil {
		t.Fatalf("target = %#v, %v", target, err)
	}
	edit := &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: chat,
		Sender: client.Account, FromSelf: true, OccupantID: occupant.ID, OccupantNick: occupant.Nick,
		RemoteID: "g-own-edit", RawID: "raw-own-edit", OriginID: "origin-own-edit",
		Replaces: "room-stanza-own", Body: "edited own group message", Timestamp: time.Now().UTC(),
	}
	if err := client.HandleEvent(tb.ctx, edit); err != nil {
		t.Fatalf("own group edit HandleEvent: %v", err)
	}
	found := false
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type != event.EventMessage {
			continue
		}
		var content event.MessageEventContent
		if json.Unmarshal(evt.Content, &content) != nil {
			continue
		}
		if content.RelatesTo != nil && content.RelatesTo.GetReplaceID() == target.MXID &&
			content.NewContent != nil && content.NewContent.Body == "edited own group message" {
			found = true
		}
	}
	if !found {
		t.Fatalf("own group edit did not target %s; events=%#v", target.MXID, tb.matrix.snapshotEvents())
	}
}
