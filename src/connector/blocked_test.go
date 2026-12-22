package connector

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

func sendBlockedTestMessage(t *testing.T, tb *testBridge, client *XMPPClient, portal *bridgev2.Portal, eventID, body string) (string, messaging.Event) {
	t.Helper()
	_, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: id.EventID(eventID), Sender: client.UserLogin.User.MXID, RoomID: portal.MXID, Type: event.EventMessage},
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: body}, Portal: portal,
		},
	})
	if err != nil {
		t.Fatalf("HandleMatrixMessage: %v", err)
	}
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claimed jobs = %#v, err=%v", jobs, err)
	}
	var ev messaging.Event
	if err := json.Unmarshal(jobs[0].Payload, &ev); err != nil {
		t.Fatal(err)
	}
	return jobs[0].ID, ev
}

func failBlockedJob(t *testing.T, tb *testBridge, client *XMPPClient, jobID string, ev *messaging.Event, cause error) {
	t.Helper()
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.Block(tb.ctx, jobID, job.Attempts, cause.Error()); err != nil {
		t.Fatal(err)
	}
	client.processSendResult(sendResult{jobID: jobID, event: ev, state: reliability.JobBlocked, err: cause})
}

func waitBlockedSendRedacted(t *testing.T, tb *testBridge, originID string) {
	t.Helper()
	waitForCondition(t, 3*time.Second, func() bool {
		rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, originID)
		return err == nil && rec != nil && rec.Redacted
	}, "blocked send redaction")
}

func storeBlockedSendForTest(client *XMPPClient, jobID, originID, roomID, matrixEventID, body string) store.BlockedSend {
	content, _ := json.Marshal(&event.MessageEventContent{MsgType: event.MsgText, Body: body})
	return store.BlockedSend{
		OriginID: originID, Login: string(client.UserLogin.ID), Portal: messaging.DirectChat(identity.MustParseJID("peer@example.org")).PortalID(),
		JobID: jobID, MatrixEventID: matrixEventID, RoomID: roomID, Content: content,
	}
}

func snapshotRedactions(tb *testBridge) []recordedMatrixEvent {
	var out []recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.Type == event.EventRedaction {
			out = append(out, evt)
		}
	}
	return out
}

func snapshotMessageBodies(tb *testBridge, roomID id.RoomID, sender id.UserID) []string {
	var out []string
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID || evt.Type != event.EventMessage || (sender != "" && evt.Sender != sender) {
			continue
		}
		var content struct {
			Body string `json:"body"`
		}
		if json.Unmarshal(evt.Content, &content) == nil && content.Body != "" {
			out = append(out, content.Body)
		}
	}
	return out
}

func TestBlockedOMEMOSendRedactsAndReplaysAsNewestMessage(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 77, "Phone")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$orig:test", "secret body")
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 77, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, &queued, cause)
	waitBlockedSendRedacted(t, tb, queued.OriginID)

	rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID)
	if err != nil || rec == nil {
		t.Fatalf("blocked send = %#v, err=%v", rec, err)
	}
	if rec.JobID != jobID || rec.MatrixEventID != "$orig:test" || rec.RoomID != string(portal.MXID) ||
		!strings.Contains(string(rec.Content), `"body":"secret body"`) {
		t.Fatalf("blocked send snapshot = %#v content=%s", rec, rec.Content)
	}
	if got := tb.matrix.snapshotStatuses(); len(got) != 0 {
		t.Fatalf("blocked send emitted failure statuses: %#v", got)
	}
	for _, body := range snapshotMessageBodies(tb, portal.MXID, "@xmppbot:test") {
		if strings.Contains(body, "Could not send") {
			t.Fatalf("blocked send posted a generic failure notice: %q", body)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool {
		return len(decisionNotices(tb, portal.MXID)) >= 1
	}, "decision prompt")
	prompts := decisionNotices(tb, portal.MXID)
	if !containsPlain(prompts[0], "OMEMO device approval needed") || !containsPlain(prompts[0], "was removed") {
		t.Fatalf("blocked send prompt = %q", prompts[0])
	}
	redactions := snapshotRedactions(tb)
	if len(redactions) != 1 {
		t.Fatalf("redaction events = %#v", redactions)
	}
	redaction := redactions[0]
	if redaction.Sender != client.UserLogin.User.MXID || redaction.RoomID != portal.MXID {
		t.Fatalf("redaction sender/room = %s/%s", redaction.Sender, redaction.RoomID)
	}
	var redactionContent struct {
		Redacts id.EventID `json:"redacts"`
	}
	if err := json.Unmarshal(redaction.Content, &redactionContent); err != nil || redactionContent.Redacts != "$orig:test" {
		t.Fatalf("redaction content = %s err=%v", redaction.Content, err)
	}
	if redaction.TxnID == "" {
		t.Fatal("redaction has no deterministic transaction ID")
	}

	// Answering the prompt consumes the answer locally, trusts the device and
	// requeues the preserved payload.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$approve:test", "all"); err == nil {
		t.Fatal("approval answer should be consumed locally")
	}
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobQueued || len(job.Payload) == 0 {
		t.Fatalf("job after approval = %#v, err=%v", job, err)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "sent again automatically") {
		t.Fatalf("approval acknowledgement = %#v", edits)
	}

	// Simulate the requeued send completing successfully. It must restore a
	// fresh Matrix message at the newest position using the saved content.
	claimed, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(claimed) != 1 || claimed[0].ID != jobID {
		t.Fatalf("claimed requeued job = %#v, err=%v", claimed, err)
	}
	if err := tb.connector.Store.Complete(tb.ctx, jobID, claimed[0].Attempts, queued.OriginID); err != nil {
		t.Fatal(err)
	}
	client.processSendResult(sendResult{jobID: jobID, event: &queued, state: reliability.JobSent})

	waitForCondition(t, 3*time.Second, func() bool {
		rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID)
		return err == nil && rec == nil
	}, "blocked send cleanup after replay")
	waitForCondition(t, 3*time.Second, func() bool {
		for _, body := range snapshotMessageBodies(tb, portal.MXID, client.UserLogin.User.MXID) {
			if body == "secret body" {
				return true
			}
		}
		return false
	}, "replayed Matrix message")
	// The replay must be the newest Matrix message and use the owner intent.
	var lastMessage recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID == portal.MXID && evt.Type == event.EventMessage && evt.Sender == client.UserLogin.User.MXID {
			lastMessage = evt
		}
	}
	var replayed struct {
		MsgType string `json:"msgtype"`
		Body    string `json:"body"`
	}
	if err := json.Unmarshal(lastMessage.Content, &replayed); err != nil ||
		replayed.MsgType != string(event.MsgText) || replayed.Body != "secret body" {
		t.Fatalf("replayed Matrix message = %s err=%v", lastMessage.Content, err)
	}
	if len(snapshotRedactions(tb)) != 1 {
		t.Fatalf("replay triggered another redaction: %#v", snapshotRedactions(tb))
	}
	ref, err := tb.connector.Store.ResolveRef(tb.ctx, string(client.UserLogin.ID), queued.Chat.PortalID(),
		queued.OriginID, client.Account.Bare().String())
	if err != nil || ref != string(client.outboundBridgeID(queued.Chat, queued.OriginID)) {
		t.Fatalf("replayed message ref = %q, err=%v", ref, err)
	}
}

func TestBlockedOMEMOSendRejectionDiscardsPayload(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 88, "Laptop")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$reject-orig:test", "rejected body")
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 88, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, &queued, cause)
	waitBlockedSendRedacted(t, tb, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "decision prompt")

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$reject:test", "no"); err == nil {
		t.Fatal("rejection answer should be consumed locally")
	}
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
		t.Fatalf("job after rejection = %#v, err=%v", job, err)
	}
	if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
		t.Fatalf("blocked send after rejection = %#v, err=%v", rec, err)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "Rejected") || !strings.Contains(edits[0].Body, "will not be sent") {
		t.Fatalf("rejection acknowledgement = %#v", edits)
	}
	for _, body := range snapshotMessageBodies(tb, portal.MXID, client.UserLogin.User.MXID) {
		if body == "rejected body" {
			t.Fatal("rejected blocked message was replayed")
		}
	}
}

func TestBlockedControlEventFallsBackToFailureNotice(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 99, "Edit device")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	ev := &messaging.Event{
		Kind: messaging.EventEdit, Account: client.Account, Chat: messaging.DirectChat(peer), Sender: client.Account,
		OriginID: "edit-origin", MatrixEventID: "$edit:test", Replaces: "remote-1", Body: "edited", Timestamp: time.Now().UTC(),
	}
	jobID, err := client.getEngine().Enqueue(tb.ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 99, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, ev, cause)
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
		t.Fatalf("non-replayable blocked job = %#v, err=%v", job, err)
	}
	if rec, _ := tb.connector.Store.GetBlockedSend(tb.ctx, ev.OriginID); rec != nil {
		t.Fatalf("control event created a replay snapshot: %#v", rec)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		statuses := tb.matrix.snapshotStatuses()
		return len(statuses) == 1 && statuses[0].Status == event.MessageStatusFail
	}, "fallback failure status")
	waitForCondition(t, 3*time.Second, func() bool {
		return len(decisionNotices(tb, portal.MXID)) >= 1
	}, "fallback decision prompt")
}

func TestReconcileBlockedSendsRetriesRedactionReplaysAndRestoresPrompt(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 111, "Reconcile device")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	// A sent blocked job whose snapshot still needs redaction and replay.
	sentJobID, sentEv := sendBlockedTestMessage(t, tb, client, portal, "$replay:test", "replayed later")
	sentJob, err := tb.connector.Store.Get(tb.ctx, sentJobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.Complete(tb.ctx, sentJobID, sentJob.Attempts, sentEv.OriginID); err != nil {
		t.Fatalf("complete job: %v", err)
	}
	if err := tb.connector.Store.SaveBlockedSend(tb.ctx, storeBlockedSendForTest(client, sentJobID, sentEv.OriginID, string(portal.MXID), "$replay:test", "replayed later")); err != nil {
		t.Fatal(err)
	}

	// A still-blocked job with a missing decision prompt and unredacted snapshot.
	blockedJobID, blockedEv := sendBlockedTestMessage(t, tb, client, portal, "$blocked:test", "still waiting")
	blockedJob, _ := tb.connector.Store.Get(tb.ctx, blockedJobID)
	if err := tb.connector.Store.Block(tb.ctx, blockedJobID, blockedJob.Attempts, "approval needed"); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.SaveBlockedSend(tb.ctx, storeBlockedSendForTest(client, blockedJobID, blockedEv.OriginID, string(portal.MXID), "$blocked:test", "still waiting")); err != nil {
		t.Fatal(err)
	}
	// A snapshot whose outbox job disappeared still needs its redaction retried
	// before the stale snapshot is dropped.
	if err := tb.connector.Store.SaveBlockedSend(tb.ctx, storeBlockedSendForTest(client, "missing-job", "orphan-origin", string(portal.MXID), "$orphan:test", "orphan body")); err != nil {
		t.Fatal(err)
	}

	client.reconcileBlockedSends(tb.ctx)

	waitForCondition(t, 3*time.Second, func() bool {
		rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, sentEv.OriginID)
		return err == nil && rec == nil
	}, "sent blocked job replay cleanup")
	waitForCondition(t, 3*time.Second, func() bool {
		rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, blockedEv.OriginID)
		return err == nil && rec != nil && rec.Redacted
	}, "blocked job redaction")
	waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "restored prompt")
	waitForCondition(t, 3*time.Second, func() bool {
		rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, "orphan-origin")
		return err == nil && rec == nil
	}, "orphan blocked snapshot cleanup")
	redactions := snapshotRedactions(tb)
	if len(redactions) != 3 {
		t.Fatalf("reconcile redactions = %#v", redactions)
	}
	redactedIDs := map[id.EventID]bool{}
	for _, redaction := range redactions {
		var content struct {
			Redacts id.EventID `json:"redacts"`
		}
		if err := json.Unmarshal(redaction.Content, &content); err != nil {
			t.Fatal(err)
		}
		redactedIDs[content.Redacts] = true
	}
	if !redactedIDs["$replay:test"] || !redactedIDs["$blocked:test"] || !redactedIDs["$orphan:test"] {
		t.Fatalf("reconciled redactions = %#v", redactedIDs)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, body := range snapshotMessageBodies(tb, portal.MXID, client.UserLogin.User.MXID) {
			if body == "replayed later" {
				return true
			}
		}
		return false
	}, "reconciled replay")
	if _, err := tb.connector.Store.Get(tb.ctx, blockedJobID); err != nil {
		t.Fatalf("blocked job changed during reconcile: %v", err)
	}
}

func TestBlockedSendRedactionRetriesAndFallsBackToBot(t *testing.T) {
	parallelTest(t)
	t.Run("transient retry", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 131, "Retry device")
		portal := directPortalWithMembers(t, tb, client, peer, false)
		tb.matrix.setRedactFailures(1)
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$retry:test", "retry body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 131, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "retry decision prompt")
		redactions := snapshotRedactions(tb)
		if len(redactions) != 1 || redactions[0].Sender != client.UserLogin.User.MXID {
			t.Fatalf("redaction retry events = %#v", redactions)
		}
	})

	t.Run("bridge bot fallback", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 132, "Fallback device")
		portal := directPortalWithMembers(t, tb, client, peer, false)
		tb.matrix.setUserIntentError(errors.New("double puppet unavailable"))
		client.UserLogin.User.LogoutDoublePuppet(tb.ctx)
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$fallback:test", "fallback body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 132, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "fallback decision prompt")
		redactions := snapshotRedactions(tb)
		if len(redactions) != 1 || redactions[0].Sender != id.UserID("@xmppbot:test") {
			t.Fatalf("fallback redaction events = %#v", redactions)
		}
	})
}

func TestBlockedSendSharedRoomPointerAndBotApproval(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 141, "Shared device")
	portal := directPortalWithMembers(t, tb, client, peer, true)
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")

	jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$shared-orig:test", "shared secret body")
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 141, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, &queued, cause)
	waitBlockedSendRedacted(t, tb, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool {
		return len(decisionNotices(tb, "!management:test")) >= 1 && len(decisionNotices(tb, portal.MXID)) >= 1
	}, "shared room pointer and bot prompt")
	shared := decisionNotices(tb, portal.MXID)
	if len(shared) != 1 || !strings.Contains(shared[0], "removed") ||
		!strings.Contains(shared[0], "private chat with the bridge bot") {
		t.Fatalf("shared replay pointer = %#v", shared)
	}
	for _, forbidden := range []string{peer.String(), "141", "shared secret body", "Fingerprint"} {
		if strings.Contains(shared[0], forbidden) {
			t.Fatalf("shared replay pointer leaked %q: %q", forbidden, shared[0])
		}
	}
	prompts := decisionNotices(tb, "!management:test")
	if len(prompts) != 1 || !containsPlain(prompts[0], "was removed") || !containsPlain(prompts[0], "sent again") {
		t.Fatalf("bot decision prompt = %#v", prompts)
	}
	if !tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$approve-shared:test", client.UserLogin.User, "all") {
		t.Fatal("approval in bot room was not handled")
	}
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobQueued || len(job.Payload) == 0 {
		t.Fatalf("job after bot approval = %#v, err=%v", job, err)
	}
	edits := decisionEdits(tb, "!management:test")
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "sent again automatically") {
		t.Fatalf("bot approval acknowledgement = %#v", edits)
	}
}

func TestOMEMOTrustCommandRequeuesAndRejectDiscardsBlockedSends(t *testing.T) {
	parallelTest(t)
	commandEvent := func(tb *testBridge, client *XMPPClient) *commands.Event {
		log := zerolog.Nop()
		return &commands.Event{
			Bot: tb.bridge.Bot, Bridge: tb.bridge, User: client.UserLogin.User,
			RoomID: "!commands:test", OrigRoomID: "!commands:test", Ctx: tb.ctx, Log: &log,
		}
	}
	t.Run("trust requeues", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 151, "Command trust")
		portal := directPortalWithMembers(t, tb, client, peer, false)
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$cmd-trust:test", "trust command body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 151, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		tb.connector.commandOMEMOTrust(commandEvent(tb, client), "trust", []string{peer.String(), "151", "omemo2", client.Account.Bare().String()})
		job, err := tb.connector.Store.Get(tb.ctx, jobID)
		if err != nil || job.State != reliability.JobQueued || len(job.Payload) == 0 {
			t.Fatalf("job after manual trust = %#v, err=%v", job, err)
		}
		if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec == nil {
			t.Fatalf("manual trust removed replay snapshot early: %#v, %v", rec, err)
		}
	})
	t.Run("reject discards", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 152, "Command reject")
		portal := directPortalWithMembers(t, tb, client, peer, false)
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$cmd-reject:test", "reject command body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 152, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		tb.connector.commandOMEMOTrust(commandEvent(tb, client), "reject", []string{peer.String(), "152", "omemo2", client.Account.Bare().String()})
		job, err := tb.connector.Store.Get(tb.ctx, jobID)
		if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
			t.Fatalf("job after manual reject = %#v, err=%v", job, err)
		}
		if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
			t.Fatalf("manual reject kept replay snapshot: %#v, %v", rec, err)
		}
	})
}

func backdateBlockedSend(t *testing.T, tb *testBridge, jobID, originID string, at time.Time) {
	t.Helper()
	if _, err := tb.connector.Store.Exec(tb.ctx,
		`UPDATE mautrix_xmpp_outbox SET created_at = $1, updated_at = $1 WHERE id = $2`,
		at.UTC().UnixNano(), jobID); err != nil {
		t.Fatalf("backdate blocked job: %v", err)
	}
	if _, err := tb.connector.Store.Exec(tb.ctx,
		`UPDATE mautrix_xmpp_blocked_sends SET created_at = $1, updated_at = $1 WHERE origin_id = $2`,
		at.UTC().UnixNano(), originID); err != nil {
		t.Fatalf("backdate blocked send: %v", err)
	}
}

func TestExpiredBlockedMessageIsDiscardedNotifiedAndPromptRetired(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 201, "Expiring device")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$expire:test", "expiring secret body")
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 201, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, &queued, cause)
	waitBlockedSendRedacted(t, tb, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "decision prompt")

	backdateBlockedSend(t, tb, jobID, queued.OriginID, time.Now().UTC().Add(-reliability.BlockedMessageRetention-time.Minute))
	expired := tb.connector.expireBlockedMessages(tb.ctx, time.Now().UTC())
	if expired != 1 {
		t.Fatalf("expired messages = %d, want 1", expired)
	}
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
		t.Fatalf("expired blocked job = %#v, err=%v", job, err)
	}
	if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
		t.Fatalf("expired blocked snapshot = %#v, err=%v", rec, err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, body := range snapshotMessageBodies(tb, portal.MXID, "@xmppbot:test") {
			if strings.Contains(body, "within 2 hours") && strings.Contains(body, "will not be sent") {
				return true
			}
		}
		return false
	}, "expired message notice")
	for _, body := range snapshotMessageBodies(tb, portal.MXID, "") {
		if strings.Contains(body, "expiring secret body") {
			t.Fatalf("expiry notice leaked message content: %q", body)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool {
		edits := decisionEdits(tb, portal.MXID)
		return len(edits) == 1 && strings.Contains(edits[0].Body, "expired after 2 hours") && strings.Contains(edits[0].Body, "was not sent")
	}, "expired decision prompt retirement")
	if requests, err := tb.connector.Store.ListDecisionRequestsForScope(tb.ctx, string(client.UserLogin.User.MXID), contactDecisionScope(client.Account.Bare().String(), peer.String())); err != nil || len(requests) != 0 {
		t.Fatalf("expired decision requests = %#v, err=%v", requests, err)
	}
}

func TestLateApprovalAfterExpiryDoesNotSendHeldMessage(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 202, "Late device")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$late:test", "late approval body")
	cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
		JID: peer.String(), DeviceID: 202, Protocol: omemo.Protocol2,
	}}}
	failBlockedJob(t, tb, client, jobID, &queued, cause)
	waitBlockedSendRedacted(t, tb, queued.OriginID)
	waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "decision prompt")

	backdateBlockedSend(t, tb, jobID, queued.OriginID, time.Now().UTC().Add(-reliability.BlockedMessageRetention-time.Minute))
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$late-approve:test", "all"); err == nil {
		t.Fatal("late approval answer should be consumed locally")
	}
	job, err := tb.connector.Store.Get(tb.ctx, jobID)
	if err != nil || job.State != reliability.JobDead || len(job.Payload) != 0 {
		t.Fatalf("late-approved expired job = %#v, err=%v", job, err)
	}
	if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
		t.Fatalf("late-approved expired snapshot = %#v, err=%v", rec, err)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || strings.Contains(edits[0].Body, "sent again automatically") || !strings.Contains(edits[0].Body, "was not sent") {
		t.Fatalf("late approval acknowledgement = %#v", edits)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, body := range snapshotMessageBodies(tb, portal.MXID, "@xmppbot:test") {
			if strings.Contains(body, "within 2 hours") {
				return true
			}
		}
		return false
	}, "late approval expiry notice")
}

func TestDeleteChatAndLogoutRemoveBlockedMessageCaches(t *testing.T) {
	parallelTest(t)
	t.Run("delete chat", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 203, "Delete chat device")
		portal := directPortalWithMembers(t, tb, client, peer, false)

		// Queue a second message so a live pending cache entry exists too.
		if _, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
				Event:   &event.Event{ID: "$pending-second:test", Sender: client.UserLogin.User.MXID, RoomID: portal.MXID, Type: event.EventMessage},
				Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "second cached body"}, Portal: portal,
			},
		}); err != nil {
			t.Fatalf("second HandleMatrixMessage: %v", err)
		}
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$delete-orig:test", "delete cached body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 203, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "decision prompt")
		if len(client.pending) == 0 {
			t.Fatal("expected one pending message before chat deletion")
		}
		if err := client.HandleMatrixDeleteChat(tb.ctx, &bridgev2.MatrixDeleteChat{Portal: portal}); err != nil {
			t.Fatalf("HandleMatrixDeleteChat: %v", err)
		}
		if len(client.pending) != 0 {
			t.Fatalf("pending message cache survived chat deletion: %d", len(client.pending))
		}
		if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
			t.Fatalf("blocked snapshot survived chat deletion: %#v, err=%v", rec, err)
		}
		if _, err := tb.connector.Store.Get(tb.ctx, jobID); !errors.Is(err, reliability.ErrJobNotFound) {
			t.Fatalf("blocked outbox job survived chat deletion: %v", err)
		}
		requests, err := tb.connector.Store.ListDecisionRequestsForScope(tb.ctx, string(client.UserLogin.User.MXID), contactDecisionScope(client.Account.Bare().String(), peer.String()))
		if err != nil || len(requests) != 0 {
			t.Fatalf("decision request survived chat deletion: %#v, err=%v", requests, err)
		}
		waitForCondition(t, 3*time.Second, func() bool {
			edits := decisionEdits(tb, portal.MXID)
			return len(edits) == 1 && strings.Contains(edits[0].Body, "chat was deleted")
		}, "deleted-chat prompt retirement")
	})

	t.Run("logout", func(t *testing.T) {
		tb := newTestBridge(t, nil)
		client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
		peer := identity.MustParseJID("peer@example.org")
		seedUntrustedOMEMODevice(t, tb, client, peer, 204, "Logout device")
		portal := directPortalWithMembers(t, tb, client, peer, false)
		if _, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
				Event:   &event.Event{ID: "$logout-pending:test", Sender: client.UserLogin.User.MXID, RoomID: portal.MXID, Type: event.EventMessage},
				Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "logout cached body"}, Portal: portal,
			},
		}); err != nil {
			t.Fatalf("pending HandleMatrixMessage: %v", err)
		}
		jobID, queued := sendBlockedTestMessage(t, tb, client, portal, "$logout-orig:test", "logout blocked body")
		cause := &engine.OMEMOUntrustedError{Devices: []engine.OMEMOUntrustedDevice{{
			JID: peer.String(), DeviceID: 204, Protocol: omemo.Protocol2,
		}}}
		failBlockedJob(t, tb, client, jobID, &queued, cause)
		waitBlockedSendRedacted(t, tb, queued.OriginID)
		waitForCondition(t, 3*time.Second, func() bool { return len(decisionNotices(tb, portal.MXID)) >= 1 }, "decision prompt")
		if len(client.pending) == 0 {
			t.Fatal("expected pending message before logout")
		}
		client.LogoutRemote(tb.ctx)
		if len(client.pending) != 0 {
			t.Fatalf("pending message cache survived logout: %d", len(client.pending))
		}
		if rec, err := tb.connector.Store.GetBlockedSend(tb.ctx, queued.OriginID); err != nil || rec != nil {
			t.Fatalf("blocked snapshot survived logout: %#v, err=%v", rec, err)
		}
		if _, err := tb.connector.Store.Get(tb.ctx, jobID); !errors.Is(err, reliability.ErrJobNotFound) {
			t.Fatalf("blocked outbox job survived logout: %v", err)
		}
		requests, err := tb.connector.Store.ListDecisionRequestsForScope(tb.ctx, string(client.UserLogin.User.MXID), contactDecisionScope(client.Account.Bare().String(), peer.String()))
		if err != nil || len(requests) != 0 {
			t.Fatalf("decision request survived logout: %#v, err=%v", requests, err)
		}
	})
}
