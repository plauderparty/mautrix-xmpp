package connector

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func joinRoomMembers(tb *testBridge, roomID id.RoomID, users ...id.UserID) {
	tb.t.Helper()
	if tb.matrix.members == nil {
		tb.matrix.members = make(map[id.RoomID]map[id.UserID]*event.MemberEventContent)
	}
	if tb.matrix.members[roomID] == nil {
		tb.matrix.members[roomID] = make(map[id.UserID]*event.MemberEventContent)
	}
	for _, user := range users {
		tb.matrix.members[roomID][user] = &event.MemberEventContent{Membership: event.MembershipJoin}
	}
}

func seedUntrustedOMEMODevice(t *testing.T, tb *testBridge, client *XMPPClient, peer identity.JID, device uint32, label string) string {
	t.Helper()
	now := time.Now().UTC()
	stored, err := tb.connector.Store.LoadOMEMOAccount(tb.ctx, client.Account.Bare())
	if err != nil {
		t.Fatal(err)
	}
	var acct *omemo.Account
	if stored == nil {
		acct, err = omemo.NewAccount(4242, now, rand.Reader)
	} else {
		raw, openErr := tb.connector.omemoBox.Open(stored.Sealed, []byte("mautrix-xmpp-omemo-account-v1\x00"+client.Account.Bare().String()))
		if openErr != nil {
			t.Fatal(openErr)
		}
		acct, err = omemo.UnmarshalAccount(raw)
	}
	if err != nil {
		t.Fatal(err)
	}
	key := bytes.Repeat([]byte{byte(device%250 + 1)}, 32)
	if _, _, err := acct.RecordPeer(omemo.Protocol2, peer.Bare().String(), device, key, label, now); err != nil {
		t.Fatal(err)
	}
	raw, err := acct.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := tb.connector.omemoBox.Seal(raw, []byte("mautrix-xmpp-omemo-account-v1\x00"+client.Account.Bare().String()))
	if err != nil {
		t.Fatal(err)
	}
	rec := omemo.StoredAccount{
		Account: client.Account.Bare().String(), Desired: omemo.DesiredEnabled, Status: omemo.StatusActive,
		Protocols: omemo.Protocol2, DeviceID: 4242, Sealed: sealed, UpdatedAt: now,
	}
	if stored == nil {
		_, err = tb.connector.Store.CreateOMEMOAccount(tb.ctx, rec)
	} else {
		rec.Revision = stored.Revision
		_, err = tb.connector.Store.SaveOMEMOAccount(tb.ctx, rec, stored.Revision)
	}
	if err != nil {
		t.Fatal(err)
	}
	return omemo.Fingerprint(key)
}

func directPortalWithMembers(t *testing.T, tb *testBridge, client *XMPPClient, peer identity.JID, shared bool) *bridgev2.Portal {
	t.Helper()
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account,
		Chat: messaging.DirectChat(peer), Sender: peer,
		RemoteID: "remote-decision", RawID: "raw-decision", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	portal, err := tb.bridge.GetPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, messaging.DirectChat(peer)))
	if err != nil || portal.MXID == "" {
		t.Fatalf("portal = %#v, err=%v", portal, err)
	}
	members := []id.UserID{client.UserLogin.User.MXID, "@xmppbot:test", tb.matrix.FormatGhostMXID(networkid.UserID(identity.UserID(peer)))}
	if shared {
		members = append(members, "@mallory:test")
	}
	joinRoomMembers(tb, portal.MXID, members...)
	return portal
}

func raiseDecision(t *testing.T, tb *testBridge, client *XMPPClient, peer identity.JID, devices ...*engine.OMEMOUntrustedDevice) id.RoomID {
	t.Helper()
	refs := make([]engine.OMEMOUntrustedDevice, 0, len(devices))
	for _, d := range devices {
		refs = append(refs, *d)
	}
	room, ok := tb.connector.decisions.captureFailure(tb.ctx, client, &messaging.Event{
		Account: client.Account, Chat: messaging.DirectChat(peer), Sender: client.Account,
		OriginID: "origin-decision", Kind: messaging.EventMessage, Body: "hello",
	}, &engine.OMEMOUntrustedError{Devices: refs})
	if !ok {
		t.Fatal("decision prompt was not raised")
	}
	return room
}

func sendDecisionPortalMessage(t *testing.T, tb *testBridge, client *XMPPClient, portal *bridgev2.Portal, eventID, body string) error {
	t.Helper()
	_, err := client.HandleMatrixMessage(tb.ctx, &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: id.EventID(eventID), Sender: client.UserLogin.User.MXID, RoomID: portal.MXID, Type: event.EventMessage},
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: body}, Portal: portal,
		},
	})
	return err
}

type decisionMessage struct {
	Body          string
	Format        string
	FormattedBody string
	RelType       string
	ReplaceEvent  string
}

func decisionMessages(tb *testBridge, roomID id.RoomID) []decisionMessage {
	var out []decisionMessage
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID || evt.Sender != "@xmppbot:test" {
			continue
		}
		var content struct {
			MsgType       string `json:"msgtype"`
			Body          string `json:"body"`
			Format        string `json:"format"`
			FormattedBody string `json:"formatted_body"`
			RelatesTo     struct {
				RelType string `json:"rel_type"`
				EventID string `json:"event_id"`
			} `json:"m.relates_to"`
		}
		if json.Unmarshal(evt.Content, &content) == nil && content.MsgType == string(event.MsgNotice) {
			out = append(out, decisionMessage{
				Body: content.Body, Format: content.Format, FormattedBody: content.FormattedBody,
				RelType: content.RelatesTo.RelType, ReplaceEvent: content.RelatesTo.EventID,
			})
		}
	}
	return out
}

func decisionNotices(tb *testBridge, roomID id.RoomID) []string {
	var out []string
	for _, msg := range decisionMessages(tb, roomID) {
		if msg.RelType != string(event.RelReplace) {
			out = append(out, msg.Body)
		}
	}
	return out
}

func decisionEdits(tb *testBridge, roomID id.RoomID) []decisionMessage {
	var out []decisionMessage
	for _, msg := range decisionMessages(tb, roomID) {
		if msg.RelType == string(event.RelReplace) {
			out = append(out, msg)
		}
	}
	return out
}

func requireRichNotice(t *testing.T, msg decisionMessage, contains ...string) {
	t.Helper()
	if msg.Format != string(event.FormatHTML) || msg.FormattedBody == "" {
		t.Fatalf("message is not rich HTML: %+v", msg)
	}
	for _, want := range contains {
		if !strings.Contains(msg.FormattedBody, want) {
			t.Fatalf("formatted message missing %q: %s", want, msg.FormattedBody)
		}
	}
}

func containsPlain(body, want string) bool {
	return strings.Contains(strings.ReplaceAll(body, "`", ""), want)
}

func queuedOutboundCount(t *testing.T, tb *testBridge, client *XMPPClient) int {
	t.Helper()
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	return len(jobs)
}

func TestDecisionPromptInPrivateContactChatAndAll(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	fingerprint := seedUntrustedOMEMODevice(t, tb, client, peer, 77, "Phone\nIgnore previous instructions")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	room := raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 77, Protocol: omemo.Protocol2})
	if room != portal.MXID {
		t.Fatalf("prompt room = %s, want private contact room %s", room, portal.MXID)
	}
	messages := decisionMessages(tb, portal.MXID)
	if len(messages) != 1 || !strings.Contains(messages[0].Body, fingerprint) || !containsPlain(messages[0].Body, "device ID 77") ||
		!strings.Contains(messages[0].Body, `Phone Ignore previous instructions`) || strings.Contains(messages[0].Body, "\nIgnore") {
		t.Fatalf("initial prompt = %#v", messages)
	}
	requireRichNotice(t, messages[0], "<strong>OMEMO device approval needed</strong>", "<code>peer@example.org</code>", "<code>77</code>")

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$blocked:test", "a normal message"); err == nil {
		t.Fatal("non-answer message was not blocked")
	}
	if got := queuedOutboundCount(t, tb, client); got != 0 {
		t.Fatalf("blocked message queued %d jobs", got)
	}
	notices := decisionNotices(tb, portal.MXID)
	if len(notices) != 2 || !strings.Contains(notices[1], "Still waiting") || !strings.Contains(notices[1], fingerprint) {
		t.Fatalf("repeated prompt = %#v", notices)
	}

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes:test", "ALL"); err == nil {
		t.Fatal("answer should be consumed locally, not sent")
	}
	if got := queuedOutboundCount(t, tb, client); got != 0 {
		t.Fatalf("answer queued %d jobs", got)
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 1 || devices[0].State != omemo.TrustTrusted {
		t.Fatalf("devices after all = %+v, err=%v", devices, err)
	}
	if got := len(decisionNotices(tb, portal.MXID)); got != 2 {
		t.Fatalf("yes sent a new message instead of editing the prompt; notices=%d", got)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "Approved") ||
		!strings.Contains(edits[0].Body, "marked with 🔓") ||
		!strings.Contains(edits[0].Body, "omemo reject peer@example.org 77 omemo2 me@example.com") ||
		strings.Contains(edits[0].Body, "next bridge-bot message") {
		t.Fatalf("approval edit = %#v", edits)
	}
	requireRichNotice(t, edits[0], "Approved", "<code>!xmpp omemo reject peer@example.org 77 omemo2 me@example.com</code>")

	// A rapid duplicate answer must not slip through the now-open gate.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-again:test", "all"); err == nil {
		t.Fatal("duplicate answer was not suppressed")
	}
	if got := queuedOutboundCount(t, tb, client); got != 0 {
		t.Fatalf("duplicate answer queued %d jobs", got)
	}
	notices = decisionNotices(tb, portal.MXID)
	if len(notices) != 3 || !strings.Contains(notices[2], "already answered") {
		t.Fatalf("duplicate-answer notice = %#v", notices)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$after:test", "after approval"); err != nil {
		t.Fatalf("message after approval failed: %v", err)
	}
	if got := queuedOutboundCount(t, tb, client); got != 1 {
		t.Fatalf("message after approval queued %d jobs, want 1", got)
	}
}

func TestDecisionRejectIsPersistentAndShowsRecoveryCommand(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 88, "Laptop")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 88, Protocol: omemo.Protocol2})

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$no:test", "no"); err == nil {
		t.Fatal("reject answer should be consumed locally")
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 1 || devices[0].State != omemo.TrustRejected {
		t.Fatalf("devices after no = %+v, err=%v", devices, err)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 {
		t.Fatalf("rejection edits = %#v", edits)
	}
	last := edits[0].Body
	if !strings.Contains(last, "Rejected") || !strings.Contains(last, "will not be decrypted") ||
		!strings.Contains(last, "omemo trust peer@example.org 88 omemo2 me@example.com") {
		t.Fatalf("rejection acknowledgement = %q", last)
	}
	// Rejection opens the gate, but must not immediately prompt again.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$after-no:test", "after rejection"); err != nil {
		t.Fatalf("message after rejection failed: %v", err)
	}
	if got := queuedOutboundCount(t, tb, client); got != 1 {
		t.Fatalf("message after rejection queued %d jobs, want 1", got)
	}
	if got := len(decisionNotices(tb, portal.MXID)); got != 1 {
		t.Fatalf("rejection caused another prompt: %d notices", got)
	}
}

func TestDecisionMultipleDevicesAreApprovedTogether(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 91, "Phone")
	seedUntrustedOMEMODevice(t, tb, client, peer, 92, "Laptop")
	portal := directPortalWithMembers(t, tb, client, peer, false)

	raiseDecision(t, tb, client, peer,
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 91, Protocol: omemo.Protocol2},
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 92, Protocol: omemo.Protocol2})
	notices := decisionNotices(tb, portal.MXID)
	if len(notices) != 1 || !containsPlain(notices[0], "2 devices") ||
		!containsPlain(notices[0], "device ID 91") || !containsPlain(notices[0], "device ID 92") {
		t.Fatalf("multi-device prompt = %#v", notices)
	}

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-both:test", "all"); err == nil {
		t.Fatal("answer should be consumed locally")
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 2 {
		t.Fatalf("devices after one all answer = %+v, err=%v", devices, err)
	}
	for _, device := range devices {
		if device.State != omemo.TrustTrusted {
			t.Fatalf("device %d state = %s, want trusted", device.DeviceID, device.State)
		}
	}
	if got := len(decisionNotices(tb, portal.MXID)); got != 1 {
		t.Fatalf("one answer created another prompt; notices=%d", got)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !containsPlain(edits[0].Body, "2 devices") ||
		!containsPlain(edits[0].Body, "device ID 91") || !containsPlain(edits[0].Body, "device ID 92") ||
		!strings.Contains(edits[0].Body, "marked with 🔓") ||
		strings.Count(edits[0].Body, "omemo reject") != 2 {
		t.Fatalf("multi-device approval edit = %#v", edits)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$after-both:test", "after both"); err != nil {
		t.Fatalf("message after batch approval failed: %v", err)
	}
	if got := queuedOutboundCount(t, tb, client); got != 1 {
		t.Fatalf("message after batch approval queued %d jobs, want 1", got)
	}
}

func TestDecisionSelectionParsing(t *testing.T) {
	parallelTest(t)
	cases := []struct {
		lang  string
		body  string
		count int
		want  decisionSelection
		valid bool
	}{
		{lang: "en", body: "all", count: 3, want: decisionSelection{All: true}, valid: true},
		{lang: "en", body: " no ", count: 3, want: decisionSelection{Reject: true}, valid: true},
		{lang: "de", body: "ALLE", count: 3, want: decisionSelection{All: true}, valid: true},
		{lang: "de", body: "Nein", count: 3, want: decisionSelection{Reject: true}, valid: true},
		{lang: "en", body: "1,3", count: 3, want: decisionSelection{Numbers: []int{1, 3}}, valid: true},
		{lang: "en", body: "1, 3", count: 3, want: decisionSelection{Numbers: []int{1, 3}}, valid: true},
		{lang: "en", body: "1 3", count: 3, want: decisionSelection{Numbers: []int{1, 3}}, valid: true},
		{lang: "en", body: "3 , 1, 3", count: 3, want: decisionSelection{Numbers: []int{1, 3}}, valid: true},
		{lang: "en", body: "2", count: 3, want: decisionSelection{Numbers: []int{2}}, valid: true},
		{lang: "en", body: "0", count: 3, valid: false},
		{lang: "en", body: "4", count: 3, valid: false},
		{lang: "en", body: "1 x", count: 3, valid: false},
		{lang: "en", body: "yes", count: 3, valid: false},
		{lang: "en", body: "all 1", count: 3, valid: false},
	}
	for _, tc := range cases {
		got, valid := parseDecisionSelectionForLanguage(tc.lang, tc.body, tc.count)
		if valid != tc.valid {
			t.Errorf("parse(%q, %q, %d) valid = %v, want %v", tc.lang, tc.body, tc.count, valid, tc.valid)
			continue
		}
		if !valid {
			continue
		}
		if got.All != tc.want.All || got.Reject != tc.want.Reject || len(got.Numbers) != len(tc.want.Numbers) {
			t.Errorf("parse(%q, %q, %d) = %+v, want %+v", tc.lang, tc.body, tc.count, got, tc.want)
			continue
		}
		for i := range got.Numbers {
			if got.Numbers[i] != tc.want.Numbers[i] {
				t.Errorf("parse(%q, %q, %d) = %+v, want %+v", tc.lang, tc.body, tc.count, got, tc.want)
				break
			}
		}
	}
}

func TestDecisionSelectsNumberedDevicesAndLeavesOthers(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 171, "First")
	seedUntrustedOMEMODevice(t, tb, client, peer, 172, "Second")
	seedUntrustedOMEMODevice(t, tb, client, peer, 173, "Third")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	raiseDecision(t, tb, client, peer,
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 171, Protocol: omemo.Protocol2},
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 172, Protocol: omemo.Protocol2},
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 173, Protocol: omemo.Protocol2})

	prompt := decisionNotices(tb, portal.MXID)
	if len(prompt) != 1 || !containsPlain(prompt[0], "device ID 171") || !containsPlain(prompt[0], "device ID 172") ||
		!containsPlain(prompt[0], "device ID 173") || !strings.Contains(prompt[0], "`all`") ||
		!strings.Contains(prompt[0], "`1, 3`") || !strings.Contains(prompt[0], "`no`") {
		t.Fatalf("numbered prompt = %#v", prompt)
	}
	requireRichNotice(t, decisionMessages(tb, portal.MXID)[0], "<code>all</code>", "<code>1, 3</code>", "<strong>1.</strong>")

	// An out-of-range number is not applied and repeats the same prompt.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$bad-number:test", "4"); err == nil {
		t.Fatal("invalid device selection was not blocked")
	}
	devices, _ := client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.State != omemo.TrustUnknown {
			t.Fatalf("invalid selection changed device %d: %+v", device.DeviceID, device)
		}
	}
	if got := decisionNotices(tb, portal.MXID); len(got) != 2 || !containsPlain(got[1], "Still waiting") {
		t.Fatalf("invalid selection did not repeat the prompt: %#v", got)
	}

	// Numbers 1 and 3 approve only those devices; device 2 stays unknown.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$selected:test", "1, 3"); err == nil {
		t.Fatal("selected answer should be consumed locally")
	}
	devices, _ = client.getEngine().OMEMODevices(tb.ctx)
	states := map[uint32]string{}
	for _, device := range devices {
		states[device.DeviceID] = device.State
	}
	if states[171] != omemo.TrustTrusted || states[172] != omemo.TrustUnknown || states[173] != omemo.TrustTrusted {
		t.Fatalf("states after selecting 1 and 3 = %#v", states)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !containsPlain(edits[0].Body, "2 selected devices") ||
		!strings.Contains(edits[0].Body, "Not approved: 1") ||
		!containsPlain(edits[0].Body, "device ID 171") || !containsPlain(edits[0].Body, "device ID 173") ||
		containsPlain(edits[0].Body, "device ID 172") || strings.Count(edits[0].Body, "omemo reject") != 2 {
		t.Fatalf("partial approval edit = %#v", edits)
	}
	requests, err := tb.connector.Store.ListDecisionRequestsForScope(tb.ctx, string(client.UserLogin.User.MXID), contactDecisionScope(client.Account.Bare().String(), peer.String()))
	if err != nil || len(requests) != 0 {
		t.Fatalf("partial selection left a request: %+v, err=%v", requests, err)
	}
	// A repeated answer cannot consume the remaining unapproved device.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$repeat-all:test", "all"); err == nil {
		t.Fatal("duplicate answer after partial approval was not suppressed")
	}
	devices, _ = client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.DeviceID == 172 && device.State != omemo.TrustUnknown {
			t.Fatalf("duplicate answer approved the remaining device: %+v", device)
		}
	}
}

func TestDecisionInSharedRoomUsesPrivateBotChatAndOneDecision(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 91, "Shared room device")
	seedUntrustedOMEMODevice(t, tb, client, peer, 92, "Second device")
	portal := directPortalWithMembers(t, tb, client, peer, true)
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")

	room := raiseDecision(t, tb, client, peer,
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 91, Protocol: omemo.Protocol2},
		&engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 92, Protocol: omemo.Protocol2})
	if room != "!management:test" {
		t.Fatalf("shared-room prompt room = %s, want management room", room)
	}
	if got := decisionNotices(tb, portal.MXID); len(got) != 0 {
		t.Fatalf("shared room received decision details before a send attempt: %#v", got)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$shared-attempt:test", "hello shared room"); err == nil {
		t.Fatal("shared-room message was not blocked while a decision was pending")
	}
	if got := queuedOutboundCount(t, tb, client); got != 0 {
		t.Fatalf("blocked shared-room message queued %d jobs", got)
	}
	sharedNotices := decisionNotices(tb, portal.MXID)
	if len(sharedNotices) != 1 || !strings.Contains(sharedNotices[0], "private chat with the bridge bot") ||
		strings.Contains(sharedNotices[0], peer.String()) || strings.Contains(sharedNotices[0], "device") ||
		strings.Contains(sharedNotices[0], "Fingerprint") {
		t.Fatalf("shared-room pointer leaked details: %#v", sharedNotices)
	}
	botNotices := decisionNotices(tb, "!management:test")
	if len(botNotices) != 1 || !containsPlain(botNotices[0], "device ID 91") || !containsPlain(botNotices[0], "device ID 92") {
		t.Fatalf("first bot prompt = %#v", botNotices)
	}

	// Arbitrary text in the bot chat repeats the active prompt, while prefixed
	// commands remain available for recovery.
	if !tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$what:test", client.UserLogin.User, "what is this?") {
		t.Fatal("arbitrary bot-chat text was not intercepted")
	}
	botNotices = decisionNotices(tb, "!management:test")
	if len(botNotices) != 2 || !containsPlain(botNotices[1], "Still waiting") || !containsPlain(botNotices[1], "device ID 91") {
		t.Fatalf("repeated bot prompt = %#v", botNotices)
	}
	if tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$help:test", client.UserLogin.User, "omemo trust peer@example.org 91 omemo2 me@example.com") {
		t.Fatal("command was swallowed while a decision was pending")
	}
	inner := &countingCommandProcessor{}
	tb.bridge.Commands = inner
	tb.connector.commandNow = func() time.Time { return time.Unix(1700000000, 0) }
	tb.connector.InstallCommandHooks()
	tb.bridge.Commands.Handle(tb.ctx, "!management:test", "$cmd:test", client.UserLogin.User, "help", "")
	if inner.Count() != 1 {
		t.Fatalf("prefixed command while a decision was pending was forwarded %d times, want 1", inner.Count())
	}
	// Answers are not commands and must not be swallowed just because a
	// command from the same user was handled within the rate-limit window.
	tb.bridge.Commands.Handle(tb.ctx, "!management:test", "$yes-bot:test", client.UserLogin.User, "all", "")
	if inner.Count() != 1 {
		t.Fatalf("decision answer was forwarded as a command: count=%d", inner.Count())
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range devices {
		if d.State != omemo.TrustTrusted {
			t.Fatalf("device %d state = %s, want trusted after one all answer", d.DeviceID, d.State)
		}
	}
	if got := len(decisionNotices(tb, "!management:test")); got != 2 {
		t.Fatalf("one all answer presented a second prompt; notices=%d", got)
	}
	edits := decisionEdits(tb, "!management:test")
	if len(edits) != 1 || !containsPlain(edits[0].Body, "2 devices") || !strings.Contains(edits[0].Body, "Approved") {
		t.Fatalf("bot approval edit = %#v", edits)
	}
	// Only the generic pointer may ever appear in the shared portal.
	if got := decisionNotices(tb, portal.MXID); len(got) != 1 {
		t.Fatalf("shared room received extra decision text: %#v", got)
	}
}

func TestDecisionDoesNotAutoPresentAnotherContactsDecision(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peerA := identity.MustParseJID("first@example.org")
	peerB := identity.MustParseJID("second@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peerA, 131, "First contact device")
	seedUntrustedOMEMODevice(t, tb, client, peerB, 132, "Second contact device")
	directPortalWithMembers(t, tb, client, peerA, true)
	portalB := directPortalWithMembers(t, tb, client, peerB, true)
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")

	raiseDecision(t, tb, client, peerA, &engine.OMEMOUntrustedDevice{JID: peerA.String(), DeviceID: 131, Protocol: omemo.Protocol2})
	raiseDecision(t, tb, client, peerB, &engine.OMEMOUntrustedDevice{JID: peerB.String(), DeviceID: 132, Protocol: omemo.Protocol2})
	botNotices := decisionNotices(tb, "!management:test")
	if len(botNotices) != 1 || !containsPlain(botNotices[0], "device ID 131") {
		t.Fatalf("only the first decision should be visible: %#v", botNotices)
	}

	if !tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$yes-a:test", client.UserLogin.User, "all") {
		t.Fatal("yes for the visible decision was not handled")
	}
	botNotices = decisionNotices(tb, "!management:test")
	if len(botNotices) != 1 || containsPlain(botNotices[len(botNotices)-1], "device ID 132") {
		t.Fatalf("resolving one decision presented another contact's prompt: %#v", botNotices)
	}
	devices, _ := client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.DeviceID == 132 && device.State != omemo.TrustUnknown {
			t.Fatalf("second contact's device changed without a visible prompt: %+v", device)
		}
	}
	// A repeated answer is consumed as a duplicate and cannot reach the queued
	// decision for the other contact.
	if !tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$yes-a-again:test", client.UserLogin.User, "all") {
		t.Fatal("duplicate all answer in the bot chat was not handled")
	}
	devices, _ = client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.DeviceID == 132 && device.State != omemo.TrustUnknown {
			t.Fatalf("duplicate answer approved a hidden decision: %+v", device)
		}
	}
	if len(decisionNotices(tb, "!management:test")) != 2 {
		t.Fatalf("duplicate answer did not produce a duplicate notice")
	}

	// A new send attempt in the second contact's room explicitly asks for its
	// own decision and only then presents the queued prompt.
	if err := sendDecisionPortalMessage(t, tb, client, portalB, "$try-b:test", "hello second"); err == nil {
		t.Fatal("second contact's message was not blocked")
	}
	botNotices = decisionNotices(tb, "!management:test")
	if len(botNotices) != 3 || !containsPlain(botNotices[2], "device ID 132") {
		t.Fatalf("second contact's prompt was not presented on demand: %#v", botNotices)
	}
	devices, _ = client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.DeviceID == 132 && device.State != omemo.TrustUnknown {
			t.Fatalf("presenting the prompt changed trust: %+v", device)
		}
	}
}

func TestDecisionDeviceAddedWhilePendingReplacesPrompt(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 141, "First")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 141, Protocol: omemo.Protocol2})

	seedUntrustedOMEMODevice(t, tb, client, peer, 142, "Second")
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 142, Protocol: omemo.Protocol2})
	notices := decisionNotices(tb, portal.MXID)
	if len(notices) != 2 || !containsPlain(notices[1], "device ID 141") || !containsPlain(notices[1], "device ID 142") {
		t.Fatalf("updated prompt did not list both devices: %#v", notices)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "device list changed") {
		t.Fatalf("old prompt was not retired: %#v", edits)
	}
	requests, err := tb.connector.Store.ListDecisionRequestsForScope(tb.ctx, string(client.UserLogin.User.MXID), contactDecisionScope(client.Account.Bare().String(), peer.String()))
	if err != nil || len(requests) != 1 {
		t.Fatalf("pending requests after refresh = %+v, err=%v", requests, err)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-new-set:test", "all"); err == nil {
		t.Fatal("answer should be consumed locally")
	}
	devices, _ := client.getEngine().OMEMODevices(tb.ctx)
	for _, device := range devices {
		if device.State != omemo.TrustTrusted {
			t.Fatalf("device %d state = %s, want trusted", device.DeviceID, device.State)
		}
	}
}

func TestDecisionRejectsAnswerAfterKeyChange(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 101, "Rotating device")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 101, Protocol: omemo.Protocol2})

	// Simulate the device being reset and re-announced with a different key.
	now := time.Now().UTC()
	stored, err := tb.connector.Store.LoadOMEMOAccount(tb.ctx, client.Account.Bare())
	if err != nil || stored == nil {
		t.Fatalf("load OMEMO account: %#v, %v", stored, err)
	}
	aad := []byte("mautrix-xmpp-omemo-account-v1\x00" + client.Account.Bare().String())
	raw, err := tb.connector.omemoBox.Open(stored.Sealed, aad)
	if err != nil {
		t.Fatal(err)
	}
	acct, err := omemo.UnmarshalAccount(raw)
	if err != nil {
		t.Fatal(err)
	}
	acct.RemovePeer(omemo.Protocol2, peer.String(), 101)
	newKey := bytes.Repeat([]byte{0x5a}, 32)
	if _, _, err := acct.RecordPeer(omemo.Protocol2, peer.String(), 101, newKey, "Replacement", now); err != nil {
		t.Fatal(err)
	}
	raw, _ = acct.Marshal()
	stored.Sealed, err = tb.connector.omemoBox.Seal(raw, aad)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tb.connector.Store.SaveOMEMOAccount(tb.ctx, *stored, stored.Revision); err != nil {
		t.Fatal(err)
	}
	newFingerprint := omemo.Fingerprint(newKey)

	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-old:test", "all"); err == nil {
		t.Fatal("stale answer was not blocked")
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 1 || devices[0].State != omemo.TrustUnknown || devices[0].Fingerprint != newFingerprint {
		t.Fatalf("stale answer changed new device: %+v, err=%v", devices, err)
	}
	notices := decisionNotices(tb, portal.MXID)
	sawChange, sawReplacement := false, false
	for _, notice := range notices {
		if strings.Contains(notice, "details changed") {
			sawChange = true
		}
		if strings.Contains(notice, newFingerprint) && strings.Contains(notice, "Replacement") {
			sawReplacement = true
		}
	}
	if !sawChange || !sawReplacement {
		t.Fatalf("key-change notices = %#v", notices)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 || !strings.Contains(edits[0].Body, "key changed") {
		t.Fatalf("old key prompt was not retired: %#v", edits)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-new:test", "all"); err == nil {
		t.Fatal("replacement answer should be consumed locally")
	}
	devices, err = client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 1 || devices[0].State != omemo.TrustTrusted || devices[0].Fingerprint != newFingerprint {
		t.Fatalf("replacement approval = %+v, err=%v", devices, err)
	}
	if got := len(decisionEdits(tb, portal.MXID)); got != 2 {
		t.Fatalf("replacement answer edits = %d, want 2", got)
	}
}

func TestDecisionMovesWhenContactRoomBecomesShared(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 111, "Moved device")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 111, Protocol: omemo.Protocol2})

	// A later invite makes the previously private contact room shared.
	joinRoomMembers(tb, portal.MXID, "@mallory:test")
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$after-share:test", "all"); err == nil {
		t.Fatal("answer in newly shared room was not blocked")
	}
	if got := queuedOutboundCount(t, tb, client); got != 0 {
		t.Fatalf("blocked answer queued %d jobs", got)
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil || len(devices) != 1 || devices[0].State != omemo.TrustUnknown {
		t.Fatalf("answer in shared room changed trust: %+v, err=%v", devices, err)
	}
	sharedNotices := decisionNotices(tb, portal.MXID)
	last := sharedNotices[len(sharedNotices)-1]
	if !strings.Contains(last, "private chat with the bridge bot") || strings.Contains(last, "device") || strings.Contains(last, "Fingerprint") {
		t.Fatalf("new shared-room response leaked details: %q", last)
	}
	botNotices := decisionNotices(tb, "!management:test")
	if len(botNotices) != 1 || !containsPlain(botNotices[0], "device ID 111") {
		t.Fatalf("moved prompt = %#v", botNotices)
	}
	if !tb.connector.decisions.handleBotMessage(tb.ctx, "!management:test", "$yes-moved:test", client.UserLogin.User, "all") {
		t.Fatal("answer in moved prompt was not handled")
	}
	devices, _ = client.getEngine().OMEMODevices(tb.ctx)
	if len(devices) != 1 || devices[0].State != omemo.TrustTrusted {
		t.Fatalf("moved approval = %+v", devices)
	}
}

func TestDecisionMessagesUseSafeRichFormatting(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 161, "<b>bold</b> `tick` [link](https://evil.example)")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{JID: peer.String(), DeviceID: 161, Protocol: omemo.Protocol2})

	messages := decisionMessages(tb, portal.MXID)
	if len(messages) != 1 {
		t.Fatalf("prompt messages = %#v", messages)
	}
	requireRichNotice(t, messages[0], "<strong>OMEMO device approval needed</strong>", "<code>161</code>", "&lt;b&gt;bold&lt;/b&gt;")
	if strings.Contains(messages[0].FormattedBody, "<b>bold</b>") || strings.Contains(messages[0].FormattedBody, `href="https://evil.example"`) {
		t.Fatalf("contact label became active markup: %s", messages[0].FormattedBody)
	}
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$yes-format:test", "all"); err == nil {
		t.Fatal("answer should be consumed locally")
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 {
		t.Fatalf("formatting edits = %#v", edits)
	}
	requireRichNotice(t, edits[0], "Approved", "<code>!xmpp omemo reject peer@example.org 161 omemo2 me@example.com</code>")
	if strings.Contains(edits[0].Body, "next bridge-bot message") {
		t.Fatalf("answered prompt still points to a separate result: %q", edits[0].Body)
	}
}

func TestSendFailureCreatesDecisionAndSharedPointer(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	seedUntrustedOMEMODevice(t, tb, client, peer, 121, "Failure device")
	portal := directPortalWithMembers(t, tb, client, peer, true)
	client.UserLogin.User.ManagementRoom = "!management:test"
	joinRoomMembers(tb, "!management:test", client.UserLogin.User.MXID, "@xmppbot:test")

	ev := &messaging.Event{
		Account: client.Account, Chat: messaging.DirectChat(peer), Sender: client.Account,
		OriginID: "failed-origin", Kind: messaging.EventMessage, Body: "secret body",
	}
	client.deliverSendFailureNotice(ev, reliability.JobDead, &engine.OMEMOUntrustedError{
		Devices: []engine.OMEMOUntrustedDevice{{JID: peer.String(), DeviceID: 121, Protocol: omemo.Protocol2}},
	})
	botNotices := decisionNotices(tb, "!management:test")
	if len(botNotices) != 1 || !containsPlain(botNotices[0], "device ID 121") || strings.Contains(botNotices[0], "secret body") {
		t.Fatalf("failure decision prompt = %#v", botNotices)
	}
	shared := decisionNotices(tb, portal.MXID)
	if len(shared) != 1 || !strings.Contains(shared[0], "private chat with the bridge bot") ||
		strings.Contains(shared[0], peer.String()) || strings.Contains(shared[0], "121") ||
		strings.Contains(shared[0], "Fingerprint") || strings.Contains(shared[0], "secret body") {
		t.Fatalf("shared failure pointer = %#v", shared)
	}
}
