package connector

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func TestOMEMOStatusFormatting(t *testing.T) {
	parallelTest(t)
	now := time.Unix(1_700_000_000, 0).UTC()
	active := formatOMEMOStatusLineForLanguage("en", engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusActive, DeviceID: 42,
		Protocols: "omemo2,omemo0", Fingerprint: "ABCD EF01",
	})
	if !strings.Contains(active, "OMEMO active") || !strings.Contains(active, "device 42") ||
		!strings.Contains(active, "ABCD EF01") || !strings.Contains(active, "omemo2") {
		t.Fatalf("active status = %q", active)
	}
	pending := formatOMEMOStatusLineForLanguage("en", engine.OMEMOStatus{Account: "alice@example.org", Status: omemo.StatusPending})
	if !strings.Contains(pending, "pending") || !strings.Contains(pending, "alice@example.org") {
		t.Fatalf("pending status = %q", pending)
	}
	autoDisabled := formatOMEMOStatusLineForLanguage("en", engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusDisabled, Reason: omemo.ReasonUnsupported,
		Detail: "missing feature", UpdatedAt: now,
	})
	if !strings.Contains(autoDisabled, "disabled") || !strings.Contains(autoDisabled, "PEP") ||
		!strings.Contains(autoDisabled, "try again") {
		t.Fatalf("disabled status = %q", autoDisabled)
	}
	userDisabled := formatOMEMOStatusLineForLanguage("en", engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusDisabled, Reason: omemo.ReasonUserDisabled, UpdatedAt: now,
	})
	if !strings.Contains(userDisabled, "owner") || strings.Contains(userDisabled, "try again") {
		t.Fatalf("user-disabled status = %q", userDisabled)
	}
}

func TestOMEMONoticeContentAndIdempotencyKey(t *testing.T) {
	parallelTest(t)
	rec := &omemo.StoredAccount{Reason: omemo.ReasonSetupFailed, Generation: 3}
	body := omemoNoticeBodyForLanguage("en", "alice@example.org", rec, "!bridge")
	for _, want := range []string{"alice@example.org", "!bridge omemo status", "!bridge omemo enable alice@example.org", "will not be decrypted", "plaintext"} {
		if !strings.Contains(body, want) {
			t.Errorf("notice body missing %q: %s", want, body)
		}
	}
	if strings.Contains(body, "ciphertext") || strings.Contains(body, "sealed") {
		t.Fatalf("notice leaked technical secret details: %s", body)
	}
	a := omemoNoticeTransactionID("alice@example.org", 3)
	if a != omemoNoticeTransactionID("alice@example.org", 3) {
		t.Fatal("notice transaction ID is not deterministic")
	}
	if a == omemoNoticeTransactionID("alice@example.org", 4) || a == omemoNoticeTransactionID("bob@example.org", 3) {
		t.Fatal("notice transaction IDs collide across generations or accounts")
	}
	if a == "" || len(a) > 255 {
		t.Fatalf("invalid Matrix transaction ID length %d", len(a))
	}
	if !strings.Contains(localizedOMEMOReason("en", omemo.ReasonIntegrity), "decrypted") {
		t.Fatalf("integrity reason text = %q", localizedOMEMOReason("en", omemo.ReasonIntegrity))
	}
}

func TestOMEMOChatEnabledNoticeDeliveredLocallyInDM(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)
	if err := client.HandleEvent(tb.ctx, &messaging.Event{
		Kind: messaging.EventMessage, Account: client.Account, Chat: chat, Sender: peer,
		RemoteID: "remote-1", RawID: "raw-1", Body: "hello", Timestamp: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	var portal *bridgev2.Portal
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		portal, _ = tb.bridge.GetExistingPortalByKey(tb.ctx, portalKey(client.UserLogin.ID, chat))
		if portal != nil && portal.MXID != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if portal == nil || portal.MXID == "" {
		t.Fatalf("portal was not created: %#v", portal)
	}
	txnID := omemoChatEnabledNoticeTransactionID(client.Account, chat)
	if txnID == "" || len(txnID) > 255 || txnID != omemoChatEnabledNoticeTransactionID(client.Account, chat) {
		t.Fatalf("invalid transaction ID %q", txnID)
	}
	if other := omemoChatEnabledNoticeTransactionID(client.Account, messaging.DirectChat(identity.MustParseJID("other@example.org"))); other == txnID {
		t.Fatal("chat notice transaction ID collided across chats")
	}
	if err := client.HandleOMEMOChatEnabled(tb.ctx, client.Account, chat); err != nil {
		t.Fatal(err)
	}
	var notice *recordedMatrixEvent
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && notice == nil {
		for _, evt := range tb.matrix.snapshotEvents() {
			var content struct {
				MsgType string `json:"msgtype"`
				Body    string `json:"body"`
			}
			if json.Unmarshal(evt.Content, &content) == nil && content.Body == i18n.Default().Render("en", i18n.KeyOMEMONoticeChatEnabled, nil) {
				copy := evt
				notice = &copy
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if notice == nil {
		t.Fatal("OMEMO chat-enabled notice was not delivered")
	}
	if notice.RoomID != portal.MXID {
		t.Fatalf("notice room = %s, want portal %s", notice.RoomID, portal.MXID)
	}
	if notice.TxnID != txnID {
		t.Fatalf("notice transaction ID = %q, want %q", notice.TxnID, txnID)
	}
	if notice.Sender != id.UserID("@xmppbot:test") && !strings.Contains(string(notice.Sender), "xmpp") {
		t.Fatalf("notice sender = %q, want bridge bot", notice.Sender)
	}
	var content struct {
		MsgType string `json:"msgtype"`
		Body    string `json:"body"`
	}
	if err := json.Unmarshal(notice.Content, &content); err != nil {
		t.Fatal(err)
	}
	if content.MsgType != string(event.MsgNotice) {
		t.Fatalf("notice msgtype = %q, want %q", content.MsgType, event.MsgNotice)
	}
	for _, forbidden := range []string{client.Account.String(), peer.String(), "fingerprint", "device", "trust"} {
		if strings.Contains(content.Body, forbidden) {
			t.Fatalf("notice body leaked %q: %s", forbidden, content.Body)
		}
	}
	// The notice is strictly local: no outbound XMPP work was queued.
	jobs, err := tb.connector.Store.ClaimDue(tb.ctx, client.Account, time.Now().Add(time.Minute), 10)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("chat notice queued XMPP jobs: %d, err=%v", len(jobs), err)
	}
}

func TestOMEMODeviceArgsValidation(t *testing.T) {
	parallelTest(t)
	jid, id, ok := omemoDeviceArgs([]string{"peer@example.org", "123"})
	if !ok || jid != "peer@example.org" || id != 123 {
		t.Fatalf("valid args = %q %d %v", jid, id, ok)
	}
	for _, args := range [][]string{
		{"peer@example.org"},
		{"peer@example.org/phone", "1"},
		{"peer@example.org", "0"},
		{"peer@example.org", "2147483648"},
		{"peer@example.org", "-1"},
	} {
		if _, _, ok := omemoDeviceArgs(args); ok {
			t.Errorf("invalid device args accepted: %v", args)
		}
	}
}

func TestOMEMOChatModeParsing(t *testing.T) {
	parallelTest(t)
	for _, raw := range []string{"plaintext", "plain", "cleartext", "off"} {
		if got, ok := parseOMEMOChatMode(raw); !ok || got != omemo.ChatPlaintext {
			t.Fatalf("mode %q = %q, %v", raw, got, ok)
		}
	}
	if got, ok := parseOMEMOChatMode("required"); !ok || got != omemo.ChatEncrypted {
		t.Fatalf("required mode = %q, %v", got, ok)
	}
	if got, ok := parseOMEMOChatMode("auto"); !ok || got != omemo.ChatAuto {
		t.Fatalf("auto mode = %q, %v", got, ok)
	}
	if _, ok := parseOMEMOChatMode("sometimes"); ok {
		t.Fatal("invalid mode was accepted")
	}
}

func TestCleartextDowngradeMarkerIsVisibleWithoutFormatting(t *testing.T) {
	parallelTest(t)
	content := messageContentForLanguage("en", &messaging.Event{
		Body: "hello", CleartextInEncrypted: true,
	})
	if content.Body != "🔓 hello" {
		t.Fatalf("marker body = %q", content.Body)
	}
	if content.Format != "" || content.FormattedBody != "" {
		t.Fatalf("formatted body could hide the marker: %#v", content)
	}
	empty := messageContentForLanguage("en", &messaging.Event{CleartextInEncrypted: true})
	if empty.Body != "🔓" {
		t.Fatalf("empty marker body = %q", empty.Body)
	}
	plain := messageContentForLanguage("en", &messaging.Event{Body: "hello"})
	if plain.Body != "hello" {
		t.Fatalf("plain body changed: %q", plain.Body)
	}
}
