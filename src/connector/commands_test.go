package connector

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
)

func commandEventFor(t *testing.T, tb *testBridge, client *XMPPClient, roomID id.RoomID, args ...string) *commands.Event {
	t.Helper()
	log := zerolog.Nop()
	return &commands.Event{
		Bot: tb.bridge.Bot, Bridge: tb.bridge, User: client.UserLogin.User,
		RoomID: roomID, OrigRoomID: roomID, Ctx: tb.ctx, Log: &log, Args: args,
	}
}

func setupPrivateCommandRoom(t *testing.T, tb *testBridge, client *XMPPClient) id.RoomID {
	t.Helper()
	roomID := id.RoomID("!management:test")
	client.UserLogin.User.ManagementRoom = roomID
	joinRoomMembers(tb, roomID, client.UserLogin.User.MXID, "@xmppbot:test")
	return roomID
}

func TestOMEMOCommandsUsePrivateRoomAndSelectAccounts(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	first := tb.createLogin("@alice:test", "one@example.org", "secret", "Alice")
	first.setEngine(newEngineForTest(tb, first, newTestEngineConnection()))
	second := tb.createLogin("@alice:test", "two@example.org", "secret", "Alice")
	second.setEngine(newEngineForTest(tb, second, newTestEngineConnection()))
	privateRoom := setupPrivateCommandRoom(t, tb, first)
	publicRoom := id.RoomID("!public:test")

	tb.connector.commandOMEMO(commandEventFor(t, tb, first, publicRoom))
	status := lastMatrixBody(t, tb, privateRoom)
	if !strings.Contains(status, first.Account.String()) || !strings.Contains(status, second.Account.String()) ||
		!strings.Contains(status, "pending") {
		t.Fatalf("multi-account status = %q", status)
	}
	if bodies := matrixEventBodies(t, tb, publicRoom); len(bodies) != 0 {
		t.Fatalf("OMEMO status leaked into public room: %q", bodies)
	}

	// Enabling without an account argument is ambiguous and must not mutate state.
	tb.connector.commandOMEMO(commandEventFor(t, tb, first, publicRoom, "enable"))
	if rec, err := tb.connector.Store.LoadOMEMOAccount(tb.ctx, first.Account); err != nil || rec != nil {
		t.Fatalf("ambiguous enable changed state: %#v, %v", rec, err)
	}
	if body := lastMatrixBody(t, tb, privateRoom); !strings.Contains(strings.ToLower(body), "multiple") {
		t.Fatalf("ambiguous enable reply = %q", body)
	}

	tb.connector.commandOMEMO(commandEventFor(t, tb, first, publicRoom, "enable", first.Account.String()))
	rec, err := tb.connector.Store.LoadOMEMOAccount(tb.ctx, first.Account)
	if err != nil || rec == nil || rec.Desired != omemo.DesiredEnabled || rec.Status != omemo.StatusPending {
		t.Fatalf("enabled offline account = %#v, %v", rec, err)
	}
	tb.connector.commandOMEMO(commandEventFor(t, tb, first, publicRoom, "disable", first.Account.String()))
	rec, err = tb.connector.Store.LoadOMEMOAccount(tb.ctx, first.Account)
	if err != nil || rec == nil || rec.Desired != omemo.DesiredDisabled || rec.Reason != omemo.ReasonUserDisabled {
		t.Fatalf("disabled account = %#v, %v", rec, err)
	}
	if bodies := matrixEventBodies(t, tb, publicRoom); len(bodies) != 0 {
		t.Fatalf("OMEMO command replies leaked into public room: %q", bodies)
	}
}

func TestOMEMOChatAndDeviceCommands(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "one@example.org", "secret", "Alice")
	client.setEngine(newEngineForTest(tb, client, newTestEngineConnection()))
	privateRoom := setupPrivateCommandRoom(t, tb, client)
	peer := identity.MustParseJID("peer@example.org")
	chat := messaging.DirectChat(peer)

	tb.connector.commandOMEMO(commandEventFor(t, tb, client, privateRoom,
		"chat", peer.String(), "plaintext", client.Account.String()))
	mode, err := client.getEngine().OMEMOChatMode(tb.ctx, chat)
	if err != nil || mode != omemo.ChatPlaintext {
		t.Fatalf("chat mode = %q, %v", mode, err)
	}
	if body := lastMatrixBody(t, tb, privateRoom); !strings.Contains(strings.ToLower(body), "plaintext") {
		t.Fatalf("plaintext mode reply = %q", body)
	}

	seedUntrustedOMEMODevice(t, tb, client, peer, 77, "Phone")
	privateRoom = setupPrivateCommandRoom(t, tb, client)
	tb.connector.commandOMEMO(commandEventFor(t, tb, client, privateRoom,
		"devices", client.Account.String()))
	if body := lastMatrixBody(t, tb, privateRoom); !strings.Contains(body, peer.String()) || !strings.Contains(body, "77") {
		t.Fatalf("devices reply = %q", body)
	}
	tb.connector.commandOMEMO(commandEventFor(t, tb, client, privateRoom,
		"reset", peer.String(), "77"))
	if devices, err := client.getEngine().OMEMODevices(tb.ctx); err != nil || len(devices) != 0 {
		t.Fatalf("devices after reset = %#v, %v", devices, err)
	}
	if body := lastMatrixBody(t, tb, privateRoom); !strings.Contains(strings.ToLower(body), "forgot") {
		t.Fatalf("reset reply = %q", body)
	}
}

func TestOMEMODisabledNoticeRequiresPrivateRoom(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "one@example.org", "secret", "Alice")
	roomID := setupPrivateCommandRoom(t, tb, client)
	rec := &omemo.StoredAccount{Reason: omemo.ReasonSetupFailed, Generation: 4}
	if err := client.HandleOMEMODisabled(tb.ctx, client.Account, rec); err != nil {
		t.Fatal(err)
	}
	var notice *recordedMatrixEvent
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID || evt.Type != event.EventMessage {
			continue
		}
		var content struct {
			Body string `json:"body"`
		}
		if json.Unmarshal(evt.Content, &content) == nil && strings.Contains(content.Body, client.Account.String()) {
			copy := evt
			notice = &copy
		}
	}
	if notice == nil {
		t.Fatal("OMEMO disabled notice was not delivered to private room")
	}
	if notice.TxnID != omemoNoticeTransactionID(client.Account.String(), rec.Generation) {
		t.Fatalf("notice transaction ID = %q", notice.TxnID)
	}
	var content struct {
		Body string `json:"body"`
	}
	if err := json.Unmarshal(notice.Content, &content); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(content.Body), "sealed") {
		t.Fatalf("notice leaked technical state: %q", content.Body)
	}

	// A shared management room is not private and must not receive the notice.
	joinRoomMembers(tb, roomID, "@mallory:test")
	before := len(tb.matrix.snapshotEvents())
	if err := client.HandleOMEMODisabled(tb.ctx, client.Account, rec); err == nil {
		t.Fatal("notice succeeded without a private bot room")
	}
	if after := len(tb.matrix.snapshotEvents()); after != before {
		t.Fatalf("shared-room rejection emitted %d event(s)", after-before)
	}
}

func TestPresenceCommandValidatesArgumentsAndStoresMode(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "one@example.org", "secret", "Alice")
	client.setEngine(newEngineForTest(tb, client, newTestEngineConnection()))
	roomID := setupPrivateCommandRoom(t, tb, client)

	ce := commandEventFor(t, tb, client, roomID)
	tb.connector.commandPresence(ce)
	if body := lastMatrixBody(t, tb, roomID); !strings.Contains(body, "Usage: presence") {
		t.Fatalf("usage reply = %q", body)
	}
	tb.connector.commandPresence(commandEventFor(t, tb, client, roomID, "not-a-jid"))
	if body := lastMatrixBody(t, tb, roomID); !strings.Contains(body, "contact bare JID") {
		t.Fatalf("invalid JID reply = %q", body)
	}
	peer := identity.MustParseJID("peer@example.org")
	tb.connector.commandPresence(commandEventFor(t, tb, client, roomID, peer.String()))
	if body := lastMatrixBody(t, tb, roomID); !strings.Contains(body, "not yet observed") {
		t.Fatalf("unknown contact reply = %q", body)
	}
	tb.connector.commandPresence(commandEventFor(t, tb, client, roomID, peer.String(), "missing@example.org"))
	if body := lastMatrixBody(t, tb, roomID); !strings.Contains(strings.ToLower(body), "no such") {
		t.Fatalf("unknown account reply = %q", body)
	}
	tb.connector.commandPresence(commandEventFor(t, tb, client, roomID, "away"))
	value, ok, err := tb.connector.Store.GetUserPreference(tb.ctx, string(client.UserLogin.User.MXID), userPresenceModePreference)
	if err != nil || !ok || value != "away" {
		t.Fatalf("stored presence mode = %q, %v, %v", value, ok, err)
	}
	if body := lastMatrixBody(t, tb, roomID); !strings.Contains(strings.ToLower(body), "away") {
		t.Fatalf("presence mode reply = %q", body)
	}
}
