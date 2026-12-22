package connector

import (
	"context"
	"errors"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/id"
)

type roomListingMatrixAPI struct {
	bridgev2.MatrixAPI
	rooms []id.RoomID
	err   error
}

func (m *roomListingMatrixAPI) GetJoinedRooms(context.Context) ([]id.RoomID, error) {
	return append([]id.RoomID(nil), m.rooms...), m.err
}

func TestManagementRoomBotForwardsRoomListingOnlyWhenSupported(t *testing.T) {
	parallelTest(t)
	// An underlying MatrixAPI without room listing must report no rooms rather
	// than prevent bridgev2 cleanup from proceeding.
	var noLister bridgev2.MatrixAPI = &nonListingMatrixAPI{}
	bot := &managementRoomBot{MatrixAPI: noLister}
	if rooms, err := bot.GetJoinedRooms(context.Background()); err != nil || len(rooms) != 0 {
		t.Fatalf("unsupported listing = %v, %v", rooms, err)
	}
	rooms := []id.RoomID{"!one:test", "!two:test"}
	lister := &roomListingMatrixAPI{rooms: rooms}
	bot = &managementRoomBot{MatrixAPI: lister}
	got, err := bot.GetJoinedRooms(context.Background())
	if err != nil || len(got) != 2 || got[0] != rooms[0] || got[1] != rooms[1] {
		t.Fatalf("forwarded listing = %v, %v", got, err)
	}
	wantErr := errors.New("listing failed")
	bot = &managementRoomBot{MatrixAPI: &roomListingMatrixAPI{err: wantErr}}
	if _, err := bot.GetJoinedRooms(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("listing error = %v", err)
	}
}

type nonListingMatrixAPI struct{ bridgev2.MatrixAPI }

func TestSetPowerLevelCommandValidatesInputBeforeMatrixCall(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "one@example.org", "secret", "Alice")
	roomID := setupPrivateCommandRoom(t, tb, client)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "Usage:"},
		{[]string{"not-a-user", "50"}, "Invalid user ID"},
		{[]string{"@alice:test", "not-a-level"}, "Invalid power level"},
	} {
		ce := commandEventFor(t, tb, client, roomID, tc.args...)
		tb.connector.commandSetPowerLevel(ce)
		if body := lastMatrixBody(t, tb, roomID); !strings.Contains(strings.ToLower(body), strings.ToLower(tc.want)) {
			t.Fatalf("args %v reply = %q, want %q", tc.args, body, tc.want)
		}
	}
	ce := commandEventFor(t, tb, client, roomID, "@alice:test", "50")
	tb.connector.commandSetPowerLevel(ce)
	if body := lastMatrixBody(t, tb, roomID); body == "" {
		t.Fatal("unsupported Matrix implementation did not produce an error reply")
	}
	if err := tb.connector.setBotPowerLevel(tb.ctx, roomID, "@alice:test", 50); err == nil {
		t.Fatal("power-level update succeeded with the fake Matrix API")
	}
}
