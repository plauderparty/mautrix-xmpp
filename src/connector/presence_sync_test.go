package connector

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestRosterPresenceUpdatesGhostPresence(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	uid := networkid.UserID(identity.UserID(peer))
	if _, err := tb.bridge.GetGhostByID(tb.ctx, uid); err != nil {
		t.Fatal(err)
	}
	ghostMXID := tb.matrix.FormatGhostMXID(uid)
	if err := client.HandleRosterPresence(tb.ctx, peer, presence.Summary{
		Known: true, Online: true, Show: "", Status: "working",
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got, ok := tb.matrix.snapshotGhostPresence()[ghostMXID]
		return ok && got.Presence == event.PresenceOnline && got.StatusMsg == "working"
	}, "online ghost presence")

	if err := client.HandleRosterPresence(tb.ctx, peer, presence.Summary{
		Known: true, Online: true, Show: "away", Status: "lunch",
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[ghostMXID]
		return got.Presence == event.PresenceUnavailable && got.StatusMsg == "Away: lunch"
	}, "away ghost presence")

	if err := client.HandleRosterPresence(tb.ctx, peer, presence.Summary{
		Known: true, Online: false,
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[ghostMXID]
		return got.Presence == event.PresenceOffline && got.StatusMsg == ""
	}, "offline ghost presence")
}

func TestRosterPresenceAggregatesMultipleLogins(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	first := tb.createLogin("@alice:test", "one@example.com", "secret", "one")
	second := tb.createLogin("@alice:test", "two@example.com", "secret", "two")
	peer := identity.MustParseJID("peer@example.org")
	uid := networkid.UserID(identity.UserID(peer))
	if _, err := tb.bridge.GetGhostByID(tb.ctx, uid); err != nil {
		t.Fatal(err)
	}
	ghostMXID := tb.matrix.FormatGhostMXID(uid)
	if err := first.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Show: "away", Priority: 1}); err != nil {
		t.Fatal(err)
	}
	if err := second.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: false}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return tb.matrix.snapshotGhostPresence()[ghostMXID].Presence == event.PresenceUnavailable
	}, "aggregated online/away presence")

	// The first account still has another online resource in a higher-priority
	// summary; the second account going online must not clear that status.
	if err := second.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Show: "", Priority: 10}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return tb.matrix.snapshotGhostPresence()[ghostMXID].Presence == event.PresenceOnline
	}, "higher priority online account")

	if err := first.HandleRosterPresence(tb.ctx, peer, presence.Summary{}); err != nil {
		t.Fatal(err)
	}
	if err := second.HandleRosterPresence(tb.ctx, peer, presence.Summary{}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return tb.matrix.snapshotGhostPresence()[ghostMXID].Presence == event.PresenceOffline
	}, "all accounts forgotten")
}

func TestRosterPresenceUsesNewestStatusAcrossLogins(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	first := tb.createLogin("@alice:test", "one@example.com", "secret", "one")
	second := tb.createLogin("@alice:test", "two@example.com", "secret", "two")
	peer := identity.MustParseJID("peer@example.org")
	uid := networkid.UserID(identity.UserID(peer))
	if _, err := tb.bridge.GetGhostByID(tb.ctx, uid); err != nil {
		t.Fatal(err)
	}
	ghostMXID := tb.matrix.FormatGhostMXID(uid)
	if err := first.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Status: "first"}); err != nil {
		t.Fatal(err)
	}
	if err := second.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Status: "second"}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[ghostMXID]
		return got.Presence == event.PresenceOnline && got.StatusMsg == "second"
	}, "newest login status")

	if err := first.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Status: "newest"}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return tb.matrix.snapshotGhostPresence()[ghostMXID].StatusMsg == "newest"
	}, "later login status")

	// A newer away summary from another login must be reflected as the latest
	// change even though the first login still reports online.
	if err := second.HandleRosterPresence(tb.ctx, peer, presence.Summary{Known: true, Online: true, Show: "away", Status: "idle"}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[ghostMXID]
		return got.Presence == event.PresenceUnavailable && got.StatusMsg == "Away: idle"
	}, "newest away login")
}

func TestRosterPresenceUpdatesForEveryXMPPShowTransition(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	peer := identity.MustParseJID("peer@example.org")
	uid := networkid.UserID(identity.UserID(peer))
	if _, err := tb.bridge.GetGhostByID(tb.ctx, uid); err != nil {
		t.Fatal(err)
	}
	ghostMXID := tb.matrix.FormatGhostMXID(uid)
	type transition struct {
		show     string
		status   string
		presence event.Presence
		matrix   string
	}
	transitions := []transition{
		{"", "working", event.PresenceOnline, "working"},
		{"chat", "working", event.PresenceOnline, "Chat: working"},
		{"away", "working", event.PresenceUnavailable, "Away: working"},
		{"xa", "working", event.PresenceUnavailable, "Extended away: working"},
		{"dnd", "working", event.PresenceUnavailable, "Do not disturb: working"},
		{"away", "", event.PresenceUnavailable, "Away"},
		{"", "", event.PresenceOnline, ""},
		{"chat", "", event.PresenceOnline, "Chat"},
	}
	for i, step := range transitions {
		if err := client.HandleRosterPresence(tb.ctx, peer, presence.Summary{
			Known: true, Online: true, Show: step.show, Status: step.status,
		}); err != nil {
			t.Fatalf("transition %d: %v", i, err)
		}
		wantAttempts := i + 1
		waitForCondition(t, 2*time.Second, func() bool {
			got := tb.matrix.snapshotGhostPresence()[ghostMXID]
			return got.Presence == step.presence && got.StatusMsg == step.matrix &&
				tb.matrix.ghostPresenceAttemptCount(ghostMXID) == wantAttempts
		}, "XMPP show transition "+step.show+" -> "+step.matrix)
	}
	last := transitions[len(transitions)-1]
	if err := client.HandleRosterPresence(tb.ctx, peer, presence.Summary{
		Known: true, Online: true, Show: last.show, Status: last.status,
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := tb.matrix.ghostPresenceAttemptCount(ghostMXID); got != len(transitions) {
		t.Fatalf("duplicate presence caused Matrix write: attempts=%d, want %d", got, len(transitions))
	}
}

func TestRosterPresenceRetryDoesNotBlockOtherGhosts(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	first := identity.MustParseJID("aaa@example.org")
	second := identity.MustParseJID("zzz@example.org")
	firstUID := networkid.UserID(identity.UserID(first))
	secondUID := networkid.UserID(identity.UserID(second))
	if _, err := tb.bridge.GetGhostByID(tb.ctx, firstUID); err != nil {
		t.Fatal(err)
	}
	if _, err := tb.bridge.GetGhostByID(tb.ctx, secondUID); err != nil {
		t.Fatal(err)
	}
	firstMXID := tb.matrix.FormatGhostMXID(firstUID)
	secondMXID := tb.matrix.FormatGhostMXID(secondUID)
	tb.matrix.setGhostPresenceError(firstMXID, errors.New("temporary Matrix failure"))
	if err := client.HandleRosterPresence(tb.ctx, first, presence.Summary{Known: true, Online: true, Status: "first"}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return tb.matrix.ghostPresenceAttemptCount(firstMXID) >= 1
	}, "first ghost failed once")

	if err := client.HandleRosterPresence(tb.ctx, second, presence.Summary{Known: true, Online: true, Status: "second"}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[secondMXID]
		return got.Presence == event.PresenceOnline && got.StatusMsg == "second"
	}, "second ghost updated while first is failing")

	tb.matrix.setGhostPresenceError(firstMXID, nil)
	waitForCondition(t, 3*time.Second, func() bool {
		got := tb.matrix.snapshotGhostPresence()[firstMXID]
		return got.Presence == event.PresenceOnline && got.StatusMsg == "first"
	}, "first ghost retried")
}

func TestRosterPresenceRetryDelayBacksOffAndCaps(t *testing.T) {
	parallelTest(t)
	cases := map[int]time.Duration{
		0:   rosterPresenceRetryBase,
		1:   rosterPresenceRetryBase,
		2:   2 * time.Second,
		3:   4 * time.Second,
		5:   16 * time.Second,
		6:   rosterPresenceRetryMax,
		100: rosterPresenceRetryMax,
	}
	for failures, want := range cases {
		if got := rosterPresenceRetryDelay(failures); got != want {
			t.Errorf("rosterPresenceRetryDelay(%d) = %s, want %s", failures, got, want)
		}
	}
}

func TestMatrixUserPresenceDrivesOwnXMPPPresenceAway(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	user.ManagementRoom = "!management:test"
	tb.matrix.setUserPresence("@alice:test", event.PresenceOnline, "at desk")

	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	conn := tb.replaceEngineWithTestConnection(client)
	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")

	tb.matrix.setUserPresence("@alice:test", event.PresenceOffline, "sleeping")
	if !tb.connector.refreshMatrixPresenceForUser(tb.ctx, user) {
		t.Fatal("Matrix presence refresh failed")
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, stanza := range conn.snapshot() {
			if stanza.Name.Local != "presence" {
				continue
			}
			show := stanza.Child(xmppwire.NSClient, "show")
			status := stanza.Child(xmppwire.NSClient, "status")
			if stanza.Attr("type") == "" && show != nil && show.Text == "away" &&
				status != nil && status.Text == "sleeping" {
				return true
			}
		}
		return false
	}, "XMPP away presence")
	for _, stanza := range conn.snapshot() {
		if stanza.Name.Local == "presence" && stanza.Attr("type") == "unavailable" {
			t.Fatalf("Matrix offline produced XMPP unavailable presence: %#v", stanza)
		}
	}
}

func TestPresenceCommandSwitchesMode(t *testing.T) {
	parallelTest(t)
	tb, user, now := setupHelpTestBridge(t, false)
	send := func(index int, message string) string {
		t.Helper()
		*now = now.Add(2 * time.Second)
		tb.bridge.Commands.Handle(tb.ctx, "!management:test", id.EventID("$presence-mode-"+string(rune('a'+index))+":test"), user, message, "")
		return lastMatrixBody(t, tb, "!management:test")
	}
	if got := send(0, "presence away"); !strings.Contains(got, "always away") {
		t.Fatalf("away mode reply = %q", got)
	}
	value, found, err := tb.connector.Store.GetUserPreference(tb.ctx, "@alice:test", userPresenceModePreference)
	if err != nil || !found || value != "away" {
		t.Fatalf("stored away mode = %q, %v, %v", value, found, err)
	}
	if got := send(1, "presence online"); !strings.Contains(got, "always online") {
		t.Fatalf("online mode reply = %q", got)
	}
	if got := send(2, "presence auto"); !strings.Contains(got, "automatic") {
		t.Fatalf("auto mode reply = %q", got)
	}
	if got := send(3, "presence"); !strings.Contains(got, "presence <auto|online|away>") {
		t.Fatalf("usage reply = %q", got)
	}
}

func TestMatrixPresenceAutomaticallyAppliesOnConnect(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	user.ManagementRoom = "!management:test"
	tb.matrix.setUserPresence("@alice:test", event.PresenceUnavailable, "brb")

	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	conn := tb.replaceEngineWithTestConnection(client)
	runCtx, cancel := context.WithCancel(tb.ctx)
	defer cancel()
	client.Connect(runCtx)
	defer client.Disconnect()
	waitForCondition(t, 3*time.Second, func() bool { return client.connected.Load() }, "engine connection")
	waitForCondition(t, 3*time.Second, func() bool {
		for _, stanza := range conn.snapshot() {
			if stanza.Name.Local != "presence" {
				continue
			}
			show := stanza.Child(xmppwire.NSClient, "show")
			status := stanza.Child(xmppwire.NSClient, "status")
			if stanza.Attr("type") == "" && show != nil && show.Text == "away" &&
				status != nil && status.Text == "brb" {
				return true
			}
		}
		return false
	}, "automatic away presence after connect")
}
