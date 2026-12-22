package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

func setupHelpTestBridge(t *testing.T, admin bool) (*testBridge, *bridgev2.User, *time.Time) {
	t.Helper()
	tb := newTestBridge(t, nil)
	now := time.Unix(1700000000, 0)
	tb.connector.commandNow = func() time.Time { return now }

	proc := commands.NewProcessor(tb.bridge).(*commands.Processor)
	tb.connector.registerCommands(proc)
	proc.AddHandler(&commands.FullHandler{
		Name: "version",
		Func: func(ce *commands.Event) {
			ce.Reply("test version")
		},
		Help: commands.HelpMeta{
			Section:     commands.HelpSectionGeneral,
			Description: "Get the bridge version.",
		},
	})
	proc.AddHandler(&commands.FullHandler{
		Name:          "discard-megolm-session",
		Aliases:       []string{"discard-session"},
		Func:          func(ce *commands.Event) {},
		RequiresAdmin: true,
		Help: commands.HelpMeta{
			Section:     commands.HelpSectionAdmin,
			Description: "Discard the Megolm session in the room",
		},
	})
	tb.bridge.Commands = proc
	tb.connector.InstallCommandHooks()

	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	if admin {
		user.Permissions = bridgeconfig.PermissionLevelAdmin
	} else {
		user.Permissions = bridgeconfig.PermissionLevelUser
	}
	user.ManagementRoom = "!management:test"
	return tb, user, &now
}

func matrixEventBodies(t *testing.T, tb *testBridge, roomID id.RoomID) []string {
	t.Helper()
	var bodies []string
	for _, evt := range tb.matrix.snapshotEvents() {
		if evt.RoomID != roomID || evt.Type != event.EventMessage {
			continue
		}
		var content struct {
			Body string `json:"body"`
		}
		if err := json.Unmarshal(evt.Content, &content); err != nil {
			t.Fatalf("decode recorded Matrix event: %v", err)
		}
		bodies = append(bodies, content.Body)
	}
	return bodies
}

func lastMatrixBody(t *testing.T, tb *testBridge, roomID id.RoomID) string {
	t.Helper()
	bodies := matrixEventBodies(t, tb, roomID)
	if len(bodies) == 0 {
		t.Fatalf("no Matrix message recorded in %s", roomID)
	}
	return bodies[len(bodies)-1]
}

func TestHelpNormalAndDevMenus(t *testing.T) {
	parallelTest(t)
	tb, user, now := setupHelpTestBridge(t, false)
	eventCounter := 0
	send := func(roomID id.RoomID, message string) {
		t.Helper()
		eventCounter++
		tb.bridge.Commands.Handle(tb.ctx, roomID, id.EventID(fmt.Sprintf("$help%d:test", eventCounter)), user, message, "")
	}

	send("!management:test", "help")
	normal := lastMatrixBody(t, tb, "!management:test")
	for _, want := range []string{
		"This is your management room: prefixing commands with `!xmpp` is not required.",
		"Parameters in [square brackets] are optional, while parameters in <angle brackets> are required.",
		"#### General",
		"#### Authentication",
		"#### Starting and managing chats",
		"#### OMEMO and presence",
		"**version** - Get the bridge version.",
		"**omemo** <action> [arguments] -",
		"**start-chat** [login ID] <JID|muc:room@service|muc-new:room@service> -",
		"Run `help dev` for developer and extended commands, or `help <command>` for detailed parameter help.",
	} {
		if !strings.Contains(normal, want) {
			t.Fatalf("normal help missing %q:\n%s", want, normal)
		}
	}
	for _, unwanted := range []string{"**sudo**", "**debug-reset-network**", "**bridge**", "**set-pl**"} {
		if strings.Contains(normal, unwanted) {
			t.Fatalf("normal help unexpectedly contains %q:\n%s", unwanted, normal)
		}
	}

	*now = now.Add(2 * time.Second)
	send("!management:test", "help dev")
	dev := lastMatrixBody(t, tb, "!management:test")
	for _, want := range []string{"#### General", "#### OMEMO and presence", "**bridge**", "**omemo**", "**help**", "Use `help <command>` for detailed parameter help."} {
		if !strings.Contains(dev, want) {
			t.Fatalf("dev help missing %q:\n%s", want, dev)
		}
	}
	if strings.Contains(dev, "**sudo**") {
		t.Fatalf("non-admin dev help exposed admin command:\n%s", dev)
	}

	user.Permissions = bridgeconfig.PermissionLevelAdmin
	*now = now.Add(2 * time.Second)
	send("!management:test", "help dev")
	adminDev := lastMatrixBody(t, tb, "!management:test")
	for _, want := range []string{"#### Administration", "**sudo**", "**debug-reset-network**", "**set-pl**", "**discard-megolm-session**"} {
		if !strings.Contains(adminDev, want) {
			t.Fatalf("admin dev help missing %q:\n%s", want, adminDev)
		}
	}
}

func TestHelpCommandDetailsAndPrefixContexts(t *testing.T) {
	parallelTest(t)
	tb, user, now := setupHelpTestBridge(t, false)
	eventCounter := 0
	send := func(roomID id.RoomID, message string) {
		t.Helper()
		eventCounter++
		tb.bridge.Commands.Handle(tb.ctx, roomID, id.EventID(fmt.Sprintf("$detail%d:test", eventCounter)), user, message, "")
	}

	send("!management:test", "help omemo")
	omemoHelp := lastMatrixBody(t, tb, "!management:test")
	for _, want := range []string{
		"#### omemo",
		"**Usage:** `omemo <action> [arguments]`",
		"`trust|verify|reject <peer bare JID> <device ID> [omemo2|omemo0]`",
		"**Examples:**",
		"omemo trust peer@example.org 12345 omemo2",
	} {
		if !strings.Contains(omemoHelp, want) {
			t.Fatalf("omemo help missing %q:\n%s", want, omemoHelp)
		}
	}

	*now = now.Add(2 * time.Second)
	send("!management:test", "help start-chat")
	startHelp := lastMatrixBody(t, tb, "!management:test")
	for _, want := range []string{
		"#### start-chat",
		"**Aliases:** `pm`",
		"**Usage:** `start-chat [login ID] <JID|muc:room@service|muc-new:room@service>`",
		"muc-new:room@service",
	} {
		if !strings.Contains(startHelp, want) {
			t.Fatalf("start-chat help missing %q:\n%s", want, startHelp)
		}
	}

	*now = now.Add(2 * time.Second)
	send("!management:test", "help does-not-exist")
	if got := lastMatrixBody(t, tb, "!management:test"); !strings.Contains(got, "Unknown command `does-not-exist`") {
		t.Fatalf("unknown command reply = %q", got)
	}

	*now = now.Add(2 * time.Second)
	send("!management:test", "help dev omemo")
	if got := lastMatrixBody(t, tb, "!management:test"); !strings.Contains(got, "Usage: `help [dev|<command>]`") {
		t.Fatalf("too many help arguments reply = %q", got)
	}

	*now = now.Add(2 * time.Second)
	send("!other:test", "help")
	if got := lastMatrixBody(t, tb, "!other:test"); !strings.Contains(got, "This is not your management room: prefixing commands with `!xmpp` is required.") {
		t.Fatalf("other-room help prefix notice = %q", got)
	}
	if got := formatUserHelpWith(i18n.Default(), "en", "!xmpp", false, true); !strings.Contains(got, "**This is a portal room**: you must always prefix commands with `!xmpp`.") {
		t.Fatalf("portal help prefix notice = %q", got)
	}
}

func TestWelcomeMessageReplacedWithHelp(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	const upstreamWelcome = "Hello, I'm a XMPP bridge bot.\n\nUse `help` for help or `login` to log in.\n\nThis room has been marked as your management room."
	_, err := tb.bridge.Bot.SendMessage(tb.ctx, "!management:test", event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: upstreamWelcome},
	}, nil)
	if err != nil {
		t.Fatalf("send upstream welcome: %v", err)
	}
	bodies := matrixEventBodies(t, tb, "!management:test")
	if len(bodies) != 2 {
		t.Fatalf("welcome produced %d messages, want 2: %#v", len(bodies), bodies)
	}
	if !strings.Contains(bodies[0], "Hello, I'm your XMPP bridge bot.") ||
		!strings.Contains(bodies[0], "management room for connecting your XMPP account(s)") ||
		!strings.Contains(bodies[0], "`help`") ||
		strings.Contains(bodies[0], "Use `help` for help or `login` to log in") {
		t.Fatalf("custom welcome = %q", bodies[0])
	}
	if !strings.Contains(bodies[1], "#### General") || !strings.Contains(bodies[1], "**version**") ||
		!strings.Contains(bodies[1], "Run `help dev` for developer and extended commands") {
		t.Fatalf("welcome help message = %q", bodies[1])
	}

	before := len(matrixEventBodies(t, tb, "!management:test"))
	_, err = tb.bridge.Bot.SendMessage(tb.ctx, "!management:test", event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "ordinary message"},
	}, nil)
	if err != nil {
		t.Fatalf("send ordinary message: %v", err)
	}
	after := matrixEventBodies(t, tb, "!management:test")
	if len(after) != before+1 || after[len(after)-1] != "ordinary message" {
		t.Fatalf("ordinary message was altered: %#v", after)
	}

	const nonManagementWelcome = "Hello, I'm a XMPP bridge bot.\n\nUse `!xmpp help` for help."
	_, err = tb.bridge.Bot.SendMessage(tb.ctx, "!other:test", event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: nonManagementWelcome},
	}, nil)
	if err != nil {
		t.Fatalf("send non-management welcome: %v", err)
	}
	other := matrixEventBodies(t, tb, "!other:test")
	if len(other) != 1 || other[0] != nonManagementWelcome {
		t.Fatalf("non-management welcome was altered: %#v", other)
	}
}

type countingCommandProcessor struct {
	mu     sync.Mutex
	count  int
	inputs []string
}

func (p *countingCommandProcessor) Handle(_ context.Context, _ id.RoomID, _ id.EventID, _ *bridgev2.User, message string, _ id.EventID) {
	p.mu.Lock()
	p.count++
	p.inputs = append(p.inputs, message)
	p.mu.Unlock()
}

func (p *countingCommandProcessor) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count
}

func TestCommandRateLimit(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	now := time.Unix(1700000000, 0)
	tb.connector.commandNow = func() time.Time { return now }
	inner := &countingCommandProcessor{}
	tb.bridge.Commands = inner
	tb.connector.InstallCommandHooks()
	alice := &bridgev2.User{User: &database.User{MXID: "@alice:test"}}
	bob := &bridgev2.User{User: &database.User{MXID: "@bob:test"}}
	send := func(user *bridgev2.User, message string) {
		tb.bridge.Commands.Handle(tb.ctx, "!management:test", "$rate:test", user, message, "")
	}

	send(alice, "one")
	if got := inner.Count(); got != 1 {
		t.Fatalf("first command accepted count = %d, want 1", got)
	}
	now = now.Add(500 * time.Millisecond)
	send(alice, "two")
	send(alice, "three")
	if got := inner.Count(); got != 1 {
		t.Fatalf("commands inside the rate limit were accepted: count=%d", got)
	}
	now = now.Add(500 * time.Millisecond)
	send(alice, "four")
	if got := inner.Count(); got != 2 {
		t.Fatalf("command after one second accepted count = %d, want 2", got)
	}
	now = now.Add(500 * time.Millisecond)
	send(bob, "bob-one")
	if got := inner.Count(); got != 3 {
		t.Fatalf("independent user was rate limited: count=%d", got)
	}

	now = now.Add(10 * time.Second)
	const workers = 24
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			send(alice, "concurrent")
		}()
	}
	wg.Wait()
	if got := inner.Count(); got != 4 {
		t.Fatalf("concurrent burst accepted count = %d, want 4", got)
	}
}

func TestDecisionCommandCatalogCoverage(t *testing.T) {
	parallelTest(t)
	seen := make(map[string]string)
	for i := range helpCommands {
		command := &helpCommands[i]
		names := append([]string{command.Name}, command.Aliases...)
		for _, name := range names {
			if name != strings.ToLower(name) || strings.TrimSpace(name) != name || name == "" {
				t.Fatalf("invalid command name %q", name)
			}
			if previous, ok := seen[name]; ok {
				t.Fatalf("command name %q is used by both %q and %q", name, previous, command.Name)
			}
			seen[name] = command.Name
		}
	}
	for _, name := range []string{
		"help", "version", "login-matrix", "logout-matrix", "ping-matrix", "set-pl",
		"set-power-level", "discard-megolm-session", "discard-session", "debug-reset-network",
	} {
		if _, ok := helpCommandIndex[name]; !ok {
			t.Fatalf("help catalog is missing command %q", name)
		}
		if !decisionIsBridgeCommand(name + " arg") {
			t.Fatalf("command %q is not recognized by the decision interceptor", name)
		}
	}
	if decisionIsBridgeCommand("what is this?") || decisionIsBridgeCommand("") {
		t.Fatal("ordinary text was classified as a bridge command")
	}
	normalSections := make(map[string]bool, len(normalHelpSections))
	for _, section := range normalHelpSections {
		normalSections[section] = true
	}
	for i := range helpCommands {
		command := &helpCommands[i]
		if command.Normal && !normalSections[command.Section] {
			t.Fatalf("normal command %q references unknown help section %q", command.Name, command.Section)
		}
	}
}
