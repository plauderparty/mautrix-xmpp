package connector

import (
	"fmt"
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
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func TestHelpCatalogCoversEveryCommandInEveryLanguage(t *testing.T) {
	parallelTest(t)
	l := i18n.Default()
	for _, command := range helpCommands {
		for _, key := range []i18n.Key{i18n.HelpSummaryKey(command.Name), i18n.HelpDetailsKey(command.Name)} {
			if !l.Has(key) {
				t.Errorf("help catalog missing %s for command %s", key, command.Name)
			}
			for _, lang := range l.Supported() {
				if rendered := l.Render(string(lang), key, nil); rendered == "" || rendered == string(key) {
					t.Errorf("%s missing a %s translation", key, lang)
				}
			}
		}
	}
	for _, section := range normalHelpSections {
		key := helpSectionKey(section)
		if key == "" || !l.Has(key) {
			t.Errorf("help section %q has no catalog key", section)
		}
	}
}

func TestConfigLanguageValidationAndFallbacks(t *testing.T) {
	parallelTest(t)
	for _, language := range []string{"", "en", "EN-us", "de", "de_DE", "de-AT"} {
		cfg := Config{EncryptionKeyFile: "key", Language: language}
		if err := cfg.Validate(); err != nil {
			t.Errorf("Language %q rejected: %v", language, err)
		}
	}
	for _, language := range []string{"fr", "not-a-language", "en--"} {
		cfg := Config{EncryptionKeyFile: "key", Language: language}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "connector.language") {
			t.Errorf("Language %q validation = %v, want connector.language error", language, err)
		}
	}
	tb := newTestBridge(t, func(cfg *Config) { cfg.Language = "de" })
	if got := tb.connector.defaultLanguage(); got != i18n.German {
		t.Fatalf("default language = %q, want de", got)
	}
	if got := tb.connector.defaultText(i18n.KeyNoAccounts, nil); !strings.Contains(got, "keine XMPP-Konten") {
		t.Fatalf("default German text = %q", got)
	}
	flows := tb.connector.GetLoginFlows()
	if len(flows) != 1 || flows[0].Name.Text != "XMPP-Konto" || !strings.Contains(flows[0].Description.Text, "Spitzname") {
		t.Fatalf("configured German login flow = %#v", flows)
	}
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	effective := tb.connector.effectiveLanguageForUser(tb.ctx, client.UserLogin.User)
	if effective != "de" {
		t.Fatalf("effective default language = %q, want de", effective)
	}
	if selection, valid := parseDecisionSelectionForLanguage(effective, "alle", 1); !valid || !selection.All {
		t.Fatal("configured German default did not accept alle")
	}
}

func TestLanguageCommandPersistsUpdatesAndResets(t *testing.T) {
	parallelTest(t)
	tb, user, now := setupHelpTestBridge(t, false)
	eventCounter := 0
	send := func(message string) string {
		t.Helper()
		*now = now.Add(2 * time.Second)
		eventCounter++
		tb.bridge.Commands.Handle(tb.ctx, "!management:test", id.EventID(fmt.Sprintf("$lang%d:test", eventCounter)), user, message, "")
		return lastMatrixBody(t, tb, "!management:test")
	}

	reply := send("language de")
	if !strings.Contains(reply, "Deutsch") || !strings.Contains(reply, "(`de`)") {
		t.Fatalf("language switch reply = %q", reply)
	}
	value, ok, err := tb.connector.Store.GetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference)
	if err != nil || !ok || value != "de" {
		t.Fatalf("stored language = %q, %v, %v", value, ok, err)
	}

	// Existing command names, help structure and user preference remain visible
	// while descriptions switch language.
	help := send("help")
	for _, want := range []string{
		"#### Allgemein", "**omemo** <action> [arguments] -",
		"**language** [en|de|reset] -",
		"Verwende `help dev`",
	} {
		if !strings.Contains(help, want) {
			t.Fatalf("German help missing %q:\n%s", want, help)
		}
	}
	if strings.Contains(help, "Show this help message.") {
		t.Fatalf("German help leaked English copy:\n%s", help)
	}

	devHelp := send("help dev")
	if !strings.Contains(devHelp, "#### Administration") || strings.Contains(devHelp, "**sudo**") {
		t.Fatalf("non-admin German dev help = %q", devHelp)
	}
	if !strings.Contains(devHelp, "Dieser Befehl zeigt") && !strings.Contains(devHelp, "**version** - Die Bridge-Version anzeigen.") {
		t.Fatalf("framework command description was not localized:\n%s", devHelp)
	}

	current := send("language")
	if !strings.Contains(current, "für dein Matrix-Konto") || !strings.Contains(current, "Deutsch") {
		t.Fatalf("language status = %q", current)
	}

	unsupported := send("language `fr`")
	if !strings.Contains(unsupported, "Nicht unterstützte Sprache") || strings.Contains(unsupported, "```") {
		t.Fatalf("unsupported language reply = %q", unsupported)
	}

	reset := send("language reset")
	if !strings.Contains(reset, "language override was cleared") || !strings.Contains(reset, "English") {
		t.Fatalf("language reset reply = %q", reset)
	}
	if _, ok, err := tb.connector.Store.GetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference); err != nil || ok {
		t.Fatalf("language preference after reset = %v, %v", ok, err)
	}
	englishHelp := send("help")
	if !strings.Contains(englishHelp, "#### General") || !strings.Contains(englishHelp, "Run `help dev`") {
		t.Fatalf("English help after reset = %q", englishHelp)
	}
}

func TestUnsupportedStoredLanguageFallsBackToEnglish(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, func(cfg *Config) { cfg.Language = "de" })
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	user := client.UserLogin.User
	if err := tb.connector.Store.SetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference, "fr", time.Now()); err != nil {
		t.Fatal(err)
	}
	got := tb.connector.text(tb.ctx, user, i18n.KeyNoAccounts, nil)
	if !strings.Contains(got, "No XMPP accounts") {
		t.Fatalf("unsupported stored language did not fall back to English: %q", got)
	}
	// Removing the invalid override restores the configured German default.
	if err := tb.connector.Store.DeleteUserPreference(tb.ctx, string(user.MXID), userLanguagePreference); err != nil {
		t.Fatal(err)
	}
	tb.connector.setUserLanguageCache(user.MXID, "")
	if got := tb.connector.text(tb.ctx, user, i18n.KeyNoAccounts, nil); !strings.Contains(got, "keine XMPP-Konten") {
		t.Fatalf("default language after clearing invalid override = %q", got)
	}
}

func TestManagementRoomWelcomeUsesOwnerLanguage(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	user.ManagementRoom = "!management:test"
	if err := user.Save(tb.ctx); err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.SetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference, "de", time.Now()); err != nil {
		t.Fatal(err)
	}
	const upstreamWelcome = "Hello, I'm a XMPP bridge bot.\n\nUse `help` for help or `login` to log in.\n\nThis room has been marked as your management room."
	if _, err := tb.bridge.Bot.SendMessage(tb.ctx, "!management:test", event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: upstreamWelcome},
	}, nil); err != nil {
		t.Fatal(err)
	}
	bodies := matrixEventBodies(t, tb, "!management:test")
	if len(bodies) != 2 {
		t.Fatalf("welcome produced %d messages: %#v", len(bodies), bodies)
	}
	if !strings.Contains(bodies[0], "Hallo, ich bin dein XMPP-Bridge-Bot.") || !strings.Contains(bodies[0], "`help`") {
		t.Fatalf("German welcome = %q", bodies[0])
	}
	if !strings.Contains(bodies[1], "#### Allgemein") || !strings.Contains(bodies[1], "**omemo**") {
		t.Fatalf("German welcome help = %q", bodies[1])
	}
}

func TestLocalizedDecisionPromptAndAnswers(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	client := tb.createLogin("@alice:test", "me@example.com", "secret", "me")
	user := client.UserLogin.User
	if err := tb.connector.Store.SetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference, "de", time.Now()); err != nil {
		t.Fatal(err)
	}
	peer := identity.MustParseJID("peer@example.org")
	portal := directPortalWithMembers(t, tb, client, peer, false)
	fingerprint := seedUntrustedOMEMODevice(t, tb, client, peer, 77, "Telefon")
	room := raiseDecision(t, tb, client, peer, &engine.OMEMOUntrustedDevice{
		JID: peer.String(), DeviceID: 77, Protocol: omemo.Protocol2,
	})
	if room != portal.MXID {
		t.Fatalf("prompt room = %s, want %s", room, portal.MXID)
	}
	notices := decisionNotices(tb, portal.MXID)
	if len(notices) != 1 {
		t.Fatalf("prompts = %#v", notices)
	}
	for _, want := range []string{
		"OMEMO-Gerätefreigabe erforderlich", "mit `alle`", "mit `nein`", "Nummer (`1`)",
		"Geräte-ID `77`", fingerprint, "Fingerabdruck:",
	} {
		if !strings.Contains(notices[0], want) {
			t.Fatalf("German prompt missing %q:\n%s", want, notices[0])
		}
	}
	if strings.Contains(notices[0], "Reply all") {
		t.Fatalf("German prompt leaked English answer instructions:\n%s", notices[0])
	}
	// Localized answers are consumed locally and never sent to XMPP.
	if err := sendDecisionPortalMessage(t, tb, client, portal, "$alle:test", "ALLE"); err == nil {
		t.Fatal("localized answer should be consumed locally")
	}
	devices, err := client.getEngine().OMEMODevices(tb.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var state string
	for _, device := range devices {
		if device.DeviceID == 77 {
			state = device.State
		}
	}
	if state != omemo.TrustTrusted {
		t.Fatalf("device state after alle = %q, want trusted", state)
	}
	edits := decisionEdits(tb, portal.MXID)
	if len(edits) != 1 {
		t.Fatalf("German acknowledgement edits = %#v", edits)
	}
	last := edits[0].Body
	if !containsPlain(last, "OMEMO 2 · Geräte-ID 77") || !strings.Contains(last, "freigegeben") ||
		!strings.Contains(last, "mit 🔓 markiert") ||
		!strings.Contains(last, "omemo reject peer@example.org 77 omemo2 me@example.com") {
		t.Fatalf("German acknowledgement = %q", last)
	}
	// English answer words remain accepted while German is selected.
	if selection, valid := parseDecisionSelectionForLanguage("de", "all", 1); !valid || !selection.All {
		t.Fatal("English all was not accepted in German mode")
	}
	if selection, valid := parseDecisionSelectionForLanguage("de", "nein", 1); !valid || !selection.Reject {
		t.Fatal("German nein was not accepted")
	}
	if selection, valid := parseDecisionSelectionForLanguage("de", "1", 1); !valid || len(selection.Numbers) != 1 || selection.Numbers[0] != 1 {
		t.Fatal("numeric selection was not accepted")
	}
	if _, valid := parseDecisionSelectionForLanguage("de", "maybe", 1); valid {
		t.Fatal("unrelated answer text was accepted")
	}
}

func TestLocalizedLoginFlowAndErrors(t *testing.T) {
	parallelTest(t)
	tb := newTestBridge(t, nil)
	user, err := tb.bridge.GetUserByMXID(tb.ctx, "@alice:test")
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.connector.Store.SetUserPreference(tb.ctx, string(user.MXID), userLanguagePreference, "de", time.Now()); err != nil {
		t.Fatal(err)
	}
	flow, err := tb.connector.CreateLogin(tb.ctx, user, loginFlowPassword)
	if err != nil {
		t.Fatal(err)
	}
	step, err := flow.Start(tb.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(step.Instructions.Text, "Gib die JID") {
		t.Fatalf("login instructions = %q", step.Instructions.Text)
	}
	fields := step.UserInputParams.Fields
	if fields[0].Name.Text != "XMPP-Adresse" || fields[1].Name.Text != "Spitzname in Gruppenchats" || fields[2].Name.Text != "Passwort" {
		t.Fatalf("German login fields = %#v", fields)
	}
	if !strings.Contains(fields[1].Description.Text, "MUC-Räume") {
		t.Fatalf("nickname description = %q", fields[1].Description.Text)
	}
	if _, err := fields[1].Validate("bad/nick"); err == nil || !strings.Contains(err.Error(), "Schrägstriche") {
		t.Fatalf("localized field validator error = %v", err)
	}
	inputFlow, ok := flow.(bridgev2.LoginProcessUserInput)
	if !ok {
		t.Fatal("login flow does not accept user input")
	}
	_, err = inputFlow.SubmitUserInput(tb.ctx, map[string]string{"jid": "invalid", "muc_nick": "-", "password": "secret"})
	if err == nil || !strings.Contains(err.Error(), "Gib eine einfache XMPP-Adresse") {
		t.Fatalf("German login validation error = %v", err)
	}
	_, err = inputFlow.SubmitUserInput(tb.ctx, map[string]string{"jid": "me@example.com", "muc_nick": "bad/nick", "password": "secret"})
	if err == nil || !strings.Contains(err.Error(), "Schrägstriche") {
		t.Fatalf("German nickname error = %v", err)
	}
}

func TestLocalizedCommandsNoticesAndFormatting(t *testing.T) {
	parallelTest(t)
	reason := localizedOMEMOReason("de", omemo.ReasonSetupFailed)
	if !strings.Contains(reason, "fehlgeschlagen") {
		t.Fatalf("German OMEMO reason = %q", reason)
	}
	notice := omemoNoticeBodyForLanguage("de", "alice@example.org", &omemo.StoredAccount{Reason: omemo.ReasonSetupFailed}, "!xmpp")
	for _, want := range []string{"OMEMO wurde", "alice@example.org", "`!xmpp omemo status`", "nicht im Klartext"} {
		if !strings.Contains(notice, want) {
			t.Fatalf("German OMEMO notice missing %q: %s", want, notice)
		}
	}
	status := formatOMEMOStatusLineForLanguage("de", engine.OMEMOStatus{
		Account: "alice@example.org", Status: omemo.StatusDisabled, Reason: omemo.ReasonUnsupported,
		Detail: "fehlt", UpdatedAt: time.Unix(1_700_000_000, 0),
	})
	for _, want := range []string{"OMEMO deaktiviert", "PEP", "seit", "Detail:", "erneut zu versuchen"} {
		if !strings.Contains(status, want) {
			t.Fatalf("German OMEMO status missing %q: %s", want, status)
		}
	}
	if got := formatPresenceShowForLanguage("de", "dnd"); got != "nicht stören" {
		t.Fatalf("German presence show = %q", got)
	}
	blocked := sendFailureNoticeBodyForLanguage("de", reliability.JobDead, engine.ErrRecipientBlocked)
	if !strings.Contains(blocked, "blockiert") {
		t.Fatalf("German blocked failure = %q", blocked)
	}
	uncertain := sendFailureNoticeBodyForLanguage("de", reliability.JobUncertain, nil)
	if !strings.Contains(uncertain, "nicht bestätigt") {
		t.Fatalf("German uncertain failure = %q", uncertain)
	}
	account := identity.MustParseJID("me@example.com")
	person := identity.MustParseJID("peer@example.org")
	blockNotice := blocklistNoticeBodyForLanguage("de", account, person, true, engine.BlockSourceMatrix)
	if !strings.Contains(blockNotice, "Blockeintrag") || !strings.Contains(blockNotice, "Hintergrund") {
		t.Fatalf("German block notice = %q", blockNotice)
	}
	changes := []engine.BlockChange{
		{JID: identity.MustParseJID("one@example.org"), Blocked: true, Source: engine.BlockSourcePush},
		{JID: identity.MustParseJID("two@example.org"), Blocked: true, Source: engine.BlockSourcePush},
		{JID: identity.MustParseJID("three@example.org"), Blocked: false, Source: engine.BlockSourcePush},
	}
	batch := blocklistChangesNoticeBodyForLanguage("de", account, changes)
	if !strings.Contains(batch, "2 Einträge hinzugefügt, 1 Eintrag entfernt") {
		t.Fatalf("German block batch = %q", batch)
	}
	content := messageContentForLanguage("de", &messaging.Event{Body: "hallo", CleartextInEncrypted: true})
	if content.Body != "🔓 hallo" {
		t.Fatalf("German cleartext marker = %q", content.Body)
	}
}

func TestLanguageCommandUsageAndInputLimit(t *testing.T) {
	parallelTest(t)
	tb, user, now := setupHelpTestBridge(t, false)
	send := func(index int, message string) string {
		t.Helper()
		*now = now.Add(2 * time.Second)
		tb.bridge.Commands.Handle(tb.ctx, "!management:test", id.EventID(fmt.Sprintf("$usage%d:test", index)), user, message, "")
		return lastMatrixBody(t, tb, "!management:test")
	}
	if got := send(1, "language de"); !strings.Contains(got, "Deutsch") {
		t.Fatalf("language switch setup = %q", got)
	}
	usage := send(2, "language en extra")
	if !strings.Contains(usage, "Verwendung") || !strings.Contains(usage, "language [en|de|reset]") {
		t.Fatalf("language usage was not localized: %q", usage)
	}
	long := strings.Repeat("x", 100)
	reply := send(3, "language "+long)
	if !strings.Contains(reply, "Nicht unterstützte Sprache") || strings.Contains(reply, long) {
		t.Fatalf("long unsupported language input was not bounded: %q", reply)
	}
}

func TestLocalizedHelpDoesNotBreakCommandRecognition(t *testing.T) {
	parallelTest(t)
	for _, command := range []string{"omemo", "presence", "language", "help"} {
		if !decisionIsBridgeCommand(command + " arg") {
			t.Errorf("command %q is no longer recognized by the decision interceptor", command)
		}
	}
	if decisionIsBridgeCommand("ja") || decisionIsBridgeCommand("nein") {
		t.Fatal("localized decision answer was classified as a bridge command")
	}
}
