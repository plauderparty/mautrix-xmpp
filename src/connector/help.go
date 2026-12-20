package connector

import (
	"fmt"
	"strings"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

// helpCommandInfo is connector-owned metadata for bridge commands. It drives
// command ordering, aliases and examples; summaries and details live in the
// i18n catalog so each message has a single source. The command names also let
// pending-decision interception recognise unprefixed commands.
type helpCommandInfo struct {
	Name     string
	Aliases  []string
	Section  string
	Normal   bool
	Args     string
	Examples []string
}

var helpSectionOMEMO = commands.HelpSection{Name: "OMEMO and presence", Order: 40}

var helpCommands = []helpCommandInfo{
	{
		Name:     "help",
		Section:  "General",
		Normal:   true,
		Args:     "[dev|<command>]",
		Examples: []string{"help", "help dev", "help omemo"},
	},
	{
		Name:    "language",
		Section: "General",
		Normal:  true,
		Args:    "[en|de|reset]",
	},
	{
		Name:    "cancel",
		Section: "General",
		Normal:  true,
	},
	{
		Name:    "version",
		Section: "General",
		Normal:  true,
	},
	{
		Name:     "login",
		Section:  "Authentication",
		Normal:   true,
		Args:     "[flow ID]",
		Examples: []string{"login", "login password"},
	},
	{
		Name:    "list-logins",
		Section: "Authentication",
		Normal:  true,
	},
	{
		Name:     "logout",
		Section:  "Authentication",
		Normal:   true,
		Args:     "<login ID>",
		Examples: []string{"logout alice@example.org"},
	},
	{
		Name:     "relogin",
		Section:  "Authentication",
		Normal:   true,
		Args:     "<login ID> [flow ID]",
		Examples: []string{"relogin alice@example.org", "relogin alice@example.org password"},
	},
	{
		Name:     "set-preferred-login",
		Aliases:  []string{"prefer"},
		Section:  "Authentication",
		Normal:   true,
		Args:     "<login ID>",
		Examples: []string{"set-preferred-login alice@example.org"},
	},
	{
		Name:    "start-chat",
		Aliases: []string{"pm"},
		Section: "Starting and managing chats",
		Normal:  true,
		Args:    "[login ID] <JID|muc:room@service|muc-new:room@service>",
		Examples: []string{
			"start-chat bob@example.org",
			"start-chat muc:room@conference.example.org",
			"start-chat alice@example.org bob@example.org",
		},
	},
	{
		Name:    "id",
		Section: "Starting and managing chats",
		Normal:  true,
	},
	{
		Name:    "delete-chat",
		Section: "Starting and managing chats",
		Normal:  true,
		Args:    "[--for-everyone]",
	},
	{
		Name:     "block-user",
		Aliases:  []string{"unblock-user"},
		Section:  "Starting and managing chats",
		Normal:   true,
		Args:     "[--unblock] [--report-spam]",
		Examples: []string{"block-user", "block-user --unblock"},
	},
	{
		Name:    "omemo",
		Section: "OMEMO and presence",
		Normal:  true,
		Args:    "<action> [arguments]",
		Examples: []string{
			"omemo status",
			"omemo devices",
			"omemo trust peer@example.org 12345 omemo2",
			"omemo chat peer@example.org encrypted alice@example.com",
		},
	},
	{
		Name:    "presence",
		Section: "OMEMO and presence",
		Normal:  true,
		Args:    "<contact bare JID> [account bare JID] | <auto|online|away>",
		Examples: []string{
			"presence bob@example.org",
			"presence bob@example.org alice@example.com",
			"presence auto",
			"presence away",
		},
	},
	{
		Name:    "bridge",
		Section: "Starting and managing chats",
		Args:    "[login ID] <chat ID>",
	},
	{
		Name:    "unbridge",
		Section: "Starting and managing chats",
	},
	{
		Name:    "sync-portal",
		Section: "Starting and managing chats",
	},
	{
		Name:    "create-portal",
		Section: "Starting and managing chats",
		Args:    "[login ID] <chat ID>",
	},
	{
		Name:    "resolve-identifier",
		Section: "Starting and managing chats",
		Args:    "[login ID] <identifier>",
	},
	{
		Name:    "mute",
		Aliases: []string{"unmute"},
		Section: "Starting and managing chats",
		Args:    "[duration]",
	},
	{
		Name:    "filter",
		Section: "Starting and managing chats",
		Args:    "<allow|deny> <chat ID> [receiver]",
	},
	{
		Name:    "set-relay",
		Section: "Authentication",
		Args:    "[login ID]",
	},
	{
		Name:    "unset-relay",
		Section: "Authentication",
	},
	{
		Name:    "login-matrix",
		Section: "Authentication",
		Args:    "<access token>",
	},
	{
		Name:    "logout-matrix",
		Section: "Authentication",
	},
	{
		Name:    "ping-matrix",
		Section: "Authentication",
	},
	{
		Name:    "set-profile",
		Section: "Authentication",
		Args:    "<login ID> <name|avatar> [value]",
	},
	{
		Name:    "create-group",
		Aliases: []string{"create"},
		Section: "Starting and managing chats",
		Args:    "[group type]",
	},
	{
		Name:    "search",
		Section: "Starting and managing chats",
		Args:    "<query>",
	},
	{
		Name:    "import-image-pack",
		Section: "Miscellaneous",
		Args:    "<url>",
	},
	{
		Name:    "set-management-room",
		Section: "General",
	},
	{
		Name:    "delete-portal",
		Section: "Administration",
	},
	{
		Name:    "delete-all-portals",
		Section: "Administration",
	},
	{
		Name:    "discard-megolm-session",
		Aliases: []string{"discard-session"},
		Section: "Administration",
	},
	{
		Name:     "set-pl",
		Aliases:  []string{"set-power-level"},
		Section:  "Administration",
		Args:     "[user ID] <power level>",
		Examples: []string{"set-pl 50", "set-pl @alice:example.org 50"},
	},
	{
		Name:    "debug-account-data",
		Section: "Administration",
		Args:    "<type> <content>",
	},
	{
		Name:    "debug-register-push",
		Section: "Administration",
		Args:    "<login ID> <push type> <push token>",
	},
	{
		Name:    "debug-reset-network",
		Section: "Administration",
		Args:    "[--reset-transport]",
	},
	{
		Name:    "doin",
		Aliases: []string{"do-in", "runin", "run-in"},
		Section: "Administration",
		Args:    "<room ID> <command> [args...]",
	},
	{
		Name:    "sudo",
		Aliases: []string{"doas", "do-as", "runas", "run-as"},
		Section: "Administration",
		Args:    "[--create] <user ID> <command> [args...]",
	},
}

var helpCommandIndex = buildHelpCommandIndex()

func buildHelpCommandIndex() map[string]*helpCommandInfo {
	index := make(map[string]*helpCommandInfo, len(helpCommands)*2)
	for i := range helpCommands {
		command := &helpCommands[i]
		index[command.Name] = command
		for _, alias := range command.Aliases {
			index[alias] = command
		}
	}
	return index
}

var normalHelpSections = []string{
	"General",
	"Authentication",
	"Starting and managing chats",
	"OMEMO and presence",
}

func isKnownBridgeCommand(message string) bool {
	fields := strings.Fields(message)
	if len(fields) == 0 {
		return false
	}
	_, ok := helpCommandIndex[strings.ToLower(fields[0])]
	return ok
}

func (c *Connector) commandPrefix() string {
	if c != nil && c.br != nil && c.br.Config != nil && c.br.Config.CommandPrefix != "" {
		return c.br.Config.CommandPrefix
	}
	return "!xmpp"
}

func helpSectionKey(section string) i18n.Key {
	switch section {
	case "General":
		return i18n.KeyHelpSectionGeneral
	case "Authentication":
		return i18n.KeyHelpSectionAuth
	case "Starting and managing chats":
		return i18n.KeyHelpSectionChats
	case "OMEMO and presence":
		return i18n.KeyHelpSectionOMEMO
	case "Miscellaneous":
		return i18n.KeyHelpSectionMisc
	case "Administration":
		return i18n.KeyHelpSectionAdmin
	default:
		return ""
	}
}

func localizedHelpSection(l *i18n.Localizer, lang, section string) string {
	if key := helpSectionKey(section); key != "" {
		return l.Render(lang, key, nil)
	}
	return section
}

func localizedHelpSummary(l *i18n.Localizer, lang string, command *helpCommandInfo) string {
	return l.Render(lang, i18n.HelpSummaryKey(command.Name), nil)
}

func localizedHelpDetails(l *i18n.Localizer, lang string, command *helpCommandInfo) string {
	return l.Render(lang, i18n.HelpDetailsKey(command.Name), nil)
}

func formatHelpHeaderWith(l *i18n.Localizer, lang, prefix string, inManagementRoom, inPortal bool) string {
	var b strings.Builder
	switch {
	case inManagementRoom:
		b.WriteString(l.Render(lang, i18n.KeyHelpHeaderManagement, i18n.Params{"prefix": prefix}))
	case inPortal:
		b.WriteString(l.Render(lang, i18n.KeyHelpHeaderPortal, i18n.Params{"prefix": prefix}))
	default:
		b.WriteString(l.Render(lang, i18n.KeyHelpHeaderOther, i18n.Params{"prefix": prefix}))
	}
	b.WriteString(l.Render(lang, i18n.KeyHelpParameters, nil))
	return b.String()
}

func formatHelpHeader(prefix string, inManagementRoom, inPortal bool) string {
	return formatHelpHeaderWith(i18n.Default(), string(i18n.English), prefix, inManagementRoom, inPortal)
}

func formatHelpCommandLineWith(l *i18n.Localizer, lang string, command *helpCommandInfo) string {
	summary := localizedHelpSummary(l, lang, command)
	if command.Args == "" {
		return fmt.Sprintf("**%s** - %s\n", command.Name, summary)
	}
	return fmt.Sprintf("**%s** %s - %s\n", command.Name, command.Args, summary)
}

func formatHelpCommandLine(command *helpCommandInfo) string {
	return formatHelpCommandLineWith(i18n.Default(), string(i18n.English), command)
}

func formatUserHelpWith(l *i18n.Localizer, lang, prefix string, inManagementRoom, inPortal bool) string {
	var b strings.Builder
	b.WriteString(formatHelpHeaderWith(l, lang, prefix, inManagementRoom, inPortal))
	for _, section := range normalHelpSections {
		fmt.Fprintf(&b, "#### %s\n", localizedHelpSection(l, lang, section))
		for i := range helpCommands {
			command := &helpCommands[i]
			if command.Normal && command.Section == section {
				b.WriteString(formatHelpCommandLineWith(l, lang, command))
			}
		}
		b.WriteByte('\n')
	}
	b.WriteString(l.Render(lang, i18n.KeyHelpFooter, nil))
	return b.String()
}

func formatUserHelp(prefix string, inManagementRoom, inPortal bool) string {
	return formatUserHelpWith(i18n.Default(), string(i18n.English), prefix, inManagementRoom, inPortal)
}

func formatCommandHelpWith(l *i18n.Localizer, lang, prefix string, inManagementRoom, inPortal bool, command *helpCommandInfo) string {
	var b strings.Builder
	b.WriteString(formatHelpHeaderWith(l, lang, prefix, inManagementRoom, inPortal))
	fmt.Fprintf(&b, "#### %s\n", command.Name)
	b.WriteString(localizedHelpSummary(l, lang, command))
	b.WriteString("\n\n")
	usage := command.Name
	if command.Args != "" {
		usage += " " + command.Args
	}
	b.WriteString(l.Render(lang, i18n.KeyHelpCommandUsage, i18n.Params{"usage": usage}))
	if len(command.Aliases) > 0 {
		aliases := make([]string, len(command.Aliases))
		for i, alias := range command.Aliases {
			aliases[i] = "`" + alias + "`"
		}
		b.WriteString(l.Render(lang, i18n.KeyHelpCommandAliases, i18n.Params{"aliases": strings.Join(aliases, ", ")}))
	}
	b.WriteByte('\n')
	b.WriteString(localizedHelpDetails(l, lang, command))
	b.WriteByte('\n')
	if len(command.Examples) > 0 {
		b.WriteString(l.Render(lang, i18n.KeyHelpCommandExamples, nil))
		for _, example := range command.Examples {
			fmt.Fprintf(&b, "- `%s`\n", example)
		}
	}
	return b.String()
}

func formatCommandHelp(prefix string, inManagementRoom, inPortal bool, command *helpCommandInfo) string {
	return formatCommandHelpWith(i18n.Default(), string(i18n.English), prefix, inManagementRoom, inPortal, command)
}

func isManagementRoom(roomID, managementRoom id.RoomID) bool {
	return roomID != "" && roomID == managementRoom
}

func (c *Connector) renderUserHelpForLanguage(lang string, roomID, managementRoom id.RoomID, inPortal bool) string {
	return formatUserHelpWith(c.localizer(), c.renderingLanguage(lang), c.commandPrefix(), isManagementRoom(roomID, managementRoom), inPortal)
}

func (c *Connector) renderUserHelp(roomID, managementRoom id.RoomID, inPortal bool) string {
	return c.renderUserHelpForLanguage(string(c.defaultLanguage()), roomID, managementRoom, inPortal)
}

func helpCommandNameFromFrameworkLine(line string) (string, bool) {
	if !strings.HasPrefix(line, "**") {
		return "", false
	}
	end := strings.Index(line[2:], "**")
	if end <= 0 {
		return "", false
	}
	name := strings.ToLower(strings.TrimSpace(line[2 : 2+end]))
	if !strings.Contains(line[2+end+2:], " - ") {
		return "", false
	}
	if name == "" {
		return "", false
	}
	return name, true
}

// localizeFrameworkHelp reconstructs the dev help menu from bridgev2's
// rendered output. FormatHelp is still responsible for visibility and
// permission filtering, while connector catalogs translate known sections and
// commands. Unknown future commands fall back to their original English line.
func (c *Connector) localizeFrameworkHelp(ce *commands.Event, lang string) string {
	raw := strings.TrimRight(commands.FormatHelp(ce), "\n")
	lines := strings.Split(raw, "\n")
	start := -1
	for i, line := range lines {
		if strings.HasPrefix(line, "#### ") {
			start = i
			break
		}
	}
	if start < 0 {
		return raw
	}
	l := c.localizer()
	inManagementRoom, inPortal := false, ce.Portal != nil
	if ce.User != nil {
		inManagementRoom = isManagementRoom(ce.RoomID, ce.User.ManagementRoom)
	}
	var b strings.Builder
	b.WriteString(formatHelpHeaderWith(l, lang, c.commandPrefix(), inManagementRoom, inPortal))
	for _, line := range lines[start:] {
		if strings.HasPrefix(line, "#### ") {
			section := strings.TrimSpace(strings.TrimPrefix(line, "#### "))
			fmt.Fprintf(&b, "#### %s\n", localizedHelpSection(l, lang, section))
			continue
		}
		if name, ok := helpCommandNameFromFrameworkLine(line); ok {
			if command := helpCommandIndex[name]; command != nil {
				b.WriteString(formatHelpCommandLineWith(l, lang, command))
				continue
			}
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteString(l.Render(lang, i18n.KeyHelpFooterDev, nil))
	return b.String()
}

func (c *Connector) commandHelp(ce *commands.Event) {
	if ce == nil {
		return
	}
	lang := c.effectiveLanguageForUser(ce.Ctx, ce.User)
	l := c.localizer()
	if len(ce.Args) > 1 {
		ce.Reply(l.Render(lang, i18n.KeyHelpUsage, nil))
		return
	}
	inManagementRoom, inPortal := false, ce.Portal != nil
	if ce.User != nil {
		inManagementRoom = isManagementRoom(ce.RoomID, ce.User.ManagementRoom)
	}
	if len(ce.Args) == 0 {
		ce.Reply(formatUserHelpWith(l, lang, c.commandPrefix(), inManagementRoom, inPortal))
		return
	}
	arg := strings.ToLower(ce.Args[0])
	if arg == "dev" {
		ce.Reply(c.localizeFrameworkHelp(ce, lang))
		return
	}
	command := helpCommandIndex[arg]
	if command == nil {
		ce.Reply(l.Render(lang, i18n.KeyHelpUnknown, i18n.Params{"command": singleLineParameter(ce.Args[0])}))
		return
	}
	ce.Reply(formatCommandHelpWith(l, lang, c.commandPrefix(), inManagementRoom, inPortal, command))
}

func (c *Connector) registerCommands(proc *commands.Processor) {
	if proc == nil {
		return
	}
	proc.AddHandler(&commands.FullHandler{
		Name: "omemo",
		Func: c.commandOMEMO,
		Help: commands.HelpMeta{
			Section:     helpSectionOMEMO,
			Description: "Show or change per-account OMEMO state, devices and chat policy.",
			Args:        "<action> [arguments]",
		},
	})
	proc.AddHandler(&commands.FullHandler{
		Name: "presence",
		Func: c.commandPresence,
		Help: commands.HelpMeta{
			Section:     helpSectionOMEMO,
			Description: "Show cached XMPP roster presence or choose your own presence mode.",
			Args:        "<contact bare JID> [account bare JID] | <auto|online|away>",
		},
	})
	proc.AddHandler(&commands.FullHandler{
		Name: "help",
		Func: c.commandHelp,
		Help: commands.HelpMeta{
			Section:     commands.HelpSectionGeneral,
			Description: "Show this help message. Use `help dev` for all commands or `help <command>` for details.",
			Args:        "[dev|<command>]",
		},
	})
	proc.AddHandler(&commands.FullHandler{
		Name: "language",
		Func: c.commandLanguage,
		Help: commands.HelpMeta{
			Section:     commands.HelpSectionGeneral,
			Description: "Show or change the language of bridge messages.",
			Args:        "[en|de|reset]",
		},
	})
	proc.AddHandler(&commands.FullHandler{
		Name:           "set-pl",
		Aliases:        []string{"set-power-level"},
		Func:           c.commandSetPowerLevel,
		RequiresAdmin:  true,
		RequiresPortal: true,
		Help: commands.HelpMeta{
			Section:     commands.HelpSectionAdmin,
			Description: "Change the power level in a portal room.",
			Args:        "[user ID] <power level>",
		},
	})
}
