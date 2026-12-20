package connector

import (
	"fmt"
	"strings"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

// helpCommandInfo is the connector-owned documentation for bridge commands.
// It is used to build the concise user help menu, detailed `help <command>`
// output and the list of command names that must pass through the pending
// decision interceptor without the command prefix.
type helpCommandInfo struct {
	Name     string
	Aliases  []string
	Section  string
	Normal   bool
	Args     string
	Summary  string
	Details  string
	Examples []string
}

var helpSectionOMEMO = commands.HelpSection{Name: "OMEMO and presence", Order: 40}

var helpCommands = []helpCommandInfo{
	{
		Name:    "help",
		Section: "General",
		Normal:  true,
		Args:    "[dev|<command>]",
		Summary: "Show this help message.",
		Details: "Without arguments, shows the commands intended for regular users.\n" +
			"`help dev` shows every command available to your account, including developer and administration commands.\n" +
			"`help <command>` shows detailed usage and examples for one command.",
		Examples: []string{"help", "help dev", "help omemo"},
	},
	{
		Name:    "language",
		Section: "General",
		Normal:  true,
		Args:    "[en|de|reset]",
		Summary: "Show or change the language of bridge messages.",
		Details: "Sets your personal language for this bridge. Use `reset` to return to the bridge default. " +
			"Commands and their arguments stay the same in every language.",
	},
	{
		Name:    "cancel",
		Section: "General",
		Normal:  true,
		Summary: "Cancel an ongoing action.",
		Details: "Cancels an active interactive command, such as a login prompt.",
	},
	{
		Name:    "version",
		Section: "General",
		Normal:  true,
		Summary: "Get the bridge version.",
		Details: "Shows the bridge version, build time and related version information.",
	},
	{
		Name:    "login",
		Section: "Authentication",
		Normal:  true,
		Args:    "[flow ID]",
		Summary: "Log into the bridge and connect an XMPP account.",
		Details: "Starts the XMPP account login flow. The flow ID is optional when only one login method is available; " +
			"for this bridge it is `password`. You will be prompted for the XMPP address, group-chat nickname and password.",
		Examples: []string{"login", "login password"},
	},
	{
		Name:    "list-logins",
		Section: "Authentication",
		Normal:  true,
		Summary: "List your linked XMPP accounts.",
		Details: "Lists each login ID (the bare XMPP JID) and its current connection state.",
	},
	{
		Name:    "logout",
		Section: "Authentication",
		Normal:  true,
		Args:    "<login ID>",
		Summary: "Log out of the bridge and disconnect an XMPP account.",
		Details: "Use `list-logins` to find the login ID. Logging out removes that account's Matrix rooms and personal space " +
			"and leaves the XMPP account and its room memberships untouched on the XMPP server.",
		Examples: []string{"logout alice@example.org"},
	},
	{
		Name:    "relogin",
		Section: "Authentication",
		Normal:  true,
		Args:    "<login ID> [flow ID]",
		Summary: "Re-authenticate an existing XMPP account.",
		Details: "Replaces the stored credentials for an existing login. The login ID is the bare XMPP JID from `list-logins`. " +
			"The optional flow ID is `password` when a flow must be specified.",
		Examples: []string{"relogin alice@example.org", "relogin alice@example.org password"},
	},
	{
		Name:    "set-preferred-login",
		Aliases: []string{"prefer"},
		Section: "Authentication",
		Normal:  true,
		Args:    "<login ID>",
		Summary: "Choose which XMPP account sends messages in the current portal room.",
		Details: "Only useful in a portal room when multiple XMPP accounts are logged in. " +
			"Use `list-logins` to find the login ID.",
		Examples: []string{"set-preferred-login alice@example.org"},
	},
	{
		Name:    "start-chat",
		Aliases: []string{"pm"},
		Section: "Starting and managing chats",
		Normal:  true,
		Args:    "[login ID] <JID|muc:room@service|muc-new:room@service>",
		Summary: "Start a direct chat or join or create an XMPP group room.",
		Details: "Use a bare JID such as `bob@example.org` for a direct chat, `muc:room@service` to join an existing " +
			"MUC room, or `muc-new:room@service` to create a new MUC room. When multiple accounts are logged in, " +
			"put the account's login ID first.",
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
		Summary: "Show the XMPP identifier of the current portal room.",
		Details: "Can only be used in a bridged portal room.",
	},
	{
		Name:    "delete-chat",
		Section: "Starting and managing chats",
		Normal:  true,
		Args:    "[--for-everyone]",
		Summary: "Delete the current chat on XMPP.",
		Details: "Can only be used in a bridged portal room. Add `--for-everyone` when the remote chat supports deleting " +
			"the conversation for all participants.",
	},
	{
		Name:    "block-user",
		Aliases: []string{"unblock-user"},
		Section: "Starting and managing chats",
		Normal:  true,
		Args:    "[--unblock] [--report-spam]",
		Summary: "Block or unblock the contact of the current direct chat.",
		Details: "Can only be used in a direct-chat portal room. Add `--unblock` (or use `unblock-user`) to remove the block. " +
			"`--report-spam` reports the contact when blocking, if the XMPP server supports it.",
		Examples: []string{"block-user", "block-user --unblock"},
	},
	{
		Name:    "omemo",
		Section: "OMEMO and presence",
		Normal:  true,
		Args:    "<action> [arguments]",
		Summary: "Show or change OMEMO encryption state, devices and chat policy.",
		Details: "Actions:\n" +
			"- `status [account JID]` (alias `state`): show OMEMO status.\n" +
			"- `enable [account JID]` / `disable [account JID]`: enable or disable OMEMO for an account.\n" +
			"- `devices [account JID]`: list known OMEMO devices and trust state.\n" +
			"- `trust|verify|reject <peer bare JID> <device ID> [omemo2|omemo0]`: mark a peer device trusted, verified or rejected. " +
			"The protocol can be omitted if the device ID exists in only one protocol.\n" +
			"- `reset <peer bare JID> <device ID>`: forget the pinned session and identity for a peer device.\n" +
			"- `chat|mode <peer bare JID> [auto|encrypted|plaintext] [account JID]`: show or set the encryption policy for a direct chat.\n\n" +
			"The account JID is optional when only one XMPP account is logged in. Specify the bare JID when multiple accounts " +
			"are logged in. Details are delivered privately in your chat with the bridge bot.",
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
		Args:    "<contact bare JID> [account bare JID]",
		Summary: "Show cached XMPP roster presence for a contact.",
		Details: "The contact must be a bare JID on the XMPP roster and share presence. When the optional account JID is " +
			"omitted, presence is shown for all of your logged-in XMPP accounts.",
		Examples: []string{"presence bob@example.org", "presence bob@example.org alice@example.com"},
	},
	{
		Name:    "bridge",
		Section: "Starting and managing chats",
		Args:    "[login ID] <chat ID>",
		Summary: "Bridge an existing chat on the remote network to this Matrix room.",
		Details: "The chat ID is the internal XMPP portal identifier. Requires permission to plumb rooms.",
	},
	{
		Name:    "unbridge",
		Section: "Starting and managing chats",
		Summary: "Unbridge the current portal room.",
		Details: "Can only be used in a portal room. Removes the bridge and deletes the Matrix room.",
	},
	{
		Name:    "sync-portal",
		Section: "Starting and managing chats",
		Summary: "Sync the current portal room.",
		Details: "Refreshes the portal room's name, topic and avatar from XMPP.",
	},
	{
		Name:    "create-portal",
		Section: "Starting and managing chats",
		Args:    "[login ID] <chat ID>",
		Summary: "Create a new Matrix room for an existing chat on the remote network.",
		Details: "The chat ID is the internal XMPP portal identifier.",
	},
	{
		Name:    "resolve-identifier",
		Section: "Starting and managing chats",
		Args:    "[login ID] <identifier>",
		Summary: "Check whether an identifier exists on the remote network.",
		Details: "Accepts a bare XMPP JID, a `muc:room@service` room address or a `muc-new:room@service` room address.",
	},
	{
		Name:    "mute",
		Aliases: []string{"unmute"},
		Section: "Starting and managing chats",
		Args:    "[duration]",
		Summary: "Mute or unmute a chat on the remote network.",
		Details: "Can only be used in a portal room. A duration uses Go duration syntax such as `1h` or `30m`. " +
			"Use `unmute` to remove a mute.",
	},
	{
		Name:    "filter",
		Section: "Starting and managing chats",
		Args:    "<allow|deny> <chat ID> [receiver]",
		Summary: "Manage the room creation filter.",
		Details: "Administrator only. Changes are currently in-memory only. The receiver is an optional login ID.",
	},
	{
		Name:    "set-relay",
		Section: "Authentication",
		Args:    "[login ID]",
		Summary: "Use your account to relay messages sent by users who haven't logged in.",
		Details: "Can only be used in a portal room and requires relay management permission. The login ID is optional " +
			"when using your own default login.",
	},
	{
		Name:    "unset-relay",
		Section: "Authentication",
		Summary: "Stop relaying messages sent by users who haven't logged in.",
		Details: "Can only be used in a portal room and requires relay management permission.",
	},
	{
		Name:    "login-matrix",
		Section: "Authentication",
		Args:    "<access token>",
		Summary: "Enable double puppeting with a Matrix access token.",
		Details: "Requires permission to manage double puppeting. The token is for your own Matrix account.",
	},
	{
		Name:    "logout-matrix",
		Section: "Authentication",
		Summary: "Disable double puppeting.",
		Details: "Requires permission to manage double puppeting.",
	},
	{
		Name:    "ping-matrix",
		Section: "Authentication",
		Summary: "Ping the Matrix server with the double puppet.",
		Details: "Checks whether the configured double-puppeting login is valid.",
	},
	{
		Name:    "set-profile",
		Section: "Authentication",
		Args:    "<login ID> <name|avatar> [value]",
		Summary: "Update a remote account's name or avatar.",
		Details: "Use `list-logins` to find the login ID. For `name`, the value may contain spaces. For `avatar`, " +
			"the value is an `mxc://` URI. Omit the value to request removal.",
	},
	{
		Name:    "create-group",
		Aliases: []string{"create"},
		Section: "Starting and managing chats",
		Args:    "[group type]",
		Summary: "Create a new group chat for the current Matrix room.",
		Details: "Requires permission to plumb rooms. The group type is optional when the network exposes only one type.",
	},
	{
		Name:    "search",
		Section: "Starting and managing chats",
		Args:    "<query>",
		Summary: "Search for users on the remote network.",
		Details: "The query is matched against remote user identifiers or names supported by the network.",
	},
	{
		Name:    "import-image-pack",
		Section: "Miscellaneous",
		Args:    "<url>",
		Summary: "Import a sticker or emoji pack from the remote network.",
		Details: "The URL identifies the remote sticker or emoji pack.",
	},
	{
		Name:    "set-management-room",
		Section: "General",
		Summary: "Mark this room as your management room.",
		Details: "The room must contain only you and the bridge bot. Use this in a private room with the bridge bot.",
	},
	{
		Name:    "delete-portal",
		Section: "Administration",
		Summary: "Delete the current portal room.",
		Details: "Administrator only. Can only be used in a portal room.",
	},
	{
		Name:    "delete-all-portals",
		Section: "Administration",
		Summary: "Delete all portals the bridge knows about.",
		Details: "Administrator only. Permanently deletes every portal room known to the bridge.",
	},
	{
		Name:    "discard-megolm-session",
		Aliases: []string{"discard-session"},
		Section: "Administration",
		Summary: "Discard the Megolm session in the room.",
		Details: "Administrator only. Resets the room's end-to-bridge Megolm session.",
	},
	{
		Name:    "set-pl",
		Aliases: []string{"set-power-level"},
		Section: "Administration",
		Args:    "[user ID] <power level>",
		Summary: "Change the power level in a portal room.",
		Details: "Administrator only. Can only be used in a portal room. If the user ID is omitted, the power level is " +
			"changed for yourself.",
		Examples: []string{"set-pl 50", "set-pl @alice:example.org 50"},
	},
	{
		Name:    "debug-account-data",
		Section: "Administration",
		Args:    "<type> <content>",
		Summary: "Send a room account data event to the bridge.",
		Details: "Administrator only. Can only be used in a portal room. The content is a JSON object.",
	},
	{
		Name:    "debug-register-push",
		Section: "Administration",
		Args:    "<login ID> <push type> <push token>",
		Summary: "Register a push token for a login.",
		Details: "Administrator only. Push type is `web`, `apns` or `fcm`. Use `null` as the token to unregister.",
	},
	{
		Name:    "debug-reset-network",
		Section: "Administration",
		Args:    "[--reset-transport]",
		Summary: "Reset network connections to the remote network.",
		Details: "Administrator only. Add `--reset-transport` to also reset the HTTP transport when the network supports it.",
	},
	{
		Name:    "doin",
		Aliases: []string{"do-in", "runin", "run-in"},
		Section: "Administration",
		Args:    "<room ID> <command> [args...]",
		Summary: "Run a command in a different room.",
		Details: "Administrators can target any room; other users must be joined to the target room. The command name and " +
			"arguments follow the room ID.",
	},
	{
		Name:    "sudo",
		Aliases: []string{"doas", "do-as", "runas", "run-as"},
		Section: "Administration",
		Args:    "[--create] <user ID> <command> [args...]",
		Summary: "Run a command as a different user.",
		Details: "Administrator only. Add `--create` to create the target user record if it does not exist yet. " +
			"The command name and arguments follow the user ID.",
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
	key := i18n.HelpSummaryKey(command.Name)
	if l.Has(key) {
		return l.Render(lang, key, nil)
	}
	return command.Summary
}

func localizedHelpDetails(l *i18n.Localizer, lang string, command *helpCommandInfo) string {
	key := i18n.HelpDetailsKey(command.Name)
	if l.Has(key) {
		return l.Render(lang, key, nil)
	}
	return command.Details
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
	if details := localizedHelpDetails(l, lang, command); details != "" {
		b.WriteByte('\n')
		b.WriteString(details)
		b.WriteByte('\n')
	}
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
			Description: "Show cached XMPP roster presence for a contact.",
			Args:        "<contact bare JID> [account bare JID]",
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
