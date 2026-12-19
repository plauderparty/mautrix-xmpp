package connector

import (
	"fmt"
	"strings"

	"maunium.net/go/mautrix/bridgev2/commands"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

func formatPresenceShow(show string) string {
	switch show {
	case "chat":
		return "free to chat"
	case "away":
		return "away"
	case "xa":
		return "extended away"
	case "dnd":
		return "do not disturb"
	default:
		return "available"
	}
}

func (c *Connector) commandPresence(ce *commands.Event) {
	args := ce.Args
	const usage = "Usage: presence <contact bare JID> [account bare JID]"
	if len(args) == 0 || len(args) > 2 {
		ce.Reply(usage)
		return
	}
	contact, err := identity.ParseJID(args[0])
	if err != nil || !contact.IsBare() || contact.Local == "" {
		ce.Reply("Enter a contact bare JID.")
		return
	}
	var clients []*XMPPClient
	if len(args) == 2 {
		client, findErr := findOMEMOClient(ce.User, args[1])
		if findErr != nil {
			ce.Reply(findErr.Error())
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		ce.Reply("No XMPP accounts are logged in for this user.")
		return
	}
	var lines []string
	for _, client := range clients {
		summary := client.Engine.Presence(contact)
		prefix := fmt.Sprintf("**%s** → `%s`: ", client.Account.Bare().String(), contact.String())
		if !summary.Known {
			lines = append(lines, prefix+"offline or not yet observed (the contact must be on the XMPP roster and share presence)")
			continue
		}
		if !summary.Online {
			lines = append(lines, prefix+"offline")
			continue
		}
		line := prefix + fmt.Sprintf("online (%s, priority %d", formatPresenceShow(summary.Show), summary.Priority)
		if summary.ResourceCount > 1 {
			line += fmt.Sprintf(", %d resources", summary.ResourceCount)
		}
		line += ")"
		if summary.Status != "" {
			line += ": " + summary.Status
		}
		lines = append(lines, line)
	}
	ce.Reply(strings.Join(lines, "\n\n"))
}
