package connector

import (
	"context"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2/commands"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
)

func formatPresenceShowForLanguage(lang, show string) string {
	key := i18n.KeyPresenceShowDefault
	switch show {
	case "chat":
		key = i18n.KeyPresenceShowChat
	case "away":
		key = i18n.KeyPresenceShowAway
	case "xa":
		key = i18n.KeyPresenceShowXA
	case "dnd":
		key = i18n.KeyPresenceShowDND
	}
	return i18n.Default().Render(lang, key, nil)
}

// presenceModeLabelKey returns the localized description for a mode value.
func presenceModeLabelKey(mode presence.Mode) i18n.Key {
	switch normalizePresenceMode(mode) {
	case presence.ModeOnline:
		return i18n.KeyPresenceModeOnline
	case presence.ModeAway:
		return i18n.KeyPresenceModeAway
	default:
		return i18n.KeyPresenceModeAuto
	}
}

func (c *Connector) setUserPresenceMode(ce *commands.Event, mode presence.Mode) {
	if ce == nil || ce.User == nil {
		return
	}
	mode = normalizePresenceMode(mode)
	if c.Store == nil {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceModeSaveFailed, nil))
		return
	}
	baseCtx := ce.Ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
	defer cancel()
	if err := c.Store.SetUserPreference(saveCtx, string(ce.User.MXID), userPresenceModePreference, string(mode), time.Now().UTC()); err != nil {
		if c.br != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", ce.User.MXID).Msg("Failed to save user presence mode")
		}
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceModeSaveFailed, nil))
		return
	}
	c.setPresenceModeCache(ce.User.MXID, mode)
	c.applyMatrixPresenceToUser(ce.Ctx, ce.User)
	c.wakeMatrixPresence()
	label := c.text(ce.Ctx, ce.User, presenceModeLabelKey(mode), nil)
	ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceModeSet, i18n.Params{"mode": label}))
}

func (c *Connector) commandPresence(ce *commands.Event) {
	args := ce.Args
	if len(args) == 0 || len(args) > 2 {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceUsage, nil))
		return
	}
	if len(args) == 1 {
		if mode, ok := presence.ParseMode(args[0]); ok {
			c.setUserPresenceMode(ce, mode)
			return
		}
	} else if _, ok := presence.ParseMode(args[0]); ok {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceUsage, nil))
		return
	}
	contact, err := identity.ParseJID(args[0])
	if err != nil || !contact.IsBare() || contact.Local == "" {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyPresenceInvalid, nil))
		return
	}
	var clients []*XMPPClient
	if len(args) == 2 {
		client, findErr := findOMEMOClient(ce.User, args[1])
		if findErr != nil {
			ce.Reply(c.errorText(ce.Ctx, ce.User, findErr))
			return
		}
		clients = []*XMPPClient{client}
	} else {
		clients = omemoClients(ce.User)
	}
	if len(clients) == 0 {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyNoAccounts, nil))
		return
	}
	lang := c.effectiveLanguageForUser(ce.Ctx, ce.User)
	var lines []string
	for _, client := range clients {
		eng := client.getEngine()
		if eng == nil {
			continue
		}
		summary := eng.Presence(contact)
		prefix := c.text(ce.Ctx, ce.User, i18n.KeyPresencePrefix, i18n.Params{
			"account": client.Account.Bare().String(),
			"peer":    contact.String(),
		})
		if !summary.Known {
			lines = append(lines, prefix+c.text(ce.Ctx, ce.User, i18n.KeyPresenceUnknown, nil))
			continue
		}
		if !summary.Online {
			lines = append(lines, prefix+c.text(ce.Ctx, ce.User, i18n.KeyPresenceOffline, nil))
			continue
		}
		line := prefix + c.text(ce.Ctx, ce.User, i18n.KeyPresenceOnline, i18n.Params{
			"show":     formatPresenceShowForLanguage(lang, summary.Show),
			"priority": summary.Priority,
		})
		if summary.ResourceCount > 1 {
			line += c.text(ce.Ctx, ce.User, i18n.KeyPresenceResources, i18n.Params{"count": summary.ResourceCount})
		}
		line += ")"
		if summary.Status != "" {
			line += ": " + summary.Status
		}
		lines = append(lines, line)
	}
	ce.Reply(strings.Join(lines, "\n\n"))
}
