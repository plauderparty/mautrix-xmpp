package connector

import (
	"context"
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/contacts"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var _ engine.ContactNameSink = (*XMPPClient)(nil)

// directChatTopic is the stable description for a direct XMPP chat. It always
// contains the full bare JID, even when the room name is shortened.
func directChatTopic(peer identity.JID) string {
	return "XMPP private chat with " + peer.Bare().String()
}

// directChatName chooses the Matrix room name for a direct chat. The account
// owner's roster name wins, followed by the contact's advertised nickname.
// Without either, contacts on the same XMPP server use only their local part
// and contacts elsewhere keep the full bare JID.
func directChatName(account, peer identity.JID, rosterName, advertisedNick string) string {
	if name := contacts.NormalizeDisplayName(rosterName); name != "" {
		return name
	}
	if name := contacts.NormalizeDisplayName(advertisedNick); name != "" {
		return name
	}
	if peer.Local != "" && account.Domain != "" && strings.EqualFold(account.Domain, peer.Domain) {
		return peer.Local
	}
	return peer.Bare().String()
}

func (c *XMPPClient) directChatDisplay(ctx context.Context, peer identity.JID) (name, topic string, err error) {
	rosterName, advertisedNick := "", ""
	if c.Engine != nil {
		rosterName, advertisedNick, err = c.Engine.ContactNameHints(ctx, peer.Bare())
		if err != nil {
			return "", "", err
		}
	}
	return directChatName(c.Account, peer, rosterName, advertisedNick), directChatTopic(peer), nil
}

type contactNameUpdate struct {
	client         *XMPPClient
	jid            identity.JID
	rosterName     string
	advertisedNick string
}

// HandleContactName implements engine.ContactNameSink. It coalesces the latest
// display-name hints in memory and wakes a worker so the XMPP receive loop is
// never blocked on bridgev2 or Matrix I/O.
func (c *XMPPClient) HandleContactName(_ context.Context, jid identity.JID, rosterName, advertisedNick string) error {
	if c == nil || c.Main == nil || c.UserLogin == nil || jid.IsZero() {
		return nil
	}
	c.Main.queueContactName(c, jid.Bare(), rosterName, advertisedNick)
	return nil
}

func (c *Connector) queueContactName(client *XMPPClient, jid identity.JID, rosterName, advertisedNick string) {
	if c == nil || client == nil || client.UserLogin == nil || jid.IsZero() {
		return
	}
	key := portalKey(client.UserLogin.ID, messaging.DirectChat(jid.Bare()))
	c.contactNameMu.Lock()
	if c.contactNames == nil {
		c.contactNames = make(map[networkid.PortalKey]contactNameUpdate)
	}
	c.contactNames[key] = contactNameUpdate{
		client: client, jid: jid, rosterName: rosterName, advertisedNick: advertisedNick,
	}
	c.contactNameMu.Unlock()
	select {
	case c.contactNameWake <- struct{}{}:
	default:
	}
}

func (c *Connector) contactNameLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.contactNameWake:
			c.flushContactNames(ctx)
		}
	}
}

func (c *Connector) flushContactNames(ctx context.Context) {
	c.contactNameMu.Lock()
	pending := c.contactNames
	c.contactNames = make(map[networkid.PortalKey]contactNameUpdate)
	c.contactNameMu.Unlock()
	for key, update := range pending {
		if ctx.Err() != nil {
			return
		}
		client := update.client
		if client == nil || client.UserLogin == nil || client.UserLogin.Client != client || client.purging.Load() {
			continue
		}
		portal, err := c.br.GetExistingPortalByKey(ctx, key)
		if err != nil {
			c.br.Log.Warn().Err(err).Str("portal", string(key.ID)).Msg("Failed to load direct chat for contact name update")
			continue
		}
		if portal == nil {
			continue
		}
		name := directChatName(client.Account, update.jid, update.rosterName, update.advertisedNick)
		info := &bridgev2.ChatInfo{Name: &name}
		needsName := portal.Name != name || (!portal.NameSet && portal.MXID != "")
		needsTopic := portal.Topic == ""
		if needsTopic {
			topic := directChatTopic(update.jid)
			info.Topic = &topic
		}
		if !needsName && !needsTopic {
			continue
		}
		client.queueChatInfoChange(key, info, "contact_name_update")
	}
}
