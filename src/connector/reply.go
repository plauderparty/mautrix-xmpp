package connector

import (
	"context"
	"net/url"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// messageMetadataFor records every identifier that a later reply, edit,
// reaction or receipt may address, plus the author used as XEP-0461's "to".
func (c *XMPPClient) messageMetadataFor(ev *messaging.Event) *MessageMetadata {
	if ev == nil {
		return &MessageMetadata{}
	}
	meta := &MessageMetadata{
		RemoteID:  ev.RawID,
		OriginID:  ev.OriginID,
		AuthorJID: c.replyAuthorJIDForEvent(ev),
	}
	if len(ev.StanzaIDs) > 0 {
		meta.StanzaIDs = append([]messaging.StanzaID(nil), ev.StanzaIDs...)
	}
	return meta
}

// replyAuthorJIDForEvent chooses a safe XEP-0461 author address for an XMPP
// event. Group and PM messages use the room occupant address so anonymous
// rooms never persist or disclose a hidden real JID.
func (c *XMPPClient) replyAuthorJIDForEvent(ev *messaging.Event) string {
	if ev == nil {
		return ""
	}
	account := c.Account.Bare()
	switch ev.Chat.Kind {
	case messaging.ChatDirect:
		if ev.FromSelf || (!ev.Sender.IsZero() && ev.Sender.EqualBare(account)) {
			return account.String()
		}
		if !ev.Sender.IsZero() {
			return ev.Sender.Bare().String()
		}
		return ev.Chat.Peer.String()
	case messaging.ChatGroup, messaging.ChatPM:
		// The addressable MUC author JID uses the room nick, which may differ
		// from a separate XEP-0421 occupant-id tracked for identity policy.
		occupant := ev.OccupantNick
		if occupant == "" {
			occupant = ev.OccupantID
		}
		if occupant != "" {
			return ev.Chat.Peer.Bare().String() + "/" + occupant
		}
		if ev.FromSelf || (!ev.Sender.IsZero() && ev.Sender.EqualBare(account)) {
			return account.String()
		}
		if !ev.Sender.IsZero() {
			return ev.Sender.Bare().String()
		}
	}
	return ""
}

// replyAuthorJIDForOutbound is the author address of a message sent by this
// bridge account. In a group room that is the bridge's occupant JID.
func (c *XMPPClient) replyAuthorJIDForOutbound(chat messaging.Chat) string {
	if chat.Kind == messaging.ChatGroup && c.MUCNick != "" {
		return chat.Peer.Bare().String() + "/" + c.MUCNick
	}
	return c.Account.Bare().String()
}

// outboundReplyTarget chooses the XEP-0461 id and target author for replying
// from Matrix to an existing bridged message. Group chats require the room's
// XEP-0359 stanza-id; direct chats prefer the sender's origin-id and fall back
// to the raw stanza id. Older metadata without the new fields remains usable.
func (c *XMPPClient) outboundReplyTarget(chat messaging.Chat, target *database.Message) (string, identity.JID) {
	if target == nil {
		return "", identity.JID{}
	}
	meta, _ := target.Metadata.(*MessageMetadata)
	var id string
	if meta != nil {
		if chat.Kind == messaging.ChatGroup {
			room := chat.Peer.Bare().String()
			for _, sid := range meta.StanzaIDs {
				if sid.ID != "" && sid.By == room {
					id = sid.ID
					break
				}
			}
		}
		if id == "" {
			if meta.OriginID != "" {
				id = meta.OriginID
			} else {
				id = meta.RemoteID
			}
		}
	}
	if id == "" {
		id = remoteIDOf(target)
	}
	var to identity.JID
	if meta != nil && meta.AuthorJID != "" {
		if parsed, err := identity.ParseJID(meta.AuthorJID); err == nil {
			to = parsed
		}
	}
	if to.IsZero() {
		to = c.inferReplyAuthorJID(chat, target)
	}
	return id, to
}

func (c *XMPPClient) inferReplyAuthorJID(chat messaging.Chat, target *database.Message) identity.JID {
	if target == nil {
		return identity.JID{}
	}
	if target.SenderID == c.GetUserID() {
		if chat.Kind == messaging.ChatGroup && c.MUCNick != "" {
			if jid, err := identity.ParseJID(chat.Peer.Bare().String() + "/" + c.MUCNick); err == nil {
				return jid
			}
		}
		return c.Account.Bare()
	}
	raw := string(target.SenderID)
	if strings.HasPrefix(raw, "xmpp:") {
		if jid, err := identity.ParseJID(strings.TrimPrefix(raw, "xmpp:")); err == nil {
			return jid.Bare()
		}
	}
	if strings.HasPrefix(raw, "muc:") && chat.Kind != messaging.ChatDirect {
		rest := strings.TrimPrefix(raw, "muc:")
		roomPart, occupantPart, ok := strings.Cut(rest, "/")
		if ok {
			occupant, err := url.PathUnescape(occupantPart)
			if err == nil && occupant != "" {
				if jid, err := identity.ParseJID(roomPart + "/" + occupant); err == nil {
					return jid
				}
			}
		}
	}
	switch chat.Kind {
	case messaging.ChatDirect:
		return chat.Peer
	case messaging.ChatGroup, messaging.ChatPM:
		return identity.JID{}
	}
	return identity.JID{}
}

func (c *XMPPClient) replySenderKeys(ev *messaging.Event) []string {
	if ev == nil || ev.ReplyToJID.IsZero() {
		return nil
	}
	to := ev.ReplyToJID
	account := ev.Account.Bare()
	keys := make([]string, 0, 3)
	add := func(key string) {
		if key == "" {
			return
		}
		for _, existing := range keys {
			if existing == key {
				return
			}
		}
		keys = append(keys, key)
	}
	switch ev.Chat.Kind {
	case messaging.ChatDirect:
		add(to.Bare().String())
		if to.Bare().EqualBare(account) {
			add(account.String())
		}
	case messaging.ChatGroup, messaging.ChatPM:
		room := ev.Chat.Peer.Bare()
		if to.Resource != "" && to.Bare().EqualBare(room) {
			add(room.String() + "/" + to.Resource)
			if to.Resource == c.MUCNick {
				add(account.String())
			}
		} else {
			add(to.Bare().String())
			if to.Bare().EqualBare(account) {
				add(account.String())
			}
		}
	}
	return keys
}

// resolveReplyTarget finds the Matrix message referenced by an inbound XEP-0461
// reply. It tries the reply "to" author when present and only falls back to an
// unscoped lookup when the stanza id maps to exactly one bridge message.
func (c *XMPPClient) resolveReplyTarget(ctx context.Context, ev *messaging.Event) (networkid.MessageID, error) {
	if ev == nil || ev.ReplyTo == "" || c.Main == nil || c.Main.Store == nil {
		return "", nil
	}
	loginID := string(c.UserLogin.ID)
	portalID := ev.Chat.PortalID()
	for _, senderKey := range c.replySenderKeys(ev) {
		bridgeID, err := c.Main.Store.ResolveRef(ctx, loginID, portalID, ev.ReplyTo, senderKey)
		if err != nil {
			return "", err
		}
		if bridgeID != "" {
			return networkid.MessageID(bridgeID), nil
		}
	}
	bridgeID, err := c.Main.Store.ResolveRefUnique(ctx, loginID, portalID, ev.ReplyTo)
	if err != nil || bridgeID == "" {
		return "", err
	}
	return networkid.MessageID(bridgeID), nil
}

// replyTrimmedMatrixContent removes the Matrix reply fallback before converting
// a Matrix message to XMPP. bridgev2 normally does this before calling the
// connector; repeating it here keeps direct handler calls and unusual clients
// from forwarding the quoted fallback to XMPP.
func replyTrimmedMatrixContent(content *event.MessageEventContent, hasReply bool) *event.MessageEventContent {
	if content == nil || !hasReply {
		return content
	}
	trimmed := *content
	if trimmed.Format == event.FormatHTML && trimmed.FormattedBody != "" {
		newHTML := event.TrimReplyFallbackHTML(trimmed.FormattedBody)
		if newHTML != trimmed.FormattedBody {
			trimmed.FormattedBody = newHTML
			trimmed.Body = event.TrimReplyFallbackText(trimmed.Body)
		}
	} else if trimmed.RelatesTo != nil && trimmed.RelatesTo.GetReplyTo() != "" {
		trimmed.Body = event.TrimReplyFallbackText(trimmed.Body)
	}
	if trimmed.Body == content.Body && trimmed.FormattedBody == content.FormattedBody {
		return content
	}
	return &trimmed
}

// HandleSuppressedEcho persists server-assigned identifiers observed on an
// echo of a bridge-sent message. Group replies need the room stanza-id, which
// is only known after the echo arrives, so update the saved message metadata
// off the receive loop in the connector's serialized task queue.
func (c *XMPPClient) HandleSuppressedEcho(_ context.Context, ev *messaging.Event) {
	if c == nil || ev == nil || ev.OriginID == "" || len(ev.StanzaIDs) == 0 ||
		c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return
	}
	copied := *ev
	copied.StanzaIDs = append([]messaging.StanzaID(nil), ev.StanzaIDs...)
	c.enqueueSendTask(func() { c.persistSuppressedEchoMetadata(&copied) })
}

func (c *XMPPClient) persistSuppressedEchoMetadata(ev *messaging.Event) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bridgeID := c.outboundBridgeID(ev.Chat, ev.OriginID)
	delay := 50 * time.Millisecond
	for attempt := 0; attempt < 6; attempt++ {
		if ctx.Err() != nil {
			return
		}
		msg, err := c.Main.br.DB.Message.GetFirstPartByID(ctx, c.UserLogin.ID, bridgeID)
		if err != nil {
			if c.UserLogin != nil {
				c.UserLogin.Log.Warn().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Failed to load sent XMPP message metadata for echo aliases")
			}
			return
		}
		if msg != nil {
			meta, _ := msg.Metadata.(*MessageMetadata)
			updated := &MessageMetadata{}
			if meta != nil {
				*updated = *meta
				updated.StanzaIDs = append([]messaging.StanzaID(nil), meta.StanzaIDs...)
			}
			changed := false
			if updated.OriginID == "" {
				updated.OriginID = ev.OriginID
				changed = true
			}
			if updated.RemoteID == "" {
				updated.RemoteID = ev.OriginID
				changed = true
			}
			if updated.AuthorJID == "" {
				updated.AuthorJID = c.replyAuthorJIDForOutbound(ev.Chat)
				changed = true
			}
			before := len(updated.StanzaIDs)
			updated.StanzaIDs = mergeStanzaIDs(updated.StanzaIDs, ev.StanzaIDs)
			if len(updated.StanzaIDs) != before {
				changed = true
			}
			if !changed {
				return
			}
			msg.Metadata = updated
			if err := c.Main.br.DB.Message.Update(ctx, msg); err != nil {
				if c.UserLogin != nil {
					c.UserLogin.Log.Warn().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Failed to store sent XMPP message echo aliases")
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			if delay < 400*time.Millisecond {
				delay *= 2
			}
		}
	}
}
