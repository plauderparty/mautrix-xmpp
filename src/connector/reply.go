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
	isSelf := ev.FromSelf || (!ev.Sender.IsZero() && ev.Sender.EqualBare(account))
	switch ev.Chat.Kind {
	case messaging.ChatDirect:
		if isSelf {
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
		if isSelf {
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
	var to identity.JID
	if meta, _ := target.Metadata.(*MessageMetadata); meta != nil && meta.AuthorJID != "" {
		if parsed, err := identity.ParseJID(meta.AuthorJID); err == nil {
			to = parsed
		}
	}
	if to.IsZero() {
		to = c.inferReplyAuthorJID(chat, target)
	}
	return c.outboundStanzaTargetID(chat, target), to
}

// groupRoomStanzaID returns the room-assigned XEP-0359 stanza-id for a MUC
// message, if one was recorded.
func groupRoomStanzaID(chat messaging.Chat, meta *MessageMetadata) string {
	if chat.Kind != messaging.ChatGroup || meta == nil {
		return ""
	}
	room := chat.Peer.Bare().String()
	for _, sid := range meta.StanzaIDs {
		if sid.ID != "" && sid.By == room {
			return sid.ID
		}
	}
	return ""
}

// outboundStanzaTargetID chooses the identifier used by XEP-0444 reactions,
// XEP-0424 retractions and XEP-0461 replies. XEP-0444/XEP-0424 require the
// room-assigned stanza-id in MUCs; outside MUCs the sender's origin-id is
// preferred, falling back to the raw stanza id. Legacy metadata without those
// fields still resolves.
func (c *XMPPClient) outboundStanzaTargetID(chat messaging.Chat, target *database.Message) string {
	if target == nil {
		return ""
	}
	meta, _ := target.Metadata.(*MessageMetadata)
	if meta == nil {
		return ""
	}
	if id := groupRoomStanzaID(chat, meta); id != "" {
		return id
	}
	if meta.OriginID != "" {
		return meta.OriginID
	}
	return meta.RemoteID
}

// outboundCorrectionTargetID chooses the identifier used by XEP-0308 message
// corrections. Unlike replies, retractions and reactions, XEP-0308 must
// address the id the original sender assigned: the XEP-0359 origin-id when
// present, otherwise the raw stanza id. Referencing the MUC room-assigned
// stanza-id breaks correction matching on compliant clients, which render the
// correction as a brand-new message. The room stanza-id is retained only as a
// fallback for legacy metadata that has no sender-assigned id.
func (c *XMPPClient) outboundCorrectionTargetID(chat messaging.Chat, target *database.Message) string {
	if target == nil {
		return ""
	}
	meta, _ := target.Metadata.(*MessageMetadata)
	if meta == nil {
		return ""
	}
	if meta.OriginID != "" {
		return meta.OriginID
	}
	if meta.RemoteID != "" {
		return meta.RemoteID
	}
	return groupRoomStanzaID(chat, meta)
}

func (c *XMPPClient) inferReplyAuthorJID(chat messaging.Chat, target *database.Message) identity.JID {
	if target == nil {
		return identity.JID{}
	}
	if target.SenderID == c.GetUserID() {
		if raw := c.replyAuthorJIDForOutbound(chat); raw != "" {
			if jid, err := identity.ParseJID(raw); err == nil {
				return jid
			}
		}
		return c.Account.Bare()
	}
	raw := string(target.SenderID)
	if value, ok := strings.CutPrefix(raw, "xmpp:"); ok {
		if jid, err := identity.ParseJID(value); err == nil {
			return jid.Bare()
		}
	}
	if value, ok := strings.CutPrefix(raw, "muc:"); ok && chat.Kind != messaging.ChatDirect {
		if roomPart, occupantPart, ok := strings.Cut(value, "/"); ok {
			if occupant, err := url.PathUnescape(occupantPart); err == nil && occupant != "" {
				if jid, err := identity.ParseJID(roomPart + "/" + occupant); err == nil {
					return jid
				}
			}
		}
	}
	if chat.Kind == messaging.ChatDirect {
		return chat.Peer
	}
	return identity.JID{}
}

func (c *XMPPClient) replySenderKeys(ev *messaging.Event) []string {
	if ev == nil || ev.ReplyToJID.IsZero() {
		return nil
	}
	to := ev.ReplyToJID
	if ev.Chat.Kind != messaging.ChatDirect && to.Resource != "" && to.Bare().EqualBare(ev.Chat.Peer.Bare()) {
		occupantKey := ev.Chat.Peer.Bare().String() + "/" + to.Resource
		if to.Resource == c.MUCNick {
			return []string{occupantKey, ev.Account.Bare().String()}
		}
		return []string{occupantKey}
	}
	return []string{to.Bare().String()}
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
// is only known after the echo arrives, and control events from another XMPP
// client of the same account need the account's occupant identity indexed as
// well. Both are updated off the receive loop in the connector's serialized
// task queue.
func (c *XMPPClient) HandleSuppressedEcho(_ context.Context, ev *messaging.Event) {
	if c == nil || ev == nil || ev.OriginID == "" || ev.Kind != messaging.EventMessage ||
		c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return
	}
	copied := *ev
	copied.StanzaIDs = append([]messaging.StanzaID(nil), ev.StanzaIDs...)
	c.enqueueSendTask(func() { c.persistSuppressedEchoMetadata(&copied) })
}

func (c *XMPPClient) persistSuppressedEchoMetadata(ev *messaging.Event) {
	if ev == nil || ev.OriginID == "" || c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bridgeID := c.outboundBridgeID(ev.Chat, ev.OriginID)
	if err := c.putMessageRefs(ctx, ev, string(bridgeID)); err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Failed to store sent XMPP message echo references")
	}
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
			updated := &MessageMetadata{}
			if meta, _ := msg.Metadata.(*MessageMetadata); meta != nil {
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
				c.UserLogin.Log.Warn().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Failed to store sent XMPP message echo aliases")
			}
			return
		}
		if err := c.waitRetry(ctx, delay); err != nil {
			return
		}
		if delay < 400*time.Millisecond {
			delay *= 2
		}
	}
}
