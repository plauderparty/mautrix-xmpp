package connector

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"net/url"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// queueRemoteEvent reports a synchronous queue failure back to the engine so
// the durable inbound claim is released and retried instead of being committed
// for an event bridgev2 never accepted.
func (c *XMPPClient) queueRemoteEvent(evt bridgev2.RemoteEvent) error {
	result := c.Main.br.QueueRemoteEvent(c.UserLogin, evt)
	if result.Success || result.Ignored {
		return nil
	}
	if result.Error != nil {
		return result.Error
	}
	return errors.New("bridge rejected inbound XMPP event")
}

// eventRefSenderKeys returns every authenticated sender identity a message may
// be addressed by. Direct chats use the bare peer JID. Group chats also keep
// the visible nick and stable occupant-id aliases: occupant IDs can migrate
// after room capability discovery, and own MUC messages must resolve whether
// the sender is identified by the account or by the room occupancy.
func eventRefSenderKeys(ev *messaging.Event) []string {
	if ev == nil {
		return nil
	}
	senderKeys := make([]string, 0, 4)
	add := func(key string) {
		if key == "" {
			return
		}
		for _, existing := range senderKeys {
			if existing == key {
				return
			}
		}
		senderKeys = append(senderKeys, key)
	}
	add(ev.SenderKey())
	if ev.Chat.Kind != messaging.ChatDirect {
		// XEP-0461 "to" addresses the visible room occupant JID, while the
		// daemon may track a distinct server occupant-id. SenderKey already
		// covers the occupant-id; also register the nick and disclosed real
		// JID so lookups survive occupant-id reconciliation and privacy modes.
		if ev.OccupantNick != "" {
			add(ev.Chat.Peer.Bare().String() + "/" + ev.OccupantNick)
		}
		if !ev.Sender.IsZero() {
			add(ev.Sender.Bare().String())
		}
	}
	return senderKeys
}

// putEventRefs records every stable XEP-0359/archive identifier that an XMPP
// peer may cite in replies, edits, reactions, retractions or receipts. Raw
// stanza IDs remain separately available in message metadata.
func (c *XMPPClient) putEventRefs(ctx context.Context, ev *messaging.Event) error {
	if ev == nil || ev.Kind != messaging.EventMessage || ev.RemoteID == "" {
		return nil
	}
	return c.putMessageRefs(ctx, ev, ev.RemoteID)
}

// putMessageRefs stores the identifier aliases for one bridge message under
// every sender identity that can legitimately address it. It is also used for
// suppressed own-message echoes, whose server-assigned stanza IDs are only
// observed after the Matrix-originated send completes.
func (c *XMPPClient) putMessageRefs(ctx context.Context, ev *messaging.Event, bridgeID string) error {
	if ev == nil || bridgeID == "" || c.Main == nil || c.Main.Store == nil || c.UserLogin == nil {
		return nil
	}
	senderKeys := eventRefSenderKeys(ev)
	if len(senderKeys) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ev.StanzaIDs)+4)
	var ids []string
	add := func(id string) {
		if id == "" {
			return
		}
		if _, duplicate := seen[id]; duplicate {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	add(ev.RawID)
	add(ev.OriginID)
	add(ev.ArchiveID)
	for _, sid := range ev.StanzaIDs {
		add(sid.ID)
	}
	for _, senderKey := range senderKeys {
		for _, id := range ids {
			if err := c.Main.Store.PutRef(ctx, string(c.UserLogin.ID), ev.Chat.PortalID(), id, senderKey, bridgeID); err != nil {
				return err
			}
		}
	}
	return nil
}

// HandleEvent is the engine sink. Returning nil means bridgev2 accepted the
// event for durable processing; the engine may then commit its dedup claim.
func (c *XMPPClient) HandleEvent(ctx context.Context, ev *messaging.Event) error {
	if ev == nil {
		return nil
	}
	if ev.Kind == messaging.EventInvite {
		return c.handleMUCInvite(ctx, ev)
	}
	if blocked, err := c.eventDirectBlocked(ctx, ev); err != nil {
		return fmt.Errorf("check XMPP block list: %w", err)
	} else if blocked {
		return nil
	}
	// Resolve control-event targets before creating a portal. An out-of-order
	// edit or reaction for an unknown message must not manufacture an empty
	// direct-chat portal/message request. Keep the resolved target for routing
	// below instead of reading the reference store twice.
	var resolvedTarget networkid.MessageID
	switch ev.Kind {
	case messaging.EventEdit, messaging.EventRetraction, messaging.EventReactions:
		targetID := ev.ReactsTo
		if ev.Kind == messaging.EventEdit {
			targetID = ev.Replaces
		} else if ev.Kind == messaging.EventRetraction {
			targetID = ev.Retracts
		}
		target, err := c.resolveTarget(ctx, ev, targetID, ev.Kind != messaging.EventReactions)
		if err != nil {
			return err
		}
		if target == "" {
			return nil
		}
		resolvedTarget = target
	case messaging.EventReceipt, messaging.EventReadMarker:
		target, err := c.resolveReceiptTarget(ctx, ev)
		if err != nil {
			return err
		}
		if target == "" {
			return nil
		}
		resolvedTarget = target
	}
	key := portalKey(c.UserLogin.ID, ev.Chat)
	sender, senderID := c.senderFor(ev)

	existing, err := c.Main.br.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return fmt.Errorf("find XMPP portal: %w", err)
	}
	isOwn := sender.IsFromMe
	portal, err := c.Main.br.GetPortalByKey(ctx, key)
	if err != nil {
		return fmt.Errorf("create XMPP portal: %w", err)
	}
	changed := false
	if ev.Chat.Kind == messaging.ChatDirect {
		if portal.OtherUserID == "" {
			portal.OtherUserID = networkid.UserID(identity.UserID(ev.Chat.Peer))
			changed = true
		}
		if existing == nil && !isOwn && !portal.MessageRequest {
			// An unsolicited inbound direct chat creates a room immediately but
			// is marked as a message request until accepted or replied to.
			portal.MessageRequest = true
			changed = true
		}
	}
	if ev.Chat.Kind == messaging.ChatPM && portal.OtherUserID == "" {
		portal.OtherUserID = networkid.UserID(mucPMGhostID(ev.Chat))
		changed = true
	}
	if changed {
		if err := portal.Save(ctx); err != nil {
			return fmt.Errorf("save XMPP portal state: %w", err)
		}
	}
	if ev.Chat.Kind == messaging.ChatDirect && isOwn {
		if eng := c.getEngine(); eng != nil {
			if err := eng.AcceptContact(ctx, ev.Chat.Peer); err != nil {
				return fmt.Errorf("accept XMPP contact after own direct message: %w", err)
			}
		}
		if existing != nil && portal.MessageRequest {
			accepted := false
			c.queueChatInfoChange(key, &bridgev2.ChatInfo{MessageRequest: &accepted}, "message_request_accepted")
		}
	}

	if err := c.putEventRefs(ctx, ev); err != nil {
		return err
	}
	meta := simplevent.EventMeta{
		PortalKey:    key,
		Sender:       sender,
		Timestamp:    ev.Timestamp,
		StreamOrder:  ev.Timestamp.UnixMicro(),
		CreatePortal: existing == nil,
		LogContext: func(lc zerolog.Context) zerolog.Context {
			return lc.Str("xmpp_kind", string(ev.Kind)).Str("xmpp_message_id", ev.RemoteID)
		},
	}
	if meta.Timestamp.IsZero() {
		meta.Timestamp = time.Now()
	}

	switch ev.Kind {
	case messaging.EventMessage:
		meta.Type = bridgev2.RemoteEventMessage
		msg := &simplevent.Message[*messaging.Event]{
			EventMeta:          meta,
			Data:               ev,
			ID:                 networkid.MessageID(ev.RemoteID),
			ConvertMessageFunc: c.convertMessage,
		}
		if err := c.queueRemoteEvent(msg); err != nil {
			return err
		}
	case messaging.EventEdit:
		meta.Type = bridgev2.RemoteEventEdit
		msg := &simplevent.Message[*messaging.Event]{
			EventMeta: meta, Data: ev, ID: networkid.MessageID(ev.RemoteID), TargetMessage: resolvedTarget,
			ConvertEditFunc: c.convertEdit,
		}
		if err := c.queueRemoteEvent(msg); err != nil {
			return err
		}
	case messaging.EventRetraction:
		meta.Type = bridgev2.RemoteEventMessageRemove
		if err := c.queueRemoteEvent(&simplevent.MessageRemove{EventMeta: meta, TargetMessage: resolvedTarget}); err != nil {
			return err
		}
	case messaging.EventReactions:
		meta.Type = bridgev2.RemoteEventReactionSync
		reactions := make([]*bridgev2.BackfillReaction, 0, len(ev.Reactions))
		for _, emoji := range ev.Reactions {
			reactions = append(reactions, &bridgev2.BackfillReaction{
				Sender: sender, Emoji: emoji, EmojiID: networkid.EmojiID(emoji), Timestamp: ev.Timestamp,
			})
		}
		sync := &simplevent.ReactionSync{
			EventMeta: meta, TargetMessage: resolvedTarget,
			Reactions: &bridgev2.ReactionSyncData{
				Users: map[networkid.UserID]*bridgev2.ReactionSyncUser{
					senderID: {Reactions: reactions, HasAllReactions: true},
				},
			},
		}
		if err := c.queueRemoteEvent(sync); err != nil {
			return err
		}
	case messaging.EventReceipt, messaging.EventReadMarker:
		target := resolvedTarget
		meta.Type = bridgev2.RemoteEventReadReceipt
		if err := c.queueRemoteEvent(&simplevent.Receipt{
			EventMeta: meta, LastTarget: target, ReadUpTo: ev.Timestamp,
		}); err != nil {
			return err
		}
	case messaging.EventTyping:
		meta.Type = bridgev2.RemoteEventTyping
		timeout := time.Duration(0)
		if ev.Typing {
			timeout = 10 * time.Second
		}
		if err := c.queueRemoteEvent(&simplevent.Typing{
			EventMeta: meta, Timeout: timeout, Type: bridgev2.TypingTypeText,
		}); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported inbound XMPP event kind %q", ev.Kind)
	}
	return nil
}

func mucPMGhostID(chat messaging.Chat) string {
	return "mucpm:" + chat.Peer.Bare().String() + "/" + url.PathEscape(chat.OccupantID)
}

func (c *XMPPClient) senderFor(ev *messaging.Event) (bridgev2.EventSender, networkid.UserID) {
	if ev.Chat.Kind == messaging.ChatDirect {
		if ev.Sender.EqualBare(c.Account) {
			id := c.GetUserID()
			return bridgev2.EventSender{IsFromMe: true, Sender: id, SenderLogin: c.UserLogin.ID}, id
		}
		id := networkid.UserID(identity.UserID(ev.Sender))
		return bridgev2.EventSender{Sender: id}, id
	}
	if ev.FromSelf {
		id := c.GetUserID()
		return bridgev2.EventSender{IsFromMe: true, Sender: id, SenderLogin: c.UserLogin.ID}, id
	}
	if ev.Chat.Kind == messaging.ChatPM {
		id := networkid.UserID(mucPMGhostID(ev.Chat))
		return bridgev2.EventSender{Sender: id}, id
	}
	occ := groups.Occupant{
		ID: ev.OccupantID, Nick: ev.OccupantNick, RealJID: ev.DisclosedRealJID,
		Affiliation: groups.AffiliationNone, Role: groups.RoleParticipant,
	}
	id := networkid.UserID(occ.GhostID(ev.Chat.Peer, c.Main.Config.AllowRealJID))
	if !ev.Sender.IsZero() && ev.Sender.EqualBare(c.Account) && id == c.GetUserID() {
		return bridgev2.EventSender{IsFromMe: true, Sender: id, SenderLogin: c.UserLogin.ID}, id
	}
	return bridgev2.EventSender{Sender: id}, id
}

// resolveReceiptTarget resolves the message addressed by an inbound XEP-0184
// receipt or XEP-0333 read marker. In a direct chat a receipt acknowledges the
// other party's (our account's) message, so it must be resolved against that
// exact sender key first. XEP-0333 markers may also legitimately reference the
// sender's own latest message, which is tried second. An unscoped lookup is
// only used for group/PM chats where the target author may be any occupant.
func (c *XMPPClient) resolveReceiptTarget(ctx context.Context, ev *messaging.Event) (networkid.MessageID, error) {
	if ev == nil || ev.ReceiptFor == "" || c.Main == nil || c.Main.Store == nil {
		return "", nil
	}
	loginID := string(c.UserLogin.ID)
	portalID := ev.Chat.PortalID()
	resolve := func(senderKey string) (networkid.MessageID, error) {
		bridgeID, err := c.Main.Store.ResolveRef(ctx, loginID, portalID, ev.ReceiptFor, senderKey)
		if err != nil || bridgeID == "" {
			return "", err
		}
		return networkid.MessageID(bridgeID), nil
	}
	if ev.Chat.Kind == messaging.ChatDirect {
		// The target is normally a message sent by this bridge account.
		if target, err := resolve(ev.Account.Bare().String()); err != nil || target != "" {
			return target, err
		}
		if ev.Kind == messaging.EventReadMarker {
			if senderKey := ev.SenderKey(); senderKey != "" && senderKey != ev.Account.Bare().String() {
				if target, err := resolve(senderKey); err != nil || target != "" {
					return target, err
				}
			}
		}
		return "", nil
	}
	return resolve("")
}

func (c *XMPPClient) resolveTarget(ctx context.Context, ev *messaging.Event, rawID string, sameSender bool) (networkid.MessageID, error) {
	if rawID == "" {
		return "", nil
	}
	if sameSender {
		// Try every authenticated sender alias. A MUC occupant may have been
		// indexed under a nick/fallback ID before XEP-0421 discovery migrated
		// it to the stable occupant ID, and own messages may be indexed under
		// either the account JID or the room occupancy.
		for _, senderKey := range eventRefSenderKeys(ev) {
			bridgeID, err := c.Main.Store.ResolveRef(ctx, string(c.UserLogin.ID), ev.Chat.PortalID(), rawID, senderKey)
			if err != nil {
				return "", err
			}
			if bridgeID != "" {
				return networkid.MessageID(bridgeID), nil
			}
		}
		return "", nil
	}
	bridgeID, err := c.Main.Store.ResolveRef(ctx, string(c.UserLogin.ID), ev.Chat.PortalID(), rawID, "")
	if err != nil || bridgeID == "" {
		return "", err
	}
	return networkid.MessageID(bridgeID), nil
}

func messageContentForLanguage(lang string, ev *messaging.Event) *event.MessageEventContent {
	l := i18n.Default()
	body := ev.Body
	if strings.TrimSpace(body) == "" && len(ev.Unsupported) > 0 {
		body = l.Render(lang, i18n.KeySinkUnsupportedContent, i18n.Params{"types": strings.Join(ev.Unsupported, ", ")})
	}
	if ev.CleartextInEncrypted {
		marker := l.Render(lang, i18n.KeySendCleartextMarker, nil)
		if strings.TrimSpace(body) == "" {
			body = marker
		} else {
			body = marker + " " + body
		}
	}
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: body}
	if ev.Formatting != nil && !ev.CleartextInEncrypted {
		if rendered := formatting.RenderHTML(ev.Formatting); rendered != "" {
			content.Format = event.FormatHTML
			content.FormattedBody = rendered
		}
	}
	return content
}

func (c *XMPPClient) convertMessage(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, ev *messaging.Event) (*bridgev2.ConvertedMessage, error) {
	var replyTarget networkid.MessageID
	if ev.ReplyTo != "" {
		target, err := c.resolveReplyTarget(ctx, ev)
		if err != nil {
			return nil, err
		}
		replyTarget = target
	}
	displayEv := ev
	if replyTarget != "" {
		stripped := ev.WithoutReplyFallback()
		// Only remove the fallback when real content remains. A reply whose
		// entire body was fallback text should keep the quote as an ordinary
		// message instead of becoming empty while still claiming a reply.
		if strings.TrimSpace(stripped.Body) != "" || len(stripped.Attachments) > 0 || len(stripped.Unsupported) > 0 {
			displayEv = &stripped
		} else {
			replyTarget = ""
		}
	}
	converted := &bridgev2.ConvertedMessage{}
	if len(displayEv.Attachments) == 0 {
		converted.Parts = []*bridgev2.ConvertedMessagePart{{
			ID:         "0",
			Type:       event.EventMessage,
			Content:    messageContentForLanguage(c.effectiveLanguage(ctx), displayEv),
			DBMetadata: c.messageMetadataFor(ev),
		}}
	} else {
		if c.Main.fetcher == nil {
			return nil, errors.New("attachment fetcher is not initialized")
		}
		converted.Parts = make([]*bridgev2.ConvertedMessagePart, 0, len(displayEv.Attachments))
		for i, attachment := range displayEv.Attachments {
			part, err := c.convertAttachment(ctx, portal, intent, displayEv, attachment, i)
			if err != nil {
				return nil, err
			}
			converted.Parts = append(converted.Parts, part)
		}
	}
	if replyTarget != "" {
		converted.ReplyTo = &networkid.MessageOptionalPartID{MessageID: replyTarget}
	}
	return converted, nil
}

func (c *XMPPClient) convertAttachment(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, ev *messaging.Event, attachment media.Attachment, index int) (*bridgev2.ConvertedMessagePart, error) {
	fetched, err := c.Main.fetcher.FetchAttachment(ctx, attachment)
	if err != nil {
		return nil, fmt.Errorf("download XMPP attachment: %w", err)
	}
	filename := media.SafeFilename(attachment.Filename)
	if filename == "" {
		filename = "attachment"
	}
	mimeType := fetched.MIMEType
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	uploadURL, encrypted, err := intent.UploadMedia(ctx, portal.MXID, fetched.Data, filename, mimeType)
	if err != nil {
		return nil, fmt.Errorf("upload XMPP attachment to Matrix: %w", err)
	}
	body := filename
	if index == 0 && ev.Body != "" {
		body = ev.Body
	}
	content := &event.MessageEventContent{
		MsgType:  messageTypeForMIME(mimeType),
		Body:     body,
		FileName: filename,
		Info: &event.FileInfo{
			MimeType: mimeType, Size: len(fetched.Data),
			Width: attachment.Width, Height: attachment.Height,
		},
	}
	if encrypted != nil {
		content.File = encrypted
	} else {
		content.URL = uploadURL
	}
	return &bridgev2.ConvertedMessagePart{
		ID: networkid.PartID(strconv.Itoa(index)), Type: event.EventMessage, Content: content,
		DBMetadata: c.messageMetadataFor(ev),
	}, nil
}

func messageTypeForMIME(mimeType string) event.MessageType {
	switch {
	case strings.HasPrefix(mimeType, "image/"):
		return event.MsgImage
	case strings.HasPrefix(mimeType, "video/"):
		return event.MsgVideo
	case strings.HasPrefix(mimeType, "audio/"):
		return event.MsgAudio
	default:
		return event.MsgFile
	}
}

func (c *XMPPClient) convertEdit(ctx context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, existing []*database.Message, ev *messaging.Event) (*bridgev2.ConvertedEdit, error) {
	if len(existing) == 0 {
		return nil, nil
	}
	return &bridgev2.ConvertedEdit{
		ModifiedParts: []*bridgev2.ConvertedEditPart{{
			Part: existing[0], Type: event.EventMessage, Content: messageContentForLanguage(c.effectiveLanguage(ctx), ev),
		}},
	}, nil
}
