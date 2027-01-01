package connector

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

var (
	_ bridgev2.EditHandlingNetworkAPI        = (*XMPPClient)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI    = (*XMPPClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI   = (*XMPPClient)(nil)
	_ bridgev2.ReadReceiptHandlingNetworkAPI = (*XMPPClient)(nil)
	_ bridgev2.TypingHandlingNetworkAPI      = (*XMPPClient)(nil)
)

func (c *XMPPClient) readyForSend(ctx context.Context, portal *bridgev2.Portal) (messaging.Chat, error) {
	if !c.loggedIn.Load() || c.getEngine() == nil {
		return messaging.Chat{}, bridgev2.ErrNotLoggedIn
	}
	chat, err := parsePortalID(portal.ID)
	if err != nil {
		return messaging.Chat{}, err
	}
	if err := c.checkChatNotBlocked(ctx, chat); err != nil {
		return messaging.Chat{}, err
	}
	return chat, nil
}

func (c *XMPPClient) controlOriginID(chat messaging.Chat, kind, matrixEventID string) string {
	return c.originID(chat, "matrix-control", kind, matrixEventID)
}

func (c *XMPPClient) enqueueControl(ctx context.Context, chat messaging.Chat, ev *messaging.Event) error {
	ev.Account, ev.Sender, ev.Chat = c.Account, c.Account, chat
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	eng := c.getEngine()
	if eng == nil {
		return bridgev2.ErrNotLoggedIn
	}
	if _, err := eng.Enqueue(ctx, ev); err != nil {
		return bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyMatrixQueueUpdate, nil))
	}
	return nil
}

func (c *XMPPClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return err
	}
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	if handled, err := c.Main.decisions.gatePortal(ctx, c, msg.Portal, chat, "", sourceEventID); handled {
		return err
	}
	if msg.Content == nil || (msg.Content.MsgType != event.MsgText && msg.Content.MsgType != event.MsgNotice) {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixEditOnlyText, nil)))
	}
	target := c.outboundCorrectionTargetID(chat, msg.EditTarget)
	if target == "" {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixEditUnknownTarget, nil)))
	}
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventEdit, OriginID: c.controlOriginID(chat, "edit", eventID),
		MatrixEventID: eventID, Replaces: target, Body: msg.Content.Body,
	}
	if msg.Content.Format == event.FormatHTML && msg.Content.FormattedBody != "" {
		if doc, err := formatting.Parse(msg.Content.FormattedBody); err == nil && len(doc.Blocks) > 0 {
			ev.Formatting = doc
		}
	}
	return c.enqueueControl(ctx, chat, ev)
}

func (c *XMPPClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return err
	}
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	if handled, err := c.Main.decisions.gatePortal(ctx, c, msg.Portal, chat, "", sourceEventID); handled {
		return err
	}
	target := c.outboundStanzaTargetID(chat, msg.TargetMessage)
	if target == "" {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixDeleteUnknownTarget, nil)))
	}
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventRetraction, OriginID: c.controlOriginID(chat, "retract", eventID),
		MatrixEventID: eventID, Retracts: target,
	}
	return c.enqueueControl(ctx, chat, ev)
}

func (c *XMPPClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	if msg.Content == nil || msg.Content.RelatesTo.Key == "" {
		return bridgev2.MatrixReactionPreResponse{}, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixReactionNoEmoji, nil)))
	}
	emoji := msg.Content.RelatesTo.Key
	return bridgev2.MatrixReactionPreResponse{
		SenderID: c.GetUserID(), EmojiID: networkid.EmojiID(emoji), Emoji: emoji, MaxReactions: 50,
	}, nil
}

func (c *XMPPClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		if msg.Portal != nil {
			if parsed, parseErr := parsePortalID(msg.Portal.ID); parseErr == nil {
				c.queueReactionRedaction(parsed, sourceEventID)
			}
		}
		return nil, err
	}
	queued := false
	defer func() {
		if !queued {
			c.queueReactionRedaction(chat, sourceEventID)
		}
	}()
	if handled, err := c.Main.decisions.gatePortal(ctx, c, msg.Portal, chat, "", sourceEventID); handled {
		return nil, err
	}
	target := c.outboundStanzaTargetID(chat, msg.TargetMessage)
	if target == "" {
		return nil, bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixTargetUnknown, nil)))
	}
	emoji, emojiID := matrixReactionIdentity(msg)
	if emoji == "" {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixReactionNoEmoji, nil)))
	}
	existing, err := c.Main.br.DB.Reaction.GetAllToMessageBySender(ctx, c.UserLogin.ID, msg.TargetMessage.ID, c.GetUserID())
	if err != nil {
		return nil, err
	}
	set := reactionValueSet(existing, "")
	set[reactionKey(emojiID, emoji)] = emoji
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventReactions, OriginID: c.controlOriginID(chat, "reaction", eventID),
		MatrixEventID: eventID, ReactsTo: target, Reactions: sortedReactionValues(set),
	}
	if err := c.enqueueControl(ctx, chat, ev); err != nil {
		return nil, err
	}
	queued = true
	return &database.Reaction{EmojiID: emojiID, Emoji: emoji}, nil
}

func (c *XMPPClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return err
	}
	if msg.TargetReaction != nil && c.consumeReactionCleanup(msg.TargetReaction.MXID) {
		if c.UserLogin != nil {
			c.UserLogin.Log.Debug().Str("matrix_event_id", string(msg.TargetReaction.MXID)).Msg("Ignoring redaction of failed outbound Matrix reaction")
		}
		return nil
	}
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	if handled, err := c.Main.decisions.gatePortal(ctx, c, msg.Portal, chat, "", sourceEventID); handled {
		return err
	}
	reaction := msg.TargetReaction
	if reaction == nil {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixReactionUnknown, nil)))
	}
	targetMessage, err := c.Main.br.DB.Message.GetFirstPartByID(ctx, c.UserLogin.ID, reaction.MessageID)
	if err != nil {
		return err
	}
	target := c.outboundStanzaTargetID(chat, targetMessage)
	if target == "" {
		return bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixTargetUnknown, nil)))
	}
	existing, err := c.Main.br.DB.Reaction.GetAllToMessageBySender(ctx, c.UserLogin.ID, reaction.MessageID, c.GetUserID())
	if err != nil {
		return err
	}
	set := reactionValueSet(existing, reactionKey(reaction.EmojiID, reaction.Emoji))
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventReactions, OriginID: c.controlOriginID(chat, "reaction-remove", eventID),
		MatrixEventID: eventID, ReactsTo: target, Reactions: sortedReactionValues(set),
		ReactionRemove: true,
	}
	return c.enqueueControl(ctx, chat, ev)
}

// matrixReactionIdentity returns the display emoji and network-specific emoji
// ID for a Matrix reaction, falling back to the Matrix content key when a
// pre-handler response is unavailable.
func matrixReactionIdentity(msg *bridgev2.MatrixReaction) (string, networkid.EmojiID) {
	emoji := ""
	emojiID := networkid.EmojiID("")
	if msg.PreHandleResp != nil {
		emoji = msg.PreHandleResp.Emoji
		emojiID = msg.PreHandleResp.EmojiID
	}
	if emoji == "" && msg.Content != nil {
		emoji = msg.Content.RelatesTo.Key
	}
	if emojiID == "" {
		emojiID = networkid.EmojiID(emoji)
	}
	if emoji == "" {
		emoji = string(emojiID)
	}
	return emoji, emojiID
}

func reactionKey(emojiID networkid.EmojiID, emoji string) string {
	if emojiID != "" {
		return string(emojiID)
	}
	return emoji
}

// reactionValueSet normalizes stored reaction rows. Older rows may have an
// EmojiID without an Emoji value; using the key as a fallback keeps them
// representable until those rows are rewritten.
func reactionValueSet(reactions []*database.Reaction, excludeKey string) map[string]string {
	set := make(map[string]string, len(reactions)+1)
	for _, reaction := range reactions {
		if reaction == nil {
			continue
		}
		key, emoji := reactionKey(reaction.EmojiID, reaction.Emoji), reaction.Emoji
		if emoji == "" {
			emoji = key
		}
		if key == "" || key == excludeKey {
			continue
		}
		set[key] = emoji
	}
	return set
}

func sortedReactionValues(set map[string]string) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, set[key])
	}
	return out
}

func (c *XMPPClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return err
	}
	if msg.ExactMessage == nil {
		return nil
	}
	target := remoteIDOf(msg.ExactMessage)
	if target == "" {
		return nil
	}
	ev := &messaging.Event{
		Kind: messaging.EventReadMarker, OriginID: c.controlOriginID(chat, "read-marker", string(msg.EventID)),
		MatrixEventID: string(msg.EventID), ReceiptFor: target,
	}
	return c.enqueueControl(ctx, chat, ev)
}

func (c *XMPPClient) HandleMatrixTyping(ctx context.Context, msg *bridgev2.MatrixTyping) error {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return err
	}
	eng := c.getEngine()
	if eng == nil {
		return nil
	}
	// Chat states are advisory and must never enter the durable outbox: an old
	// composing stanza replayed after reconnect would be actively misleading.
	return eng.SendTyping(ctx, chat, msg.IsTyping)
}

// handleMatrixMedia downloads Matrix media and rehosts it via XEP-0363.
// Direct chats that use OMEMO upload only an XEP-0454 encrypted copy.
func (c *XMPPClient) handleMatrixMedia(ctx context.Context, msg *bridgev2.MatrixMessage, chat messaging.Chat) (*bridgev2.MatrixMessageResponse, error) {
	content := msg.Content
	if content.URL == "" && content.File == nil {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixMediaNoURL, nil)))
	}
	data, err := c.Main.br.Bot.DownloadMedia(ctx, content.URL, content.File)
	if err != nil {
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyMatrixDownloadFailed, nil))
	}
	if len(data) == 0 {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixAttachmentEmpty, nil)))
	}
	filename := content.FileName
	caption := ""
	if filename != "" {
		if content.Body != "" && content.Body != content.FileName {
			caption = content.Body
		}
	} else {
		filename = content.Body
	}
	filename = media.SafeFilename(filename)
	if filename == "" {
		filename = "attachment"
	}
	mimeType := ""
	var width, height int
	if content.Info != nil {
		mimeType = content.Info.MimeType
		width, height = content.Info.Width, content.Info.Height
	}
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	eng := c.getEngine()
	if eng == nil {
		return nil, bridgev2.ErrNotLoggedIn
	}
	attachment, err := eng.PrepareOutboundMedia(ctx, chat, filename, mimeType, data)
	if err != nil {
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyMatrixUploadFailed, nil))
	}
	attachment.Width, attachment.Height = width, height
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: c.Account, Chat: chat, Sender: c.Account,
		MatrixEventID: eventID, Timestamp: time.Now().UTC(), Markable: true, ReceiptRequested: true,
		Attachments: []media.Attachment{attachment},
	}
	if msg.ReplyTo != nil {
		if target, targetAuthor := c.outboundReplyTarget(chat, msg.ReplyTo); target != "" {
			ev.ReplyTo = target
			ev.ReplyToJID = targetAuthor
		}
	}
	ev.OriginID = c.matrixOriginID(chat, eventID)
	resp, err := c.dispatchOutbound(ctx, msg, chat, ev)
	if err != nil {
		return nil, err
	}
	if caption != "" {
		// XEP-0454 reserves the body for the media URL. Send a Matrix caption
		// as a separate message so Gajim still displays it without breaking
		// attachment recognition.
		captionEv := &messaging.Event{
			Kind: messaging.EventMessage, Account: c.Account, Chat: chat, Sender: c.Account,
			Body: strings.TrimSpace(caption), Timestamp: time.Now().UTC(),
			Markable: true, ReceiptRequested: true,
			OriginID: c.originID(chat, "matrix-caption", "", eventID),
		}
		if captionEv.Body != "" {
			if _, queueErr := eng.Enqueue(ctx, captionEv); queueErr != nil {
				if c.UserLogin != nil {
					c.UserLogin.Log.Warn().Err(queueErr).Str("origin_id", captionEv.OriginID).Msg("Failed to queue XMPP media caption")
				}
			}
		}
	}
	return resp, nil
}

var (
	_ bridgev2.RoomTopicHandlingNetworkAPI = (*XMPPClient)(nil)
	_ bridgev2.RoomNameHandlingNetworkAPI  = (*XMPPClient)(nil)
)

// HandleMatrixRoomTopic maps a Matrix topic change to a MUC subject change.
func (c *XMPPClient) HandleMatrixRoomTopic(ctx context.Context, msg *bridgev2.MatrixRoomTopic) (bool, error) {
	chat, err := c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return false, err
	}
	if chat.Kind != messaging.ChatGroup || msg.Content == nil {
		return false, nil
	}
	eventID := ""
	if msg.Event != nil {
		eventID = string(msg.Event.ID)
	}
	ev := &messaging.Event{
		Kind: messaging.EventSubject, OriginID: c.controlOriginID(chat, "subject", eventID),
		MatrixEventID: eventID, Body: msg.Content.Topic,
	}
	if err := c.enqueueControl(ctx, chat, ev); err != nil {
		return false, err
	}
	return true, nil
}

// HandleMatrixRoomName updates the MUC's configured name. The portal remains
// keyed by the immutable room JID, so renaming never changes the mapping.
func (c *XMPPClient) HandleMatrixRoomName(ctx context.Context, msg *bridgev2.MatrixRoomName) (bool, error) {
	if msg == nil || msg.Portal == nil || msg.Content == nil {
		return false, nil
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return false, err
	}
	if chat.Kind == messaging.ChatDirect {
		portal := msg.Portal
		meta := portalMetadata(portal)
		if msg.Content.Name == "" {
			meta.CustomName = false
			name, _, err := c.directChatDisplay(ctx, chat.Peer)
			if err != nil {
				return false, err
			}
			portal.Name, portal.NameSet = name, true
			return true, nil
		}
		meta.CustomName = true
		portal.Name, portal.NameSet = msg.Content.Name, true
		return true, nil
	}
	if chat.Kind != messaging.ChatGroup {
		return false, nil
	}
	chat, err = c.readyForSend(ctx, msg.Portal)
	if err != nil {
		return false, err
	}
	runCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	eng := c.getEngine()
	if eng == nil {
		return false, bridgev2.ErrNotLoggedIn
	}
	if err := eng.SetMUCName(runCtx, chat.Peer, msg.Content.Name); err != nil {
		return false, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyMatrixRoomNameFailed, nil))
	}
	return true, nil
}

// HandleTyping forwards an ephemeral XMPP chat state only to an existing
// portal. An unknown sender cannot create a Matrix room or message request by
// typing, and dropped ephemeral updates are never retried.
func (c *XMPPClient) HandleTyping(ctx context.Context, ev *messaging.Event) error {
	if ev == nil || ev.Kind != messaging.EventTyping || !c.loggedIn.Load() {
		return nil
	}
	key := portalKey(c.UserLogin.ID, ev.Chat)
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return fmt.Errorf("find typing portal: %w", err)
	}
	if portal == nil || portal.MXID == "" {
		return nil
	}
	return c.HandleEvent(ctx, ev)
}
