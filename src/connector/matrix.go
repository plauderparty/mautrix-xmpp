package connector

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/formatting"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func (c *XMPPClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (resp *bridgev2.MatrixMessageResponse, retErr error) {
	eng := c.getEngine()
	if !c.loggedIn.Load() || eng == nil {
		return nil, bridgev2.ErrNotLoggedIn
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", c.text(ctx, i18n.KeyMatrixInvalidPortal, nil)))
	}
	if err := c.checkChatNotBlocked(ctx, chat); err != nil {
		return nil, err
	}
	answerBody := ""
	if msg.Content != nil && msg.Content.MsgType == event.MsgText {
		answerBody = msg.Content.Body
	}
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	if handled, err := c.Main.decisions.gatePortal(ctx, c, msg.Portal, chat, answerBody, sourceEventID); handled {
		return nil, err
	}
	if msg.Content == nil {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixMissingContent, nil)))
	}
	if msg.ReplyTo != nil {
		msg.Content = replyTrimmedMatrixContent(msg.Content, true)
	}
	if chat.Kind == messaging.ChatDirect && msg.Portal.OtherUserID == "" {
		msg.Portal.OtherUserID = networkid.UserID(identity.UserID(chat.Peer))
		if err := msg.Portal.Save(ctx); err != nil {
			return nil, fmt.Errorf("save direct portal peer: %w", err)
		}
	}
	switch msg.Content.MsgType {
	case event.MsgImage, event.MsgFile, event.MsgAudio, event.MsgVideo:
		if err := c.acceptDirectContact(ctx, chat); err != nil {
			return nil, err
		}
		return c.handleMatrixMedia(ctx, msg, chat)
	case event.MsgText, event.MsgNotice, event.MsgEmote:
	default:
		return nil, bridgev2.RespError(mautrix.MUnrecognized.WithMessage("%s", c.text(ctx, i18n.KeyMatrixUnsupportedMessage, nil)))
	}
	body := msg.Content.Body
	if body == "" {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyMatrixEmptyBody, nil)))
	}
	if err := c.acceptDirectContact(ctx, chat); err != nil {
		return nil, err
	}
	if msg.Content.MsgType == event.MsgEmote {
		body = "* " + body
	}
	ev := &messaging.Event{
		Kind: messaging.EventMessage, Account: c.Account, Chat: chat,
		Sender: c.Account, Body: body,
		Timestamp: time.Now().UTC(),
		Markable:  true, ReceiptRequested: true,
	}
	if msg.Content.Format == event.FormatHTML && msg.Content.FormattedBody != "" {
		if doc, err := formatting.Parse(msg.Content.FormattedBody); err == nil && len(doc.Blocks) > 0 {
			ev.Formatting = doc
		}
	}
	if msg.ReplyTo != nil {
		if target, targetAuthor := c.outboundReplyTarget(chat, msg.ReplyTo); target != "" {
			ev.ReplyTo = target
			ev.ReplyToJID = targetAuthor
		}
	}
	ev.OriginID = c.matrixOriginID(chat, sourceEventID)
	ev.MatrixEventID = sourceEventID
	return c.dispatchOutbound(ctx, msg, chat, ev)
}

func (c *XMPPClient) matrixOriginID(chat messaging.Chat, matrixEventID string) string {
	return c.originID(chat, "matrix-message", "", matrixEventID)
}

func (c *XMPPClient) originID(chat messaging.Chat, namespace, kind, matrixEventID string) string {
	if matrixEventID == "" {
		var random [16]byte
		if _, err := rand.Read(random[:]); err == nil {
			matrixEventID = hex.EncodeToString(random[:])
		} else {
			matrixEventID = fmt.Sprintf("fallback-%d", time.Now().UnixNano())
		}
	}
	return "mx-" + identity.StableID(namespace, c.Account.Bare().String(), chat.PortalID(), kind, matrixEventID)
}

func remoteIDOf(msg *database.Message) string {
	if msg == nil || msg.Metadata == nil {
		return ""
	}
	if meta, ok := msg.Metadata.(*MessageMetadata); ok {
		if meta.RemoteID != "" {
			return meta.RemoteID
		}
		return meta.OriginID
	}
	return ""
}

func (c *XMPPClient) outboundBridgeID(chat messaging.Chat, originID string) networkid.MessageID {
	return networkid.MessageID(identity.MessageID(identity.StableID("outbound", c.Account.Bare().String(), chat.PortalID(), originID)))
}

func (c *XMPPClient) dispatchOutbound(ctx context.Context, msg *bridgev2.MatrixMessage, chat messaging.Chat, ev *messaging.Event) (*bridgev2.MatrixMessageResponse, error) {
	if ev.MatrixEventID == "" && msg.Event != nil {
		ev.MatrixEventID = string(msg.Event.ID)
	}
	bridgeID := c.outboundBridgeID(chat, ev.OriginID)
	txnID := networkid.TransactionID("xmpp-" + ev.OriginID)
	// Register before enqueueing. A fast local send or an acknowledgement can
	// complete the job before this handler returns.
	key := c.registerPending(msg, chat, ev, bridgeID, txnID)
	eng := c.getEngine()
	if eng == nil {
		c.removePending(key, txnID, msg)
		return nil, bridgev2.ErrNotLoggedIn
	}
	if _, err := eng.Enqueue(ctx, ev); err != nil {
		c.removePending(key, txnID, msg)
		c.queueSendFailureNotice(ev, reliability.JobDead, err)
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyMatrixQueueFailed, nil))
	}
	return &bridgev2.MatrixMessageResponse{Pending: true}, nil
}
