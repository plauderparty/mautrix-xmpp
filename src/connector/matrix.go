package connector

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func (c *XMPPClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (resp *bridgev2.MatrixMessageResponse, retErr error) {
	if !c.loggedIn.Load() || c.Engine == nil {
		return nil, bridgev2.ErrNotLoggedIn
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Invalid XMPP portal"))
	}
	if msg.Content == nil {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("Missing message content"))
	}
	if chat.Kind == messaging.ChatDirect && msg.Portal.OtherUserID == "" {
		msg.Portal.OtherUserID = networkid.UserID(identity.UserID(chat.Peer))
		if err := msg.Portal.Save(ctx); err != nil {
			return nil, fmt.Errorf("save direct portal peer: %w", err)
		}
	}
	switch msg.Content.MsgType {
	case event.MsgImage, event.MsgFile, event.MsgAudio, event.MsgVideo:
		return c.handleMatrixMedia(ctx, msg, chat)
	case event.MsgText, event.MsgNotice, event.MsgEmote:
	default:
		return nil, bridgev2.RespError(mautrix.MUnrecognized.WithMessage("This message type is not supported over XMPP"))
	}
	body := msg.Content.Body
	if body == "" {
		return nil, bridgev2.RespError(mautrix.MBadJSON.WithMessage("Message body is empty"))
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
	if msg.ReplyTo != nil {
		if target := remoteIDOf(msg.ReplyTo); target != "" {
			ev.ReplyTo = target
		}
	}
	sourceEventID := ""
	if msg.Event != nil {
		sourceEventID = string(msg.Event.ID)
	}
	ev.OriginID = c.matrixOriginID(chat, sourceEventID)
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
	jobID, err := c.Engine.Enqueue(ctx, ev)
	if err != nil {
		return nil, bridgev2.WrapErrorInStatus(err).WithMessage("Failed to queue XMPP message")
	}
	bridgeID := c.outboundBridgeID(chat, ev.OriginID)
	refKey := ev.SenderKey()

	timeout := time.Duration(c.Main.Config.SendTimeout)
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), timeout)
	job, waitErr := c.Engine.Wait(waitCtx, jobID)
	cancel()
	switch {
	case waitErr == nil && job.State == reliability.JobSent:
		if err := c.Main.Store.PutRef(ctx, string(c.UserLogin.ID), chat.PortalID(), ev.OriginID, refKey, string(bridgeID)); err != nil {
			c.UserLogin.Log.Warn().Err(err).Msg("Failed to record outbound XMPP message reference")
		}
		return &bridgev2.MatrixMessageResponse{
			DB: &database.Message{
				ID: bridgeID, SenderID: c.GetUserID(), Timestamp: time.Now().UTC(),
				Metadata: &MessageMetadata{RemoteID: ev.OriginID, OriginID: ev.OriginID},
			},
			StreamOrder: time.Now().UnixMicro(),
		}, nil
	case errors.Is(waitErr, engine.ErrJobDead):
		return nil, bridgev2.RespError(mautrix.MUnknown.WithMessage("XMPP rejected the message"))
	}

	// Still queued: link the original Matrix event to the eventual remote ID
	// when the background worker succeeds. The message was made durable above.
	txnID := networkid.TransactionID("xmpp-" + ev.OriginID)
	msg.AddPendingToSave(nil, txnID, func(_ bridgev2.RemoteMessage, db *database.Message) (bool, error) {
		db.Metadata = &MessageMetadata{RemoteID: ev.OriginID, OriginID: ev.OriginID}
		refCtx, refCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer refCancel()
		_ = c.Main.Store.PutRef(refCtx, string(c.UserLogin.ID), chat.PortalID(), ev.OriginID, refKey, string(bridgeID))
		return true, nil
	})
	go c.completePending(jobID, txnID, chat, ev, bridgeID)
	return &bridgev2.MatrixMessageResponse{Pending: true}, nil
}

func (c *XMPPClient) completePending(jobID string, txnID networkid.TransactionID, chat messaging.Chat, ev *messaging.Event, bridgeID networkid.MessageID) {
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
	defer cancel()
	job, err := c.Engine.Wait(ctx, jobID)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			c.UserLogin.Log.Warn().Err(err).Str("job_id", jobID).Msg("Queued XMPP message did not complete")
		}
		return
	}
	if job.State != reliability.JobSent {
		return
	}
	key := portalKey(c.UserLogin.ID, chat)
	eventMeta := simplevent.EventMeta{
		Type: bridgev2.RemoteEventMessage, PortalKey: key,
		Sender:    bridgev2.EventSender{IsFromMe: true, Sender: c.GetUserID(), SenderLogin: c.UserLogin.ID},
		Timestamp: time.Now().UTC(), LogContext: func(lc zerolog.Context) zerolog.Context {
			return lc.Str("stage", "complete_pending_xmpp_send")
		},
	}
	// If the in-memory pending map disappeared (for example after a restart),
	// this conversion refuses the event instead of posting a duplicate room message.
	synthetic := &simplevent.Message[*messaging.Event]{
		EventMeta: eventMeta, ID: bridgeID, TransactionID: txnID, Data: ev,
		ConvertMessageFunc: func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, *messaging.Event) (*bridgev2.ConvertedMessage, error) {
			return nil, errors.New("pending XMPP send completed after its Matrix transaction expired")
		},
	}
	c.Main.br.QueueRemoteEvent(c.UserLogin, synthetic)
}
