package connector

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

type pendingSend struct {
	msg      *bridgev2.MatrixMessage
	chat     messaging.Chat
	ev       *messaging.Event
	bridgeID networkid.MessageID
	txnID    networkid.TransactionID
	refKey   string
}

type sendResult struct {
	jobID string
	event *messaging.Event
	state reliability.JobState
	err   error
}

func (r sendResult) errString() string {
	if r.err == nil {
		return "OMEMO send blocked"
	}
	return r.err.Error()
}

func pendingKey(account string, chat messaging.Chat, originID string) string {
	return account + "\x00" + chat.PortalID() + "\x00" + originID
}

// HandleSendResult is the single completion path for an outbound job. It does
// not create a goroutine per message, and it never emits a remote event unless
// the pending entry belongs to this process. A result from another process or
// after framework expiry is reported as a Matrix message status instead.
func (c *XMPPClient) HandleSendResult(_ context.Context, jobID string, ev *messaging.Event, state reliability.JobState, cause error) {
	if ev == nil {
		return
	}
	result := sendResult{jobID: jobID, event: ev, state: state, err: cause}
	// The engine keeps the channel alive until all send workers return, so this
	// cannot race with Close. Blocking here provides backpressure instead of
	// silently losing a terminal result when many portals complete together.
	if c.results == nil {
		c.UserLogin.Log.Error().Str("origin_id", ev.OriginID).Str("state", string(state)).Msg("XMPP send completed without a result consumer")
		return
	}
	c.results <- result
}

func (c *XMPPClient) resultLoop(results <-chan sendResult) {
	for result := range results {
		c.processSendResult(result)
	}
}

func (c *XMPPClient) processSendResult(result sendResult) {
	ev := result.event
	key := pendingKey(c.Account.Bare().String(), ev.Chat, ev.OriginID)
	c.pendingMu.Lock()
	pending := c.pending[key]
	delete(c.pending, key)
	c.pendingMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if isIgnoredSendOutcome(ev, result.err) {
		// Deletions are best-effort. Remove any parked snapshot and local
		// pending state, but never present an unsupported retraction as a
		// failed Matrix message or post a bot notice.
		c.removeBlockedSend(ctx, ev.OriginID)
		if pending != nil {
			pending.msg.RemovePending(pending.txnID)
		}
		if c.UserLogin != nil {
			c.UserLogin.Log.Debug().Err(result.err).Str("origin_id", ev.OriginID).Str("state", string(result.state)).Msg("Ignoring unsupported Matrix retraction")
		}
		return
	}
	if result.state == reliability.JobBlocked {
		if c.handleBlockedSendResult(ctx, result, pending) {
			return
		}
		// Edits, reactions and other control events cannot be replayed as a
		// fresh Matrix message. Discard their parked payload and use the old
		// failure path so the user still sees a decision and a failure notice.
		c.discardBlockedJob(ctx, result.jobID, result.errString())
	}
	if result.state != reliability.JobSent {
		// A requeued blocked job that later fails terminally has no replayable
		// snapshot anymore; retry redaction before removing it.
		c.removeBlockedSend(ctx, ev.OriginID)
		human := c.text(ctx, i18n.KeyPendingNotSent, nil)
		status := event.MessageStatusFail
		if result.state == reliability.JobUncertain || result.state == reliability.JobAbandoned {
			human = c.text(ctx, i18n.KeyPendingUncertain, nil)
			status = event.MessageStatusRetriable
		}
		if pending != nil {
			// Remove the framework entry before reporting the terminal outcome,
			// otherwise its own timeout would emit a second status later.
			pending.msg.RemovePending(pending.txnID)
		}
		if failedReactionNeedsRedaction(ev, result.state) {
			// The Matrix reaction event is removed locally, so a message status
			// linked to it would be pointless; still notify why it disappeared.
			c.queueReactionRedaction(ev.Chat, ev.MatrixEventID)
		} else {
			c.reportMessageStatus(ctx, ev, status, event.MessageStatusNetworkError, human, result.err)
		}
		c.queueSendFailureNotice(ev, result.state, result.err)
		if pending == nil {
			c.UserLogin.Log.Warn().Err(result.err).Str("origin_id", ev.OriginID).Str("state", string(result.state)).Msg("XMPP send failed after its pending entry was gone")
		} else {
			c.UserLogin.Log.Warn().Err(result.err).Str("origin_id", ev.OriginID).Str("state", string(result.state)).Msg("XMPP send failed")
		}
		return
	}
	if pending == nil {
		// A successfully requeued blocked send has no original pending entry;
		// replay it as a new Matrix message at the newest position.
		if c.Main == nil || c.Main.Store == nil {
			return
		}
		rec, err := c.Main.Store.GetBlockedSend(ctx, ev.OriginID)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", ev.OriginID).Msg("Failed to load blocked send for replay")
			return
		}
		if rec != nil {
			if replayErr := c.replayAndConsumeBlockedSend(ctx, rec); replayErr != nil {
				c.UserLogin.Log.Warn().Err(replayErr).Str("origin_id", ev.OriginID).Msg("Failed to replay blocked message to Matrix")
			}
			return
		}
		// This can happen after a framework timeout. Do not synthesize a remote
		// message without a pending entry: bridgev2 would post a second Matrix
		// event. Updating the existing event's status is safe.
		c.reportMessageStatus(ctx, ev, event.MessageStatusSuccess, "", c.text(ctx, i18n.KeyPendingAccepted, nil), nil)
		return
	}
	eventMeta := simplevent.EventMeta{
		Type: bridgev2.RemoteEventMessage, PortalKey: portalKey(c.UserLogin.ID, pending.chat),
		Sender:    bridgev2.EventSender{IsFromMe: true, Sender: c.GetUserID(), SenderLogin: c.UserLogin.ID},
		Timestamp: time.Now().UTC(), LogContext: func(lc zerolog.Context) zerolog.Context {
			return lc.Str("stage", "complete_pending_xmpp_send")
		},
	}
	synthetic := &simplevent.Message[*messaging.Event]{
		EventMeta: eventMeta, ID: pending.bridgeID, TransactionID: pending.txnID, Data: pending.ev,
		ConvertMessageFunc: func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, *messaging.Event) (*bridgev2.ConvertedMessage, error) {
			return nil, errors.New("pending XMPP send completed after its Matrix transaction expired")
		},
	}
	c.Main.br.QueueRemoteEvent(c.UserLogin, synthetic)
}

func (c *XMPPClient) reportMessageStatus(ctx context.Context, ev *messaging.Event, msgStatus event.MessageStatus, reason event.MessageStatusReason, message string, cause error) {
	if ev.MatrixEventID == "" {
		return
	}
	portal, err := c.Main.br.GetPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
	if err != nil || portal.MXID == "" {
		if err != nil {
			c.UserLogin.Log.Debug().Err(err).Msg("Cannot report XMPP send status: portal unavailable")
		}
		return
	}
	info := &bridgev2.MessageStatusEventInfo{
		RoomID:        portal.MXID,
		SourceEventID: id.EventID(ev.MatrixEventID),
		EventType:     event.EventMessage,
		MessageType:   event.MsgText,
		Sender:        c.UserLogin.User.MXID,
	}
	ms := &bridgev2.MessageStatus{
		Status: msgStatus, ErrorReason: reason, Message: message, ErrorAsMessage: false,
	}
	if cause != nil {
		ms.InternalError = cause
	}
	c.Main.br.Matrix.SendMessageStatus(ctx, ms, info)
}

func (c *XMPPClient) clearPendingWhere(match func(*pendingSend) bool) int {
	c.pendingMu.Lock()
	var removed []*pendingSend
	for key, pending := range c.pending {
		if pending != nil && match(pending) {
			removed = append(removed, pending)
			delete(c.pending, key)
		}
	}
	c.pendingMu.Unlock()
	for _, pending := range removed {
		if pending.msg != nil {
			pending.msg.RemovePending(pending.txnID)
		}
	}
	return len(removed)
}

func (c *XMPPClient) clearPendingAll() {
	c.clearPendingWhere(func(*pendingSend) bool { return true })
}

func (c *XMPPClient) clearPendingChat(chat messaging.Chat) {
	portalID := chat.PortalID()
	c.clearPendingWhere(func(pending *pendingSend) bool { return pending.chat.PortalID() == portalID })
}

func (c *XMPPClient) removePending(key string, txnID networkid.TransactionID, msg *bridgev2.MatrixMessage) {
	c.pendingMu.Lock()
	delete(c.pending, key)
	c.pendingMu.Unlock()
	msg.RemovePending(txnID)
}

func (c *XMPPClient) registerPending(msg *bridgev2.MatrixMessage, chat messaging.Chat, ev *messaging.Event, bridgeID networkid.MessageID, txnID networkid.TransactionID) string {
	key := pendingKey(c.Account.Bare().String(), chat, ev.OriginID)
	pending := &pendingSend{msg: msg, chat: chat, ev: ev, bridgeID: bridgeID, txnID: txnID, refKey: ev.SenderKey()}
	c.pendingMu.Lock()
	c.pending[key] = pending
	c.pendingMu.Unlock()
	msg.AddPendingToSave(nil, txnID, func(_ bridgev2.RemoteMessage, db *database.Message) (bool, error) {
		db.Metadata = &MessageMetadata{
			RemoteID:  ev.OriginID,
			OriginID:  ev.OriginID,
			AuthorJID: c.replyAuthorJIDForOutbound(chat),
		}
		refCtx, refCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer refCancel()
		_ = c.Main.Store.PutRef(refCtx, string(c.UserLogin.ID), chat.PortalID(), ev.OriginID, pending.refKey, string(bridgeID))
		return true, nil
	})
	return key
}
