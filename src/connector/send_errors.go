package connector

import (
	"context"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

const sendFailureNoticeRetries = 3

func sendFailureNoticeBody(state reliability.JobState, cause error) string {
	if state == reliability.JobUncertain || state == reliability.JobAbandoned {
		return "Could not confirm whether the message was sent. Please check this chat before sending it again."
	}
	switch engine.ClassifySendFailure(cause) {
	case engine.SendFailureBlocked:
		return "Could not send the message because you have blocked this contact."
	case engine.SendFailureOMEMOTrust:
		return "Could not send the message because OMEMO approval is needed for this contact. Please check the bridge bot chat for instructions."
	case engine.SendFailureOMEMOIdentity:
		return "Could not send the message because this contact's OMEMO encryption key changed. The message was not sent."
	case engine.SendFailureOMEMOUnavailable:
		return "Could not send the message because OMEMO encryption is not ready yet. Please try again later."
	case engine.SendFailureOMEMONoDevices:
		return "Could not send the message because no approved OMEMO device is available for this contact. Review OMEMO decisions in the bridge bot chat."
	case engine.SendFailureOMEMOUnsupported:
		return "Could not send the message because this type of message cannot be sent with OMEMO encryption."
	case engine.SendFailureRoomUnavailable:
		return "Could not send the message because the XMPP room is no longer available."
	case engine.SendFailureOccupantUnavailable:
		return "Could not send the message because this person is no longer in the room."
	case engine.SendFailureExpired:
		return "Could not send the message because it took too long to send."
	default:
		return "Could not send the message because of a problem with the XMPP connection or server. Please try again later."
	}
}

func sendFailureNoticeTransactionID(account identity.JID, chat messaging.Chat, originID string, state reliability.JobState) string {
	return "xmpp-send-fail-" + identity.StableID("send-failure-notice", account.Bare().String(), chat.PortalID(), originID, string(state))
}

// queueSendFailureNotice posts a local bridge-bot notice in the portal room.
// Delivery is asynchronous and ordered per client so the engine result loop is
// never blocked by Matrix I/O. The deterministic transaction ID makes retries
// idempotent.
func (c *XMPPClient) queueSendFailureNotice(ev *messaging.Event, state reliability.JobState, cause error) {
	if ev == nil || !ev.Chat.Valid() {
		return
	}
	done := make(chan struct{})
	c.sendNoticeMu.Lock()
	previous := c.sendNoticeTail
	c.sendNoticeTail = done
	c.sendNoticeMu.Unlock()
	go func() {
		defer close(done)
		if previous != nil {
			<-previous
		}
		c.deliverSendFailureNotice(ev, state, cause)
	}()
}

func (c *XMPPClient) deliverSendFailureNotice(ev *messaging.Event, state reliability.JobState, cause error) {
	if c.UserLogin == nil || c.Main == nil || c.Main.br == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if engine.ClassifySendFailure(cause) == engine.SendFailureOMEMOTrust {
		if room, ok := c.Main.decisions.captureFailure(ctx, c, ev, cause); ok {
			portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
			if err == nil && portal != nil && portal.MXID != "" && portal.MXID != room {
				body := "Your message was not sent. An OMEMO decision needs your answer in your private chat with the bridge bot."
				txnID := sendFailureNoticeTransactionID(c.Account, ev.Chat, ev.OriginID, state)
				_, _ = c.Main.br.Bot.SendMessage(ctx, portal.MXID, event.EventMessage,
					&event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}},
					&bridgev2.MatrixSendExtra{TransactionID: txnID})
			}
			return
		}
	}
	body := sendFailureNoticeBody(state, cause)
	txnID := sendFailureNoticeTransactionID(c.Account, ev.Chat, ev.OriginID, state)
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
	if err != nil || portal == nil || portal.MXID == "" {
		if err != nil {
			c.UserLogin.Log.Debug().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Cannot deliver XMPP send failure notice: portal unavailable")
		}
		return
	}
	var lastErr error
	for attempt := 1; attempt <= sendFailureNoticeRetries; attempt++ {
		sendCtx, sendCancel := context.WithTimeout(context.Background(), 10*time.Second)
		content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}
		_, err := c.Main.br.Bot.SendMessage(sendCtx, portal.MXID, event.EventMessage, &event.Content{Parsed: content},
			&bridgev2.MatrixSendExtra{TransactionID: txnID})
		sendCancel()
		if err == nil {
			return
		}
		lastErr = err
		if attempt < sendFailureNoticeRetries {
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}
	}
	c.UserLogin.Log.Warn().Err(lastErr).Int("attempts", sendFailureNoticeRetries).Str("portal", ev.Chat.PortalID()).Msg("Failed to deliver XMPP send failure notice")
}
