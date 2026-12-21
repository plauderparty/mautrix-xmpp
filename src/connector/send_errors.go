package connector

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

const sendFailureNoticeRetries = 3

func sendFailureNoticeKey(state reliability.JobState, cause error) i18n.Key {
	if state == reliability.JobUncertain || state == reliability.JobAbandoned {
		return i18n.KeySendUncertain
	}
	switch engine.ClassifySendFailure(cause) {
	case engine.SendFailureBlocked:
		return i18n.KeySendBlocked
	case engine.SendFailureOMEMOTrust:
		return i18n.KeySendOMEMOTrust
	case engine.SendFailureOMEMOIdentity:
		return i18n.KeySendOMEMOIdentity
	case engine.SendFailureOMEMOUnavailable:
		return i18n.KeySendOMEMOUnavailable
	case engine.SendFailureOMEMONoDevices:
		return i18n.KeySendOMEMONoDevices
	case engine.SendFailureOMEMOUnsupported:
		return i18n.KeySendOMEMOUnsupported
	case engine.SendFailureRoomUnavailable:
		return i18n.KeySendRoomUnavailable
	case engine.SendFailureOccupantUnavailable:
		return i18n.KeySendOccupantUnavailable
	case engine.SendFailureExpired:
		return i18n.KeySendExpired
	default:
		return i18n.KeySendGeneric
	}
}

func isIgnoredSendOutcome(ev *messaging.Event, cause error) bool {
	return ev != nil && ev.Kind == messaging.EventRetraction && engine.IsIgnoredSendFailure(cause)
}

func sendFailureNoticeBodyForLanguage(lang string, state reliability.JobState, cause error) string {
	return i18n.Default().Render(lang, sendFailureNoticeKey(state, cause), nil)
}

func sendFailureNoticeTransactionID(account identity.JID, chat messaging.Chat, originID string, state reliability.JobState) string {
	return "xmpp-send-fail-" + identity.StableID("send-failure-notice", account.Bare().String(), chat.PortalID(), originID, string(state))
}

// enqueueSendTask serializes send-related Matrix work off the engine result
// loop while preserving order per client.
func (c *XMPPClient) enqueueSendTask(run func()) {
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
		run()
	}()
}

// queueSendFailureNotice posts a local bridge-bot notice in the portal room.
// Delivery is asynchronous and ordered per client so the engine result loop is
// never blocked by Matrix I/O. The deterministic transaction ID makes retries
// idempotent.
func (c *XMPPClient) queueSendFailureNotice(ev *messaging.Event, state reliability.JobState, cause error) {
	if ev == nil || !ev.Chat.Valid() || isIgnoredSendOutcome(ev, cause) {
		return
	}
	c.enqueueSendTask(func() { c.deliverSendFailureNotice(ev, state, cause) })
}

// sendPortalNotice delivers one local bot notice with bounded retries. The
// caller supplies a deterministic transaction ID so retries are idempotent.
func (c *XMPPClient) sendPortalNotice(ctx context.Context, chat messaging.Chat, body, txnID string) error {
	if c == nil || c.Main == nil || c.Main.br == nil || !chat.Valid() {
		return errors.New("portal notice requires a valid chat")
	}
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, chat))
	if err != nil {
		return err
	}
	if portal == nil || portal.MXID == "" {
		return bridgev2.ErrNotLoggedIn
	}
	var lastErr error
	for attempt := 1; attempt <= sendFailureNoticeRetries; attempt++ {
		sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}
		_, sendErr := c.Main.br.Bot.SendMessage(sendCtx, portal.MXID, event.EventMessage, &event.Content{Parsed: content},
			&bridgev2.MatrixSendExtra{TransactionID: txnID})
		cancel()
		if sendErr == nil {
			return nil
		}
		lastErr = sendErr
		if attempt < sendFailureNoticeRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
	}
	return lastErr
}

func (c *XMPPClient) deliverSendFailureNotice(ev *messaging.Event, state reliability.JobState, cause error) {
	if c.UserLogin == nil || c.Main == nil || c.Main.br == nil || isIgnoredSendOutcome(ev, cause) {
		return
	}
	c.UserLogin.Log.Debug().Str("origin_id", ev.OriginID).Str("portal", ev.Chat.PortalID()).Str("state", string(state)).Str("failure_kind", string(engine.ClassifySendFailure(cause))).Msg("Delivering XMPP send failure notice")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if engine.ClassifySendFailure(cause) == engine.SendFailureOMEMOTrust {
		if room, ok := c.Main.decisions.captureFailure(ctx, c, ev, cause); ok {
			portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
			if err == nil && portal != nil && portal.MXID != "" && portal.MXID != room {
				body := c.text(ctx, i18n.KeySendOMEMOPortalPointer, nil)
				txnID := sendFailureNoticeTransactionID(c.Account, ev.Chat, ev.OriginID, state)
				if sendErr := c.sendPortalNotice(ctx, ev.Chat, body, txnID); sendErr != nil {
					c.UserLogin.Log.Warn().Err(sendErr).Str("portal", ev.Chat.PortalID()).Msg("Failed to deliver XMPP send failure pointer")
				}
			}
			return
		}
	}
	body := sendFailureNoticeBodyForLanguage(c.effectiveLanguage(ctx), state, cause)
	txnID := sendFailureNoticeTransactionID(c.Account, ev.Chat, ev.OriginID, state)
	if err := c.sendPortalNotice(ctx, ev.Chat, body, txnID); err != nil {
		if err == bridgev2.ErrNotLoggedIn {
			c.UserLogin.Log.Debug().Str("portal", ev.Chat.PortalID()).Msg("Cannot deliver XMPP send failure notice: portal unavailable")
			return
		}
		c.UserLogin.Log.Warn().Err(err).Int("attempts", sendFailureNoticeRetries).Str("portal", ev.Chat.PortalID()).Msg("Failed to deliver XMPP send failure notice")
	}
}
