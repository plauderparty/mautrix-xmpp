package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
)

const (
	blockedRedactionAttempts   = 3
	blockedRedactionRetryDelay = 150 * time.Millisecond
)

func blockedRedactionTransactionID(rec store.BlockedSend) string {
	return identity.StableID("blocked-send-redaction", rec.Login, rec.RoomID, rec.MatrixEventID)
}

func blockedPortalPointerTransactionID(account identity.JID, chat messaging.Chat, originID string) string {
	return identity.StableID("blocked-send-pointer", account.Bare().String(), chat.PortalID(), originID)
}

func blockedExpiredTransactionID(account identity.JID, chat messaging.Chat, originID string) string {
	return identity.StableID("blocked-send-expired", account.Bare().String(), chat.PortalID(), originID)
}

// blockedReplayContent snapshots the original Matrix message content so the
// message can be replayed after an OMEMO decision. The parsed content is
// preferred because it carries the decrypted message; raw event content is a
// fallback for events without parsed content.
func blockedReplayContent(msg *bridgev2.MatrixMessage) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("pending Matrix message is unavailable")
	}
	if msg.Content != nil {
		raw, err := json.Marshal(msg.Content)
		if err != nil {
			return nil, fmt.Errorf("encode Matrix message content: %w", err)
		}
		if len(raw) > 0 && string(raw) != "null" {
			return raw, nil
		}
	}
	if msg.Event != nil && len(msg.Event.Content.VeryRaw) > 0 && json.Valid(msg.Event.Content.VeryRaw) {
		return append([]byte(nil), msg.Event.Content.VeryRaw...), nil
	}
	return nil, errors.New("pending Matrix message has no content")
}

func (c *XMPPClient) blockedSendFromPending(ctx context.Context, jobID string, ev *messaging.Event, pending *pendingSend) (*store.BlockedSend, error) {
	if ev == nil || pending == nil || pending.msg == nil {
		return nil, errors.New("blocked message does not have pending Matrix metadata")
	}
	if c.Main == nil || c.Main.Store == nil || c.UserLogin == nil {
		return nil, errors.New("blocked message cannot be persisted without a store")
	}
	content, err := blockedReplayContent(pending.msg)
	if err != nil {
		return nil, err
	}
	roomID := ""
	if pending.msg.Portal != nil {
		roomID = string(pending.msg.Portal.MXID)
	}
	if roomID == "" && pending.msg.Event != nil {
		roomID = string(pending.msg.Event.RoomID)
	}
	matrixEventID := ev.MatrixEventID
	if matrixEventID == "" && pending.msg.Event != nil {
		matrixEventID = string(pending.msg.Event.ID)
	}
	if c.Main.br != nil {
		portal, portalErr := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
		if portalErr != nil {
			return nil, fmt.Errorf("load blocked-send portal: %w", portalErr)
		}
		if portal == nil {
			return nil, errors.New("blocked-send portal no longer exists")
		}
	}
	rec := store.BlockedSend{
		OriginID:      ev.OriginID,
		Login:         string(c.UserLogin.ID),
		Portal:        ev.Chat.PortalID(),
		JobID:         jobID,
		MatrixEventID: matrixEventID,
		RoomID:        roomID,
		Content:       content,
	}
	if err := c.Main.Store.SaveBlockedSend(ctx, rec); err != nil {
		return nil, err
	}
	return &rec, nil
}

// handleBlockedSendResult persists or loads the replay snapshot for a parked
// outbound job. It returns true when the blocked message was handled as a
// replayable message; false means the caller should fall back to the legacy
// failure path (for example for an edit or reaction that cannot be replayed).
func (c *XMPPClient) handleBlockedSendResult(ctx context.Context, result sendResult, pending *pendingSend) bool {
	ev := result.event
	if ev == nil || c.Main == nil || c.Main.Store == nil || ev.Kind != messaging.EventMessage {
		return false
	}
	rec, err := c.Main.Store.GetBlockedSend(ctx, ev.OriginID)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("origin_id", ev.OriginID).Msg("Failed to load blocked send snapshot")
		return false
	}
	if rec == nil {
		if pending == nil {
			return false
		}
		rec, err = c.blockedSendFromPending(ctx, result.jobID, ev, pending)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", ev.OriginID).Str("job_id", result.jobID).Msg("Failed to persist blocked send snapshot")
			return false
		}
	}
	if pending != nil {
		// Remove the framework pending entry so its timeout cannot later report
		// a second failure status for the redacted Matrix event.
		pending.msg.RemovePending(pending.txnID)
	}
	c.UserLogin.Log.Debug().Str("origin_id", rec.OriginID).Str("job_id", rec.JobID).Str("portal", rec.Portal).Bool("existing_snapshot", pending == nil).Msg("Stored blocked OMEMO message for decision")
	c.queueBlockedSendPresentation(*rec, ev, result.err)
	return true
}

func (c *XMPPClient) queueBlockedSendPresentation(rec store.BlockedSend, ev *messaging.Event, cause error) {
	c.enqueueSendTask(func() { c.deliverBlockedSendPresentation(rec, ev, cause) })
}

func (c *XMPPClient) deliverBlockedSendPresentation(rec store.BlockedSend, ev *messaging.Event, cause error) {
	if c.UserLogin == nil || c.Main == nil || c.Main.br == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if !rec.Redacted {
		if err := c.redactBlockedSend(ctx, &rec); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", rec.OriginID).Str("matrix_event_id", rec.MatrixEventID).Msg("Failed to redact blocked Matrix message; will retry on reconciliation")
		}
	}
	if !c.presentBlockedDecision(ctx, ev, cause) {
		// The trust decision may have been resolved between parking the job
		// and this callback. Requeue it instead of showing a stale prompt.
		if ev != nil && ev.Chat.Valid() && c.blockedSendReady(ctx, ev.Chat) {
			if _, err := c.requeueBlockedSends(ctx, ev.Chat); err != nil {
				c.UserLogin.Log.Warn().Err(err).Str("portal", ev.Chat.PortalID()).Msg("Failed to requeue blocked send after concurrent trust change")
			}
			return
		}
		// A blocked send with no usable decision prompt still needs user-facing
		// feedback. Fall back to the existing trust failure notice, which is
		// detail-free in portal rooms.
		c.deliverSendFailureNotice(ev, reliability.JobBlocked, cause)
	}
}

func (c *XMPPClient) presentBlockedDecision(ctx context.Context, ev *messaging.Event, cause error) bool {
	if ev == nil || !ev.Chat.Valid() || c.Main == nil || c.Main.br == nil || c.Main.decisions == nil {
		return false
	}
	if engine.ClassifySendFailure(cause) != engine.SendFailureOMEMOTrust {
		return false
	}
	room, ok := c.Main.decisions.captureFailure(ctx, c, ev, cause)
	if !ok {
		return false
	}
	c.UserLogin.Log.Debug().Str("origin_id", ev.OriginID).Str("portal", ev.Chat.PortalID()).Str("prompt_room", string(room)).Msg("Presented OMEMO decision for blocked message")
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, ev.Chat))
	if err == nil && portal != nil && portal.MXID != "" && portal.MXID != room {
		body := c.text(ctx, i18n.KeySendOMEMOReplayPortalPointer, nil)
		txnID := blockedPortalPointerTransactionID(c.Account, ev.Chat, ev.OriginID)
		if sendErr := c.sendPortalNotice(ctx, ev.Chat, body, txnID); sendErr != nil {
			c.UserLogin.Log.Warn().Err(sendErr).Str("portal", ev.Chat.PortalID()).Msg("Failed to deliver blocked-send decision pointer")
		}
	}
	return true
}

func (c *XMPPClient) redactBlockedSend(ctx context.Context, rec *store.BlockedSend) error {
	if rec == nil || rec.Redacted {
		return nil
	}
	if rec.RoomID == "" || rec.MatrixEventID == "" {
		return errors.New("blocked send is missing its Matrix event location")
	}
	roomID := id.RoomID(rec.RoomID)
	eventID := id.EventID(rec.MatrixEventID)
	txnID := blockedRedactionTransactionID(*rec)
	var intents []bridgev2.MatrixAPI
	seenMXID := make(map[id.UserID]struct{}, 2)
	addIntent := func(intent bridgev2.MatrixAPI) {
		if intent == nil || intent.GetMXID() == "" {
			return
		}
		if _, ok := seenMXID[intent.GetMXID()]; ok {
			return
		}
		seenMXID[intent.GetMXID()] = struct{}{}
		intents = append(intents, intent)
	}
	if c.UserLogin != nil && c.UserLogin.User != nil {
		addIntent(c.UserLogin.User.DoublePuppet(ctx))
	}
	if c.Main != nil && c.Main.br != nil {
		addIntent(c.Main.br.Bot)
	}
	if len(intents) == 0 {
		return errors.New("no Matrix intent is available to redact the blocked message")
	}
	var lastErr error
	for _, intent := range intents {
		for attempt := 1; attempt <= blockedRedactionAttempts; attempt++ {
			attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			content := &event.Content{Parsed: &event.RedactionEventContent{Redacts: eventID}}
			_, err := intent.SendMessage(attemptCtx, roomID, event.EventRedaction, content,
				&bridgev2.MatrixSendExtra{TransactionID: txnID})
			cancel()
			if err == nil {
				if c.Main != nil && c.Main.Store != nil {
					if markErr := c.Main.Store.MarkBlockedSendRedacted(ctx, rec.OriginID); markErr != nil {
						c.UserLogin.Log.Warn().Err(markErr).Str("origin_id", rec.OriginID).Msg("Failed to mark blocked send redacted")
					}
				}
				rec.Redacted = true
				c.UserLogin.Log.Debug().Str("origin_id", rec.OriginID).Str("matrix_event_id", rec.MatrixEventID).Msg("Redacted blocked Matrix message")
				return nil
			}
			lastErr = err
			if attempt == blockedRedactionAttempts || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(blockedRedactionRetryDelay * time.Duration(attempt)):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// If the owner double-puppet intent failed, the bridge bot is tried as
		// a fallback. Servers that grant the bridge power to redact will still
		// remove the failed Matrix event.
	}
	if lastErr == nil {
		lastErr = errors.New("Matrix redaction failed")
	}
	return lastErr
}

func (c *XMPPClient) discardBlockedJob(ctx context.Context, jobID, cause string) {
	if jobID == "" || c.Main == nil || c.Main.Store == nil {
		return
	}
	if err := c.Main.Store.DiscardBlocked(ctx, jobID, cause); err != nil &&
		!errors.Is(err, reliability.ErrJobFinished) && !errors.Is(err, reliability.ErrJobNotFound) {
		c.UserLogin.Log.Warn().Err(err).Str("job_id", jobID).Msg("Failed to discard blocked outbox job")
	}
}

func (c *XMPPClient) deleteBlockedSend(ctx context.Context, originID string) {
	if originID == "" || c.Main == nil || c.Main.Store == nil {
		return
	}
	if err := c.Main.Store.DeleteBlockedSend(ctx, originID); err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("origin_id", originID).Msg("Failed to delete blocked send snapshot")
	}
}

// removeBlockedSend retries a missing redaction before deleting a snapshot so
// a terminal job never leaves its original Matrix event unredacted.
func (c *XMPPClient) removeBlockedSend(ctx context.Context, originID string) {
	if originID == "" || c.Main == nil || c.Main.Store == nil {
		return
	}
	rec, err := c.Main.Store.GetBlockedSend(ctx, originID)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("origin_id", originID).Msg("Failed to load blocked send snapshot for removal")
		return
	}
	if rec == nil {
		return
	}
	if !rec.Redacted {
		if err := c.redactBlockedSend(ctx, rec); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", originID).Msg("Failed to redact blocked Matrix message before removing snapshot")
			return
		}
	}
	c.deleteBlockedSend(ctx, rec.OriginID)
}

// requeueBlockedSends makes parked jobs for a conversation claimable after a
// trust decision or plaintext policy change. Any message that exceeded the
// approval window is discarded first instead of being sent late.
func (c *XMPPClient) requeueBlockedSends(ctx context.Context, chat messaging.Chat) (int, error) {
	eng := c.getEngine()
	if eng == nil || !chat.Valid() {
		return 0, nil
	}
	if _, err := c.expireBlockedChat(ctx, chat, time.Now().UTC(), false); err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("portal", chat.PortalID()).Msg("Failed to expire held messages before requeue")
	}
	requeued, err := eng.RequeueBlocked(ctx, chat.PortalID())
	if err == nil && requeued > 0 {
		c.UserLogin.Log.Debug().Str("portal", chat.PortalID()).Int("requeued", requeued).Msg("Requeued held OMEMO messages")
	}
	return requeued, err
}

// discardBlockedSends terminates parked jobs and removes their replay
// snapshots after the user rejects the devices that blocked them.
func (c *XMPPClient) discardBlockedSends(ctx context.Context, chat messaging.Chat, cause string) (int, error) {
	eng := c.getEngine()
	if eng == nil || c.Main == nil || c.Main.Store == nil || !chat.Valid() {
		return 0, nil
	}
	blockedJobs, listErr := c.Main.Store.ListBlocked(ctx, c.Account, chat.PortalID())
	if listErr != nil {
		return 0, listErr
	}
	blockedIDs := make(map[string]struct{}, len(blockedJobs))
	for _, job := range blockedJobs {
		blockedIDs[job.ID] = struct{}{}
	}
	discarded, discardErr := eng.DiscardBlocked(ctx, chat.PortalID(), cause)
	if len(blockedIDs) == 0 {
		return discarded, discardErr
	}
	// Re-read the blocked set so snapshots are removed only for jobs that are
	// no longer parked. If a partial discard failed, the remaining snapshot
	// stays available for a later retry.
	stillBlocked := make(map[string]struct{})
	afterJobs, afterErr := c.Main.Store.ListBlocked(ctx, c.Account, chat.PortalID())
	if afterErr == nil {
		for _, job := range afterJobs {
			stillBlocked[job.ID] = struct{}{}
		}
	}
	if c.UserLogin == nil {
		return discarded, discardErr
	}
	rows, listRowsErr := c.Main.Store.ListBlockedSendsForPortal(ctx, string(c.UserLogin.ID), chat.PortalID())
	if listRowsErr != nil {
		c.UserLogin.Log.Warn().Err(listRowsErr).Str("portal", chat.PortalID()).Msg("Failed to list blocked send snapshots")
		return discarded, discardErr
	}
	for _, row := range rows {
		if _, wasBlocked := blockedIDs[row.JobID]; !wasBlocked {
			continue
		}
		if _, still := stillBlocked[row.JobID]; still {
			continue
		}
		if afterErr != nil && discardErr != nil {
			// State is unknown; keep the snapshot rather than risk losing the
			// only copy of a message that is still parked.
			continue
		}
		c.removeBlockedSend(ctx, row.OriginID)
	}
	return discarded, discardErr
}

// peerHasTrustedOMEMODevice reports whether a peer has at least one
// trusted/verified pinned device. It is used to decide whether rejecting a
// different device still leaves the conversation usable.
func (c *XMPPClient) peerHasTrustedOMEMODevice(ctx context.Context, peer string) bool {
	eng := c.getEngine()
	if eng == nil || peer == "" {
		return false
	}
	devices, err := eng.OMEMODevices(ctx)
	if err != nil {
		return false
	}
	for _, device := range devices {
		if device.JID == peer && (device.State == omemo.TrustTrusted || device.State == omemo.TrustVerified) {
			return true
		}
	}
	return false
}

func (c *XMPPClient) blockedSendReady(ctx context.Context, chat messaging.Chat) bool {
	eng := c.getEngine()
	if eng == nil || chat.Kind != messaging.ChatDirect {
		return false
	}
	mode, _ := eng.OMEMOChatMode(ctx, chat)
	if mode == omemo.ChatPlaintext {
		return true
	}
	status, err := eng.OMEMOStatus(ctx)
	if err == nil && status.Status != omemo.StatusActive {
		return mode != omemo.ChatEncrypted
	}
	return c.peerHasTrustedOMEMODevice(ctx, chat.Peer.Bare().String())
}

func (c *XMPPClient) blockedSendCause(ctx context.Context, chat messaging.Chat) error {
	eng := c.getEngine()
	if eng == nil || chat.Kind != messaging.ChatDirect {
		return nil
	}
	devices, err := eng.OMEMODevices(ctx)
	if err != nil {
		return nil
	}
	peer := chat.Peer.Bare().String()
	refs := make([]engine.OMEMOUntrustedDevice, 0)
	for _, device := range devices {
		if device.JID != peer || device.State != omemo.TrustUnknown || device.Fingerprint == "" {
			continue
		}
		refs = append(refs, engine.OMEMOUntrustedDevice{
			JID: peer, DeviceID: device.DeviceID, Protocol: device.Protocol,
		})
	}
	if len(refs) == 0 {
		return nil
	}
	return &engine.OMEMOUntrustedError{Devices: refs}
}

func (c *XMPPClient) replayBlockedSend(ctx context.Context, rec *store.BlockedSend) error {
	if rec == nil || rec.OriginID == "" {
		return errors.New("blocked send snapshot is incomplete")
	}
	chat, err := parsePortalID(networkid.PortalID(rec.Portal))
	if err != nil {
		return fmt.Errorf("parse blocked-send portal: %w", err)
	}
	if c.Main == nil || c.Main.br == nil || c.UserLogin == nil {
		return errors.New("Matrix bridge is unavailable for replay")
	}
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, portalKey(c.UserLogin.ID, chat))
	if err != nil {
		return fmt.Errorf("load portal for blocked replay: %w", err)
	}
	if portal == nil || portal.MXID == "" {
		return errors.New("portal for blocked replay is unavailable")
	}
	var content event.MessageEventContent
	if err := json.Unmarshal(rec.Content, &content); err != nil {
		return fmt.Errorf("decode blocked Matrix content: %w", err)
	}
	if content.MsgType == "" {
		content.MsgType = event.MsgText
	}
	bridgeID := c.outboundBridgeID(chat, rec.OriginID)
	ts := time.Now().UTC()
	meta := simplevent.EventMeta{
		Type:        bridgev2.RemoteEventMessage,
		PortalKey:   portalKey(c.UserLogin.ID, chat),
		Sender:      bridgev2.EventSender{IsFromMe: true, Sender: c.GetUserID(), SenderLogin: c.UserLogin.ID},
		Timestamp:   ts,
		StreamOrder: ts.UnixMicro(),
		LogContext: func(lc zerolog.Context) zerolog.Context {
			return lc.Str("stage", "replay_blocked_xmpp_send")
		},
	}
	msg := &simplevent.Message[*event.MessageEventContent]{
		EventMeta:     meta,
		Data:          &content,
		ID:            bridgeID,
		TransactionID: networkid.TransactionID("xmpp-replay-" + rec.OriginID),
		ConvertMessageFunc: func(_ context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, data *event.MessageEventContent) (*bridgev2.ConvertedMessage, error) {
			if data == nil {
				return nil, errors.New("blocked Matrix content is missing")
			}
			copied := *data
			return &bridgev2.ConvertedMessage{
				Parts: []*bridgev2.ConvertedMessagePart{{
					ID:      "0",
					Type:    event.EventMessage,
					Content: &copied,
					DBMetadata: &MessageMetadata{
						RemoteID:  rec.OriginID,
						OriginID:  rec.OriginID,
						AuthorJID: c.replyAuthorJIDForOutbound(chat),
					},
				}},
			}, nil
		},
	}
	if err := c.queueRemoteEvent(msg); err != nil {
		return fmt.Errorf("queue replayed Matrix message: %w", err)
	}
	c.UserLogin.Log.Debug().Str("origin_id", rec.OriginID).Str("portal", rec.Portal).Msg("Replayed blocked Matrix message")
	if c.Main != nil && c.Main.Store != nil {
		if err := c.Main.Store.PutRef(ctx, string(c.UserLogin.ID), chat.PortalID(), rec.OriginID, c.Account.Bare().String(), string(bridgeID)); err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", rec.OriginID).Msg("Failed to store replayed message reference")
		}
	}
	return nil
}

func (c *XMPPClient) replayAndConsumeBlockedSend(ctx context.Context, rec *store.BlockedSend) error {
	if !rec.Redacted {
		if err := c.redactBlockedSend(ctx, rec); err != nil {
			return err
		}
	}
	if err := c.replayBlockedSend(ctx, rec); err != nil {
		return err
	}
	c.deleteBlockedSend(ctx, rec.OriginID)
	return nil
}

func (c *XMPPClient) blockedExpiredEvent(rec store.BlockedSend, chat messaging.Chat) *messaging.Event {
	return &messaging.Event{
		Kind: messaging.EventMessage, Account: c.Account, Chat: chat, Sender: c.Account,
		OriginID: rec.OriginID, MatrixEventID: rec.MatrixEventID,
	}
}

func (c *XMPPClient) queueBlockedExpiredNotice(ev *messaging.Event) {
	if ev == nil || !ev.Chat.Valid() {
		return
	}
	c.enqueueSendTask(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		body := c.text(ctx, i18n.KeySendOMEMOExpired, nil)
		txnID := blockedExpiredTransactionID(c.Account, ev.Chat, ev.OriginID)
		if err := c.sendPortalNotice(ctx, ev.Chat, body, txnID); err != nil {
			if !errors.Is(err, bridgev2.ErrNotLoggedIn) {
				c.UserLogin.Log.Warn().Err(err).Str("origin_id", ev.OriginID).Str("portal", ev.Chat.PortalID()).Msg("Failed to deliver expired held-message notice")
			}
		}
	})
}

func (c *XMPPClient) retireBlockedDecision(ctx context.Context, chat messaging.Chat) {
	if c.Main == nil || c.Main.decisions == nil || c.UserLogin == nil || c.UserLogin.User == nil || !chat.Valid() {
		return
	}
	scopes := c.Main.decisions.scopesForChat(c.Account.Bare().String(), chat)
	if len(scopes) > 0 {
		c.Main.decisions.clearScopes(ctx, c.UserLogin.User, scopes, i18n.KeyDecisionRetiredExpired)
	}
}

// expireBlockedSend discards one parked send whose approval window elapsed.
// It reports true only when a still-parked job was actively expired, so callers
// can notify the user exactly once and retire the matching decision prompt.
func (c *XMPPClient) expireBlockedSend(ctx context.Context, rec store.BlockedSend, chat messaging.Chat) (bool, error) {
	job, err := c.Main.Store.Get(ctx, rec.JobID)
	if errors.Is(err, reliability.ErrJobNotFound) {
		c.deleteBlockedSend(ctx, rec.OriginID)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch job.State {
	case reliability.JobBlocked:
		if err := c.Main.Store.DiscardBlocked(ctx, rec.JobID, "OMEMO approval request expired after 2 hours"); err != nil {
			if errors.Is(err, reliability.ErrJobFinished) || errors.Is(err, reliability.ErrJobNotFound) {
				if updated, getErr := c.Main.Store.Get(ctx, rec.JobID); errors.Is(getErr, reliability.ErrJobNotFound) {
					c.deleteBlockedSend(ctx, rec.OriginID)
				} else if getErr == nil && (updated.State == reliability.JobDead || updated.State == reliability.JobAbandoned || updated.State == reliability.JobUncertain) {
					c.deleteBlockedSend(ctx, rec.OriginID)
				}
				return false, nil
			}
			return false, err
		}
		c.deleteBlockedSend(ctx, rec.OriginID)
		c.queueBlockedExpiredNotice(c.blockedExpiredEvent(rec, chat))
		c.UserLogin.Log.Debug().Str("origin_id", rec.OriginID).Str("job_id", rec.JobID).Str("portal", rec.Portal).Msg("Expired held OMEMO message")
		return true, nil
	case reliability.JobDead, reliability.JobAbandoned, reliability.JobUncertain, reliability.JobSent:
		c.deleteBlockedSend(ctx, rec.OriginID)
		return false, nil
	case reliability.JobQueued, reliability.JobSending:
		// A job requeued after an answer keeps its snapshot for active delivery
		// until the send finishes; an unrelated/stale queued snapshot expires.
		if job.RequeuedAt.IsZero() {
			c.deleteBlockedSend(ctx, rec.OriginID)
		}
		return false, nil
	default:
		return false, nil
	}
}

func (c *XMPPClient) expireBlockedRecs(ctx context.Context, recs []store.BlockedSend, now time.Time, retirePrompt bool) (int, error) {
	if c.Main == nil || c.Main.Store == nil || c.UserLogin == nil {
		return 0, nil
	}
	cutoff := now.Add(-reliability.BlockedMessageRetention)
	expired := 0
	retire := make(map[string]messaging.Chat)
	for _, rec := range recs {
		if rec.CreatedAt.After(cutoff) {
			continue
		}
		chat, err := parsePortalID(networkid.PortalID(rec.Portal))
		if err != nil {
			c.deleteBlockedSend(ctx, rec.OriginID)
			continue
		}
		didExpire, err := c.expireBlockedSend(ctx, rec, chat)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("origin_id", rec.OriginID).Str("job_id", rec.JobID).Msg("Failed to expire held OMEMO message")
			continue
		}
		if didExpire {
			expired++
			retire[rec.Portal] = chat
		}
	}
	if retirePrompt {
		for _, chat := range retire {
			c.retireBlockedDecision(ctx, chat)
		}
	}
	return expired, nil
}

func (c *XMPPClient) expireBlockedMessages(ctx context.Context, now time.Time, retirePrompt bool) (int, error) {
	if c.Main == nil || c.Main.Store == nil || c.UserLogin == nil || c.Account.IsZero() {
		return 0, nil
	}
	recs, err := c.Main.Store.ListBlockedSendsByLogin(ctx, string(c.UserLogin.ID))
	if err != nil {
		return 0, fmt.Errorf("list blocked sends for expiry: %w", err)
	}
	return c.expireBlockedRecs(ctx, recs, now, retirePrompt)
}

func (c *XMPPClient) expireBlockedChat(ctx context.Context, chat messaging.Chat, now time.Time, retirePrompt bool) (int, error) {
	if c.Main == nil || c.Main.Store == nil || c.UserLogin == nil || !chat.Valid() {
		return 0, nil
	}
	recs, err := c.Main.Store.ListBlockedSendsForPortal(ctx, string(c.UserLogin.ID), chat.PortalID())
	if err != nil {
		return 0, fmt.Errorf("list blocked sends for portal expiry: %w", err)
	}
	return c.expireBlockedRecs(ctx, recs, now, retirePrompt)
}

// reconcileBlockedSends repairs durable blocked-send state after a restart:
// it retries redaction, restores missing prompts, requeues jobs that are now
// deliverable, replays sends that completed before their Matrix message was
// posted, and drops stale snapshots.
func (c *XMPPClient) reconcileBlockedSends(ctx context.Context) {
	if c.Main == nil || c.Main.Store == nil || c.UserLogin == nil || c.Account.IsZero() {
		return
	}
	if _, err := c.expireBlockedMessages(ctx, time.Now().UTC(), true); err != nil {
		c.UserLogin.Log.Warn().Err(err).Msg("Failed to expire held messages during reconciliation")
	}
	recs, err := c.Main.Store.ListBlockedSendsByLogin(ctx, string(c.UserLogin.ID))
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Msg("Failed to list blocked send snapshots for reconciliation")
		return
	}
	for i := range recs {
		if ctx.Err() != nil {
			return
		}
		rec := recs[i]
		redactOrKeep := func() bool {
			if rec.Redacted {
				return true
			}
			if err := c.redactBlockedSend(ctx, &rec); err != nil {
				c.UserLogin.Log.Warn().Err(err).Str("origin_id", rec.OriginID).Msg("Failed to retry blocked message redaction")
				return false
			}
			return true
		}
		job, err := c.Main.Store.Get(ctx, rec.JobID)
		if errors.Is(err, reliability.ErrJobNotFound) {
			if redactOrKeep() {
				c.deleteBlockedSend(ctx, rec.OriginID)
			}
			continue
		}
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("job_id", rec.JobID).Msg("Failed to inspect blocked send job")
			continue
		}
		switch job.State {
		case reliability.JobBlocked:
			if !redactOrKeep() {
				continue
			}
			chat, parseErr := parsePortalID(networkid.PortalID(rec.Portal))
			if parseErr != nil {
				continue
			}
			if c.blockedSendReady(ctx, chat) {
				if _, err := c.requeueBlockedSends(ctx, chat); err != nil {
					c.UserLogin.Log.Warn().Err(err).Str("portal", rec.Portal).Msg("Failed to requeue ready blocked send")
				}
				continue
			}
			cause := c.blockedSendCause(ctx, chat)
			if cause == nil {
				continue
			}
			var ev messaging.Event
			if err := json.Unmarshal(job.Payload, &ev); err != nil {
				continue
			}
			ev.Account = c.Account
			c.presentBlockedDecision(ctx, &ev, cause)
		case reliability.JobQueued, reliability.JobSending:
			redactOrKeep()
		case reliability.JobSent:
			if err := c.replayAndConsumeBlockedSend(ctx, &rec); err != nil {
				c.UserLogin.Log.Warn().Err(err).Str("origin_id", rec.OriginID).Msg("Failed to replay blocked send during reconciliation")
			}
		default:
			if redactOrKeep() {
				c.deleteBlockedSend(ctx, rec.OriginID)
			}
		}
	}
}
