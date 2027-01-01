package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// omemoSeenChecker is implemented by the SQL store to cheaply detect an
// already committed event before attempting a one-way ratchet decryption.
type omemoSeenChecker interface {
	HasSeen(ctx context.Context, keys []string) (bool, error)
}

func omemoPlaceholder(base *messaging.Event, marker string) *messaging.Event {
	if marker == "" {
		marker = omemo2PlaceholderMarker
	}
	ev := *base
	ev.Kind = messaging.EventMessage
	ev.Body = ""
	ev.Unsupported = []string{marker}
	ev.Attachments = nil
	ev.Reactions = nil
	ev.Formatting = nil
	ev.ReplyTo = ""
	ev.ReplyToJID = identity.JID{}
	ev.ReplyFallback = nil
	ev.Retracts = ""
	ev.Replaces = ""
	ev.ReactsTo = ""
	ev.RemoteID = ""
	return &ev
}

// applyOuterReplyMetadata attaches compatibility XEP-0461 metadata carried
// outside an encrypted payload. Legacy OMEMO cannot carry body extensions, so
// clients put replies on the outer stanza. Authenticated reply metadata from
// OMEMO 2 SCE content always wins; outer metadata is only used when no
// authenticated reply exists.
func applyOuterReplyMetadata(event *messaging.Event, enc *xmppwire.EncryptedInbound) {
	if event == nil || enc == nil || enc.Inner == nil || event.Kind != messaging.EventMessage || len(event.ReplyFallback) > 0 {
		return
	}
	outer := xmppwire.DecodeOuterReply(enc.Inner, event.Body)
	if outer == nil || (event.ReplyTo != "" && event.ReplyTo != outer.ID) {
		return
	}
	if event.ReplyTo == "" {
		event.ReplyTo, event.ReplyToJID = outer.ID, outer.To
	}
	event.ReplyFallback = outer.Fallback
}

// applyOuterCorrectionMetadata turns a decrypted body into an edit when the
// outer encrypted stanza carried XEP-0308 replacement metadata. An
// authenticated correction already decoded from the inner payload always wins.
// Outer metadata is unauthenticated, like the legacy reply compatibility path,
// but sender matching and reference resolution still happen before it can
// touch an existing message.
func applyOuterCorrectionMetadata(event *messaging.Event, outer *xmppwire.Element) {
	if event == nil || outer == nil || event.Kind != messaging.EventMessage || event.Body == "" {
		return
	}
	target := xmppwire.DecodeOuterCorrection(outer)
	if target == "" {
		return
	}
	event.Kind = messaging.EventEdit
	event.Replaces = target
	// Correction replaces the logical payload; keep reply fallback metadata
	// from making the event invalid as an edit.
	event.ReplyTo = ""
	event.ReplyToJID = identity.JID{}
	event.ReplyFallback = nil
}

func (e *Engine) omemoInboxItem(event *messaging.Event) (reliability.InboxItem, error) {
	payload, err := json.Marshal(event)
	if err != nil {
		return reliability.InboxItem{}, err
	}
	now := e.cfg.Now()
	return reliability.InboxItem{
		ID: inboxID(event), Account: e.cfg.Account, Portal: event.Chat.PortalID(),
		Payload: payload, NextAttempt: now, CreatedAt: now,
	}, nil
}

// handleOMEMOInbound attempts to decrypt and persist an OMEMO 2 direct message.
// It returns handled=false to let the caller's normal placeholder path process
// the stanza when OMEMO is inactive, unavailable or the message cannot be
// authenticated. It never exposes the cleartext fallback body.
func (e *Engine) handleOMEMOInbound(ctx context.Context, conn Connection, stanza *xmppwire.Element, info *xmppwire.MessageInfo, enc *xmppwire.EncryptedInbound, opts xmppwire.DecodeOptions) (handled bool, err error) {
	store, ok := e.omemoInfra()
	if !ok || enc == nil || enc.Protocol != omemo.Protocol2 || enc.Base == nil || enc.Base.Chat.Kind != messaging.ChatDirect || enc.OMEMO2 == nil {
		return false, nil
	}
	base := enc.Base
	// Bridge-generated plaintext echoes are suppressed before any ratchet
	// operation. Encrypted copies of our own sends are not addressed to this
	// device and are handled by the same marker check when present.
	if base.OriginID != "" {
		suppressed, err := e.store.IsBridgeOrigin(ctx, e.cfg.Account, base.Chat.PortalID(), base.OriginID)
		if err != nil {
			return true, fmt.Errorf("%w: check OMEMO echo: %v", ErrStorage, err)
		}
		if suppressed {
			e.recordSuppressedEchoAliases(ctx, base)
			acknowledge(conn, stanza)
			return true, nil
		}
	}
	// If this exact event was already committed, skip decryption entirely. A
	// second copy cannot be decrypted with a one-way ratchet and must not
	// produce a warning or consume state.
	if checker, ok := e.store.(omemoSeenChecker); ok {
		// The final event kind is unknown before decryption; ordinary message
		// scope catches the common live/carbon/MAM duplicate before ratchet use.
		pre := *base
		pre.Kind = messaging.EventMessage
		keys := pre.DedupKeys()
		// Encrypted content decides the final event kind; message scope is the
		// best pre-decryption key. A missed non-message duplicate is caught by
		// the ratchet's duplicate detection below without showing a warning.
		seen, seenErr := checker.HasSeen(ctx, keys)
		if seenErr != nil && ctx.Err() == nil {
			return true, fmt.Errorf("%w: check OMEMO dedup: %v", ErrStorage, seenErr)
		}
		if seen {
			acknowledge(conn, stanza)
			return true, nil
		}
	}

	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: load OMEMO state: %v", ErrStorage, err)
	}
	if rec == nil {
		e.omemoMu.Unlock()
		return false, nil
	}
	rec.Normalize()
	if rec.Status != omemo.StatusActive || rec.Desired == omemo.DesiredDisabled || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return false, nil
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		e.omemoMu.Unlock()
		_ = e.omemoDisable(ctx, omemo.ReasonIntegrity, "stored OMEMO state cannot be decrypted", true)
		return false, nil
	}
	now := e.cfg.Now()
	senderBare := base.Sender.Bare()
	keyMaterial, newSession, decErr := acct.DecryptKeyMaterial(senderBare.String(), enc.OMEMO2.SID, enc.OMEMO2.Key, enc.OMEMO2.Kex, nil, now, rand.Reader)
	if decErr != nil {
		e.omemoMu.Unlock()
		if errors.Is(decErr, omemo.ErrDuplicate) {
			// The ratchet already consumed this message key. This is expected
			// for duplicate carbons/MAM copies and must be silent.
			acknowledge(conn, stanza)
			return true, nil
		}
		e.log.Debug().
			Str("error_type", errorCategory(decErr)).
			Bool("is_mam", base.IsMAM).
			Msg("OMEMO message could not be decrypted")
		return false, nil
	}
	if err := e.trustOwnOMEMODevice(acct, omemo.Protocol2, senderBare, enc.OMEMO2.SID, now); err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: trust own OMEMO device: %v", ErrStorage, err)
	}
	e.invalidateOMEMODeviceIfUnknown(senderBare, false, enc.OMEMO2.SID)

	// From this point the ratchet has advanced in memory and must be committed
	// even if the decrypted content itself is malformed. Otherwise the message
	// could never be acknowledged and the session would stall.
	var event *messaging.Event
	if !enc.OMEMO2.HasPayload {
		if omemo.IsEmptyKeyMaterial(keyMaterial) {
			// Empty OMEMO message: protocol control only, no Matrix event.
		} else {
			event = omemoPlaceholder(base, omemo2PlaceholderMarker)
		}
	} else if len(keyMaterial) != 48 {
		event = omemoPlaceholder(base, omemo2PlaceholderMarker)
	} else {
		plaintext, decErr := omemo.DecryptContent(enc.OMEMO2.Payload, keyMaterial)
		if decErr != nil {
			event = omemoPlaceholder(base, omemo2PlaceholderMarker)
		} else {
			content, parseErr := xmppwire.DecodeSCEEnvelope(plaintext, senderBare.String(), "", false)
			if parseErr != nil {
				event = omemoPlaceholder(base, omemo2PlaceholderMarker)
			} else {
				decoded, decodeErr := xmppwire.DecodeDecryptedContent(base, content, opts)
				if decodeErr != nil {
					if !errors.Is(decodeErr, xmppwire.ErrNotMessage) {
						event = omemoPlaceholder(base, omemo2PlaceholderMarker)
					}
				} else {
					event = decoded
					applyOuterReplyMetadata(event, enc)
					applyOuterCorrectionMetadata(event, enc.Inner)
				}
			}
		}
	}

	// A successfully authenticated OMEMO message makes the conversation
	// sticky-encrypted. Persist that before advancing ratchet state so a
	// failure cannot cause a later plaintext downgrade.
	_, chatChanged, err := e.ensureOMEMOChatEncrypted(ctx, store, base.Chat)
	if err != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: persist OMEMO chat policy: %v", ErrStorage, err)
	}
	if event != nil {
		event.RemoteID = assignRemoteID(event)
	}
	inboxItem, capture, inboxInserted, persistErr := e.persistDecryptedOMEMO(ctx, store, rec, acct, event, info, omemo.Protocol2, now)
	if persistErr != nil {
		e.omemoMu.Unlock()
		return true, fmt.Errorf("%w: %v", ErrStorage, persistErr)
	}
	e.omemoMu.Unlock()

	// The ratchet state is durable; acknowledge before Matrix delivery.
	acknowledge(conn, stanza)

	if (newSession || enc.OMEMO2.Kex) && !senderBare.EqualBare(e.cfg.Account) {
		// Completing an inbound key exchange requires an empty OMEMO reply so
		// the initiator can stop resending the key exchange header. Resend it
		// for repeated key-exchange wrappers in case an earlier ack was lost.
		e.sendOMEMOEmptyAck(ctx, conn, senderBare, enc.OMEMO2.SID)
	}
	if newSession {
		// A one-time prekey was consumed; refresh our published bundle in the
		// background (the receive loop must not issue IQ requests itself).
		go func() {
			refreshCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := e.bootstrapOMEMO(refreshCtx, true); err != nil {
				e.log.Debug().Err(err).Msg("Background OMEMO bundle refresh deferred")
			}
		}()
	}
	if event == nil {
		return true, nil
	}
	if capture {
		if e.captureArchiveEvent(ctx, info, event) {
			return true, nil
		}
		// The capture query disappeared. Persist and deliver instead of
		// dropping an event whose ratchet state has already advanced.
		id, inserted, persistErr := e.persistInbound(ctx, event)
		if persistErr != nil {
			e.log.Warn().Err(persistErr).Str("portal", event.Chat.PortalID()).Msg("Failed to retain uncaptured OMEMO event")
		} else if inserted && e.claimInboxDelivery(id) {
			e.deliverClaimedInbox(ctx, id, event, 0, e.cfg.Now())
		}
		return true, nil
	}
	if !inboxInserted {
		// Another copy of this exact inbox item is already durable; let the
		// inbox worker finish it and do not deliver twice.
		return true, nil
	}
	if err := e.deliverEvent(ctx, event); err != nil {
		e.log.Warn().Err(err).Str("inbox_id", inboxItem.ID).Msg("Inbound OMEMO event delivery deferred")
		e.scheduleInboxRetry(inboxItem.ID, 1, err)
	} else if chatChanged && !base.IsMAM && len(event.Unsupported) == 0 {
		e.notifyOMEMOChatEnabled(ctx, base.Chat)
	}
	return true, nil
}

// persistDecryptedOMEMO atomically saves the advanced ratchet state with
// either the decoded inbox event, an archive capture, or no Matrix event for
// protocol control messages. The caller holds omemoMu.
func (e *Engine) persistDecryptedOMEMO(ctx context.Context, store OMEMOStore, rec *omemo.StoredAccount, acct *omemo.Account, event *messaging.Event, info *xmppwire.MessageInfo, protocols string, now time.Time) (inboxItem reliability.InboxItem, capture, inserted bool, err error) {
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		return inboxItem, false, false, fmt.Errorf("seal OMEMO state: %w", err)
	}
	rec.Sealed = sealed
	rec.DeviceID = acct.DeviceID
	rec.Protocols = mergeOMEMOProtocols(rec.Protocols, protocols)
	rec.UpdatedAt = now
	if event == nil {
		rev, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
		if saveErr != nil {
			return inboxItem, false, false, fmt.Errorf("save OMEMO state: %w", saveErr)
		}
		rec.Revision = rev
		return inboxItem, false, false, nil
	}
	capture = e.archiveCaptureActive(info)
	if capture {
		rev, saveErr := store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
		if saveErr != nil {
			return inboxItem, false, false, fmt.Errorf("save OMEMO state: %w", saveErr)
		}
		rec.Revision = rev
		return inboxItem, true, false, nil
	}
	inboxItem, err = e.omemoInboxItem(event)
	if err != nil {
		return inboxItem, false, false, fmt.Errorf("encode decrypted inbox event: %w", err)
	}
	rev, inserted, err := store.SaveOMEMOAccountWithInbox(ctx, *rec, rec.Revision, inboxItem)
	if err != nil {
		return inboxItem, false, false, fmt.Errorf("save OMEMO state and inbox: %w", err)
	}
	rec.Revision = rev
	return inboxItem, false, inserted, nil
}

func errorCategory(err error) string {
	switch {
	case errors.Is(err, omemo.ErrDuplicate):
		return "duplicate"
	case errors.Is(err, omemo.ErrNotForUs):
		return "not_for_us"
	case errors.Is(err, omemo.ErrNoSession):
		return "no_session"
	case errors.Is(err, omemo.ErrUnknownPreKey):
		return "unknown_prekey"
	case errors.Is(err, omemo.ErrIdentityChanged):
		return "identity_changed"
	case errors.Is(err, omemo.ErrUntrusted):
		return "untrusted"
	case errors.Is(err, omemo.ErrTooManySkipped):
		return "too_many_skipped"
	case errors.Is(err, omemo.ErrMalformed):
		return "malformed"
	default:
		return "decrypt_failed"
	}
}

// sendOMEMOEmptyAck sends an authenticated empty OMEMO message back to the
// device that initiated a session. Failure is best-effort; the peer repeats
// key exchanges until it observes a response.
func (e *Engine) sendOMEMOEmptyAck(ctx context.Context, conn Connection, sender identity.JID, senderDevice uint32) {
	store, ok := e.omemoInfra()
	if !ok || conn == nil {
		return
	}
	e.omemoMu.Lock()
	rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
	if err != nil || rec == nil || rec.Status != omemo.StatusActive || rec.Sealed == "" {
		e.omemoMu.Unlock()
		return
	}
	acct, err := e.unsealOMEMOAccount(e.cfg.Account, rec.Sealed)
	if err != nil {
		e.omemoMu.Unlock()
		return
	}
	wireKey, isKex, err := acct.EncryptKeyMaterial(sender.Bare().String(), senderDevice, omemo.EmptyKeyMaterial(), e.cfg.Now(), rand.Reader)
	if err != nil {
		e.omemoMu.Unlock()
		return
	}
	sealed, err := e.sealOMEMOAccount(e.cfg.Account, acct)
	if err != nil {
		e.omemoMu.Unlock()
		return
	}
	rec.Sealed = sealed
	rec.UpdatedAt = time.Now().UTC()
	_, err = store.SaveOMEMOAccount(ctx, *rec, rec.Revision)
	e.omemoMu.Unlock()
	if err != nil {
		return
	}
	event := &messaging.Event{
		Account:   e.cfg.Account,
		Chat:      messaging.DirectChat(sender.Bare()),
		OriginID:  randomID("omemo-ack-"),
		Timestamp: e.cfg.Now(),
		Kind:      messaging.EventMessage,
	}
	msg, err := xmppwire.BuildOMEMO2Message(event, acct.DeviceID,
		[]xmppwire.OMEMO2Key{{JID: sender.Bare().String(), Device: senderDevice, Data: wireKey, Kex: isKex}},
		nil, false)
	if err != nil {
		return
	}
	if err := conn.Send(ctx, msg); err != nil {
		e.log.Debug().Err(err).Msg("Failed to send OMEMO key exchange acknowledgement")
	}
}
