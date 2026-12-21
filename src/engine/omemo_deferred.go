package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	deferredInboundBatch        = 64
	deferredInboundListLimit    = 1024
	deferredInboundPayloadLimit = 4 * xmppwire.MaxElementSize
)

// deferredOMEMOInbound is the durable engine payload for a live encrypted
// direct message that arrived while OMEMO could not decrypt it yet. The raw
// stanza stays encrypted; the fallback event is what Matrix receives if setup
// or decryption ultimately fails.
type deferredOMEMOInbound struct {
	Stanza          []byte          `json:"stanza"`
	Event           messaging.Event `json:"event"`
	TriggerRecovery bool            `json:"trigger_recovery,omitempty"`
	// Notify requests a chat-enabled notice when the deferral was created
	// before an automatic encryption policy transition. The message may still
	// fall back to a placeholder; successful recovery itself is noticeable.
	Notify bool `json:"notify,omitempty"`
}

// omemoInboundDeferDecision reports whether an encrypted direct message should
// wait for OMEMO setup instead of becoming an immediate placeholder. It also
// reports whether the message proves the peer expects encryption and should
// trigger the one automatic recovery allowed for this failure generation.
func omemoInboundDeferDecision(rec *omemo.StoredAccount) (deferrable, trigger bool) {
	if rec == nil {
		return true, true
	}
	rec.Normalize()
	if rec.Desired == omemo.DesiredDisabled {
		return false, false
	}
	switch rec.Status {
	case omemo.StatusPending:
		return true, true
	case omemo.StatusDisabled:
		if rec.Reason == omemo.ReasonUnsupported || rec.Reason == omemo.ReasonSetupFailed {
			return true, true
		}
	}
	return false, false
}

func (e *Engine) deferredInboundStore() (reliability.DeferredInboundStore, bool) {
	store, ok := e.store.(reliability.DeferredInboundStore)
	return store, ok
}

// deferOMEMOInbound persists an encrypted message before its stanza is
// acknowledged. It returns handled=false when the store does not support
// deferral or the stanza cannot be encoded, allowing the caller to use the
// normal placeholder path.
func (e *Engine) deferOMEMOInbound(ctx context.Context, stanza *xmppwire.Element, event *messaging.Event, triggerRecovery, notify bool) (bool, error) {
	store, ok := e.deferredInboundStore()
	if !ok {
		return false, nil
	}
	raw, err := xmppwire.EncodeXML(stanza)
	if err != nil {
		e.log.Debug().Err(err).Msg("Encrypted OMEMO message cannot be retained for deferred decryption")
		return false, nil
	}
	payload, err := json.Marshal(deferredOMEMOInbound{
		Stanza: raw, Event: *event, TriggerRecovery: triggerRecovery, Notify: notify,
	})
	if err != nil || len(payload) == 0 || len(payload) > deferredInboundPayloadLimit {
		e.log.Debug().Err(err).Msg("Encrypted OMEMO message exceeds deferred inbound limits")
		return false, nil
	}
	_, err = store.PutDeferredInbound(ctx, reliability.DeferredInboundItem{
		ID: inboxID(event), Account: e.cfg.Account, Portal: event.Chat.PortalID(),
		Payload: payload, CreatedAt: e.cfg.Now(),
	})
	if err != nil {
		return false, fmt.Errorf("%w: persist deferred OMEMO inbound: %v", ErrStorage, err)
	}
	signalChannel(e.deferredWake)
	return true, nil
}

func (e *Engine) hasDeferredOMEMOForChat(ctx context.Context, chat messaging.Chat) bool {
	store, ok := e.deferredInboundStore()
	if !ok {
		return false
	}
	items, err := store.ListDeferredInbound(ctx, e.cfg.Account, deferredInboundListLimit)
	if err != nil {
		e.log.Warn().Err(err).Msg("Failed to check deferred OMEMO inbound state")
		return false
	}
	portal := chat.PortalID()
	for i := range items {
		if items[i].Portal == portal {
			return true
		}
	}
	return false
}

// deferredInboundLoop retries deferred encrypted messages after setup state
// changes. It never runs on the receive loop and keeps arrival order.
func (e *Engine) deferredInboundLoop(ctx context.Context) {
	base := e.cfg.ClaimInterval
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	interval := base
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-e.deferredWake:
			interval = base
		}
		hasWork, err := e.processDeferredOMEMOInbound(ctx)
		if err != nil && ctx.Err() == nil {
			e.log.Warn().Err(err).Msg("Deferred OMEMO inbound processing failed; will retry")
		}
		if err == nil && hasWork {
			interval = base
		} else {
			interval = nextIdlePollInterval(base, interval)
		}
		resetTimer(timer, interval)
	}
}

func (e *Engine) processDeferredOMEMOInbound(ctx context.Context) (bool, error) {
	e.omemoDeferredMu.Lock()
	defer e.omemoDeferredMu.Unlock()
	store, ok := e.omemoInfra()
	if !ok {
		return false, nil
	}
	deferred, ok := e.deferredInboundStore()
	if !ok {
		return false, nil
	}
	items, err := deferred.ListDeferredInbound(ctx, e.cfg.Account, deferredInboundBatch)
	if err != nil {
		return false, fmt.Errorf("list deferred OMEMO inbound: %w", err)
	}
	if len(items) == 0 {
		return false, nil
	}

	progressed := false
	for i := range items {
		if ctx.Err() != nil {
			return progressed, nil
		}
		item := items[i]
		var payload deferredOMEMOInbound
		if err := json.Unmarshal(item.Payload, &payload); err != nil || len(payload.Stanza) == 0 {
			e.log.Error().Err(err).Str("deferred_id", item.ID).Msg("Dropping corrupt deferred OMEMO inbound item")
			if delErr := deferred.DeleteDeferredInbound(ctx, item.ID); delErr != nil {
				return progressed, fmt.Errorf("delete corrupt deferred OMEMO inbound: %w", delErr)
			}
			progressed = true
			continue
		}
		blocked, err := e.eventBlocked(ctx, &payload.Event)
		if err != nil {
			return true, fmt.Errorf("%w: check deferred OMEMO block state: %v", ErrStorage, err)
		}
		if blocked {
			if err := deferred.DeleteDeferredInbound(ctx, item.ID); err != nil {
				return progressed, fmt.Errorf("delete blocked deferred OMEMO inbound: %w", err)
			}
			progressed = true
			continue
		}
		rec, err := store.LoadOMEMOAccount(ctx, e.cfg.Account)
		if err != nil {
			return progressed, fmt.Errorf("load OMEMO state for deferred inbound: %w", err)
		}
		if rec == nil {
			rec = &omemo.StoredAccount{
				Account: e.cfg.Account.Bare().String(), Desired: omemo.DesiredEnabled,
				Status: omemo.StatusPending,
			}
		}
		rec.Normalize()
		switch {
		case rec.Status == omemo.StatusActive:
			handled, err := e.processActiveDeferredOMEMO(ctx, rec, &payload)
			if err != nil {
				return progressed, err
			}
			if handled {
				if err := deferred.DeleteDeferredInbound(ctx, item.ID); err != nil {
					return progressed, fmt.Errorf("delete processed deferred OMEMO inbound: %w", err)
				}
			} else if err := e.fallbackDeferredOMEMO(ctx, deferred, item, &payload); err != nil {
				return progressed, err
			}
			if payload.Notify {
				e.notifyOMEMOChatEnabled(ctx, payload.Event.Chat)
			}
			progressed = true
		case rec.Status == omemo.StatusDisabled:
			if rec.Desired == omemo.DesiredEnabled && payload.TriggerRecovery &&
				(rec.Reason == omemo.ReasonUnsupported || rec.Reason == omemo.ReasonSetupFailed) {
				e.omemoAutoMu.Lock()
				inFlight := e.omemoAutoInFlight
				tried := e.omemoAutoTried && e.omemoAutoGeneration == rec.Generation
				e.omemoAutoMu.Unlock()
				if inFlight {
					continue
				}
				if !tried {
					if e.connection() != nil {
						e.scheduleOMEMOAutoEnable(ctx, payload.Event.Chat)
					}
					// Wait for a connection or a concurrent state change; the
					// next pass re-reads the account state.
					continue
				}
			}
			if err := e.fallbackDeferredOMEMO(ctx, deferred, item, &payload); err != nil {
				return progressed, err
			}
			progressed = true
		case rec.Status == omemo.StatusPending:
			if rec.Desired == omemo.DesiredDisabled {
				if err := e.fallbackDeferredOMEMO(ctx, deferred, item, &payload); err != nil {
					return progressed, err
				}
				progressed = true
			}
			// Otherwise wait for setup to finish; the next pass re-reads state.
		default:
			if err := e.fallbackDeferredOMEMO(ctx, deferred, item, &payload); err != nil {
				return progressed, err
			}
			progressed = true
		}
	}
	return progressed, nil
}

func (e *Engine) processActiveDeferredOMEMO(ctx context.Context, rec *omemo.StoredAccount, payload *deferredOMEMOInbound) (bool, error) {
	stanza, err := xmppwire.ParseXML(payload.Stanza)
	if err != nil {
		return false, nil
	}
	opts := xmppwire.DecodeOptions{
		Account: e.cfg.Account, Chat: payload.Event.Chat,
		AllowHTTP: e.cfg.AllowHTTP, Now: e.cfg.Now(),
	}
	info, err := xmppwire.InspectMessage(stanza, opts)
	if err != nil {
		return false, nil
	}
	enc, found, err := xmppwire.DecodeEncryptedInbound(stanza, opts, e.cfg.Account, rec.DeviceID)
	if err != nil || !found {
		return false, nil
	}
	conn := e.connection()
	switch enc.Protocol {
	case omemo.Protocol2:
		return e.handleOMEMOInbound(ctx, conn, stanza, info, enc, opts)
	case omemo.ProtocolLegacy:
		return e.handleLegacyOMEMOInbound(ctx, conn, stanza, info, enc, opts)
	default:
		return false, nil
	}
}

func (e *Engine) fallbackDeferredOMEMO(ctx context.Context, store reliability.DeferredInboundStore, item reliability.DeferredInboundItem, payload *deferredOMEMOInbound) error {
	event := payload.Event
	event.Account = e.cfg.Account
	event.AllowHTTPAttachments = e.cfg.AllowHTTP
	blocked, err := e.eventBlocked(ctx, &event)
	if err != nil {
		return fmt.Errorf("%w: check deferred OMEMO block state: %v", ErrStorage, err)
	}
	if blocked {
		return store.DeleteDeferredInbound(ctx, item.ID)
	}
	if event.RemoteID == "" {
		event.RemoteID = assignRemoteID(&event)
	}
	id, inserted, err := e.persistInbound(ctx, &event)
	if err != nil {
		return err
	}
	if err := store.DeleteDeferredInbound(ctx, item.ID); err != nil {
		return fmt.Errorf("delete deferred OMEMO inbound after fallback: %w", err)
	}
	if !inserted {
		return nil
	}
	if e.claimInboxDelivery(id) {
		e.deliverClaimedInbox(ctx, id, &event, 0, e.cfg.Now())
	}
	return nil
}

// deferredOMEMOBlocked reports whether an incoming event is already waiting in
// the deferred queue, so a MAM or carbon copy cannot race a placeholder ahead
// of the eventual decrypted delivery.
func (e *Engine) deferredOMEMOBlocked(ctx context.Context, event *messaging.Event) (bool, error) {
	keys := event.DedupKeys()
	if len(keys) == 0 {
		return false, nil
	}
	store, ok := e.deferredInboundStore()
	if !ok {
		return false, nil
	}
	items, err := store.ListDeferredInbound(ctx, e.cfg.Account, deferredInboundListLimit)
	if err != nil {
		return false, fmt.Errorf("list deferred OMEMO inbound: %w", err)
	}
	if len(items) == 0 {
		return false, nil
	}
	wanted := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		wanted[key] = struct{}{}
	}
	for i := range items {
		if items[i].Portal != event.Chat.PortalID() {
			continue
		}
		var payload deferredOMEMOInbound
		if err := json.Unmarshal(items[i].Payload, &payload); err != nil {
			continue
		}
		for _, key := range payload.Event.DedupKeys() {
			if _, ok := wanted[key]; ok {
				return true, nil
			}
		}
	}
	return false, nil
}
