package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// ErrStorage marks a persistence failure. The transport must leave the stanza
// unacknowledged so the server can replay it after reconnecting.
var ErrStorage = errors.New("inbound persistence failed")

func inboxID(event *messaging.Event) string {
	stable := identity.StableID("inbox", event.Account.Bare().String(), event.Chat.PortalID(), event.RemoteID)
	return "in_" + stable[:40]
}

func (e *Engine) persistInbound(ctx context.Context, event *messaging.Event) (string, bool, error) {
	payload, err := json.Marshal(event)
	if err != nil {
		return "", false, fmt.Errorf("%w: encode inbound event: %v", ErrStorage, err)
	}
	id := inboxID(event)
	now := e.cfg.Now()
	inserted, err := e.store.PutInbox(ctx, reliability.InboxItem{
		ID: id, Account: e.cfg.Account, Portal: event.Chat.PortalID(), Payload: payload,
		NextAttempt: now, CreatedAt: now,
	})
	if err != nil {
		return "", false, fmt.Errorf("%w: %v", ErrStorage, err)
	}
	return id, inserted, nil
}

func (e *Engine) claimInboxDelivery(id string) bool {
	e.inboxClaimMu.Lock()
	defer e.inboxClaimMu.Unlock()
	if _, exists := e.inboxClaims[id]; exists {
		return false
	}
	e.inboxClaims[id] = struct{}{}
	return true
}

func (e *Engine) releaseInboxDelivery(id string) {
	e.inboxClaimMu.Lock()
	delete(e.inboxClaims, id)
	e.inboxClaimMu.Unlock()
}

// deliverEvent is the one path into bridgev2 for live and recovered events.
// The claim and the inbox row prevent a live/resumed/MAM copy from creating a
// second Matrix message. An inbox row is deleted only after the bridge has
// accepted the event and its identifiers are committed.
func (e *Engine) deliverEvent(ctx context.Context, event *messaging.Event) error {
	if blocked, err := e.eventBlocked(ctx, event); err != nil {
		return err
	} else if blocked {
		e.log.Debug().Str("portal", event.Chat.PortalID()).Msg("Dropping queued inbound event from blocked XMPP user")
		return nil
	}
	e.deliverMu.Lock()
	defer e.deliverMu.Unlock()
	keys := event.DedupKeys()
	var first bool
	var err error
	if scoped, ok := e.store.(reliability.ScopedDeduper); ok {
		first, err = scoped.ClaimScoped(ctx, event.Account, event.Chat.PortalID(), keys, e.cfg.Now())
	} else {
		first, err = e.store.Claim(ctx, keys, e.cfg.Now())
	}
	if err != nil {
		return fmt.Errorf("claim inbound identifiers: %w", err)
	}
	if !first {
		return nil
	}
	if err := e.sink.HandleEvent(ctx, event); err != nil {
		if releaseErr := e.store.Release(context.Background(), keys); releaseErr != nil {
			e.log.Warn().Err(releaseErr).Msg("Failed to release inbound claim")
		}
		return fmt.Errorf("hand event to Matrix side: %w", err)
	}
	commit := func(commitCtx context.Context) error {
		if scoped, ok := e.store.(reliability.ScopedDeduper); ok {
			return scoped.CommitScoped(commitCtx, event.Account, event.Chat.PortalID(), keys)
		}
		return e.store.Commit(commitCtx, keys)
	}
	err = commit(ctx)
	if err != nil {
		// The sink already accepted the event. Retrying the claim would hand a
		// duplicate to Matrix, so retry only the idempotent commit transition
		// before giving up.
		retryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		for delay := 50 * time.Millisecond; err != nil && retryCtx.Err() == nil; delay *= 2 {
			select {
			case <-retryCtx.Done():
			case <-time.After(delay):
				err = commit(retryCtx)
			}
		}
		cancel()
	}
	if err != nil {
		return fmt.Errorf("commit inbound identifiers: %w", err)
	}
	e.log.Debug().Str("portal", event.Chat.PortalID()).Str("remote_id", event.RemoteID).Msg("Inbound XMPP event handed to bridgev2")
	// Receipts are best-effort. Recovered events may not have a live connection.
	if e.cfg.AutoReceipts && !event.IsMAM && event.Kind == messaging.EventMessage && event.ReceiptRequested &&
		event.Chat.Kind == messaging.ChatDirect && event.RawID != "" && !event.Sender.Bare().EqualBare(e.cfg.Account) {
		if conn := e.connection(); conn != nil {
			to := event.Sender
			to.Resource = event.SenderResource
			if err := conn.Send(ctx, xmppwire.BuildReceipt(to.String(), event.RawID)); err != nil {
				e.log.Debug().Err(err).Msg("Failed to send XEP-0184 receipt")
			}
		}
	}
	return nil
}

func (e *Engine) scheduleInboxRetry(id string, attempt int, cause error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	delay := e.cfg.Reconnect.Delay(attempt, e.cfg.RandomFloat)
	if err := e.store.RetryInbox(ctx, id, e.cfg.Now().Add(delay), cause.Error()); err != nil {
		e.log.Warn().Err(err).Str("inbox_id", id).Msg("Failed to reschedule inbound event")
		return
	}
	e.wakeAfter(e.inboxWake, delay)
}

func (e *Engine) deliverClaimedInbox(ctx context.Context, id string, event *messaging.Event, attempts int, createdAt time.Time) {
	defer e.releaseInboxDelivery(id)
	if err := e.deliverEvent(ctx, event); err != nil {
		attempts++
		if attempts >= reliability.InboxMaxAttempts || e.cfg.Now().Sub(createdAt) >= reliability.InboxRetryMaxAge {
			e.log.Error().Err(err).Str("inbox_id", id).Int("attempts", attempts).Msg("Dropping inbound event after delivery retries expired")
			if deleteErr := e.store.DeleteInbox(ctx, id); deleteErr != nil {
				e.log.Warn().Err(deleteErr).Str("inbox_id", id).Msg("Failed to delete expired inbound event")
			}
			return
		}
		e.log.Warn().Err(err).Str("inbox_id", id).Int("attempts", attempts).Msg("Inbound event delivery failed; retrying")
		e.scheduleInboxRetry(id, attempts, err)
		return
	}
	if err := e.store.DeleteInbox(ctx, id); err != nil {
		e.log.Warn().Err(err).Str("inbox_id", id).Msg("Failed to delete delivered inbound event")
	}
}

func (e *Engine) inboxLoop(ctx context.Context) {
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
		case <-e.inboxWake:
			interval = base
		}
		items, err := e.store.ListInboxDue(ctx, e.cfg.Account, e.cfg.Now(), 16)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Warn().Err(err).Msg("Failed to list pending inbound events")
			}
			interval = nextIdlePollInterval(base, interval)
			resetTimer(timer, interval)
			continue
		}
		for i := range items {
			if ctx.Err() != nil {
				return
			}
			item := items[i]
			if !e.claimInboxDelivery(item.ID) {
				// The live receive path is already delivering this row.
				continue
			}
			var event messaging.Event
			if err := json.Unmarshal(item.Payload, &event); err != nil {
				// The payload was written by this bridge. It cannot be repaired
				// by retrying, so remove it after recording the corruption.
				e.log.Error().Err(err).Str("inbox_id", item.ID).Msg("Dropping corrupt inbound event")
				_ = e.store.DeleteInbox(ctx, item.ID)
				e.releaseInboxDelivery(item.ID)
				continue
			}
			event.Account = item.Account
			event.AllowHTTPAttachments = e.cfg.AllowHTTP
			e.deliverClaimedInbox(ctx, item.ID, &event, item.Attempts, item.CreatedAt)
		}
		if len(items) > 0 {
			interval = base
		} else {
			interval = nextIdlePollInterval(base, interval)
		}
		resetTimer(timer, interval)
	}
}

func acknowledge(conn Connection, stanza *xmppwire.Element) {
	if ackConn, ok := conn.(xmppconn.AckConnection); ok {
		_ = ackConn.Acknowledge(stanza)
	}
}
