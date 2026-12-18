package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

func (e *Engine) sendLoop(ctx context.Context, conn Connection) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-e.wake:
		}
		// Drain an extra wakeup so a burst of enqueues does not cause a spin.
		select {
		case <-e.wake:
		default:
		}
		sent, err := e.sendOne(ctx, conn)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			e.log.Warn().Err(err).Msg("Outbox attempt failed")
		}
		if sent {
			// Immediately look for the next due job, preserving account order.
			timer.Reset(0)
		} else {
			timer.Reset(e.cfg.ClaimInterval)
		}
	}
}

// sendOne claims at most one job. Account-wide serialization keeps messages
// in one portal ordered even when one portal's send is slow or failing.
func (e *Engine) sendOne(ctx context.Context, conn Connection) (bool, error) {
	jobs, err := e.store.ClaimDue(ctx, e.cfg.Account, e.cfg.Now(), 1)
	if err != nil {
		return false, fmt.Errorf("claim outbox job: %w", err)
	}
	if len(jobs) == 0 {
		return false, nil
	}
	job := jobs[0]
	var event messaging.Event
	if err := json.Unmarshal(job.Payload, &event); err != nil {
		_ = e.store.DeadLetter(ctx, job.ID, "invalid outbox payload: "+err.Error())
		e.notify(job.ID)
		return true, fmt.Errorf("decode job %s: %w", job.ID, err)
	}
	event.Account = job.Account
	event.AllowHTTPAttachments = e.cfg.AllowHTTP
	stanza, err := xmppwire.BuildMessage(&event)
	if err != nil {
		_ = e.store.DeadLetter(ctx, job.ID, "invalid outbound event: "+err.Error())
		e.notify(job.ID)
		return true, fmt.Errorf("build job %s: %w", job.ID, err)
	}
	if err := conn.Send(ctx, stanza); err != nil {
		delay := e.cfg.Reconnect.Delay(job.Attempts, e.cfg.RandomFloat)
		retryErr := e.store.Retry(ctx, job.ID, e.cfg.Now().Add(delay), err.Error())
		if retryErr != nil {
			return true, fmt.Errorf("send job %s failed (%v), and retry bookkeeping failed: %w", job.ID, err, retryErr)
		}
		return true, fmt.Errorf("send job %s: %w", job.ID, err)
	}
	if err := e.store.Complete(ctx, job.ID, event.OriginID); err != nil {
		// The stanza may already be on the wire. Leaving the claim in place
		// allows lease recovery to resend with the same origin ID.
		return true, fmt.Errorf("record send of job %s: %w", job.ID, err)
	}
	e.notify(job.ID)
	return true, nil
}
