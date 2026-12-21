package engine

import (
	"context"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

// RequeueBlocked makes parked outbound jobs for one portal claimable again,
// preserving their payloads and per-portal order. It is used after an OMEMO
// trust decision makes a send possible.
func (e *Engine) RequeueBlocked(ctx context.Context, portal string) (int, error) {
	if portal == "" {
		return 0, nil
	}
	jobs, err := e.store.ListBlocked(ctx, e.cfg.Account, portal)
	if err != nil {
		return 0, fmt.Errorf("list blocked sends: %w", err)
	}
	now := e.cfg.Now()
	cutoff := now.Add(-reliability.BlockedMessageRetention)
	requeued := 0
	for _, job := range jobs {
		if !job.CreatedAt.IsZero() && !job.CreatedAt.After(cutoff) {
			if err := e.store.DiscardBlocked(ctx, job.ID, "OMEMO approval request expired"); err != nil &&
				err != reliability.ErrJobFinished && err != reliability.ErrJobNotFound {
				return requeued, fmt.Errorf("discard expired blocked send: %w", err)
			}
			e.log.Debug().Str("job_id", job.ID).Str("portal", job.Portal).Msg("Discarded expired blocked send")
			continue
		}
		if err := e.store.RequeueBlocked(ctx, job.ID, now); err != nil {
			if err != reliability.ErrJobFinished && err != reliability.ErrJobNotFound {
				return requeued, fmt.Errorf("requeue blocked send: %w", err)
			}
			continue
		}
		requeued++
	}
	if requeued > 0 {
		e.signal()
	}
	return requeued, nil
}

// DiscardBlocked terminates parked outbound jobs for one portal and clears
// their payloads, for example after the user rejects all pending devices.
func (e *Engine) DiscardBlocked(ctx context.Context, portal, cause string) (int, error) {
	if portal == "" {
		return 0, nil
	}
	jobs, err := e.store.ListBlocked(ctx, e.cfg.Account, portal)
	if err != nil {
		return 0, fmt.Errorf("list blocked sends: %w", err)
	}
	discarded := 0
	for _, job := range jobs {
		if err := e.store.DiscardBlocked(ctx, job.ID, cause); err != nil {
			if err != reliability.ErrJobFinished && err != reliability.ErrJobNotFound {
				return discarded, fmt.Errorf("discard blocked send: %w", err)
			}
			continue
		}
		discarded++
	}
	return discarded, nil
}
