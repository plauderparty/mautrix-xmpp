package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	outboxClaimBatch          = 32
	defaultMaxConcurrentSends = 16
)

// sendLoop dispatches outbox jobs concurrently up to a fixed per-account
// limit. The store guarantees that only the oldest unfinished job of a portal
// is claimed, so a failed portal never overtakes itself or blocks unrelated
// portals. The limit prevents a burst across many portals from creating an
// unbounded number of goroutines waiting on the single serialized XMPP stream.
func (e *Engine) sendLoop(ctx context.Context, conn Connection) error {
	base := e.cfg.ClaimInterval
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	limit := e.cfg.MaxConcurrentSends
	if limit <= 0 {
		limit = defaultMaxConcurrentSends
	}
	interval := time.Duration(0)
	timer := time.NewTimer(0)
	defer timer.Stop()
	completed := make(chan struct{}, limit)
	active := 0
	var workers sync.WaitGroup
	defer workers.Wait()

	drainCompleted := func() {
		for {
			select {
			case <-completed:
				active--
			default:
				return
			}
		}
	}

	for {
		drainCompleted()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-completed:
			active--
		case <-timer.C:
		case <-e.wake:
			interval = 0
		}
		select {
		case <-e.wake:
			interval = 0
		default:
		}
		drainCompleted()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		available := limit - active
		if available <= 0 {
			// Keep the timer stopped while every slot is occupied so a
			// completion or explicit wake can claim work immediately.
			continue
		}
		claimLimit := outboxClaimBatch
		if claimLimit > available {
			claimLimit = available
		}
		jobs, err := e.store.ClaimDue(ctx, e.cfg.Account, e.cfg.Now(), claimLimit)
		if err != nil {
			e.log.Warn().Err(err).Msg("Failed to claim XMPP outbox jobs")
		}
		for i := range jobs {
			job := jobs[i]
			active++
			workers.Add(1)
			go func() {
				defer workers.Done()
				e.sendClaimed(ctx, conn, job)
				// Capacity equals the maximum number of active workers, so
				// there is always room for every completion signal.
				completed <- struct{}{}
			}()
		}
		if err == nil && len(jobs) > 0 {
			interval = base
		} else {
			interval = nextIdlePollInterval(base, interval)
		}
		// Polling also picks up retries and jobs whose portal was busy during
		// the previous pass. Enqueue, retry and completion wake the worker
		// immediately, so an idle backoff does not delay normal sends.
		resetTimer(timer, interval)
	}
}

func (e *Engine) sendClaimed(ctx context.Context, conn Connection, job reliability.Job) {
	e.log.Debug().Str("job_id", job.ID).Str("kind", job.Kind).Str("portal", job.Portal).Int("attempt", job.Attempts).Msg("Sending XMPP outbox job")
	var event messaging.Event
	if err := json.Unmarshal(job.Payload, &event); err != nil {
		e.finishJob(job, &event, reliability.JobDead, fmt.Errorf("invalid outbox payload: %w", err))
		return
	}
	event.Account = job.Account
	event.AllowHTTPAttachments = e.cfg.AllowHTTP
	if ctx.Err() != nil {
		// The session ended before this worker started writing. Nothing reached
		// the wire, so it is safe to keep the job queued for the next session.
		e.retryJob(job, 0, "session ended before send")
		return
	}
	started := job.CreatedAt
	if job.RequeuedAt.After(started) {
		// A message parked for a user decision gets a fresh delivery window
		// after approval instead of expiring while the prompt was unanswered.
		started = job.RequeuedAt
	}
	if e.cfg.OutboundTimeout > 0 && e.cfg.Now().Sub(started) > e.cfg.OutboundTimeout {
		e.finishJob(job, &event, reliability.JobDead, ErrMessageExpired)
		return
	}

	if event.Chat.Kind == messaging.ChatDirect {
		blocked, err := e.IsBlocked(ctx, event.Chat.Peer.Bare())
		if err != nil {
			delay := e.cfg.Reconnect.Delay(job.Attempts, e.cfg.RandomFloat)
			e.retryJob(job, delay, fmt.Sprintf("check XMPP block list: %v", err))
			return
		}
		if blocked {
			e.finishJob(job, &event, reliability.JobDead, ErrRecipientBlocked)
			return
		}
	}
	if event.Chat.Kind == messaging.ChatGroup && !e.isRoomJoined(event.Chat.Peer) {
		if !e.requestJoin(ctx, conn, event.Chat.Peer) {
			e.finishJob(job, &event, reliability.JobDead, ErrRoomNotJoined)
			return
		}
		e.retryJob(job, 250*time.Millisecond, "room join has not been confirmed")
		return
	}
	if event.Chat.Kind == messaging.ChatPM {
		if !e.isRoomJoined(event.Chat.Peer) {
			// A reconnect may still be waiting for the room join to be
			// confirmed. Keep the private message queued like a group message
			// instead of permanently discarding it before the join completes.
			if !e.requestJoin(ctx, conn, event.Chat.Peer) {
				e.finishJob(job, &event, reliability.JobDead, ErrRoomNotJoined)
				return
			}
			e.retryJob(job, 250*time.Millisecond, "room join has not been confirmed")
			return
		}
		blocked, err := e.PrivateChatBlocked(ctx, event.Chat)
		if err != nil {
			delay := e.cfg.Reconnect.Delay(job.Attempts, e.cfg.RandomFloat)
			e.retryJob(job, delay, fmt.Sprintf("check XMPP block list: %v", err))
			return
		}
		if blocked {
			e.finishJob(job, &event, reliability.JobDead, ErrRecipientBlocked)
			return
		}
		target, ok := e.privateTarget(event.Chat.Peer, event.Chat.OccupantID)
		if !ok {
			e.finishJob(job, &event, reliability.JobDead, ErrRoomOccupantGone)
			return
		}
		event.DeliveryTarget = target
	}
	prepStart := time.Now()
	stanza, handled, prepErr := e.prepareOMEMOSend(ctx, conn, job, &event)
	if prepErr == nil {
		e.log.Debug().Dur("duration", time.Since(prepStart)).Bool("handled", handled).Msg("Prepared outbound XMPP message")
	}
	if prepErr != nil {
		if ctx.Err() != nil {
			e.retryJob(job, 0, "session ended before OMEMO send")
			return
		}
		var untrusted *OMEMOUntrustedError
		if errors.As(prepErr, &untrusted) {
			e.finishJob(job, &event, reliability.JobBlocked, prepErr)
			return
		}
		if omemoTransientError(prepErr) {
			delay := e.cfg.Reconnect.Delay(job.Attempts, e.cfg.RandomFloat)
			e.log.Debug().Err(prepErr).Str("job_id", job.ID).Dur("retry_in", delay).Msg("OMEMO send preparation failed; retrying")
			e.retryJob(job, delay, prepErr.Error())
			return
		}
		e.finishJob(job, &event, reliability.JobDead, prepErr)
		return
	}
	if !handled {
		var err error
		stanza, err = xmppwire.BuildMessage(&event)
		if err != nil {
			e.finishJob(job, &event, reliability.JobDead, fmt.Errorf("invalid outbound event: %w", err))
			return
		}
	}
	if err := conn.Send(ctx, stanza); err != nil {
		// Only a write whose stream outcome is unknown is ambiguous. A clear
		// pre-write failure can be retried even when shutdown cancelled the
		// session context at the same time.
		if errors.Is(err, xmppconn.ErrAmbiguousSend) {
			e.finishJob(job, &event, reliability.JobUncertain, fmt.Errorf("send outcome unknown: %w", err))
			return
		}
		delay := e.cfg.Reconnect.Delay(job.Attempts, e.cfg.RandomFloat)
		e.log.Debug().Err(err).Str("job_id", job.ID).Dur("retry_in", delay).Msg("XMPP send failed; retrying")
		e.retryJob(job, delay, err.Error())
		return
	}
	e.finishJob(job, &event, reliability.JobSent, nil)
}

func (e *Engine) finishJob(job reliability.Job, event *messaging.Event, state reliability.JobState, cause error) {
	// Bookkeeping uses a fresh context: the session context is usually already
	// cancelled when an ambiguous send is detected, but the state change must
	// still be recorded before reconnect or shutdown continues.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	record := func() error {
		switch state {
		case reliability.JobSent:
			return e.store.Complete(ctx, job.ID, job.Attempts, event.OriginID)
		case reliability.JobDead:
			return e.store.DeadLetter(ctx, job.ID, job.Attempts, cause.Error())
		case reliability.JobBlocked:
			return e.store.Block(ctx, job.ID, job.Attempts, cause.Error())
		case reliability.JobUncertain:
			return e.store.MarkUncertain(ctx, job.ID, job.Attempts, cause.Error())
		}
		return nil
	}
	err := record()
	for delay := 100 * time.Millisecond; err != nil && ctx.Err() == nil &&
		!errors.Is(err, reliability.ErrJobFinished) && !errors.Is(err, reliability.ErrJobNotFound); delay *= 2 {
		if delay > 2*time.Second {
			delay = 2 * time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
			err = record()
		}
	}
	if err != nil {
		e.log.Error().Err(err).Str("job_id", job.ID).Str("outcome", string(state)).Msg("Failed to record XMPP send outcome")
		return
	}
	if os, ok := e.store.(OMEMOStore); ok {
		if delErr := os.DeleteOMEMOPrepared(ctx, job.ID); delErr != nil {
			e.log.Warn().Err(delErr).Str("job_id", job.ID).Msg("Failed to clear prepared OMEMO send")
		}
	}
	switch state {
	case reliability.JobSent:
		e.log.Debug().Str("job_id", job.ID).Str("origin_id", event.OriginID).Msg("XMPP send accepted by the server")
	case reliability.JobBlocked:
		e.log.Debug().Err(cause).Str("job_id", job.ID).Str("state", string(state)).Msg("XMPP send blocked awaiting decision")
	case reliability.JobDead:
		if event.Kind == messaging.EventRetraction && errors.Is(cause, ErrOMEMOUnsupportedContent) {
			e.log.Debug().Err(cause).Str("job_id", job.ID).Str("kind", string(event.Kind)).Msg("XMPP send intentionally skipped")
		} else {
			e.log.Warn().Err(cause).Str("job_id", job.ID).Str("state", string(state)).Msg("XMPP send ended without acceptance")
		}
	default:
		e.log.Warn().Err(cause).Str("job_id", job.ID).Str("state", string(state)).Msg("XMPP send ended without acceptance")
	}
	// The next queued job for this portal can now be claimed once its result
	// has been handed to the connector's serialized callback path.
	if sink, ok := e.sink.(ResultSink); ok {
		e.resultMu.Lock()
		sink.HandleSendResult(ctx, job.ID, event, state, cause)
		e.resultMu.Unlock()
	}
	e.signal()
}

func (e *Engine) retryJob(job reliability.Job, delay time.Duration, cause string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.store.Retry(ctx, job.ID, job.Attempts, e.cfg.Now().Add(delay), cause); err != nil {
		e.log.Error().Err(err).Str("job_id", job.ID).Msg("Failed to reschedule XMPP send")
		return
	}
	e.wakeAfter(e.wake, delay)
}

func (e *Engine) isRoomJoined(room identity.JID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.rooms[room.Bare().String()]
	return state != nil && state.joined
}

func (e *Engine) requestJoin(ctx context.Context, conn Connection, room identity.JID) bool {
	e.mu.Lock()
	state := e.rooms[room.Bare().String()]
	if state == nil {
		e.mu.Unlock()
		return false
	}
	nick := ""
	if !state.joined && e.cfg.Now().Sub(state.joinAttempt) >= 2*time.Second {
		nick = state.nick
		state.joinAttempt = e.cfg.Now()
	}
	e.mu.Unlock()
	if nick == "" {
		return true
	}
	if err := conn.Send(ctx, xmppwire.BuildMUCJoin(room.Bare().String(), nick, 0)); err != nil {
		e.log.Debug().Err(err).Str("room", room.Bare().String()).Msg("MUC join retry could not be sent")
	}
	return true
}
