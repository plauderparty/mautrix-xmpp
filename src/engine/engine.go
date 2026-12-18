package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

var (
	ErrNotConnected   = errors.New("XMPP account is not connected")
	ErrJobDead        = errors.New("outbox job exhausted its retries")
	ErrMAMUnsupported = errors.New("the server did not complete the archive query")
)

// Engine owns one account for the lifetime of Run.
type Engine struct {
	cfg    Config
	dialer Dialer
	store  Store
	sink   Sink
	log    zerolog.Logger

	wake chan struct{}

	mu       sync.Mutex
	conn     Connection
	rooms    map[string]*mucRoom
	joins    map[string]chan error
	waiters  map[string]map[chan struct{}]struct{}
	queries  map[string]*mamQuery
	requests map[string]chan iqResponse
	runCtx   context.Context

	uploadMu      sync.Mutex
	uploadService string
	uploadMax     int64
	uploadChecked bool

	syncMu  sync.Mutex
	syncing map[string]struct{}

	// MAM queries are serialized so a <fin> without queryid can be attributed
	// to the sole active archive query. Some servers omit queryid on fin.
	mamMu sync.Mutex
}

func New(cfg Config, dialer Dialer, store Store, sink Sink, log zerolog.Logger) *Engine {
	if cfg.Reconnect.Base <= 0 && cfg.Reconnect.Max <= 0 {
		cfg.Reconnect = reliability.BackoffConfig{
			Base: reliability.DefaultBackoffBase, Max: reliability.DefaultBackoffMax, Jitter: reliability.DefaultBackoffJitter,
		}
	}
	if cfg.ClaimInterval <= 0 {
		cfg.ClaimInterval = 500 * time.Millisecond
	}
	if cfg.MAMPageSize <= 0 {
		cfg.MAMPageSize = 50
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Engine{
		cfg: cfg, dialer: dialer, store: store, sink: sink, log: log,
		wake:     make(chan struct{}, 1),
		rooms:    make(map[string]*mucRoom),
		joins:    make(map[string]chan error),
		waiters:  make(map[string]map[chan struct{}]struct{}),
		queries:  make(map[string]*mamQuery),
		requests: make(map[string]chan iqResponse),
		syncing:  make(map[string]struct{}),
	}
}

func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Run connects, serves and reconnects until ctx is cancelled. It returns only
// after the current session has been closed.
func (e *Engine) Run(ctx context.Context) {
	e.mu.Lock()
	e.runCtx = ctx
	e.mu.Unlock()
	e.loadMUCSubscriptions(ctx)
	attempt := 0
	for ctx.Err() == nil {
		if attempt > 0 {
			delay := e.cfg.Reconnect.Delay(attempt, e.cfg.RandomFloat)
			e.setState(ctx, StateConnecting, fmt.Errorf("reconnecting in %s", delay))
			if !wait(ctx, delay) {
				break
			}
		} else {
			e.setState(ctx, StateConnecting, nil)
		}
		conn, err := e.dialer.Dial(ctx, e.cfg.Account)
		if err != nil {
			e.log.Warn().Err(err).Int("attempt", attempt+1).Msg("Failed to connect XMPP account")
			attempt++
			continue
		}
		if ctx.Err() != nil {
			_ = conn.Close()
			break
		}
		attempt = 0
		e.mu.Lock()
		e.conn = conn
		e.mu.Unlock()
		e.setState(ctx, StateConnected, nil)

		runCtx, cancel := context.WithCancel(ctx)
		results := make(chan error, 2)
		go func() { results <- e.receiveLoop(runCtx, conn) }()
		// Re-send room joins before starting the outbox so queued group messages
		// cannot overtake the presence that joins their room.
		e.rejoinRooms(runCtx, conn)
		go func() { results <- e.sendLoop(runCtx, conn) }()
		e.startAllArchiveSyncs(runCtx)
		firstErr := <-results
		cancel()
		_ = conn.Close()
		<-results
		e.failQueries(errors.New("XMPP connection closed"))
		e.failRequests(errors.New("XMPP connection closed"))

		e.mu.Lock()
		if e.conn == conn {
			e.conn = nil
		}
		e.mu.Unlock()
		if ctx.Err() != nil {
			break
		}
		attempt++
		e.log.Warn().Err(firstErr).Msg("XMPP connection lost")
		e.setState(ctx, StateDisconnected, firstErr)
	}
	e.setState(ctx, StateDisconnected, nil)
	e.mu.Lock()
	e.runCtx = nil
	e.mu.Unlock()
}

func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (e *Engine) setState(ctx context.Context, state State, err error) {
	if sink, ok := e.sink.(StateSink); ok {
		sink.HandleConnectionState(ctx, state, err)
	}
}

func (e *Engine) connection() Connection {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.conn
}

// Enqueue validates and durably stores an outbound event. It is idempotent for
// the same origin ID. A connected worker sends it asynchronously; use Wait to
// observe completion.
func (e *Engine) Enqueue(ctx context.Context, event *messaging.Event) (string, error) {
	job, err := e.makeJob(event, e.cfg.Now())
	if err != nil {
		return "", err
	}
	if err := e.store.Enqueue(ctx, job); err != nil {
		return "", fmt.Errorf("persist outbox job: %w", err)
	}
	// Mark before the first send attempt. MUC servers reflect a groupchat
	// message back to its sender, and a crash between send and a later mark
	// would otherwise make that reflection look like a new inbound message.
	if err := e.store.MarkBridgeOrigin(ctx, e.cfg.Account, event.Chat.PortalID(), event.OriginID); err != nil {
		return "", fmt.Errorf("persist bridge echo marker: %w", err)
	}
	e.signal()
	return job.ID, nil
}

func (e *Engine) makeJob(event *messaging.Event, now time.Time) (reliability.Job, error) {
	if event == nil {
		return reliability.Job{}, errors.New("nil event")
	}
	if event.Account.IsZero() {
		event.Account = e.cfg.Account.Bare()
	}
	if !event.Account.Bare().EqualBare(e.cfg.Account) {
		return reliability.Job{}, errors.New("event account does not match engine account")
	}
	if event.OriginID == "" {
		return reliability.Job{}, errors.New("outbound event requires an origin ID")
	}
	event.AllowHTTPAttachments = e.cfg.AllowHTTP
	if err := event.Validate(); err != nil {
		return reliability.Job{}, err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return reliability.Job{}, fmt.Errorf("encode outbox payload: %w", err)
	}
	dedup := identity.StableID("outbound", e.cfg.Account.Bare().String(), event.Chat.PortalID(), string(event.Kind), event.OriginID)
	return reliability.Job{
		ID:          "ob_" + dedup[:40],
		Account:     e.cfg.Account.Bare(),
		Kind:        string(event.Kind),
		DedupKey:    dedup,
		Payload:     payload,
		State:       reliability.JobQueued,
		NextAttempt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, nil
}

// Wait returns once the job is sent or dead-lettered, or when ctx expires. A
// dead-lettered job is returned with ErrJobDead wrapped in the error.
func (e *Engine) Wait(ctx context.Context, jobID string) (reliability.Job, error) {
	for {
		job, err := e.store.Get(ctx, jobID)
		if err != nil {
			return reliability.Job{}, err
		}
		switch job.State {
		case reliability.JobSent:
			return job, nil
		case reliability.JobDead:
			return job, fmt.Errorf("%w: %s", ErrJobDead, job.LastError)
		}
		ch, err := e.subscribe(jobID)
		if err != nil {
			return reliability.Job{}, err
		}
		// Close the lost-wakeup window: the job may have completed between
		// Get and subscribe. Re-check after subscribing so a completion either
		// appears in the store or closes ch.
		current, err := e.store.Get(ctx, jobID)
		if err != nil {
			e.unsubscribe(jobID, ch)
			return reliability.Job{}, err
		}
		if current.State == reliability.JobSent {
			e.unsubscribe(jobID, ch)
			return current, nil
		}
		if current.State == reliability.JobDead {
			e.unsubscribe(jobID, ch)
			return current, fmt.Errorf("%w: %s", ErrJobDead, current.LastError)
		}
		select {
		case <-ctx.Done():
			e.unsubscribe(jobID, ch)
			return current, ctx.Err()
		case <-ch:
		}
	}
}

func (e *Engine) subscribe(jobID string) (chan struct{}, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ch := make(chan struct{})
	set := e.waiters[jobID]
	if set == nil {
		set = make(map[chan struct{}]struct{})
		e.waiters[jobID] = set
	}
	set[ch] = struct{}{}
	return ch, nil
}

func (e *Engine) unsubscribe(jobID string, ch chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.waiters[jobID], ch)
	if len(e.waiters[jobID]) == 0 {
		delete(e.waiters, jobID)
	}
}

func (e *Engine) notify(jobID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for ch := range e.waiters[jobID] {
		close(ch)
		delete(e.waiters[jobID], ch)
	}
	delete(e.waiters, jobID)
}
