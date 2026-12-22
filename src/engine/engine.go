package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	_ "github.com/mautrix-xmpp/mautrix-xmpp/src/internal/logsafe"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var (
	ErrNotConnected   = errors.New("XMPP account is not connected")
	ErrMAMUnsupported = errors.New("the server did not complete the archive query")
)

// Engine owns one account for the lifetime of Run.
type Engine struct {
	cfg    Config
	dialer Dialer
	store  Store
	sink   Sink
	log    zerolog.Logger

	// retryWait is an internal test seam for time-based retries. Nil uses the
	// production timer and cancellation-aware wait.
	retryWait func(context.Context, time.Duration) error

	wake         chan struct{}
	inboxWake    chan struct{}
	deferredWake chan struct{}
	contactWake  chan struct{}
	blockWake    chan struct{}
	typingWake   chan struct{}

	// Presence is bounded roster availability learned on the current session.
	presenceMu sync.Mutex
	presence   *presence.Tracker

	// Own presence is ephemeral live XMPP state: updates are coalesced and
	// sent only on the current connection, never queued in the durable outbox.
	ownPresenceMu          sync.Mutex
	ownPresenceDesired     presence.Options
	ownPresenceLast        presence.Options
	ownPresenceHasLast     bool
	ownPresenceLastAvatar  bool
	ownPresenceLastAvaHash string
	ownAvatarPresenceKnown bool
	ownAvatarPresenceHash  string
	ownPresenceConn        Connection
	ownPresenceWake        chan struct{}
	ownPresenceLastNick    string

	// Own profile text is synchronized from the Matrix profile. The vCard and
	// nickname PEP worker coalesces the latest desired state and reapplies it
	// per connection. ownVCardMu serializes read-modify-write operations with
	// the avatar worker so neither update can discard the other's fields.
	ownProfileMu         sync.Mutex
	ownProfileDesired    ownProfileState
	ownProfileDesiredGen uint64
	ownProfileWake       chan struct{}
	ownVCardMu           sync.Mutex

	// Contact profile fetches are bounded asynchronous refreshes used for
	// XEP-0172 PEP nicknames and vCard profile fallbacks.
	profileMu    sync.Mutex
	profileQueue map[string]profileFetchRequest
	profileSeen  map[string]struct{}
	profileWake  chan struct{}

	// Own avatar state is driven by the Matrix profile (Matrix wins) and
	// reconciled with live XMPP changes. Contact avatars are cached per bare
	// JID and fetched asynchronously from vCard/PEP.
	avatarMu            sync.Mutex
	avatarCache         map[string]cachedUserAvatar
	avatarCacheBytes    int
	avatarQueue         map[string]avatarFetchRequest
	avatarSeen          map[string]struct{}
	avatarWake          chan struct{}
	ownAvatarMu         sync.Mutex
	ownAvatarDesired    *ownAvatarPayload
	ownAvatarDesiredGen uint64
	ownAvatarRefreshGen uint64
	ownAvatarWake       chan struct{}

	// Typing notifications are ephemeral: latest state per portal is coalesced
	// in memory and dropped on disconnect, never persisted in the outbox.
	typingMu      sync.Mutex
	typingConn    Connection
	typingPending map[string]typingUpdate

	mu       sync.Mutex
	conn     Connection
	rooms    map[string]*mucRoom
	joins    map[string][]chan error
	queries  map[string]*mamQuery
	requests map[string]chan iqResponse

	caps *capabilities.Table

	uploadMu      sync.Mutex
	uploadService string
	uploadMax     int64
	uploadChecked bool

	syncMu    sync.Mutex
	syncing   map[string]struct{}
	deliverMu sync.Mutex
	// inboxClaimMu ensures a persisted live event and the inbox recovery
	// worker cannot deliver the same row concurrently. Exactly one caller owns
	// the row until delivery succeeds or a retry is scheduled.
	inboxClaimMu sync.Mutex
	inboxClaims  map[string]struct{}
	started      bool

	// MAM queries are serialized so a <fin> without queryid can be attributed
	// to the sole active archive query. Some servers omit queryid on fin.
	mamMu sync.Mutex

	// omemoMu serializes local OMEMO state reads, ratchet changes and atomic
	// saves for this account. It is never held across network I/O.
	omemoMu sync.Mutex
	// omemoDeviceMu protects the short-lived PEP device-list cache used on the
	// outbound hot path so every message does not pay multiple IQ round trips.
	omemoDeviceMu   sync.Mutex
	omemoDevices    map[string]omemoDeviceListCacheEntry
	omemoLegacyDevs map[string]omemoLegacyDeviceListCacheEntry
	// omemoSetupMu serializes PEP setup, re-enable and unpublish operations,
	// which do perform network requests.
	omemoSetupMu sync.Mutex
	// omemoAutoMu tracks the one automatic setup allowed per failure
	// generation when inbound OMEMO proves the peer expects encryption.
	omemoAutoMu         sync.Mutex
	omemoAutoInFlight   bool
	omemoAutoTried      bool
	omemoAutoGeneration uint64
	omemoAutoChats      map[string]messaging.Chat
	omemoDeferredMu     sync.Mutex
	omemoChatNoticeMu   sync.Mutex
	omemoChatNotices    map[string]struct{}
	// omemoChatMu serializes sticky automatic encryption transitions with
	// explicit per-chat policy commands.
	omemoChatMu sync.Mutex

	// blockNotifyMu orders block-state mutations with their Matrix portal and
	// user notifications. It is never held across network I/O. blockMu only
	// protects the in-memory cache and is released before invoking the sink.
	blockNotifyMu sync.Mutex
	blockMu       sync.Mutex
	blocks        map[string]blocking.Entry
	blocksLoaded  bool
	blockVersion  uint64

	// Result callbacks may be triggered by workers for different portals. The
	// connector expects one serialized stream so pending-send bookkeeping
	// cannot race across portals.
	resultMu sync.Mutex

	// Per-session XEP-0191 discovery result, accessed only by blockSyncLoop.
	blockSupportKnown bool
	blockSupport      bool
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
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 30 * time.Second
	}
	if cfg.StableSession <= 0 {
		cfg.StableSession = 30 * time.Second
	}
	if cfg.OutboundTimeout <= 0 {
		cfg.OutboundTimeout = 2 * time.Minute
	}
	if cfg.MaxConcurrentSends <= 0 {
		cfg.MaxConcurrentSends = defaultMaxConcurrentSends
	}
	if cfg.OMEMODeviceCacheTTL <= 0 {
		cfg.OMEMODeviceCacheTTL = 5 * time.Minute
	}
	if cfg.MAMPageSize <= 0 {
		cfg.MAMPageSize = 50
	}
	if cfg.HistoryRecentUsers <= 0 {
		cfg.HistoryRecentUsers = 20
	}
	if cfg.HistoryInitialMessages <= 0 {
		cfg.HistoryInitialMessages = 50
	}
	if cfg.HistoryScanInterval <= 0 {
		cfg.HistoryScanInterval = 5 * time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.Presence = presence.NormalizeOptions(cfg.Presence)
	return &Engine{
		cfg: cfg, dialer: dialer, store: store, sink: sink, log: log,
		caps:               capabilities.NewTable(cfg.Now),
		wake:               make(chan struct{}, 1),
		inboxWake:          make(chan struct{}, 1),
		deferredWake:       make(chan struct{}, 1),
		contactWake:        make(chan struct{}, 1),
		blockWake:          make(chan struct{}, 1),
		typingWake:         make(chan struct{}, 1),
		presence:           presence.New(),
		ownPresenceDesired: cfg.Presence,
		ownPresenceWake:    make(chan struct{}, 1),
		ownProfileWake:     make(chan struct{}, 1),
		profileQueue:       make(map[string]profileFetchRequest),
		profileSeen:        make(map[string]struct{}),
		profileWake:        make(chan struct{}, 1),
		avatarCache:        make(map[string]cachedUserAvatar),
		avatarQueue:        make(map[string]avatarFetchRequest),
		avatarSeen:         make(map[string]struct{}),
		avatarWake:         make(chan struct{}, 1),
		ownAvatarWake:      make(chan struct{}, 1),
		typingPending:      make(map[string]typingUpdate),
		rooms:              make(map[string]*mucRoom),
		joins:              make(map[string][]chan error),
		queries:            make(map[string]*mamQuery),
		requests:           make(map[string]chan iqResponse),
		omemoDevices:       make(map[string]omemoDeviceListCacheEntry),
		omemoLegacyDevs:    make(map[string]omemoLegacyDeviceListCacheEntry),
		syncing:            make(map[string]struct{}),
		inboxClaims:        make(map[string]struct{}),
		blocks:             make(map[string]blocking.Entry),
	}
}

const maxIdlePollInterval = 5 * time.Second

func signalChannel(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (e *Engine) signal() {
	signalChannel(e.wake)
}

func (e *Engine) wakeAfter(ch chan struct{}, delay time.Duration) {
	if ch == nil {
		return
	}
	if delay <= 0 {
		signalChannel(ch)
		return
	}
	time.AfterFunc(delay, func() { signalChannel(ch) })
}

// nextIdlePollInterval exponentially backs off an empty poll up to a small
// cap. Any real work or explicit wake resets the interval to the base value.
func nextIdlePollInterval(base, current time.Duration) time.Duration {
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	max := maxIdlePollInterval
	if max < base {
		max = base
	}
	if current < base {
		return base
	}
	if current >= max {
		return max
	}
	next := current * 2
	if next > max || next <= current {
		return max
	}
	return next
}

func resetTimer(timer *time.Timer, delay time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(delay)
}

// Run connects, serves and reconnects until ctx is cancelled. It returns only
// after the current session has been closed.
func (e *Engine) Run(ctx context.Context) {
	e.mu.Lock()
	firstRun := !e.started
	e.started = true
	e.mu.Unlock()
	if firstRun {
		e.abandonPreviousProcess(ctx)
	}
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		e.log.Warn().Err(err).Msg("Failed to load XMPP block list")
	}
	e.loadCapabilities(ctx)
	e.loadMUCSubscriptions(ctx)
	runCtx, stopBackground := context.WithCancel(ctx)
	var background sync.WaitGroup
	background.Add(1)
	go func() {
		defer background.Done()
		e.inboxLoop(runCtx)
	}()
	background.Add(1)
	go func() {
		defer background.Done()
		e.deferredInboundLoop(runCtx)
	}()
	defer func() {
		stopBackground()
		background.Wait()
	}()
	attempt := 0
	for ctx.Err() == nil {
		if attempt > 0 {
			delay := e.cfg.Reconnect.Delay(attempt, e.cfg.RandomFloat)
			e.log.Debug().Int("attempt", attempt+1).Dur("delay", delay).Msg("Scheduling XMPP reconnect")
			e.setState(ctx, StateConnecting, fmt.Errorf("reconnecting in %s", delay))
			if !wait(ctx, delay) {
				break
			}
		} else {
			e.setState(ctx, StateConnecting, nil)
		}
		dialCtx, cancelDial := context.WithTimeout(ctx, e.cfg.ConnectTimeout)
		conn, err := e.dialer.Dial(dialCtx, e.cfg.Account)
		cancelDial()
		if err != nil {
			if xmppconn.IsPermanent(err) {
				e.log.Error().Err(err).Msg("XMPP account cannot connect without operator action")
				e.resetPresence(ctx)
				e.setState(ctx, StateBadCredentials, err)
				return
			}
			e.log.Warn().Err(err).Int("attempt", attempt+1).Msg("Failed to connect XMPP account")
			attempt++
			continue
		}
		if ctx.Err() != nil {
			_ = conn.Close()
			break
		}
		connectedAt := e.cfg.Now()
		resumable, _ := conn.(xmppconn.ResumableConnection)
		resumed := resumable != nil && resumable.Resumed()
		if !resumed {
			e.resetPresence(ctx)
		}
		e.mu.Lock()
		e.conn = conn
		e.mu.Unlock()
		e.resetAvatarSession()
		e.resetProfileSession()
		e.clearOMEMODeviceCache()
		e.uploadMu.Lock()
		e.uploadService, e.uploadMax, e.uploadChecked = "", 0, false
		e.uploadMu.Unlock()
		e.setState(ctx, StateConnected, nil)
		e.log.Info().Int("attempt", attempt+1).Msg("Connected XMPP account")

		runCtx, cancel := context.WithCancel(ctx)
		sessionEnd := make(chan error, 1)
		e.startOwnPresenceSession(conn, resumed)
		ownPresenceDone := make(chan struct{})
		go func() {
			defer close(ownPresenceDone)
			e.ownPresenceLoop(runCtx, conn)
		}()
		avatarDone := make(chan struct{})
		go func() {
			defer close(avatarDone)
			e.avatarLoop(runCtx, conn)
		}()
		ownAvatarDone := make(chan struct{})
		go func() {
			defer close(ownAvatarDone)
			e.ownAvatarLoop(runCtx, conn)
		}()
		ownProfileDone := make(chan struct{})
		go func() {
			defer close(ownProfileDone)
			e.ownProfileLoop(runCtx, conn)
		}()
		results := make(chan error, 2)
		go func() { results <- e.receiveLoop(runCtx, conn) }()
		// Cancel the whole session when a loop exits so setup and flush IQ
		// requests do not keep waiting on a dead connection. The second loop
		// starts after setup and can still deliver its error to the buffer.
		go func() {
			err := <-results
			cancel()
			sessionEnd <- err
		}()
		contactDone := make(chan struct{})
		go func() {
			defer close(contactDone)
			e.contactLoop(runCtx, conn)
		}()
		profileDone := make(chan struct{})
		go func() {
			defer close(profileDone)
			e.contactProfileLoop(runCtx, conn)
		}()
		// OMEMO is enabled by default for every account. Setup runs after the
		// receive loop (IQ responses need it) and before the outbox starts so a
		// message cannot race initial bundle publication. A terminal failure
		// disables OMEMO and queues exactly one user notice.
		if _, ok := e.omemoInfra(); ok {
			if err := e.bootstrapOMEMO(runCtx, true); err != nil {
				e.log.Warn().Err(err).Msg("OMEMO setup deferred or failed")
				if omemoTransientError(err) {
					go e.retryOMEMOSetup(runCtx, conn)
				}
			}
			go e.FlushOMEMONotice(runCtx)
		}
		// Re-send room joins before starting the outbox so queued group messages
		// cannot overtake the presence that joins their room. A resumed stream
		// already has the server-side presence and room state, so replaying joins
		// would create a second presence transition.
		if !resumed {
			e.rejoinRooms(runCtx, conn)
		}
		blockSyncDone := make(chan struct{})
		go func() {
			defer close(blockSyncDone)
			e.blockSyncLoop(runCtx)
		}()
		e.startTypingSession(conn)
		typingDone := make(chan struct{})
		go func() {
			defer close(typingDone)
			e.typingLoop(runCtx, conn)
		}()
		go func() { results <- e.sendLoop(runCtx, conn) }()
		if e.cfg.HistorySync && !e.accountArchiveCatchUpReady(runCtx) {
			e.startAllArchiveSyncs(runCtx)
		}
		historyDone := make(chan struct{})
		if e.cfg.HistorySync {
			go func() {
				defer close(historyDone)
				e.syncHistorySession(runCtx)
			}()
		} else {
			close(historyDone)
		}
		firstErr := <-sessionEnd
		if ctx.Err() != nil {
			// Graceful stop/logout: announce unavailable presence before the
			// stream is closed. A server-initiated disconnect has no working
			// stream left to notify.
			unavailableCtx, cancelUnavailable := context.WithTimeout(context.Background(), time.Second)
			_ = conn.Send(unavailableCtx, xmppwire.BuildUnavailablePresence())
			cancelUnavailable()
		}
		cancel()
		e.endTypingSession(conn)
		e.endOwnPresenceSession(conn)
		_ = conn.Close()
		<-results
		<-ownPresenceDone
		<-typingDone
		<-avatarDone
		<-ownAvatarDone
		<-ownProfileDone
		<-contactDone
		<-profileDone
		<-historyDone
		<-blockSyncDone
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
		if e.cfg.Now().Sub(connectedAt) >= e.cfg.StableSession {
			attempt = 0
		}
		attempt++
		e.log.Warn().Err(firstErr).Int("attempt", attempt).Dur("session_duration", e.cfg.Now().Sub(connectedAt)).Msg("XMPP connection lost")
		e.caps.InvalidateAll()
		e.setState(ctx, StateDisconnected, firstErr)
	}
	e.resetPresence(context.Background())
	e.log.Info().Msg("Stopped XMPP account")
	e.setState(ctx, StateDisconnected, nil)
}

func (e *Engine) abandonPreviousProcess(ctx context.Context) {
	recovery, ok := e.store.(reliability.OutboxRecovery)
	if !ok {
		return
	}
	jobs, err := recovery.AbandonUnfinished(ctx, e.cfg.Account, "bridge process restarted before send was accepted")
	if err != nil {
		e.log.Error().Err(err).Msg("Failed to quarantine unfinished XMPP sends")
		return
	}
	sink, _ := e.sink.(ResultSink)
	for i := range jobs {
		if os, ok := e.store.(OMEMOStore); ok {
			if delErr := os.DeleteOMEMOPrepared(ctx, jobs[i].ID); delErr != nil {
				e.log.Debug().Err(delErr).Str("job_id", jobs[i].ID).Msg("Failed to clear abandoned prepared OMEMO send")
			}
		}
		var event messaging.Event
		if err := json.Unmarshal(jobs[i].Payload, &event); err != nil {
			e.log.Warn().Str("job_id", jobs[i].ID).Msg("Abandoned send has an unreadable payload")
			continue
		}
		if sink != nil {
			sink.HandleSendResult(ctx, jobs[i].ID, &event, reliability.JobAbandoned, errors.New("send was not confirmed before the bridge restarted"))
		}
	}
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
	if err := e.store.EnqueueWithEcho(ctx, job, e.cfg.Account, event.Chat.PortalID(), event.OriginID); err != nil {
		return "", fmt.Errorf("persist outbox job: %w", err)
	}
	e.log.Debug().Str("job_id", job.ID).Str("kind", string(event.Kind)).Str("portal", event.Chat.PortalID()).Msg("Queued XMPP outbox job")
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
	if event.Kind == messaging.EventTyping {
		return reliability.Job{}, errors.New("typing state is ephemeral and cannot enter the durable outbox")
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
		Portal:      event.Chat.PortalID(),
		Payload:     payload,
		State:       reliability.JobQueued,
		NextAttempt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, nil
}
