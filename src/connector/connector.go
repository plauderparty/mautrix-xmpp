// Package connector implements XMPP as a mautrix bridgev2 network connector.
// Matrix history, portals, users and appservice handling remain owned by
// bridgev2; this package supplies XMPP identity, login, conversion and runtime.
package connector

import (
	"context"
	"fmt"
	"sync"
	"time"

	up "go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
	"maunium.net/go/mautrix/bridgev2/commands"
)

type Connector struct {
	br              *bridgev2.Bridge
	Config          Config
	Store           *store.SQLStore
	box             *security.Box
	omemoBox        *security.Box
	fetcher         *media.Fetcher
	networkIcon     networkIconCache
	manageBotAvatar bool
	lifecycleWake   chan struct{}

	decisions     *decisionManager
	userLanguage  languagePreferenceCache
	presenceModes presenceModeCache

	rosterPresenceMu   sync.Mutex
	rosterSources      map[string]map[string]rosterPresenceSource
	rosterDesired      map[string]rosterPresenceTarget
	rosterApplied      map[string]rosterPresenceTarget
	rosterDirty        map[string]struct{}
	rosterRetry        map[string]rosterPresenceRetry
	rosterPresenceSeq  uint64
	rosterPresenceWake chan struct{}

	contactProfileMu   sync.Mutex
	contactProfiles    map[networkid.PortalKey]contactProfileUpdate
	contactProfileWake chan struct{}

	contactAvatarMu    sync.Mutex
	contactAvatars     map[string]contactAvatarUpdate
	contactAvatarBytes int
	contactAvatarWake  chan struct{}

	profileAvatarMu   sync.Mutex
	matrixProfiles    map[id.UserID]*matrixProfileState
	profileJobs       map[id.UserID]*ownAvatarEvent
	profileAvatarWake chan struct{}
	directRepairWake  chan struct{}

	matrixPresenceMu       sync.Mutex
	matrixPresence         map[id.UserID]presence.MatrixState
	matrixPresenceRooms    map[id.UserID]id.RoomID
	matrixPresenceWake     chan struct{}
	matrixPresenceInterval time.Duration

	// Unused in production; tests replace these narrow seams to avoid network
	// access while exercising login state transitions.
	probeXMPPFunc func(context.Context, string, string) error
	connectLogin  func(*XMPPClient)
	// commandNow is overridden by tests to exercise command rate limiting.
	commandNow func() time.Time

	// Retry timers are injectable so tests can exercise retry behavior without
	// waiting on production backoff durations. Nil defaults to the real timer.
	retryWait           func(context.Context, time.Duration) error
	cleanupDelay        func(int) time.Duration
	rosterPresenceDelay func(int) time.Duration
}

var (
	_ bridgev2.NetworkConnector        = (*Connector)(nil)
	_ bridgev2.ConfigValidatingNetwork = (*Connector)(nil)
)

// SetManageBotAvatar enables connector management of the appservice bot avatar.
// The bridge's main package enables it when appservice.bot.avatar is empty, in
// which case the connector applies the uploaded network icon. Explicit custom
// avatars and "remove" must leave management disabled.
func (c *Connector) SetManageBotAvatar(manage bool) {
	c.manageBotAvatar = manage
}

func (c *Connector) Init(bridge *bridgev2.Bridge) {
	c.br = bridge
	c.Store = store.New(bridge.DB.Database, bridge.Log)
	c.lifecycleWake = make(chan struct{}, 1)
	c.rosterPresenceWake = make(chan struct{}, 1)
	c.rosterSources = make(map[string]map[string]rosterPresenceSource)
	c.rosterDesired = make(map[string]rosterPresenceTarget)
	c.rosterApplied = make(map[string]rosterPresenceTarget)
	c.rosterDirty = make(map[string]struct{})
	c.rosterRetry = make(map[string]rosterPresenceRetry)
	c.contactProfiles = make(map[networkid.PortalKey]contactProfileUpdate)
	c.contactProfileWake = make(chan struct{}, 1)
	c.contactAvatars = make(map[string]contactAvatarUpdate)
	c.contactAvatarWake = make(chan struct{}, 1)
	c.matrixProfiles = make(map[id.UserID]*matrixProfileState)
	c.profileJobs = make(map[id.UserID]*ownAvatarEvent)
	c.profileAvatarWake = make(chan struct{}, 1)
	c.directRepairWake = make(chan struct{}, 1)
	c.matrixPresence = make(map[id.UserID]presence.MatrixState)
	c.matrixPresenceRooms = make(map[id.UserID]id.RoomID)
	c.matrixPresenceWake = make(chan struct{}, 1)
	c.matrixPresenceInterval = defaultMatrixPresencePollInterval
	c.decisions = newDecisionManager(c)
	c.installManagementRoomBot()
	c.registerMatrixLifecycleObservers()
	c.registerMatrixPresenceObserver()
	c.registerMatrixProfileObserver()
	if proc, ok := bridge.Commands.(*commands.Processor); ok {
		c.registerCommands(proc)
	}
}

func (c *Connector) Start(ctx context.Context) error {
	c.InstallCommandHooks()
	box, err := security.LoadKey(c.Config.EncryptionKeyFile)
	if err != nil {
		return fmt.Errorf("load XMPP credential encryption key: %w", err)
	}
	c.box = box
	omemoBox, err := c.box.Derive("omemo-v1")
	if err != nil {
		return fmt.Errorf("derive OMEMO encryption key: %w", err)
	}
	c.omemoBox = omemoBox
	c.fetcher = media.NewFetcher(media.FetchPolicy{
		AllowHTTP: c.Config.AllowHTTPAttachments,
		MaxBytes:  media.DefaultMaxFileSize,
		Timeout:   30 * time.Second,
	})
	if err := c.Store.Upgrade(ctx); err != nil {
		return fmt.Errorf("upgrade XMPP connector schema: %w", err)
	}
	c.ensureNetworkIcon(ctx)
	go c.lifecycleLoop(ctx)
	go c.rosterPresenceLoop(ctx)
	go c.contactProfileLoop(ctx)
	go c.matrixPresenceLoop(ctx)
	go c.contactAvatarLoop(ctx)
	go c.profileAvatarLoop(ctx)
	go c.directRepairLoop(ctx)
	if c.br != nil {
		for _, login := range c.br.GetAllCachedUserLogins() {
			if login != nil && login.User != nil {
				c.queueMatrixProfileSync(login.User.MXID)
			}
		}
	}
	if cleaner, ok := any(c.Store).(reliability.ExpiredCleanup); ok {
		go c.maintenanceLoop(ctx, cleaner)
	}
	return nil
}

const blockedExpiryInterval = time.Minute

// expireBlockedMessages notifies users and discards held messages whose OMEMO
// decision window elapsed. It returns the number of expired messages.
func (c *Connector) expireBlockedMessages(ctx context.Context, now time.Time) int {
	if c.br == nil || c.Store == nil {
		return 0
	}
	expired := 0
	for _, login := range c.br.GetAllCachedUserLogins() {
		if login == nil || login.User == nil {
			continue
		}
		client, ok := login.Client.(*XMPPClient)
		if !ok || client == nil || client.getEngine() == nil || client.purging.Load() {
			continue
		}
		count, err := client.expireBlockedMessages(ctx, now, true)
		if err != nil {
			c.br.Log.Warn().Err(err).Str("login_id", string(login.ID)).Msg("Failed to expire held XMPP messages")
			continue
		}
		expired += count
	}
	if expired > 0 {
		c.br.Log.Info().Int("expired_messages", expired).Msg("Expired held XMPP messages awaiting OMEMO approval")
	}
	return expired
}

func (c *Connector) maintenanceLoop(ctx context.Context, cleaner reliability.ExpiredCleanup) {
	runCleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := cleaner.CleanupExpired(cleanupCtx, time.Now().UTC()); err != nil && ctx.Err() == nil {
			c.br.Log.Warn().Err(err).Msg("Failed to clean expired XMPP connector data")
		}
	}
	runBlockedExpiry := func() {
		expiryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		c.expireBlockedMessages(expiryCtx, time.Now().UTC())
	}
	runBlockedExpiry()
	// Defer the first full cleanup briefly: bridgev2 starts connectors before
	// loading logins, and Connect/expiry must get a chance to notify users about
	// messages whose 2-hour approval window elapsed while the process was down.
	cleanupRan := false
	blockedTicker := time.NewTicker(blockedExpiryInterval)
	defer blockedTicker.Stop()
	cleanupTicker := time.NewTicker(reliability.MaintenanceInterval)
	defer cleanupTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-blockedTicker.C:
			runBlockedExpiry()
			if !cleanupRan {
				runCleanup()
				cleanupRan = true
			}
		case <-cleanupTicker.C:
			runBlockedExpiry()
			runCleanup()
			cleanupRan = true
		}
	}
}

func (c *Connector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:          "XMPP",
		NetworkURL:           "https://xmpp.org",
		NetworkIcon:          c.networkIcon.get(),
		NetworkID:            "xmpp",
		BeeperBridgeType:     "github.com/mautrix-xmpp/mautrix-xmpp",
		DefaultPort:          29346,
		DefaultCommandPrefix: "!xmpp",
	}
}

func (c *Connector) GetConfig() (example string, data any, upgrader up.Upgrader) {
	return ExampleConfig, &c.Config, up.SimpleUpgrader(upgradeConfig)
}

func upgradeConfig(helper up.Helper) {
	helper.Copy(up.Str, "encryption_key_file")
	helper.Copy(up.Str, "language")
	helper.Copy(up.Str, "upload_service")
	helper.Copy(up.Bool, "allow_http_attachments")
	helper.Copy(up.Bool, "allow_real_jid")
	helper.Copy(up.Bool, "auto_receipts")
	helper.Copy(up.Str, "pending_timeout")
	helper.Copy(up.Str, "presence_show")
	helper.Copy(up.Str, "presence_status")
	helper.Copy(up.Int, "presence_priority")
	helper.Copy(up.Int, "backfill_count")
	helper.Copy(up.Bool, "sync_history")
	helper.Copy(up.Int, "sync_recent_users")
	helper.Copy(up.Int, "sync_initial_messages")
}

func (c *Connector) ValidateConfig() error {
	return c.Config.Validate()
}

func (c *Connector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{
		TypingRepeatInterval: 5 * time.Second,
		OutgoingMessageTimeouts: &bridgev2.OutgoingTimeoutConfig{
			CheckInterval: 5 * time.Second,
			NoAckTimeout:  c.Config.pendingTimeout() + 30*time.Second,
			NoAckMessage:  c.defaultText(i18n.KeyCapabilityAckTimeout, nil),
			NoEchoTimeout: 30 * time.Second,
			NoEchoMessage: c.defaultText(i18n.KeyCapabilityEchoTimeout, nil),
		},
		Provisioning: bridgev2.ProvisioningCapabilities{
			ResolveIdentifier: bridgev2.ResolveIdentifierCapabilities{
				CreateDM:       true,
				LookupUsername: true,
			},
		},
	}
}

func (c *Connector) GetBridgeInfoVersion() (info, capabilities int) {
	return 1, 1
}
