// Package connector implements XMPP as a mautrix bridgev2 network connector.
// Matrix history, portals, users and appservice handling remain owned by
// bridgev2; this package supplies XMPP identity, login, conversion and runtime.
package connector

import (
	"context"
	"fmt"
	"time"

	up "go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/bridgev2"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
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

	decisions *decisionManager

	// Unused in production; tests replace these narrow seams to avoid network
	// access while exercising login state transitions.
	probeXMPPFunc func(context.Context, string, string) error
	connectLogin  func(*XMPPClient)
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
	c.registerMatrixLifecycleObservers()
	if proc, ok := bridge.Commands.(*commands.Processor); ok {
		proc.AddHandler(&commands.FullHandler{
			Name: "omemo",
			Func: c.commandOMEMO,
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Show or change per-account OMEMO state, devices and chat policy",
				Args:        "<status|enable|disable|devices|trust|verify|reject|reset|chat> [args]",
			},
		})
		proc.AddHandler(&commands.FullHandler{
			Name: "presence",
			Func: c.commandPresence,
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Show cached XMPP roster presence for a contact",
				Args:        "<contact bare JID> [account bare JID]",
			},
		})
	}
	c.decisions = newDecisionManager(c)
	if bridge.Commands != nil {
		bridge.Commands = &decisionCommandProcessor{inner: bridge.Commands, conn: c}
	}
}

func (c *Connector) Start(ctx context.Context) error {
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
	if cleaner, ok := any(c.Store).(reliability.ExpiredCleanup); ok {
		go c.maintenanceLoop(ctx, cleaner)
	}
	return nil
}

func (c *Connector) maintenanceLoop(ctx context.Context, cleaner reliability.ExpiredCleanup) {
	run := func() {
		cleanupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := cleaner.CleanupExpired(cleanupCtx, time.Now().UTC()); err != nil && ctx.Err() == nil {
			c.br.Log.Warn().Err(err).Msg("Failed to clean expired XMPP connector data")
		}
	}
	run()
	ticker := time.NewTicker(reliability.MaintenanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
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
			NoAckMessage:  "The XMPP server did not confirm the message in time.",
			NoEchoTimeout: 30 * time.Second,
			NoEchoMessage: "The XMPP server accepted the message, but no confirmation was received.",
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
