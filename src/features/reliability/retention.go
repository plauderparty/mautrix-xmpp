package reliability

import (
	"context"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// Retention windows are deliberately conservative. Active delivery state is
// never deleted by age; these limits apply to abandoned, terminal or
// independently expiring data only. A message parked for an explicit user
// decision is deleted after BlockedMessageRetention so held content does not
// remain indefinitely.
const (
	InboxMaxAttempts          = 20
	InboxRetryMaxAge          = 24 * time.Hour
	InviteRetention           = 30 * 24 * time.Hour
	TerminalOutboxRetention   = 7 * 24 * time.Hour
	QueuedOutboxRetention     = 30 * 24 * time.Hour
	BlockedMessageRetention   = 2 * time.Hour
	StaleSendingRetention     = 24 * time.Hour
	UncommittedClaimRetention = 24 * time.Hour
	BridgeOriginRetention     = 30 * 24 * time.Hour
	MaintenanceInterval       = time.Hour
)

// ScopedDeduper records the account and portal that own each identifier so
// committed claims can be removed when that conversation is deleted. Stores
// without it still satisfy Deduper; lifecycle cleanup is then unavailable.
type ScopedDeduper interface {
	ClaimScoped(ctx context.Context, account identity.JID, portal string, keys []string, now time.Time) (first bool, err error)
	CommitScoped(ctx context.Context, account identity.JID, portal string, keys []string) error
}

// PortalCleanup removes all connector-owned state for one conversation.
type PortalCleanup interface {
	DeletePortalData(ctx context.Context, account identity.JID, portal string) error
}

// AccountCleanup removes all connector-owned state for one XMPP account.
type AccountCleanup interface {
	DeleteAccountData(ctx context.Context, account identity.JID) error
}

// ExpiredCleanup removes rows whose own expiry, terminal state or safety
// retention window has passed. It must not touch active queued work.
type ExpiredCleanup interface {
	CleanupExpired(ctx context.Context, now time.Time) error
}
