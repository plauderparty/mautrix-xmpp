// Package engine runs one XMPP account. It owns the connection loop, the
// durable outbound worker, inbound two-phase deduplication and archive queries.
// It does not import Matrix or bridgev2.
package engine

import (
	"context"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/omemo"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/presence"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
)

// Connection and Dialer are aliases of the transport boundary package so the
// engine and transport do not depend on each other.
type Connection = xmppconn.Connection
type Dialer = xmppconn.Dialer

// Sink hands accepted events to the Matrix side. HandleEvent must durably
// enqueue the event before returning; returning an error releases the inbound
// claim and allows a later copy or reconnect to retry.
type Sink interface {
	HandleEvent(ctx context.Context, event *messaging.Event) error
}

// TypingSink optionally receives ephemeral XEP-0085 updates. It must not
// create portals for unknown senders and must not perform blocking I/O.
type TypingSink interface {
	HandleTyping(ctx context.Context, event *messaging.Event) error
}

// GroupSink is optionally implemented by a Sink to receive MUC occupancy
// changes after the bridge's own join was confirmed.
type GroupSink interface {
	HandleGroupPresence(ctx context.Context, presence *groups.Presence) error
}

// SubjectSink is optionally implemented by a Sink to receive MUC subject
// changes (which become Matrix room name/topic updates).
type SubjectSink interface {
	HandleMUCSubject(ctx context.Context, room identity.JID, subject string) error
}

// NameSink receives the room's configured name, which is distinct from its
// subject. Matrix room identity never depends on either value.
type NameSink interface {
	HandleMUCRoomName(ctx context.Context, room identity.JID, name string) error
}

// AvatarSink receives a verified room avatar change. An empty data slice with
// remove=true means the room no longer advertises an avatar.
type AvatarSink interface {
	HandleMUCAvatar(ctx context.Context, room identity.JID, data []byte, mimeType string, remove bool) error
}

// UserAvatarSink receives a verified user avatar change or removal. JID is a
// bare JID; account own-avatar changes are reported with the account JID. Data
// is nil when remove is true. Implementations must queue their work and return
// promptly because callbacks may run off the account receive loop.
type UserAvatarSink interface {
	HandleUserAvatar(ctx context.Context, jid identity.JID, data []byte, mimeType string, remove bool) error
}

// RosterPresenceSink is optionally implemented by a Sink to receive changes to
// aggregated XMPP roster contact availability. A summary with Known=false means
// the contact is no longer tracked (removed, blocked or reset). Implementations
// must queue their work and return promptly; callbacks run on the receive loop
// and must not perform blocking network I/O.
type RosterPresenceSink interface {
	HandleRosterPresence(ctx context.Context, jid identity.JID, summary presence.Summary) error
}

// StateSink is optionally implemented by a Sink to receive connection status.
type StateSink interface {
	HandleConnectionState(ctx context.Context, state State, err error)
}

// BlocklistSink is optionally implemented by a Sink to update Matrix portal
// block state and notify the user after one or more block-list entry changes.
// Implementations must queue their work and return promptly; callbacks run
// from the account's serialized block-state notification path and receive
// batches in mutation order.
type BlocklistSink interface {
	HandleBlocklistChanges(ctx context.Context, changes []BlockChange) error
}

// ContactSink is optionally implemented by a Sink to react when the server
// removes a previously accepted roster contact outside the bridge.
type ContactSink interface {
	HandleContactRemoved(ctx context.Context, jid identity.JID) error
}

// ContactNameSink is optionally implemented by a Sink to receive changes to a
// contact's display-name hints. RosterName is the name assigned in the XMPP
// roster and AdvertisedNick is the contact's last XEP-0172 nickname. Both are
// display text only and are empty when unknown. Implementations must queue
// Matrix work and return promptly because callbacks may run on the receive
// loop.
type ContactNameSink interface {
	HandleContactName(ctx context.Context, jid identity.JID, rosterName, advertisedNick string) error
}

// ContactProfileSink extends ContactNameSink with the contact's latest
// advertised profile status. Implementations must queue Matrix work and return
// promptly; callbacks may run on the receive loop.
type ContactProfileSink interface {
	HandleContactProfile(ctx context.Context, jid identity.JID, rosterName, advertisedNick, advertisedStatus string) error
}

// ContactRequestSink is optionally implemented by a Sink to present a new
// inbound XMPP subscription request to the user for approval.
type ContactRequestSink interface {
	HandleContactSubscriptionRequest(ctx context.Context, account, jid identity.JID) error
}

// Send failures use stable sentinel errors so the Matrix connector can choose
// simple user-facing wording without inspecting protocol-specific error text.
var (
	ErrRecipientBlocked        = errors.New("recipient is blocked")
	ErrOMEMOSetupPending       = errors.New("OMEMO setup is still pending")
	ErrOMEMONotActive          = errors.New("OMEMO is not active for this account")
	ErrOMEMONoDevices          = errors.New("OMEMO has no usable recipient devices")
	ErrOMEMOUnsupportedContent = errors.New("this content cannot be protected with OMEMO")
	ErrRoomNotJoined           = errors.New("the room containing this conversation is no longer joined")
	ErrRoomOccupantGone        = errors.New("the room occupant is no longer present")
	ErrMessageExpired          = errors.New("message expired before it could be sent")
)

// SendFailureKind categorizes a terminal outbound failure for presentation.
type SendFailureKind string

const (
	SendFailureUnknown             SendFailureKind = "unknown"
	SendFailureBlocked             SendFailureKind = "blocked"
	SendFailureOMEMOTrust          SendFailureKind = "omemo_trust"
	SendFailureOMEMOIdentity       SendFailureKind = "omemo_identity"
	SendFailureOMEMOUnavailable    SendFailureKind = "omemo_unavailable"
	SendFailureOMEMONoDevices      SendFailureKind = "omemo_no_devices"
	SendFailureOMEMOUnsupported    SendFailureKind = "omemo_unsupported"
	SendFailureRoomUnavailable     SendFailureKind = "room_unavailable"
	SendFailureOccupantUnavailable SendFailureKind = "occupant_unavailable"
	SendFailureExpired             SendFailureKind = "expired"
)

// ClassifySendFailure maps a send error to a stable presentation category.
func ClassifySendFailure(err error) SendFailureKind {
	switch {
	case err == nil:
		return SendFailureUnknown
	case errors.Is(err, ErrRecipientBlocked):
		return SendFailureBlocked
	case errors.Is(err, ErrOMEMOUnsupportedContent):
		return SendFailureOMEMOUnsupported
	case errors.Is(err, omemo.ErrUntrusted):
		return SendFailureOMEMOTrust
	case errors.Is(err, omemo.ErrIdentityChanged):
		return SendFailureOMEMOIdentity
	case errors.Is(err, ErrOMEMONoDevices):
		return SendFailureOMEMONoDevices
	case errors.Is(err, ErrOMEMONotActive), errors.Is(err, ErrOMEMOSetupPending):
		return SendFailureOMEMOUnavailable
	case errors.Is(err, ErrRoomNotJoined):
		return SendFailureRoomUnavailable
	case errors.Is(err, ErrRoomOccupantGone):
		return SendFailureOccupantUnavailable
	case errors.Is(err, ErrMessageExpired):
		return SendFailureExpired
	default:
		return SendFailureUnknown
	}
}

// ResultSink is optionally implemented by a Sink to receive the final outcome
// of a send. It is called exactly once for sent, dead, uncertain and abandoned
// jobs, from a single engine worker rather than a goroutine per message.
type ResultSink interface {
	HandleSendResult(ctx context.Context, jobID string, event *messaging.Event, state reliability.JobState, err error)
}

// EchoRefAliaser is optionally implemented by stores that can add stanza-ID
// aliases for a suppressed bridge-origin echo. The existing bridge message
// reference is copied to server-issued identifiers so receipts and read
// markers citing those identifiers still resolve.
type EchoRefAliaser interface {
	AliasBridgeOriginRefs(ctx context.Context, account identity.JID, chat, originID string, aliases []string) error
}

// EchoSink is optionally implemented by a Sink to receive the identifiers
// observed on a suppressed echo of a bridge-sent message. Implementations must
// queue their work and return promptly because this runs on the receive loop.
type EchoSink interface {
	HandleSuppressedEcho(ctx context.Context, event *messaging.Event)
}

// Store is the complete persistence contract used by the account runtime.
type Store interface {
	reliability.Outbox
	reliability.EchoOutbox
	reliability.Deduper
	reliability.EchoStore
	reliability.MUCStore
	reliability.CursorStore
	reliability.InboxStore
	blocking.Store
}

// BlockChange describes one persisted XMPP block-list entry change. Source
// identifies whether it came from a Matrix action, a server push or reconnect
// reconciliation.
type BlockChange struct {
	JID     identity.JID
	Blocked bool
	Source  string
}

const (
	BlockSourceMatrix    = "matrix"
	BlockSourcePush      = "server_push"
	BlockSourceReconcile = "reconcile"
)

// OMEMOStore persists encrypted OMEMO account state, prepared outbound
// stanzas, per-chat encryption policy and disable notices. It is optional so
// minimal test stores remain usable without OMEMO.
type OMEMOStore interface {
	LoadOMEMOAccount(ctx context.Context, account identity.JID) (*omemo.StoredAccount, error)
	CreateOMEMOAccount(ctx context.Context, rec omemo.StoredAccount) (uint64, error)
	SaveOMEMOAccount(ctx context.Context, rec omemo.StoredAccount, expected uint64) (uint64, error)
	SaveOMEMOAccountWithPrepared(ctx context.Context, rec omemo.StoredAccount, expected uint64, jobID string, payload []byte) (uint64, error)
	SaveOMEMOAccountWithInbox(ctx context.Context, rec omemo.StoredAccount, expected uint64, item reliability.InboxItem) (uint64, bool, error)
	LoadOMEMOPrepared(ctx context.Context, jobID string) ([]byte, error)
	DeleteOMEMOPrepared(ctx context.Context, jobID string) error
	SetOMEMONoticeState(ctx context.Context, account identity.JID, generation uint64, state string) error
	SetOMEMOChatMode(ctx context.Context, account identity.JID, chat, mode string) error
	GetOMEMOChatMode(ctx context.Context, account identity.JID, chat string) (string, error)
}

// OMEMOSink receives automatic-disable notifications for delivery to the
// Matrix user who owns the account. A sink error leaves the notice pending.
type OMEMOSink interface {
	HandleOMEMODisabled(ctx context.Context, account identity.JID, record *omemo.StoredAccount) error
}

// OMEMOChatSink receives a notification when OMEMO becomes active for a direct
// chat. Implementations must queue their work and return promptly; callbacks
// run from inbound handling and must not block the receive loop.
type OMEMOChatSink interface {
	HandleOMEMOChatEnabled(ctx context.Context, account identity.JID, chat messaging.Chat) error
}

// CapabilityStore optionally persists discovered entity capabilities. It is
// optional so minimal test stores and older implementations remain valid.
type CapabilityStore interface {
	SaveCapabilities(ctx context.Context, account identity.JID, set capabilities.Set) error
	LoadCapabilities(ctx context.Context, account identity.JID) ([]capabilities.Set, error)
}

type State string

const (
	StateConnecting     State = "connecting"
	StateConnected      State = "connected"
	StateDisconnected   State = "disconnected"
	StateBadCredentials State = "bad_credentials"
)

// Config contains per-account runtime policy. Zero durations receive safe
// defaults in New.
type Config struct {
	Account identity.JID
	// Presence is the baseline available presence configured for the account.
	// Initial transport presence uses it, and dynamic own-presence updates
	// override it when different.
	Presence     presence.Options
	AllowRealJID bool
	AllowHTTP    bool
	AutoReceipts bool
	// InviteBox encrypts room passwords before an invitation enters the
	// durable inbound spool. A nil box drops passwords rather than storing them.
	InviteBox *security.Box
	// OMEMOBox seals OMEMO private state at rest. A nil box disables OMEMO
	// because private keys must never be stored unsealed.
	OMEMOBox *security.Box
	// UploadService optionally pins the XEP-0363 component JID. Empty performs
	// disco#items/disco#info discovery on the account's server domain.
	UploadService string
	// AllowPrivateHTTP permits upload/download endpoints on private addresses.
	// It exists for tests and explicitly trusted private deployments.
	AllowPrivateHTTP bool
	Reconnect        reliability.BackoffConfig
	ConnectTimeout   time.Duration
	StableSession    time.Duration
	OutboundTimeout  time.Duration
	ClaimInterval    time.Duration
	// MaxConcurrentSends bounds how many outbox jobs may be prepared and sent
	// concurrently for this account. Zero uses the default. Per-portal order
	// is still enforced by the outbox claim; this limit only bounds independent
	// portals and prevents burst traffic from creating unbounded waiting work.
	MaxConcurrentSends int
	// OMEMODeviceCacheTTL bounds how long outbound sends reuse a cached PEP
	// device list before refreshing it. Zero uses the default.
	OMEMODeviceCacheTTL time.Duration
	MAMPageSize         int
	// HistorySync enables automatic recent-conversation discovery and
	// account-archive catch-up. The Connector defaults this to true.
	HistorySync            bool
	HistoryRecentUsers     int
	HistoryInitialMessages int
	HistoryScanInterval    time.Duration
	Now                    func() time.Time
	RandomFloat            func() float64
}

// FetchResult is the result of one MAM page. The messages from the page were
// already passed to Sink before FetchMAM returned.
type FetchResult struct {
	First    string
	Last     string
	Count    int
	Complete bool
}
