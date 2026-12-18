// Package engine runs one XMPP account. It owns the connection loop, the
// durable outbound worker, inbound two-phase deduplication and archive queries.
// It does not import Matrix or bridgev2.
package engine

import (
	"context"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/groups"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

// Connection is one authenticated XMPP session. Next blocks until the next
// top-level stanza and must unblock when ctx is cancelled or the stream dies.
// Send and Next may be called concurrently but only one Next reader may exist.
type Connection interface {
	Send(ctx context.Context, stanza *xmppwire.Element) error
	Next(ctx context.Context) (*xmppwire.Element, error)
	Close() error
}

// Dialer establishes a fresh authenticated session for an account. It must
// perform TLS and SASL before returning. Reconnection is the engine's job.
type Dialer interface {
	Dial(ctx context.Context, account identity.JID) (Connection, error)
}

// Sink hands accepted events to the Matrix side. HandleEvent must durably
// enqueue the event before returning; returning an error releases the inbound
// claim and allows a later copy or reconnect to retry.
type Sink interface {
	HandleEvent(ctx context.Context, event *messaging.Event) error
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

// StateSink is optionally implemented by a Sink to receive connection status.
type StateSink interface {
	HandleConnectionState(ctx context.Context, state State, err error)
}

// Store is the complete persistence contract used by the account runtime.
type Store interface {
	reliability.Outbox
	reliability.Deduper
	reliability.EchoStore
	reliability.MUCStore
	reliability.CursorStore
}

type State string

const (
	StateConnecting   State = "connecting"
	StateConnected    State = "connected"
	StateDisconnected State = "disconnected"
)

// Config contains per-account runtime policy. Zero durations receive safe
// defaults in New.
type Config struct {
	Account      identity.JID
	AllowRealJID bool
	AllowHTTP    bool
	AutoReceipts bool
	// UploadService optionally pins the XEP-0363 component JID. Empty performs
	// disco#items/disco#info discovery on the account's server domain.
	UploadService string
	// AllowPrivateHTTP permits upload/download endpoints on private addresses.
	// It exists for tests and explicitly trusted private deployments.
	AllowPrivateHTTP bool
	Reconnect        reliability.BackoffConfig
	ClaimInterval    time.Duration
	MAMPageSize      int
	Now              func() time.Time
	RandomFloat      func() float64
}

// FetchResult is the result of one MAM page. The messages from the page were
// already passed to Sink before FetchMAM returned.
type FetchResult struct {
	First    string
	Last     string
	Count    int
	Complete bool
}
