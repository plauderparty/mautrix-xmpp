// Package reliability implements the durable outbox, deduplication contract
// and retry policy used by the account runtime.
package reliability

import (
	"context"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// JobState is the durable lifecycle state of one outbox item.
type JobState string

// Terminal and in-flight outbox states. Sent, dead and abandoned jobs never
// become claimable again; blocked jobs are parked for a user decision.
const (
	JobQueued    JobState = "queued"
	JobSending   JobState = "sending"
	JobSent      JobState = "sent"
	JobDead      JobState = "dead"
	JobBlocked   JobState = "blocked"
	JobUncertain JobState = "uncertain"
	JobAbandoned JobState = "abandoned"
)

var (
	// ErrJobNotFound reports a missing outbox row.
	ErrJobNotFound = errors.New("outbox job not found")
	// ErrJobFinished reports an attempt to mutate a terminal outbox job.
	ErrJobFinished = errors.New("outbox job is already terminal")
)

// Job is one durable network send. Payload is opaque to this package so that
// the wire format can evolve independently of delivery bookkeeping. The
// DedupKey is stable across retries; ID must be derived from it.
type Job struct {
	ID          string       `json:"id"`
	Account     identity.JID `json:"account"`
	Kind        string       `json:"kind"`
	DedupKey    string       `json:"dedup_key"`
	Portal      string       `json:"portal,omitempty"`
	Payload     []byte       `json:"payload"`
	State       JobState     `json:"state"`
	Attempts    int          `json:"attempts"`
	NextAttempt time.Time    `json:"next_attempt"`
	LeaseUntil  time.Time    `json:"lease_until,omitempty"`
	// RequeuedAt records when a parked job was released by a user decision.
	// The outbound expiry window restarts from this time so an approval that
	// arrives after the initial pending timeout still sends.
	RequeuedAt time.Time `json:"requeued_at,omitempty"`
	LastError  string    `json:"last_error,omitempty"`
	Receipt    string    `json:"receipt,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Validate checks the required fields of a newly queued job before enqueue.
func (j Job) Validate() error {
	if j.ID == "" || j.Account.IsZero() || j.DedupKey == "" {
		return errors.New("outbox job requires id, account and dedup key")
	}
	if j.State != JobQueued {
		return errors.New("new outbox jobs must be queued")
	}
	return nil
}

// ClaimDuration is how long one worker owns a job before a crashed worker's
// claim can be recovered. It must exceed normal network send timeouts.
const ClaimDuration = 2 * time.Minute

// Outbox is implemented by the in-memory store and the persistent SQL store.
// ClaimDue must be atomic: two workers must never claim the same job.
type Outbox interface {
	// Enqueue inserts a queued job. Inserting a job with an existing ID is a
	// no-op so that callers can safely retry a transaction.
	Enqueue(ctx context.Context, job Job) error
	// ClaimDue claims queued jobs whose NextAttempt is due and sending jobs
	// whose lease has expired. Claimed jobs count one attempt.
	ClaimDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]Job, error)
	// Complete marks the claimed attempt sent and records the protocol receipt.
	// Transitions are fenced by attempt so an expired worker cannot change a
	// job reclaimed by another worker.
	Complete(ctx context.Context, id string, attempt int, receipt string) error
	// Retry returns the claimed attempt to the queue for a later try.
	Retry(ctx context.Context, id string, attempt int, at time.Time, cause string) error
	// DeadLetter stops retrying a claimed attempt after a permanent failure.
	DeadLetter(ctx context.Context, id string, attempt int, cause string) error
	// Blocked parks a claimed attempt that needs an explicit user decision.
	// The payload is retained until RequeueBlocked or DiscardBlocked.
	Block(ctx context.Context, id string, attempt int, cause string) error
	// ListBlocked returns parked jobs for one portal in creation order.
	ListBlocked(ctx context.Context, account identity.JID, portal string) ([]Job, error)
	// RequeueBlocked makes a parked job claimable again, preserving its payload.
	RequeueBlocked(ctx context.Context, id string, at time.Time) error
	// DiscardBlocked terminates a parked job and clears its payload.
	DiscardBlocked(ctx context.Context, id string, cause string) error
	// MarkUncertain terminates a send whose stream outcome is unknown.
	MarkUncertain(ctx context.Context, id string, attempt int, cause string) error
	Get(ctx context.Context, id string) (Job, error)
}

// OutboxRecovery is implemented by stores that can quarantine work left by a
// previous process. Initial sends are never resumed after a restart because
// bridgev2 has no durable pending entry with which to link their result.
type OutboxRecovery interface {
	AbandonUnfinished(ctx context.Context, account identity.JID, cause string) ([]Job, error)
}

// EchoOutbox atomically persists a queued job and the bridge-origin marker
// that suppresses its XMPP echo. Callers must never observe one without the
// other: a stored job without a marker could be delivered while looking like
// an unrelated inbound message, and a failed marker must not leave a job that
// will still be sent after the caller reported failure.
type EchoOutbox interface {
	EnqueueWithEcho(ctx context.Context, job Job, account identity.JID, chat, originID string) error
}

// Deduper implements a two-phase inbound claim. The runtime claims an event's
// identifiers before exposing it to Matrix, commits after the Matrix queue
// accepted it, and releases the claim if enqueueing failed. Pending claims
// survive a crash and may be claimed again; committed claims never are.
type Deduper interface {
	Claim(ctx context.Context, keys []string, now time.Time) (first bool, err error)
	Commit(ctx context.Context, keys []string) error
	Release(ctx context.Context, keys []string) error
}

// EchoStore suppresses copies of messages the bridge itself sent. XMPP does
// not reflect a user's own message to the sending resource for direct chats,
// but MUC rooms reflect groupchat messages and servers may still replay a MAM
// copy. Bridge origin IDs are randomly generated, so a mark cannot collide
// with an unrelated user's chosen origin ID in practice.
type EchoStore interface {
	IsBridgeOrigin(ctx context.Context, account identity.JID, chat, originID string) (bool, error)
}

// Cursor is one durable named progress position, such as a MAM archive
// before/after token.
type Cursor struct {
	Scope string
	Value string
}

// CursorStore persists account-scoped progress positions.
type CursorStore interface {
	GetCursor(ctx context.Context, account identity.JID, scope string) (string, bool, error)
	SetCursor(ctx context.Context, account identity.JID, scope, value string) error
	ListCursors(ctx context.Context, account identity.JID) ([]Cursor, error)
}

// MUCSubscription is a room the account wants to remain joined to across
// reconnects and bridge restarts.
type MUCSubscription struct {
	Room identity.JID `json:"room"`
	Nick string       `json:"nick"`
}

// MUCStore persists desired room memberships. Joining a room is only durable
// when its subscription is stored; deleting it is how a user leaves.
type MUCStore interface {
	PutMUC(ctx context.Context, account identity.JID, sub MUCSubscription) error
	DeleteMUC(ctx context.Context, account identity.JID, room identity.JID) error
	ListMUCs(ctx context.Context, account identity.JID) ([]MUCSubscription, error)
}
