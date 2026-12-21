// Package decisions defines durable user-facing choices that must be answered
// before an affected action can proceed. It stores an opaque, kind-specific
// payload and common routing metadata; protocol and presentation policy stay
// with the owning subsystem and connector.
package decisions

import (
	"context"
	"encoding/json"
	"time"
)

const KindOMEMODevice = "omemo-device"

// Request is one unresolved choice about a concrete subject set. ID identifies
// that set, so repeating a prompt updates the same request instead of creating
// parallel choices. Scope groups requests that gate the same outbound action.
// Payload is interpreted only by the handler registered for Kind.
type Request struct {
	ID              string
	Owner           string
	Account         string
	Kind            string
	Scope           string
	Payload         json.RawMessage
	DirectPeer      string
	DestinationRoom string
	Presented       bool
	PromptEventID   string
	CreatedAt       time.Time
}

// Store persists pending requests across bridge restarts. Implementations must
// return requests in creation order so a room can present one choice at a time.
type Store interface {
	PutDecisionRequest(ctx context.Context, req Request) error
	// ReplaceDecisionRequest atomically changes an existing request's payload
	// and resets its presentation state while preserving its identity and
	// ordering. The request must already exist.
	ReplaceDecisionRequest(ctx context.Context, req Request) error
	DeleteDecisionRequest(ctx context.Context, id string) error
	ListDecisionRequestsForScope(ctx context.Context, owner, scope string) ([]Request, error)
	PresentedDecisionRequestInRoom(ctx context.Context, owner, room string) (*Request, error)
	NextDecisionRequestForRoom(ctx context.Context, owner, room string) (*Request, error)
	MarkDecisionRequestPresented(ctx context.Context, id, room, eventID string) error
	MoveDecisionRequest(ctx context.Context, id, room string) error
	DeleteDecisionRequestsForAccount(ctx context.Context, owner, account string) error
}
