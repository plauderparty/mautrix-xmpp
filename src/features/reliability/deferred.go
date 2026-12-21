package reliability

import (
	"context"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// DeferredInboundItem is a live inbound message whose decoding depends on
// state that is not ready yet, such as OMEMO setup completing after a peer's
// encrypted message arrived. Payload is opaque to this package and is written
// by the engine before the XMPP stanza is acknowledged.
type DeferredInboundItem struct {
	ID        string
	Account   identity.JID
	Portal    string
	Payload   []byte
	CreatedAt time.Time
}

// Validate checks required fields of a deferred inbound item.
func (i DeferredInboundItem) Validate() error {
	if i.ID == "" || i.Account.IsZero() || i.Portal == "" || len(i.Payload) == 0 {
		return errors.New("deferred inbound item requires id, account, portal and payload")
	}
	return nil
}

// DeferredInboundStore keeps deferred inbound work durable across disconnects
// and restarts. Inserting the same ID is idempotent so a resumed stream cannot
// create duplicate rows.
type DeferredInboundStore interface {
	PutDeferredInbound(ctx context.Context, item DeferredInboundItem) (inserted bool, err error)
	ListDeferredInbound(ctx context.Context, account identity.JID, limit int) ([]DeferredInboundItem, error)
	DeleteDeferredInbound(ctx context.Context, id string) error
}
