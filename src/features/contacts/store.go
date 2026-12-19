package contacts

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// Store persists contact records. Mutate runs the callback transactionally so
// an inbound roster push, a Matrix acceptance and a revocation retry cannot
// overwrite each other. A missing record is supplied as a new zero-value record
// with JID set.
type Store interface {
	MutateContact(ctx context.Context, account identity.JID, jid identity.JID, mutate func(*Record)) (*Record, error)
	GetContact(ctx context.Context, account identity.JID, jid identity.JID) (*Record, error)
	ListContacts(ctx context.Context, account identity.JID) ([]Record, error)
}
