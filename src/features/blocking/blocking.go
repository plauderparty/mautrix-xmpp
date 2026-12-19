// Package blocking defines the durable per-account block list model. Blocking
// is enforced locally by the bridge and optionally synchronized to the XMPP
// server with XEP-0191. Dirty entries represent desired local state that has
// not yet been confirmed by the server and are retried after reconnecting.
package blocking

import (
	"context"
	"errors"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// Entry is one block-list record. A record with Blocked=false is a pending
// unblock tombstone that must be synchronized with the server before it can
// be removed. Clean blocked entries are synchronized state; local-only servers
// may keep dirty entries indefinitely.
type Entry struct {
	JID     identity.JID
	Blocked bool
	Dirty   bool
}

// Validate rejects malformed persistent state. Domain, bare and full JIDs are
// all valid XEP-0191 entries; an unblocked entry must still be dirty because
// clean unblocked records are deleted after synchronization.
func (e Entry) Validate() error {
	if e.JID.IsZero() {
		return errors.New("block entry requires a JID")
	}
	if !e.Blocked && !e.Dirty {
		return errors.New("clean unblocked block entry must be deleted")
	}
	return nil
}

// Store persists per-account block-list entries. Listing returns only the
// requested account's rows. Put replaces the row for (account, JID) and Delete
// removes it idempotently.
type Store interface {
	ListBlockStates(ctx context.Context, account identity.JID) ([]Entry, error)
	PutBlockState(ctx context.Context, account identity.JID, entry Entry) error
	DeleteBlockState(ctx context.Context, account identity.JID, jid identity.JID) error
}
