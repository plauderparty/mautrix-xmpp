package reliability

import (
	"context"
	"errors"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// InboxItem is a decoded inbound event that is durable before its XMPP stanza
// is acknowledged. Payload is the serialized protocol-neutral event.
type InboxItem struct {
	ID          string
	Account     identity.JID
	Portal      string
	Payload     []byte
	Attempts    int
	NextAttempt time.Time
	CreatedAt   time.Time
	LastError   string
}

// Validate checks required fields of a durable inbound item.
func (i InboxItem) Validate() error {
	if i.ID == "" || i.Account.IsZero() || i.Portal == "" || len(i.Payload) == 0 {
		return errors.New("inbox item requires id, account, portal and payload")
	}
	return nil
}

// InboxStore keeps accepted inbound work across disconnects and process
// restarts. Inserting the same ID is idempotent so a resumed stream cannot
// create duplicate rows.
type InboxStore interface {
	PutInbox(ctx context.Context, item InboxItem) (inserted bool, err error)
	ListInboxDue(ctx context.Context, account identity.JID, now time.Time, limit int) ([]InboxItem, error)
	RetryInbox(ctx context.Context, id string, at time.Time, cause string) error
	DeleteInbox(ctx context.Context, id string) error
}
