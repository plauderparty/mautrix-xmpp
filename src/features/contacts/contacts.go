// Package contacts defines the per-account XMPP contact and subscription state.
// It is independent of both the XMPP transport and the Matrix connector so the
// consent rules can be tested without a network or database.
package contacts

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

// Record is the bridge's desired relationship with one bare JID together with
// the subscription state last confirmed by the server.
//
// Accepted is the local consent rule used for message requests and incoming
// subscription requests. The Needs* fields are durable desired operations that
// are retried after reconnecting. Server truth is kept separately so a roster
// push cannot overwrite an explicit local removal before it is revoked.
type Record struct {
	JID identity.JID
	// Exists reports whether this record was already stored. It is populated
	// by Store.MutateContact and is never persisted.
	Exists bool

	Accepted  bool
	PendingIn bool

	NeedsAccept    bool
	NeedsSubscribe bool
	NeedsRevoke    bool

	SubscribedTo     bool
	SubscribedFrom   bool
	SubscribePending bool

	// RosterName is the name the account owner assigned to the contact in
	// the XMPP roster. AdvertisedNick is the last nickname the contact
	// advertised about themself with XEP-0172. AdvertisedStatus is the last
	// profile status advertised through presence/vCard. All are display hints.
	RosterName       string
	AdvertisedNick   string
	AdvertisedStatus string
}

// Validate rejects malformed persistent records.
func (r Record) Validate() error {
	if r.JID.IsZero() || r.JID.Domain == "" || !r.JID.IsBare() {
		return errors.New("contact requires a bare JID")
	}
	if r.NeedsAccept && !r.Accepted {
		return errors.New("unaccepted contact cannot have a pending subscription acceptance")
	}
	if r.NeedsSubscribe && !r.Accepted {
		return errors.New("unaccepted contact cannot have a pending subscription request")
	}
	if r.Accepted && r.PendingIn {
		return errors.New("accepted contact cannot have a pending inbound subscription")
	}
	if !isNormalizedDisplayName(r.RosterName) || !isNormalizedDisplayName(r.AdvertisedNick) || !isNormalizedDisplayName(r.AdvertisedStatus) {
		return errors.New("contact display name is not normalized")
	}
	return nil
}

// MaxDisplayNameBytes bounds roster names and advertised nicknames. These are
// untrusted display text, so they are kept short and single-line before being
// persisted or used as a Matrix room name.
const MaxDisplayNameBytes = 256

// NormalizeDisplayName converts untrusted roster or presence text into a
// bounded, single-line display name. It replaces control characters with
// spaces, collapses whitespace and truncates on a UTF-8 boundary.
func NormalizeDisplayName(raw string) string {
	clean := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, raw)
	clean = strings.Join(strings.Fields(clean), " ")
	for len(clean) > MaxDisplayNameBytes {
		_, size := utf8.DecodeLastRuneInString(clean)
		clean = clean[:len(clean)-size]
	}
	return strings.TrimSpace(clean)
}

func isNormalizedDisplayName(name string) bool {
	return len(name) <= MaxDisplayNameBytes && NormalizeDisplayName(name) == name
}

// SetRosterName stores a normalized roster name. An empty value clears it.
func (r *Record) SetRosterName(name string) {
	r.RosterName = NormalizeDisplayName(name)
}

// SetAdvertisedNick stores a normalized XEP-0172 nickname. An empty value
// clears it.
func (r *Record) SetAdvertisedNick(nick string) {
	r.AdvertisedNick = NormalizeDisplayName(nick)
}

// SetAdvertisedStatus stores a normalized, single-line profile status hint.
// An empty value clears it.
func (r *Record) SetAdvertisedStatus(status string) {
	r.AdvertisedStatus = NormalizeDisplayName(status)
}

// NewFromRoster creates a record for a contact that already exists on the
// server roster. Existing contacts count as accepted: the user put them there,
// possibly before using the bridge.
func NewFromRoster(jid identity.JID) Record {
	return Record{JID: jid.Bare(), Accepted: true}
}

// IncomingSubscribe records a subscription request. An accepted contact is
// approved immediately. A removed or unknown contact stays pending until the
// user accepts a message request or starts a chat.
func (r *Record) IncomingSubscribe() {
	r.JID = r.JID.Bare()
	if r.Accepted {
		r.NeedsAccept = true
		return
	}
	r.PendingIn = true
}

// Accept grants consent, approves a pending subscription request and ensures
// that the bridge is subscribed to the contact.
func (r *Record) Accept() {
	r.JID = r.JID.Bare()
	wasPending := r.PendingIn
	r.Accepted = true
	r.PendingIn = false
	if wasPending {
		r.NeedsAccept = true
	}
	if r.NeedsRevoke || (!r.SubscribedTo && !r.SubscribePending) {
		r.NeedsSubscribe = true
	}
}

// Remove withdraws consent and schedules both directions of the subscription
// to be revoked and the roster item to be removed. It intentionally retains
// NeedsRevoke until the server confirms the operation.
func (r *Record) Remove() {
	r.JID = r.JID.Bare()
	r.Accepted = false
	r.PendingIn = false
	r.NeedsAccept = false
	r.NeedsSubscribe = false
	r.NeedsRevoke = true
	r.RosterName = ""
	r.AdvertisedNick = ""
	r.AdvertisedStatus = ""
}

// AppliedSubscription processes a presence stanza that confirms a change to
// one direction of the subscription.
func (r *Record) AppliedSubscription(kind string) {
	switch kind {
	case "subscribed":
		r.SubscribedTo = true
		r.SubscribePending = false
		r.NeedsSubscribe = false
	case "subscribe":
		r.IncomingSubscribe()
	case "unsubscribe":
		// The contact cancels its subscription to the user's presence.
		r.SubscribedFrom = false
		r.PendingIn = false
		r.NeedsAccept = false
	case "unsubscribed":
		// The contact denies or cancels the user's subscription to its presence.
		r.SubscribedTo = false
		r.SubscribePending = false
	}
}

// AppliedRosterItem merges one server roster item. A roster item cannot undo an
// explicit removal that is still being synchronized, but server subscription
// flags still update so the retry can choose the correct stanzas.
func (r *Record) AppliedRosterItem(subscription, ask string, exists bool) {
	if !exists || subscription == "remove" {
		r.SubscribedTo = false
		r.SubscribedFrom = false
		r.SubscribePending = false
		r.RosterName = ""
		r.AdvertisedNick = ""
		r.AdvertisedStatus = ""
		if !r.NeedsRevoke {
			r.Accepted = false
			r.PendingIn = false
			r.NeedsAccept = false
			r.NeedsSubscribe = false
		}
		return
	}
	r.SubscribedTo = subscription == "to" || subscription == "both"
	r.SubscribedFrom = subscription == "from" || subscription == "both"
	r.SubscribePending = ask == "subscribe"
	if r.SubscribedTo {
		r.NeedsSubscribe = false
	}
	if r.SubscribedFrom {
		r.NeedsAccept = false
	}
	if !r.NeedsRevoke {
		r.Accepted = true
		r.PendingIn = false
	}
}

// Revoked clears server expectations after the revocation was accepted by the
// server. A newer Accept may already have queued new operations; those are
// deliberately left intact.
func (r *Record) Revoked() {
	r.NeedsRevoke = false
	r.SubscribedTo = false
	r.SubscribedFrom = false
	r.SubscribePending = false
}
