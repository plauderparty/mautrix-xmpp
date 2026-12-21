// Package roster encodes and decodes RFC 6121 roster and subscription stanzas.
// Policy and durable operations live in contacts and the account engine.
package roster

import (
	"errors"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	wire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// NSRoster is the RFC 6121 roster namespace.
const NSRoster = "jabber:iq:roster"

// RosterItem is one item from a roster result or roster push.
type RosterItem struct {
	JID          identity.JID
	Subscription string
	Ask          string
	Name         string
}

// BuildRosterGet requests the complete roster.
func BuildRosterGet(id string) *wire.Element {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "get").SetAttr("id", id)
	iq.Add(wire.New(NSRoster, "query"))
	return iq
}

// BuildRosterSet adds or updates a roster item. The server owns the resulting
// subscription state, so this stanza deliberately sets no subscription attrs.
func BuildRosterSet(id string, jid identity.JID) *wire.Element {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	query := wire.New(NSRoster, "query")
	query.Add(wire.New(NSRoster, "item").SetAttr("jid", jid.Bare().String()))
	iq.Add(query)
	return iq
}

// BuildRosterRemove asks the server to remove the item and its subscriptions.
func BuildRosterRemove(id string, jid identity.JID) *wire.Element {
	iq := wire.New(wire.NSClient, "iq").SetAttr("type", "set").SetAttr("id", id)
	query := wire.New(NSRoster, "query")
	query.Add(wire.New(NSRoster, "item").SetAttr("jid", jid.Bare().String()).SetAttr("subscription", "remove"))
	iq.Add(query)
	return iq
}

// BuildPresenceSubscription builds one of the four RFC 6121 subscription
// presences. When supplied, id is included for tracking as required for
// approval/denial correlation.
func BuildPresenceSubscription(jid identity.JID, kind string, id ...string) *wire.Element {
	out := wire.New(wire.NSClient, "presence").SetAttr("to", jid.Bare().String()).SetAttr("type", kind)
	if len(id) > 0 && id[0] != "" {
		out.SetAttr("id", id[0])
	}
	return out
}

// DecodeRoster parses a roster query or push. It requires the roster namespace
// so an extension named "query" cannot be mistaken for the contact list.
func DecodeRoster(element *wire.Element) ([]RosterItem, error) {
	if element == nil {
		return nil, errors.New("nil roster element")
	}
	query := element.Child(NSRoster, "query")
	if query == nil {
		return nil, errors.New("element has no roster query")
	}
	var items []RosterItem
	for _, raw := range query.ChildrenNamed(NSRoster, "item") {
		parsed, err := identity.ParseJID(raw.Attr("jid"))
		if err != nil || !parsed.IsBare() {
			return nil, errors.New("roster item has an invalid or non-bare JID")
		}
		sub := raw.Attr("subscription")
		switch sub {
		case "", "none", "to", "from", "both", "remove":
		default:
			return nil, errors.New("roster item has an unknown subscription state")
		}
		ask := raw.Attr("ask")
		if ask != "" && ask != "subscribe" {
			return nil, errors.New("roster item has an unknown ask state")
		}
		items = append(items, RosterItem{
			JID: parsed, Subscription: sub, Ask: ask, Name: raw.Attr("name"),
		})
	}
	return items, nil
}

// DecodeSubscriptionPresence returns the peer and subscription type for one of
// the four presence subscription stanzas. Malformed senders and other presence
// types are ignored; callers apply block and consent policy.
func DecodeSubscriptionPresence(element *wire.Element) (identity.JID, string, bool) {
	if element == nil || element.Name.Local != "presence" {
		return identity.JID{}, "", false
	}
	kind := element.Attr("type")
	switch kind {
	case "subscribe", "subscribed", "unsubscribe", "unsubscribed":
	default:
		return identity.JID{}, "", false
	}
	raw := element.Attr("from")
	if raw == "" {
		return identity.JID{}, "", false
	}
	from, err := identity.ParseJID(raw)
	if err != nil || from.Domain == "" {
		return identity.JID{}, "", false
	}
	return from.Bare(), kind, true
}
