# Contacts — consent, subscription and roster state

## Purpose

Per-account contact records that combine explicit local consent with the
desired XMPP subscription/roster operations and the last server-confirmed
state. This is what keeps a server roster push from silently undoing a local
removal or accepting a message request.

## Owns

- `contacts.go`: record transitions such as accepting, revoking and handling an
  incoming subscribe, plus validation.
- `store.go`: the transactional persistence contract implemented by the store.
- `roster/`: pure RFC 6121 roster and subscription-presence XML codecs.
- Tests for consent transitions, pending operations and malformed records.

## Does not own

- Sending roster IQs or subscription presences, queueing retries or deciding
  reconnect order; those belong to `src/engine/contacts.go`.
- Turning a Matrix message request into consent; `connector` calls into this
  feature after the user acts.
- Matrix ghost creation, spaces or portal state.

## Interactions

A roster result or push is merged with local desired operations; it must not
erase an explicit local removal before the server confirms revocation. An
inbound subscribe records `PendingIn` unless the contact is already accepted.
Accepting a contact enables an outgoing subscribe and approval of a pending
incoming subscribe. The engine performs all network work from persisted intent,
and the connector changes acceptance only through explicit user actions.

## Invariants

- The JID stored in a contact record is always bare. Resource parts never enter
  contact identity or consent decisions.
- Consent and desired server operations are local state separate from roster
  truth. A push updates confirmed state, never a pending local operation.
- Roster entries already present on the server count as accepted. An unknown or
  removed contact receiving a subscription request remains pending until the
  user accepts it.
- A removed contact remains revoked until the user accepts it again; reconnect
  must not silently resubscribe.
- Validation must reject inconsistent records instead of repairing them into a
  less restrictive state. All persistence goes through `MutateContact` so
  concurrent transitions cannot overwrite each other.
- Roster names and last advertised XEP-0172 nicknames are normalized,
  single-line display hints, bounded before persistence. They never identify a
  contact and clearing a contact or roster item clears both hints.
- The `roster` codec parses and builds stanzas only. It must not update records,
  send anything or accept a hidden MUC JID as a contact.
