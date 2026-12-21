# Contacts and subscriptions

The bridge keeps a per-account contact record for each bare JID. It separates
what the Matrix user has consented to from subscription state the XMPP server
has confirmed, so a delayed roster push cannot undo an explicit removal or
accept a message request on the user's behalf.

## Behavior

- A contact already present in the XMPP roster counts as accepted. A roster item
  the server reports as removed clears local consent unless an explicit removal
  is still being synchronized.
- An incoming subscription request from an unknown or removed contact stays
  pending and is announced once in the user's management room. Accepting the
  message request, or explicitly starting a chat, records consent and schedules
  approval plus the bridge's own subscription request.
- Removing a direct contact withdraws consent and schedules unsubscribe,
  unsubscribed and roster-removal operations. They are retried across reconnects
  until the server confirms them; a later explicit acceptance can queue fresh
  operations while the removal finishes.
- Roster names and XEP-0172 nicknames are kept as display hints. Direct chat
  rooms prefer the roster name, then the contact's last advertised nickname,
  then the JID local part for contacts on the same XMPP server, and otherwise
  the full bare JID. The room topic always keeps the full address. A name
  explicitly set from Matrix is kept as a custom name while later contact
  changes continue to update the topic; clearing it restores automatic naming.
- Server connectivity failures do not discard desired operations. The account
  engine retries persisted intent after reconnecting.

## Boundaries

The deterministic record transitions and the RFC 6121 roster codec live in
`src/features/contacts`. Network requests and retries are in
`src/engine/contacts.go`, persistence is in the SQL store, and Matrix message
requests, spaces and commands are adapted in `src/connector`.

See the contributor contract in
[`src/features/contacts/AGENTS.md`](../../../src/features/contacts/AGENTS.md).
