# RFC 6121 roster codec — contacts XML

Pure XML encoding and decoding for roster queries, roster pushes and the four
subscription presences.

## Owns

- Builders for fetching the roster, adding an item, removing an item and
  emitting subscribe/subscribed/unsubscribe/unsubscribed presence.
- Strict decoding of roster items into bare JIDs and subscription/ask states,
  and recognition of valid subscription presence from a sender.
- `roster_test.go` for round trips, malformed items and ignored non-subscription
  stanzas.

## Does not own

- Consent, record transitions, subscription direction state or persistence;
  those are in the parent `contacts` package and `src/engine/contacts.go`.
- Matrix message requests, commands or portal updates; the connector owns those.
- Sending stanzas or retrying failed requests; the engine owns network I/O.

## Interactions

The engine requests the roster and parses results/pushes with this codec, then
merges the confirmed server state through contact records. It also uses the
presence builders and decoder when applying or observing subscription changes.
Only accepted record transitions may cause the engine to emit a subscription
presence.

## Invariants

- Roster items always decode to bare JIDs. A resourcepart never becomes contact
  identity.
- Require the `jabber:iq:roster` namespace; do not mistake an extension query
  for a roster. Reject unknown subscription or ask states and invalid JIDs.
- Roster item writes let the server own resulting subscription attributes;
  removal explicitly requests `subscription="remove"`.
- Subscription decoding recognizes only the four RFC 6121 subscription types;
  ordinary presence and malformed sender addresses are ignored, not guessed.
- The codec never mutates records or emits stanzas by itself.
