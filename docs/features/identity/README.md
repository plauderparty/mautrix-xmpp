# Identity

Canonicalizes XMPP JIDs and defines the bridge namespaces for accounts, direct peers, MUC occupants and message IDs.

## Rules

- Account = bare JID; resourceparts are devices, not identities.
- Remote user ghost: `xmpp:<bare JID>`.
- Undisclosed MUC occupant: `muc:<room>/<escaped occupant ID>`.
- Message IDs hash a domain-separated key so archive and stanza IDs never collide.

## Tests

`go test ./src/features/identity/...` covers normalization, invalid input, namespace separation and hashing collisions.
