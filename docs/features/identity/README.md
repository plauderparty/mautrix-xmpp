# Identity

Canonicalizes XMPP JIDs and defines the bridge namespaces for accounts, direct peers, MUC occupants and message IDs. Parsing enforces RFC 7622 domainpart rules, including IDNA label validity and DNS length limits, and keeps U-label canonical addresses on the XML stream while using A-labels only for DNS and TLS resolution.

## Rules

- Account = bare JID; resourceparts are devices, not identities.
- Remote user ghost: `xmpp:<bare JID>`.
- Undisclosed MUC occupant: `muc:<room>/<escaped occupant ID>`.
- Message IDs hash a domain-separated key so archive and stanza IDs never collide.

## Tests

`go test ./src/features/identity/...` covers normalization, invalid input, namespace separation and hashing collisions.
