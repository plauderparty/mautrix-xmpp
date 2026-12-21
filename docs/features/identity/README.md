# Identity

Canonicalizes XMPP JIDs and defines bridge-stable IDs. Parsing enforces RFC 7622 (PRECIS localpart/resourcepart, UTS #46/IDNA domain validation, DNS label/name limits) and performs no network I/O. XML stream identities keep canonical U-labels; DNS/TLS use A-labels.

- Account/login identity is a bare JID; resources are devices, not users.
- Direct ghost: `xmpp:<bare JID>`; anonymous MUC ghost: `muc:<room>/<escaped occupant ID>`.
- Domain-separated SHA-256 IDs keep archive/stanza/origin/message identifiers from colliding across purposes and scopes.

See `src/features/identity/jid.go` and tests for RFC 7622 edge cases.
