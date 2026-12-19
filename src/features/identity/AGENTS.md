# Identity — XMPP addresses and stable bridge IDs

## Purpose

Parses and normalizes XMPP addresses according to RFC 7622 and derives stable,
namespaced bridge identifiers. It provides the shared address type used by every
other feature without knowing about Matrix rooms or live connections.

## Owns

- `jid.go`: JID parsing, normalization and validation, including IDNA handling
  through the RFC 7622 parser dependency.
- `ids.go`: deterministic, domain-separated ID and deduplication-key hashing.
- Table tests for parser edge cases and address/ID namespaces.

## Does not own

- Subscription, presence, room occupant semantics or whether a hidden real JID
  may be shown; contacts, groups and the engine own those policies.
- Mapping a JID to a Matrix user or portal; `connector` owns that mapping and
  must use these helpers for the XMPP portion.
- Persistence or any network operation.

## Interactions

All features and the XMPP layer use this type for addresses. The connector
derives Matrix ghost and portal IDs through the namespaced helpers. The store
uses stable keys for scoped rows and schema migrations. Changing a normalization
or hash input changes stored identities, so callers must treat it as a
persistent-format change.

## Invariants

- Never use a resourcepart as account ownership or as a direct-chat identity.
  A login is one bare JID; portals are always account-scoped.
- Lowercase local and domain parts; preserve resourcepart case.
- User, occupant and portal IDs are separate namespaces. Do not "simplify" them
  into bare JIDs.
- Hidden MUC real JIDs must not be inferred or exposed by an ID helper.
- ID hashing is domain-separated with length prefixes. Do not replace it with
  delimiter concatenation.
- Reject malformed or ambiguous input rather than repairing it into a different
  address. Unicode normalization must follow RFC 7622. Enforce domainpart label
  validity and DNS length limits in addition to the PRECIS checks delegated to
  the JID parser; accept valid IPv4 and bracketed IPv6 literals only.
- Run `go test ./src/features/identity/...` after changes. Add table tests for
  any new parser rule.
