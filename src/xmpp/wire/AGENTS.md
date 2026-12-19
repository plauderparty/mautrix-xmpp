# XMPP wire — XML core and shared stanza codecs

## Purpose

Provides the bounded, namespace-aware XML tree used by the transport and
feature codecs, plus the shared codecs for message envelopes, MAM/carbons,
MUC, media, avatars, discovery, OMEMO and legacy OMEMO that are too interwoven
to separate safely. It translates stanzas into feature models and back without
performing I/O or policy.

## Owns

- `element.go`, `xmlio.go`, `namespaces.go`: XML parsing/building primitives,
  safety limits and protocol namespace constants.
- `parse.go`, `build.go`: message, carbon, MAM, receipt, formatting and media
  envelope translation. `parse.go` validates sender identity, stable IDs,
  hidden-JID rules and encrypted-content precedence.
- `muc.go`, `dataform.go`, `avatar.go`, `omemo.go`, `legacy_omemo.go`:
  remaining feature XML adapters kept here because message decoding calls them
  directly. Moving one must not introduce an import cycle.
- Conformance and round-trip tests for each codec.
- `presence.go` owns bounded roster presence decoding, own-account presence building, standalone XEP-0085 chat-state stanzas and disco#info results. Message inspection exposes outer chat states independently of body content.

## Does not own

- Sockets, retries, persistence, Matrix conversion or decisions about whether
  an action is allowed; those belong to transport, engine, store and connector.
- Owner-local codecs that can depend on this package one-way: XEP-0191 lives in
  `src/features/blocking/xep0191`, and RFC 6121 roster/subscription XML lives in
  `src/features/contacts/roster`.
- Policy models such as blocking entries, MUC power mapping, formatting safety
  or OMEMO trust; it imports those features but never mutates their state.

## Interactions

The session hands raw `Element` trees to the engine, which gives message
stanzas to `DecodeMessage` and other stanza kinds to their codecs. Outbound jobs
are composed into elements by builders here. Carbon and MAM copies preserve the
inner sender and IDs. `conn` stores and retransmits these elements unchanged
during XEP-0198 resumption. Feature codecs may depend on this package and the
neutral features, but this package must never import `engine`, `connector`,
`store` or `xmpp/client`.

## Invariants

- Parse with `encoding/xml` tokens and expanded namespaces; never use string
  matching on raw XML.
- Bound depth and size (`MaxDepth`, `MaxElementSize`). Unknown XML is retained as
  an element for safe inspection, never re-emitted from untrusted input.
- Treat both empty and `jabber:client` namespaces as stanza content namespace.
- A carbon or MAM copy must retain the inner sender and IDs. Do not take sender
  identity from the outer envelope.
- A MUC real JID is decoded only when `AllowRealJID` is true. Hidden JIDs must
  not enter the event.
- An encrypted payload always suppresses the fallback body. Supported OMEMO/SCE
  content is parsed strictly for the engine; unsupported encryption produces an
  explicit unsupported marker.
- Body text is never used as a dedup key or as an identity.
- Every new XEP parser needs a direct, carbon and archive-copy test where
  applicable. An independently movable XEP belongs under its owning feature
  package, not in this shared package.
