# XMPP packages

This tree contains no Matrix or bridgev2 code.

- `conn/` defines the session contract, permanent/ambiguous errors and
  resumable state. It does not implement Mellium sessions.
- `client/` implements RFC 6120/6121 negotiation, TLS/SASL, stream I/O and
  XEP-0198 acknowledgement/resumption through Mellium. It owns no feature
  policy.
- `wire/` contains the bounded namespace-aware XML core and shared stanza
  codecs. Standalone XEP codecs live in their feature package and use this XML
  core one-way.

Dependency direction: `client` → `conn` and `wire`; `engine` → `client`, `conn`,
`wire` and features; feature codecs → `wire` and lower-level features. Never
import `engine`, `connector`, `store` or Matrix packages from this tree. The
local guides document TLS, rename-handling, resumption and XML-safety rules.
