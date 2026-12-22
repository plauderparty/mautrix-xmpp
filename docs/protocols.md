# Protocol compliance map

This ledger is the authoritative support record for standards relevant to the bridge. Section references in code identify exact rules and package tests cover codecs, state transitions and interoperability. README presents the user-facing summary from this same status model.

Statuses:

- **Supported** — implemented in both required directions where applicable and covered by tests.
- **Partial** — useful interoperable subset; the limitation is explicit and the missing capability is not advertised.
- **Planned** — in scope and feasible, but not implemented yet.
- **Not feasible** — no interoperable standard or no way to preserve the required guarantee through a bridge.

Standards not listed are not implemented. “Supported” does not imply support for every optional feature in the standard.

## Core XMPP

| Standard | Status | Implementation | Tests | Limits and notes |
| --- | --- | --- | --- | --- |
| RFC 6120 (core, XML, streams, IQ) | Supported | `src/xmpp/wire`, `src/xmpp/client`, `src/engine/iq.go` | wire/client conformance tests | Bounded XML; comments/PIs/directives rejected; missing-`from` IQ tolerance documented in `iq.go`. |
| RFC 6121 (stanzas, roster, presence) | Supported | `src/xmpp/wire`, `features/contacts/roster`, `features/presence` | roster/presence/message tests | Unrecognized message types are normalized locally. |
| RFC 7622 (JIDs) | Supported | `features/identity` | JID/IDNA tests | Parsing and canonicalization only; DNS is transport discovery. |
| XEP-0030 (service discovery) | Supported | `src/xmpp/wire`, `engine/capabilities.go` | engine tests | Capabilities expire and invalidate. |
| XEP-0115 (entity capabilities) | Partial | `wire/caps.go`, `engine/disco.go` | caps/disco tests | SHA-1 verification string and own node; no persistent global caps cache. |
| XEP-0198 (stream management) | Supported | `src/xmpp/client` | resumption/SM tests | Acknowledgements, post-SASL resume before binding, bounded replay, expiry and 32-bit counter wrap. |
| XEP-0199 (ping) | Supported | `src/xmpp/client`, `wire` | client liveness tests | — |
| XEP-0280 / XEP-0297 (carbons/forwarding) | Supported | `src/xmpp/wire/parse.go`, `src/engine` | conformance/carbon tests | Enable failure is non-fatal. |
| XEP-0313 / XEP-0059 (MAM/RSM) | Partial | `src/xmpp/wire`, `src/engine/mam.go`, `history.go` | history/MAM tests | Bounded catch-up; missing RSM fields use conservative fallbacks. |

## Messaging and features

| Standard | Status | Implementation | Tests | Limits and notes |
| --- | --- | --- | --- | --- |
| XEP-0359 (stanza IDs) | Supported | `wire/parse.go`, `engine/inbound.go`, connector refs | parsing/dedup tests | Stable IDs are scoped; raw stanza IDs remain metadata. |
| XEP-0184 / XEP-0333 (receipts/markers) | Supported | `wire`, `engine/inbox.go`, connector | receipt tests | Best effort. |
| XEP-0085 (chat states) | Supported | `wire/presence.go`, `engine/typing.go` | typing tests | Ephemeral. |
| XEP-0308 (message correction) | Partial | `wire`, `engine`, `connector` | conformance/connector tests | Works in plaintext and OMEMO 2; legacy OMEMO cannot carry edits and fails visibly. |
| XEP-0424 / XEP-0444 / XEP-0461 (retraction/reaction/reply) | Partial | `wire`, `engine`, `connector` | conformance/connector tests | Full in plaintext and OMEMO 2. Legacy OMEMO carries reply/reaction metadata outside encryption (authenticated OMEMO 2 inner reply wins) and cannot retract; unsupported outbound retractions end without wire output. Group replies need a room stanza-id and fall back best effort. |
| XEP-0426 / XEP-0428 / XEP-0334 (fallback/hints) | Partial | `wire`, `features/formatting`, `engine`, `connector` | conformance tests | Bounded fallback and hint handling; unsupported markup retains text. |
| XEP-0071 / XEP-0004 / XEP-0066 (XHTML/data forms/OOB) | Partial | `features/formatting`, `wire` | formatting/wire tests | Safe bounded subset; unknown markup keeps text; OOB media is supported. |
| XEP-0045 (multi-user chat) | Partial | `features/groups`, `wire/muc.go`, `engine/muc.go`, `connector` | MUC conformance/connector tests | Join/leave, occupants, roles, name, topic and mediated invitations; complete room configuration is not mapped. |
| XEP-0249 (direct invitations) | Supported | `wire/muc.go`, `engine/invites.go`, `connector/invites.go` | wire invite tests | Incoming invitations can be accepted or rejected locally. XEP-0249 has no standard decline stanza. |
| XEP-0363 (HTTP upload) | Supported | `src/xmpp/wire/build.go`, `src/engine/upload.go` | upload tests | Header syntax, size and request-framing protections; FORM_TYPE required; discovery and SSRF-safe URL validation. |
| XEP-0191 (blocking) | Supported | `features/blocking/xep0191`, `engine/blocking.go` | blocking tests | Local enforcement when unsupported; reconnect reconciliation. |
| XEP-0054 / XEP-0153 (vCard/vCard avatars) | Supported | `wire/avatar.go`, `engine/avatar.go`, `connector/user_avatars.go` | wire/engine/connector avatar tests | Passive PNG/JPEG/GIF/WebP ≤ 1 MiB; removal uses empty PHOTO/photo hash. |
| XEP-0084 / XEP-0163 (user avatar/PEP) | Partial | `wire/avatar.go`, `engine/avatar.go`, `connector/user_avatars.go` | PEP metadata/data/event tests | Avatar data and metadata up to 1 MiB; data node or SSRF-safe metadata URL; no pointer/third-party extension support. |
| XEP-0486 (room avatars) | Partial | `wire/avatar.go`, `engine/avatar.go`, `connector` | room avatar tests | Experimental where rooms expose compatible metadata. |
| XEP-0384 / XEP-0420 / XEP-0454 (OMEMO 2, SCE, media) | Partial | `features/omemo`, `wire/omemo.go`, `engine/omemo*` | OMEMO/interop tests | Direct chats, trust, encrypted history and media; no PEP subscriptions, heartbeats, opt-out or group OMEMO yet. |
| Legacy OMEMO 0.3 | Partial | `features/omemo/legacy.go`, `wire/legacy_omemo.go` | legacy/interop tests | Direct chats with transactional staged state; metadata limits above. |

## Planned and not feasible

| Standard/feature | Status | Rationale |
| --- | --- | --- |
| XEP-0369 and related MIX standards | Planned | In scope where the room model can be represented without semantic loss. |
| XEP-0447 / XEP-0448 (stateless file sharing) | Planned | In scope for interoperable media exchange. |
| XEP-0384 PEP subscriptions, heartbeats, opt-out and group encryption | Planned | Must be completed without weakening fail-closed trust and ratchet persistence. |
| Voice/video calls (Jingle/XEP-0166 and related) | Not feasible | Requires a media and signaling gateway, not message translation. |
| Polls | Not feasible | No sufficiently interoperable XMPP standard maps polls faithfully to Matrix. |
| Disappearing messages | Not feasible | Durable bridge queues, retries and Matrix homeserver retention cannot preserve sender-controlled expiry end to end. |
