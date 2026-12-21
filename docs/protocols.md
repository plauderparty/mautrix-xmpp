# Protocol compliance map

This map points an auditor at the implementation and known limits for each implemented standard. Section references in code identify the exact rule; tests in the named packages cover codecs and state transitions.

## Core XMPP

| Standard | Implementation | Tests | Known limits |
| --- | --- | --- | --- |
| RFC 6120 (core, XML, stream errors, IQ) | `src/xmpp/wire`, `src/xmpp/client`, `src/engine/iq.go` | wire/client conformance tests | XML comments/PIs/directives rejected; IQ missing-`from` tolerance documented in `iq.go` |
| RFC 6121 (stanzas, roster, presence) | `src/xmpp/wire`, `features/contacts/roster`, `features/presence` | roster/presence/message tests | unrecognized message types normalized locally |
| RFC 7622 (JIDs) | `features/identity` | JID/IDNA tests | parsing only, no DNS/network |
| XEP-0030 (disco) | `src/xmpp/wire`, `engine/capabilities.go` | engine tests | capabilities expire/invalidate |
| XEP-0198 (stream management) | `src/xmpp/client` | resumption/SM tests | resumption currently pre-auth and lacks 32-bit counter wrap; tracked as open audit blocker |
| XEP-0199 (ping) | `src/xmpp/client`, `wire` | client liveness tests | — |
| XEP-0280 / 0297 (carbons/forwarding) | `src/xmpp/wire/parse.go`, `src/engine` | conformance/carbon tests | enable failure non-fatal |
| XEP-0313 / 0059 (MAM/RSM) | `src/xmpp/wire`, `src/engine/mam.go`, `history.go` | history/MAM tests | pagination fallback for missing RSM fields |

## Messaging and features

| Standard | Implementation | Tests | Known limits |
| --- | --- | --- | --- |
| XEP-0359 (stanza IDs) | `wire/parse.go`, `engine/inbound.go`, connector refs | parsing/dedup tests | refs store all stable IDs; raw IDs remain metadata |
| XEP-0184 / 0333 (receipts/markers) | `wire`, `engine/inbox.go`, connector | receipt tests | best effort |
| XEP-0085 (chat states) | `wire/presence.go`, `engine/typing.go` | typing tests | ephemeral |
| XEP-0308 / 0424 / 0444 / 0461 / 0426 / 0428 / 0334 | `wire`, `engine`, `connector` | conformance/connector tests | legacy OMEMO encrypts text/attachments only; reply and reaction metadata are carried unauthenticated outside the encrypted payload (authenticated OMEMO 2 inner reply wins), edits fail visibly and unsupported outbound deletions are skipped silently; group replies need a room stanza-id and fall back best-effort when absent; unresolved reply targets keep fallback text |
| XEP-0071 / 0004 / 0066 | `features/formatting`, `wire` | formatting/wire tests | bounded subset; unknown markup keeps text |
| XEP-0363 (HTTP upload) | `src/xmpp/wire/build.go`, `src/engine/upload.go` | upload tests | header allowlist Authorization/Cookie/Expires; FORM_TYPE required |
| XEP-0191 (blocking) | `features/blocking/xep0191`, `engine/blocking.go` | blocking tests | local enforcement when unsupported |
| XEP-0054 / 0153 (vCard / vCard avatars) | `wire/avatar.go`, `engine/avatar.go`, `connector/user_avatars.go` | wire/engine/connector avatar tests | passive PNG/JPEG/GIF/WebP ≤ 1 MiB; removal uses empty PHOTO/photo hash |
| XEP-0084 / 0163 (user avatar / PEP) | `wire/avatar.go`, `engine/avatar.go`, `connector/user_avatars.go` | PEP metadata/data/event tests | up to 1 MiB; data node or SSRF-safe metadata URL; no pointer extension support |
| XEP-0115 (entity capabilities) | `wire/caps.go`, `engine/disco.go` | caps/disco tests | SHA-1 verification string and static caps node; no caps cache beyond own node |
| XEP-0384 / 0420 / 0454 (OMEMO 2, SCE, media) | `features/omemo`, `wire/omemo.go`, `engine/omemo*` | OMEMO/interop tests | no PEP subscriptions, heartbeats, opt-out or group OMEMO; standard fingerprint; legacy signature verified |
| Legacy OMEMO 0.3 | `features/omemo/legacy.go`, `wire/legacy_omemo.go` | legacy/interop tests | transactional staged state |

## Audit follow-ups

The table intentionally records current gaps rather than claiming full compliance: XEP-0198 resumption ordering/wrap, XEP-0384 §5.2 subscriptions and §6 heartbeats/opt-out, XEP-0249 direct invites, MUC configuration beyond name/topic, XEP-0363 servers that rely on non-allowlisted slot headers, and XEP-0084 pointer/third-party avatar extensions remain known protocol work before an implementation can claim full conformance.
