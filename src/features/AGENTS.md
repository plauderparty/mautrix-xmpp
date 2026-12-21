# Features contributor contract

Feature roots are protocol-neutral models, policy, validation and persistence/transport contracts; no engine/connector/store/transport/Matrix imports. Nested pure codec packages (`blocking/xep0191`, `contacts/roster`, `presence/nick`) may import `xmpp/wire` one-way only. Network effects live in engine; Matrix conversion in connector; SQL in store.

| Package | Responsibility |
| --- | --- |
| identity | RFC 7622 JIDs, domain-separated stable IDs |
| messaging | normalized events, validation, primary/dedup key rules |
| formatting | safe neutral formatted subset and bounded renderers |
| media | attachment validation, AES-GCM/XEP-0454, SSRF-safe fetch |
| groups | MUC occupant roles/affiliations and power levels |
| blocking | durable local block state; `xep0191` codec |
| contacts | consent/subscription state; `roster` RFC 6121 codec |
| capabilities | expiring disco#info evidence |
| omemo | OMEMO 2/legacy crypto, trust, ratchets, wire records |
| presence | resource availability aggregation/own-presence policy; `nick` codec |
| reliability | outbox/inbox/claim/retry/retention contracts; memory test store |
| security | versioned AES-256-GCM sealed secrets |
| decisions | durable user-choice request contracts |

Each package has a local `AGENTS.md`; tests stay with code. No content-based dedup, no silent discard of unsupported content, no state mutation during validation. Add both deterministic and conformance tests for protocol rules.
