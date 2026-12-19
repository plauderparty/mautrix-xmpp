# Feature packages

A feature root contains deterministic models, policy and storage/transport
contracts. It must not import the engine, connector, SQL packages or XMPP
session transport. A nested package such as `blocking/xep0191` or
`contacts/roster` may import `xmpp/wire` because it is a pure XML adapter for
that feature; it still must not perform I/O or policy.

| Package | Responsibility |
| --- | --- |
| `identity` | RFC 7622 JIDs and namespaced, domain-separated IDs |
| `messaging` | normalized events, identifiers and deduplication-key rules |
| `formatting` | safe neutral formatted content and bounded renderers |
| `media` | validated attachments, AES-GCM, bounded fetch and filenames |
| `groups` | MUC occupants, anonymity and role-to-power policy |
| `blocking` | local block entries and XEP-0191 desired state; `xep0191` codec |
| `contacts` | consent and subscription transitions; `roster` RFC 6121 codec |
| `capabilities` | expiring entity feature evidence |
| `omemo` | OMEMO/legacy crypto, trust, ratchets and persisted protocol state |
| `reliability` | outbox, claims, dedup, retry and retention contracts |
| `security` | versioned authenticated encryption for recoverable secrets |

Each directory and codec package has an `AGENTS.md` stating what it owns, what
it must not do and how it interacts with the engine and connector. Network
effects and Matrix behavior stay outside this tree.
