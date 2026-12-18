# Messaging feature — instructions for contributors and AI agents

Scope: the normalized message model, validation, stable IDs and deduplication keys. Wire parsing belongs in `src/xmppwire`; Matrix conversion belongs in `src/connector`.

Invariants:

- An event is deduplicated only by protocol identifiers, never by body content. Two identical messages are two events.
- Dedup keys include account, portal, event kind and sender where required. A bare stanza `id` alone is never a dedup key.
- `PrimaryIDKey` priority is archive ID, stanza ID, origin ID, explicit remote ID. Do not change it without a migration plan; Matrix reply targets depend on it.
- Unsupported content must be surfaced through `Unsupported`; never silently discard it in validation.
- Validation must stay independent of network I/O and Matrix types.
- Tests must cover the same event arriving directly, through a carbon and through MAM.
