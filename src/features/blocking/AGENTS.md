# Block list — instructions for contributors and AI agents

Scope: per-account XMPP user blocks, local filtering policy and XEP-0191 synchronization state. This package has no network, database or Matrix dependency.

Invariants:

- A bare user JID is the unit for user-triggered blocks. Server-originated XEP-0191 entries may also be domain or full JIDs; matching checks exact full JID, bare JID and domain entries.
- A row with `Blocked=false, Dirty=true` is a pending unblock tombstone. Never persist a clean unblocked row; delete it.
- Local enforcement never depends on server support. XEP-0191 synchronization is best-effort and retried on reconnect.
- Persisted state validation must fail closed: malformed entries are rejected rather than silently treated as unblocked.
