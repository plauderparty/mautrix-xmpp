# Blocking — XEP-0191 and local user blocks

## Purpose

Per-account block entries, local filtering policy and the durable desired state
for optional XEP-0191 synchronization. This feature must keep blocking working
against servers that do not implement XEP-0191.

## Owns

- `blocking.go`: entry validation, matching rules and the persistence contract.
- `xep0191/`: the pure XML codec for XEP-0191 block-list queries and pushes.
- Tests for matching, tombstones and malformed block-list XML.

## Does not own

- Network I/O, reconnect retries, IQ correlation or enforcement in message
  paths; those belong to `src/engine/blocking.go`.
- Matrix blocking commands, portal state or bot notices; those belong to
  `src/connector/blocking.go`.
- SQL rows; `src/store` implements the contract.

## Interactions

A Matrix action persists a dirty entry before the engine synchronizes it. A
server push updates local state and existing portal state without waiting for a
Matrix round trip. Inbound filtering happens before OMEMO decryption, inbox
persistence or MAM capture. Outbound filtering happens before a blocked direct
or known MUC-private message is prepared. Callback code must not block the
receive loop.

## Invariants

- A bare user JID is the unit for user-triggered blocks. Server-originated
  XEP-0191 entries may also be domain or full JIDs; matching checks exact full
  JID, bare JID and domain entries.
- A row with `Blocked=false, Dirty=true` is a pending unblock tombstone. Never
  persist a clean unblocked row; delete it.
- Local enforcement never depends on server support. XEP-0191 synchronization
  is best-effort and retried on reconnect.
- Persisted state validation must fail closed: malformed entries are rejected
  rather than silently treated as unblocked.
- The XEP codec has no policy: it must not decide whether a JID may be blocked,
  retry a request, or emit an IQ on its own.
