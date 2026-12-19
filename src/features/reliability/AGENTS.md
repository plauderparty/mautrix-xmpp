# Reliability — durable outbox, claims and deduplication contracts

## Purpose

Defines the storage-independent contracts for at-least-once outbound work,
two-phase inbound deduplication, retry backoff, cursor advancement and cleanup.
It specifies what a correct store and worker must guarantee without choosing SQL
or performing network I/O.

## Owns

- `outbox.go`, `inbox.go`, `retention.go`: job, claim, lease, cursor and
  retention contracts shared by the engine and store.
- `backoff.go`: bounded retry timing and terminal rules.
- `memory.go`: test-only in-memory implementations and concurrency tests.

## Does not own

- SQL queries, transactions or schema migrations; `src/store` implements these
  contracts. The engine decides when to claim, send, retry or release.
- Deciding which peer is blocked or which session is authenticated; the engine
  applies blocking and transport rules around these operations.
- Re-encrypting a job after a retry or changing its origin ID.

## Interactions

The connector creates a durable outbound job before bridgev2 pending work can
send. The engine claims one job per portal, asks the transport to write it and
records the result. Inbound handling claims identifiers before exposing an event
and commits only after the Matrix side accepted it. Maintenance uses the
retention contract to delete terminal or expired rows without touching active
work. `memory.go` is only for tests.

## Invariants

- Claiming a job is atomic and leases it for `ClaimDuration`. Never process a
  queued job without claiming it.
- Re-enqueuing an existing job ID is idempotent. IDs are derived from the stable
  dedup key.
- A job marked sent or dead is terminal. Retrying it is a bug.
- A crash may cause a resend, never a lost job. Do not remove a job merely
  because an attempt is starting.
- Never mark a job complete before the network accepted it. With XEP-0198,
  completion requires the server acknowledgement covering the stanza; without
  it, completion means only that the transport accepted the write. Do not
  describe either as guaranteed delivery. Resumption retransmits exact
  unacknowledged bytes based on the server handled count without re-encrypting
  or changing origin IDs.
- Persist a newly queued job and its bridge-origin echo marker atomically. A
  failed marker write must not leave a job that a worker will still send after
  the caller reported failure.
- Inbound dedup is two-phase: Claim before exposing an event, Commit after the
  next layer accepted it, Release if handoff failed. A committed duplicate must
  never be forwarded.
- The memory store is for tests only. A production connector must use the SQL
  store.
- Changes need race tests and a crash/lease-expiry test.
