# Reliability feature — instructions for contributors and AI agents

Scope: durable outbox contract, atomic claims, retry/backoff, identifier dedup and cursor storage.

Invariants:

- Claiming a job is atomic and leases it for `ClaimDuration`. Never process a queued job without claiming it.
- Re-enqueuing an existing job ID is idempotent. IDs are derived from the stable dedup key.
- A job marked sent or dead is terminal. Retrying it is a bug.
- A crash may cause a resend, never a lost job. Do not remove a job merely because an attempt is starting.
- Never mark a job complete before the network accepted it. Completion currently means the transport accepted the write, not that the XMPP server acknowledged persistence. Do not describe it as guaranteed delivery. Implementing XEP-0198 requires a lease that survives session resumption and must be designed before changing this contract.
- Persist a newly queued job and its bridge-origin echo marker atomically. A failed marker write must not leave a job that a worker will still send after the caller reported failure.
- Inbound dedup is two-phase: Claim before exposing an event, Commit after the next layer accepted it, Release if handoff failed. A committed duplicate must never be forwarded.
- The memory store is for tests only. A production connector must use the SQL store.
- Changes need race tests and a crash/lease-expiry test.
