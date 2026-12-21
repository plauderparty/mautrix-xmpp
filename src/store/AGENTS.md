# SQL store — persistence implementations

## Purpose

Implements the persistence contracts owned by features and the engine on the
bridge's child SQL database. It translates durable intent into PostgreSQL and
SQLite transactions without making protocol or Matrix policy decisions.

## Owns

- `sqlstore.go`: outbox jobs, inbound claims, deferred inbound work, echo markers, references, cursors,
  capabilities, invitations, sessions and account cleanup queries.
- `preferences.go`: generic per-Matrix-user connector preferences such as the language override.
- `lifecycle.go`, `omemo.go`, `blocked.go`: deletion/cleanup, OMEMO row persistence and blocked-send replay snapshots.
- `schema.sql`: the complete v1 baseline schema managed through `dbutil`.
  Future changes use numbered migrations (`schema_v2.sql`, ...).
- SQLite and concurrency tests, including real-file race tests.

## Does not own

- Interfaces or domain models; those are declared by `engine` and features
  such as `reliability`, `blocking`, `contacts` and `omemo`. The store may
  import features, but must not import `engine`, `connector` or XMPP packages.
- Sending stanzas, deciding retries, encrypting secrets or deciding whether a
  user may act. Callers supply already validated, sealed values.
- Bridgev2's own tables; those remain owned by the framework.

## Interactions

The connector constructs the store over the database handle owned by
bridgev2. The engine uses it for every durable transition before network or
Matrix work. Encrypted passwords and OMEMO blobs arrive from `security` or
`omemo`; the store never sees plaintext. Cleanup jobs persist before login
deletion so logout can remove Matrix channels and spaces after the row is gone.
Retention calls remove only rows permitted by the reliability contracts.

## Invariants

- Reuse the `bridgev2` database handle. Do not open a second connection pool.
- Block-list rows are account-scoped and persist across portal deletion; only
  clearing the account removes them. A `blocked=0, dirty=1` row is a pending
  unblock tombstone and must survive restarts until synchronized or proven
  unnecessary.
- All SQL must work on PostgreSQL and SQLite. Write `$1`-style placeholders and
  let `dbutil` rewrite them for SQLite; do not interpolate user values or
  hand-roll placeholder rebinding.
- `ClaimDue` is transactional and uses `FOR UPDATE SKIP LOCKED` on PostgreSQL
  plus a conditional update on both dialects. Two workers must never claim one
  job. Empty polls use a read-only preflight and must not open a write
  transaction; `ClaimCleanupJobs` follows the same rule.
- Contact, space, channel and channel-membership mutations must not write rows
  whose values are unchanged, because roster and lifecycle reconciliation runs
  on timers even when the bridge is idle.
- `Claim` must reject if any identifier is already delivered. Rejected claims
  must not commit new keys. Release deletes only pending rows.
- Store timestamps as UTC nanoseconds. Preserve zero as zero.
- User preferences are keyed by `(mxid, preference)` and never by a single login so they survive logout or account changes. Empty values are rejected; clearing an override deletes the row.
- Schema changes go through the embedded `dbutil` upgrade table and `Upgrade`.
  `schema.sql` is the released v1 baseline containing the full initial schema;
  never edit it after release. Add each later change as the next schema file
  (`schema_v2.sql`, ...) with a `-- vN -> vM` header and keep earlier migrations
  immutable. The child database uses `mautrix_xmpp_version`, separate from
  `bridgev2`.
- Use `PutRef`/`ResolveRef` instead of scanning bridge message JSON for XMPP
  stanza IDs.
- Blocked outbox jobs keep their payload only until requeued, discarded or expired after `BlockedMessageRetention` (2 hours). Expiry cleanup retires blocked jobs and deletes blocked, sent or orphaned replay snapshots after 2 hours while preserving snapshots for active queued/sending deliveries; portal/account cleanup, chat deletion and rejection discard snapshots and matching decision requests. SaveBlockedSend never clears an existing redaction flag.
- Run `go test -race ./src/store/...`; tests use a real SQLite file, including
  concurrent claims.
- Do not import the engine into production store files to assert interface
  compatibility. Put compile-time assertions in `_test.go` files or composition
  roots so persistence stays independent.
