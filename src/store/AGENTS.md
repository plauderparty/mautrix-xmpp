# SQL store — instructions for contributors and AI agents

Scope: persistent tables for outbox jobs, inbound dedup claims, bridge-origin echo markers, message reference mappings and archive cursors.

Invariants:

- Reuse the `bridgev2` database handle. Do not open a second connection pool.
- Block-list rows are account-scoped and persist across portal deletion; only clearing the account removes them. A `blocked=0, dirty=1` row is a pending unblock tombstone and must survive restarts until synchronized or proven unnecessary.
- All SQL must work on PostgreSQL and SQLite. Write `$1`-style placeholders and let `dbutil` rewrite them for SQLite; do not interpolate user values or hand-roll placeholder rebinding.
- `ClaimDue` is transactional and uses `FOR UPDATE SKIP LOCKED` on PostgreSQL plus a conditional update on both dialects. Two workers must never claim one job.
- `Claim` must reject if any identifier is already delivered. Rejected claims must not commit new keys. Release deletes only pending rows.
- Store timestamps as UTC nanoseconds. Preserve zero as zero.
- Schema changes go through the embedded `dbutil` upgrade table and `Upgrade`. Never edit a released migration; add the next version with a `-- vN -> vM` header. The child database uses `mautrix_xmpp_version`, separate from `bridgev2`.
- Use `PutRef`/`ResolveRef` instead of scanning bridge message JSON for XMPP stanza IDs.
- Run `go test -race ./src/store/...`; tests use a real SQLite file, including concurrent claims.
