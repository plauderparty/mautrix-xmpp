# SQL store contributor contract

Implements persistence contracts declared by engine/features over the bridgev2 child database. No policy, network, XML or engine/connector imports; store may import feature models. Reuse the framework DB handle (one pool).

Invariants:
- SQL works on PostgreSQL and SQLite: use `$1` placeholders (dbutil rewrites for SQLite), parameterized values only. Timestamps are UTC nanoseconds/zero as zero. Empty idle polls use read-only preflight; claims are atomic with `FOR UPDATE SKIP LOCKED` and conditional updates, never double-claim.
- Claims/transactions: reject claim if any dedup key already committed; release deletes only pending keys; terminal jobs never become claimable. Sent/dead/uncertain/abandoned payloads are cleared; blocked jobs keep payload until requeued/discarded/expired; prepared OMEMO + account state atomic. Portal/account cleanup deletes scoped rows and preserves required logout/block tombstones.
- Schema `schema.sql` is baseline v1; later changes are numbered `schema_vN.sql` migrations via `dbutil` and must preserve older databases. Keep schema.sql and migration headers consistent; never silently edit released tables. Store/lookup cursor values including empty sentinel; indices match actual query predicates.
- Retention cleanup must cover expired terminal/non-active state without touching active queued work or unexpired streams, and must not leave orphan snapshots/decision prompts. Keep cleanup queries index-friendly and idempotent.
- Compile-time interface checks in tests/composition, real SQLite-file race tests, concurrent ClaimDue/lease tests and contract tests for empty/non-empty state. Bound/validate all payloads before persistence.
