# Capabilities — time-bounded entity support

## Purpose

Records and validates evidence that one XMPP entity, such as a room or server,
advertises a protocol feature. Capability evidence controls representation
choices and protocol selection; it is not authorization.

## Owns

- Capability identifiers, snapshots, expiry rules and bounded feature sets.
- Deterministic queries over stored evidence and tests for expiry/invalidation.

## Does not own

- Discovery IQs or XML parsing; those are in `src/xmpp/wire` and driven by
  `src/engine/capabilities.go`.
- Persistence; `src/store` stores expiring snapshots.
- Deciding whether a Matrix feature exists; `connector` advertises a capability
  only when both inbound and outbound support are implemented.

## Interactions

The engine refreshes evidence after connect or room configuration changes and
consults it before selecting upload, formatting and room protocol paths. Stream
resumption preserves evidence only while the resumed connection keeps the same
assumptions. Capability reads never trigger network probes.

## Invariants

- Capabilities are scoped to one entity. Do not transfer a peer's support to a
  room or service.
- Unknown and expired entries are unsupported. Never report an optimistic
  default.
- Advertisements choose representations only; they never authorize actions or
  weaken privacy rules.
- Invalidate room evidence on reconnect and room configuration notifications.
  Preserve evidence across a successful stream resume only while its connection
  assumptions hold.
- Persist snapshots with an expiry and bounded feature lists; never probe on the
  capability-read path.
