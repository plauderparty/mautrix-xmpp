# Capability discovery — invariants

Scope: time-bounded evidence about XMPP entity support.

- Capabilities are scoped to one entity. Do not transfer a peer's support to a room or service.
- Unknown and expired entries are unsupported. Never report an optimistic default.
- Advertisements choose representations only; they never authorize actions or weaken privacy rules.
- Invalidate room evidence on reconnect and room configuration notifications. Preserve evidence across a successful stream resume only while its connection assumptions hold.
- Persist snapshots with an expiry and bounded feature lists; never probe on the capability-read path.
