# XEP-0172 user nickname — presence display hint

This package decodes the XEP-0172 `<nick/>` presence extension and tracks the
last nickname advertised by each available resource of a contact.

## Invariants

- Only the namespace `http://jabber.org/protocol/nick` is accepted. A same-named
  element in another namespace is ignored.
- Nicknames are untrusted display text. The codec only extracts text; the engine
  normalizes and bounds it before persistence. Nicknames never identify a sender.
- One resource contributes at most one nickname. Unavailable presence removes
  only that resource. A nickname survives when a contact goes offline; callers
  decide when an online contact has stopped advertising one.
- Aggregation chooses an available resource that advertises a nickname, ordered
  by presence priority and then resourcepart for deterministic results.
- The tracker is bounded like the main presence tracker and is not safe for
  concurrent use without external serialization.

## Does not own

- Presence availability, Matrix presence mapping or persistence. Those stay in
  `src/features/presence` and `src/engine`.
