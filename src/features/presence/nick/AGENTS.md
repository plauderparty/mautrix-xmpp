# XEP-0172 user nickname — presence display hint

This package decodes the XEP-0172 `<nick/>` presence extension.

## Invariants

- Only the namespace `http://jabber.org/protocol/nick` is accepted. A same-named
  element in another namespace is ignored.
- Nicknames are untrusted display text. The codec only extracts text; the engine
  normalizes and bounds it before persistence. Nicknames never identify a sender.
- Nickname aggregation and resource lifecycle belong to the main presence
  tracker, not this XML codec.

## Does not own

- Presence availability, Matrix presence mapping or persistence. Those stay in
  `src/features/presence` and `src/engine`.
