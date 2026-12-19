# XMPP connection boundary — transport contract

## Purpose

Defines the narrow interface between an authenticated XMPP session and the
account engine. It contains the error and resumability types that let the
engine distinguish a retriable failure, a permanent failure and an ambiguous
write without importing Mellium.

## Owns

- `conn.go`: `Connection`, `Dialer`, acknowledgement/resumption capabilities,
  permanent and ambiguous-send errors, and XEP-0198 session/export records.
- Contract tests for cancellation, error classification and resumable state.

## Does not own

- Sockets, TLS, SASL or Mellium sessions; `src/xmpp/client` implements the
  contract and `xmpp/conn` deliberately has no Mellium dependency for that
  reason.
- Reconnect scheduling, outbox ordering, encryption, blocking or Matrix state;
  the engine owns those decisions.
- Serializing session records to storage; the store and engine seal and persist
  whatever this contract describes.

## Interactions

The engine calls `Next` from one receive goroutine and may call `Send`
concurrently. `Send` reports success only when the server accepted the stanza;
if the write may have reached the stream and acceptance cannot be confirmed,
it returns `ErrAmbiguousSend`. The engine then avoids a duplicate send.
Optional interfaces report deferred stanza acknowledgement, whether a resumed
session retained presence, and the unacknowledged stanza list needed for exact
XEP-0198 retransmission.

## Invariants

- `ErrAmbiguousSend` is never treated as a normal retriable send error. Only
  failures known to happen before writing may be retried automatically.
- A successful `Send` without stream management means stream acceptance, not
  delivery to the peer. Do not collapse those states in this contract.
- `Next` must unblock on context cancellation or stream loss. Only one caller
  may own `Next`; `Send` must remain safe concurrently.
- A resumed connection must expose its retained state and exact unacknowledged
  stanzas. Never reconstruct or re-encrypt those bytes.
- Transport records contain sensitive session identifiers and stanza content.
  This package defines their shape but never logs or persists them itself.
