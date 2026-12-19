# XMPP client — session negotiation and stream transport

## Purpose

Implements RFC 6120/6121 connection establishment and XEP-0198 stream
management on top of Mellium, adapting the session to `engine.Connection`. It
owns authentication, TLS, stream features, writes and resumption, not feature
policy.

## Owns

- `client.go`: dialing, TLS, SASL, resource binding, stanza I/O and the
  transport implementation of the `xmpp/conn` contract.
- `resumption.go`: stream-management enablement, acknowledgement tracking,
  resumption and exact replay of server-unacknowledged outbound stanzas.
- Credential-validation and transport integration tests, including against a
  real XMPP server where available.

## Does not own

- Message semantics, OMEMO, blocking, roster or room policy; those are features
  and `src/engine`. The client may import the address type and wire elements,
  but must not import the engine, connector or storage.
- Reconnect loops, backoff, IQ request routing by feature or outbound queue
  persistence; the engine owns those.
- Matrix identities or bridgev2 types.

## Interactions

The engine dials through this transport and receives parsed XML elements.
Feature codecs parse or build those elements outside the session. The engine
hands outbound stanzas to `Send`; with XEP-0198 enabled, completion waits for
the server handled count to cover the stanza. Before a resumed stream consumes
incoming stanzas, the engine restores the saved counters and unacknowledged
queue through this package.

## Invariants

- TLS certificate verification is mandatory. Never add an option that disables
  verification or permits SASL over cleartext. PLAIN may only be offered after
  StartTLS.
- Errors must not include passwords, SASL payloads or raw credentials.
- A transport write error after `Session.Send` was attempted is ambiguous: wrap
  it with `xmppconn.ErrAmbiguousSend` so the engine never blindly retries a
  stanza that may have partially reached the server. Only pre-write checks may
  return ordinary retriable errors.
- Serve owns reading the stream. Send is allowed concurrently; the handler must
  not call Send because Mellium holds stream locks during the callback.
- Ping IQ gets must be answered by writing inside the handler. Returning without
  a response makes Mellium send service-unavailable.
- A handler callback must return quickly. Hand events to the engine through the
  channel and let backpressure block the stream.
- Capability booleans must reflect what this implementation can speak, and must
  be narrowed per room. OMEMO is implemented by the engine/connector with
  per-account server evidence, not advertised unconditionally by the transport;
  never claim MIX, HTTP upload or calls without negotiation.
- Changes require at least credential validation tests and an integration run
  against Prosody or ejabberd.
- Stream management counters and the unacknowledged outbound queue must be
  configured before `Serve` consumes resumed stanzas. Persist an outbound stanza
  before writing it; after resumption retransmit exactly the unacknowledged
  stanzas reported by the server, preserving sequence numbers and bytes.
