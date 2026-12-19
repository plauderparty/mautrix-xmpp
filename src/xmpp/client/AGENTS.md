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
  verification, lowers the floor below TLS 1.2, enables insecure cipher suites
  or renegotiation, or changes the verified service domain. PLAIN may only be
  offered after StartTLS. Apply the same validated configuration to implicit
  TLS and StartTLS.
- DNS resolution and TLS use the IDNA A-label domain, while the XML stream and
  canonical JID identity keep RFC 7622 U-labels. Validate the bound resource
  after fresh authentication; never accept a missing or mismatched bind result.
- Apply RFC 6120 stream validation: reject foreign stanza namespaces and
  unknown top-level stanza types with the corresponding stream error, treat a
  missing stanza `from` as the account's bare JID, and send `restricted-xml` or
  `not-well-formed` before closing on XML violations.
- Errors must not include passwords, SASL payloads or raw credentials.
- A transport write error after `Session.Send` was attempted is ambiguous: wrap
  it with `xmppconn.ErrAmbiguousSend` so the engine never blindly retries a
  stanza that may have partially reached the server. Only pre-write checks may
  return ordinary retriable errors.
- The transport owns stream reads with Mellium's token reader rather than
  `Session.Serve`, which synthesizes uncounted IQ error replies for handlers that
  return without writing one. Hand events to the engine through the channel and
  let backpressure block the stream.
- Every outbound stanza, including ping replies and engine IQ responses, must use
  the same sequence assignment, persist-before-write and write serialization
  path. A synchronous reply from the receive loop must not wait for its
  stream-management acknowledgement, because that loop is what reads the
  acknowledgement. IQ sets belong to the engine and must not get a transport
  error reply.
- Capability booleans must reflect what this implementation can speak, and must
  be narrowed per room. OMEMO is implemented by the engine/connector with
  per-account server evidence, not advertised unconditionally by the transport;
  never claim MIX, HTTP upload or calls without negotiation.
- Changes require at least credential validation tests and an integration run
  against Prosody or ejabberd.
- Stream management counters and the unacknowledged outbound queue must be
  configured before the receive loop consumes resumed stanzas. Persist an
  outbound stanza before writing it; after resumption retransmit exactly the
  unacknowledged stanzas reported by the server, preserving sequence numbers and
  bytes.
