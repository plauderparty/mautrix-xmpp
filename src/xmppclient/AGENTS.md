# XMPP client transport — instructions for contributors and AI agents

Scope: Mellium session negotiation and adaptation to `engine.Connection`.

Invariants:

- TLS certificate verification is mandatory. Never add an option that disables verification or permits SASL over cleartext. PLAIN may only be offered after StartTLS.
- Errors must not include passwords, SASL payloads or raw credentials.
- A transport write error after `Session.Send` was attempted is ambiguous: wrap it with `xmppconn.ErrAmbiguousSend` so the engine never blindly retries a stanza that may have partially reached the server. Only pre-write checks may return ordinary retriable errors.
- Serve owns reading the stream. Send is allowed concurrently; the handler must not call Send because Mellium holds stream locks during the callback.
- Ping IQ gets must be answered by writing inside the handler. Returning without a response makes Mellium send service-unavailable.
- A handler callback must return quickly. Hand events to the engine through the channel and let backpressure block the stream.
- Capability booleans must reflect what this implementation can speak, and must be narrowed per room. OMEMO is implemented by the engine/connector with per-account server evidence, not advertised unconditionally by the transport; never claim MIX, HTTP upload or calls without negotiation.
- Changes require at least credential validation tests and an integration run against Prosody or ejabberd.
- Stream management counters and the unacknowledged outbound queue must be configured before `Serve` consumes resumed stanzas. Persist an outbound stanza before writing it; after resumption retransmit exactly the unacknowledged stanzas reported by the server, preserving sequence numbers and bytes.
