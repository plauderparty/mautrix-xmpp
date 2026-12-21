# XMPP client (Mellium) contract

Owns TLS, SASL, resource binding, stream I/O and XEP-0198. No feature policy, storage, Matrix or engine imports.

Invariants:
- STARTTLS/direct TLS certificate verification mandatory; TLS ≥1.2, no insecure suites/renegotiation; verified service domain matches account; PLAIN only after TLS. DNS/TLS use IDNA A-labels; XML stream keeps RFC 7622 U-labels and validates bound resource.
- RFC 6120 stream validation: reject foreign namespaces/unknown stanza types, reject comments/PIs/directives and invalid XML with proper stream error; bound XML and skipped elements consistently; normalize missing stanza `from` per §8.1.2.1 rule 4; IQ responses/routing remain validated.
- Every outbound write goes through one serialized path with explicit deadlines; do not let library deadline watchers race back-to-back writes. Assign/persist XEP-0198 sequence before write; ambiguous write errors wrap `xmppconn.ErrAmbiguousSend`. Inbound ack waits for caller persistence; counters cannot decrease or exceed sent, and protocol errors use correct stream conditions.
- Do not use `Session.Serve` (it synthesizes uncounted IQ replies). Transport answers ping and unsupported IQ gets itself through `Send`; disco/feature IQs go to engine; reads are backpressured into a bounded queue.
- XEP-0198 resumption: resumption requires authenticated post-SASL stream, validates `<resumed>` `previd`/`h`, preserves stream ID/counters, retransmits exact unacked stanzas before new traffic; handle expiry from advertised `max`. Capability advertising reflects actual transport only.
- Tests: credential/TLS validation, token-level protocol errors, stream-management acks/resumption and real server integration when available.
