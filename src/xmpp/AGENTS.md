# XMPP packages

No Matrix, bridgev2, store or engine imports. `conn/` defines session/ack/resumption contracts and errors; `client/` implements Mellium TLS/SASL/binding/stream I/O/XEP-0198; `wire/` implements bounded namespace-aware XML and shared stanza codecs. Feature codecs under `src/features/*` may import `wire` one-way.

Dependency: `client → conn, wire`; `engine → client, conn, wire, features`.
Protocol rules: TLS before SASL with verification; reject restricted XML; bound every stanza; never log credentials/stanza payloads; preserve exactly-once semantics at stream-management boundary (ambiguous write is not retried blindly). See local guides for transport and wire details.
