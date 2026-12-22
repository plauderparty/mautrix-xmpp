# XMPP runtime and transport

`src/engine` runs one account independently of Matrix: reconnect with backoff, setup, durable outbox/inbox workers, archives, MUC joins, blocking and OMEMO continuity. It has no bridgev2 dependency and is tested with fake connections for disconnects, duplicates, failures, echoes and archive ordering. `src/xmpp/wire` owns bounded namespace-aware XML and shared stanza codecs; movable codecs live with their feature (`blocking/xep0191`, `contacts/roster`).

`src/xmpp/client` adapts Mellium: TLS before SASL, SCRAM/PLAIN, resource binding, stream I/O, XEP-0198 acknowledgements/resumption and liveness. Transport write failures after a write was attempted are ambiguous and never blindly retried; every written stanza uses unified sequence/persistence/serialization accounting. Resumable state is encrypted by the connector store.

Archived/carbon wrappers are unwrapped and authenticated before identity/decryption decisions. Blocked traffic is filtered before decryption; MUC roster presence is buffered until self-presence 110. Stream management is negotiated after SASL, and resumption occurs before resource binding as required by XEP-0198 (see [protocols](../../protocols.md)).
