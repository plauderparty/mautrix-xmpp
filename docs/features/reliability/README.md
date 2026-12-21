# Reliability

Delivery is a durable outbox plus a deduplication store, not a once-only network guarantee.

- Accepted Matrix messages are persisted before sending; workers atomically claim jobs with leases and keep the same origin ID across retries.
- Retry uses capped exponential backoff and preserves exact prepared OMEMO bytes/ratchet state.
- Jobs end in `sent`, `dead`, `uncertain` or `abandoned`; terminations are reported to the sink. A crash after a server accepted a stanza but before marking it sent can resend the same origin ID (remote clients may show a duplicate).
- Inbound identifiers are claimed before delivery and committed only after bridgev2 accepts; failures release the claim. Content is never a dedup key.

With XEP-0198, `JobSent` means the server acknowledged handling the stanza; unacknowledged bytes are retained encrypted and retransmitted on resumption. Without it, acceptance means only that the stream accepted the write. XEP-0184/0333 receipts and MAM catch-up cover common gaps but are not universal delivery proofs. The in-memory store is test-only; production uses SQL.
