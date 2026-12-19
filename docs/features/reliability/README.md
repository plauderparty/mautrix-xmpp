# Reliability

Reliability is a durable outbox plus an identifier dedup store, not a promise that a network send runs once.

- Accepted Matrix messages become queued jobs before any network I/O.
- Workers claim jobs atomically with a lease. A crashed worker's claim is recovered after the lease expires.
- Retries use capped exponential backoff and keep the same origin ID.
- Sent and dead jobs are terminal and retained for diagnosis and reply mapping.
- Inbound identifiers are recorded atomically before an event is forwarded.

If the process dies after XMPP accepted a stanza but before the job was marked sent, the job is resent with the same origin ID. The bridge's Matrix side is not duplicated; a remote client that ignores origin IDs may show a duplicate. This boundary is unavoidable without remote-server cooperation.

With stream management (XEP-0198), `JobSent` means the server acknowledged handling the stanza, not merely that the local socket accepted the write. Without stream management, the transport can only report that the stream accepted the write; a TCP write that succeeds just before a server crash can still be lost. Resumable sessions persist unacknowledged outbound stanzas (encrypted at rest) and retransmit those the server did not acknowledge after resumption, preserving their exact bytes and sequence numbers. XEP-0184 receipts and XEP-0333 read markers bridge when the remote client sends them, but they are not universal delivery guarantees. Decoding MAM and retrying on reconnect covers the cases where the server persisted or later exposes the message.

The in-memory implementation is for tests. Production uses the SQL implementation.
