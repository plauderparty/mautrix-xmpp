# Account engine — instructions for contributors and AI agents

Scope: per-account connection lifecycle, outbound worker, inbound delivery, receipts and archive queries.

Owns: composing feature rules with session I/O, durable work, ordering and callbacks. Does not own: Matrix types/API calls (`connector`), XML encoding/decoding (`xmpp/wire`), session negotiation (`xmpp/client`), SQL (`store`) or deterministic feature policy (`features`). Features with network effects are orchestrated here, not implemented here.

Invariants:

- One engine owns one login. Run reconnects until cancelled; it must not return on a transient network error.
- Outbound work is claimed from the store and sent with the same origin ID on every retry. Never call the sink before a persistence step accepts the event.
- The outbound worker claims one job at a time to preserve portal order. Do not batch sends across a failed job.
- Inbound delivery is two-phase: Claim identifiers, call Sink, Commit only after Sink returns nil, Release on failure. Never Commit before the Matrix side accepted the event.
- The sink must durably enqueue. A sink error releases the claim so a later MAM copy or live duplicate can retry.
- Bridge-origin echo markers are written at enqueue time, before sending, because MUC servers reflect groupchat messages.
- A stanza that fails to decode is logged and skipped without dropping the connection.
- Check the local block list before OMEMO decryption, MAM capture and inbox persistence, and reject outbound direct and known MUC-private jobs to blocked peers. Never drop a blocked stanza without acknowledging it.
- Matrix block changes persist and notify locally before returning; XEP-0191 discovery, reconciliation and sends run only in the per-connection background worker. Reconcile the server list on connect even with no local rows so blocks made by other clients are imported.
- Serialize block-state mutations with their notifications. Never invoke a notification sink while holding blockMu or across network I/O, and never let connector callbacks directly queue work on the portal that is currently processing the Matrix block event.
- XEP-0191 block pushes are processed in the receive loop and answered as IQ results/errors. Never hold a lock across a blocking IQ request that the receive loop needs in order to process a push, and never hold the block cache lock across network I/O. A push conflicting with a pending dirty operation wakes reconciliation.
- MUC self-presence confirms a join only when it carries the join-confirmation status; only a transition from unjoined clears the old roster. A self nick change must preserve other occupants. Messages from the account's own nick must be marked as from self so Matrix does not create a ghost duplicate.
- Group message ghosts are enriched from the occupant roster when a real JID was disclosed. Keep presence and message identity consistent in non-anonymous rooms.
- Ping IQ gets are answered by the transport from inside Mellium's handler, not by this engine.
- Never mark an outbox job sent merely because it was written to the socket. `JobSent` means the transport accepted the write; delivery receipts are separate.
- Chat states are ephemeral: coalesce the latest state per portal in memory, send only on the live connection, never enqueue or retry, and clear them on disconnect. Inbound chat states are delivered only to an existing portal and never persisted or deduplicated as messages.
- Roster presence is bounded per-resource availability; blocked or removed contacts are cleared, only one resource removal affects that resource, and a fresh connection starts without stale online state. Presence type=error is not an availability update.
- Roster pushes are accepted only from an absent sender or the exact bare account JID. Subscription presence state follows RFC 6121 direction: inbound unsubscribe clears the From direction, and unsubscribe/unsubscribed update pending fields accordingly. A newly pending inbound subscription request notifies the optional ContactRequestSink without blocking the receive loop.
- Automatic archive sync advances the account cursor only after each page is durably stored or accepted by the sink. Seed and reconnect tests must prove bounded new-chat history, uncapped established-chat catch-up, archive ordering and idempotent replay after failure.
- Add tests with fake connections and a shared store for restart, retry, duplicate, echo and MAM ordering scenarios.
- OMEMO is default-enabled and fail-closed: account setup failures disable OMEMO and emit one notice per failure generation; reconnects and restarts must not retry or re-notify a disabled account. Inbound OMEMO in a direct chat may instead start at most one asynchronous setup retry per failure generation for `unsupported` or `setup_failed` auto-disabled accounts only; never retry `user_disabled` or integrity failures that way. Never hold `omemoMu` across IQ/network calls, and never run setup synchronously on the receive loop. Prepared encrypted stanza bytes and advanced ratchet state are saved atomically; retries resend identical bytes. A chat that has used OMEMO never falls back to plaintext unless the user explicitly sets that chat to plaintext. Explicit plaintext policy takes precedence over automatic encryption but does not disable inbound decryption; inbound encrypted traffic must not change explicit plaintext back to encrypted. A chat-enabled notice is local to that direct chat's Matrix DM, is queued off the engine callback, contains no account JID, device ID, fingerprint or trust state, and carries no XMPP stanza.
