# bridgev2 connector — instructions for contributors and AI agents

Scope: Matrix-facing integration. `bridgev2` owns appservice auth, Matrix event sending, portals, spaces, login persistence and history. This package adapts XMPP accounts and events.

Invariants:

- One login ID is one bare XMPP JID and has one owner. Never use a resourcepart as a login ID.
- Every portal key has `Receiver = login.ID`. Portals never span accounts.
- A direct portal sets `OtherUserID` to the peer, never to the login.
- An inbound event is queued through `QueueRemoteEvent`; do not call Matrix send methods from the engine goroutine.
- Do not create a room for an unsolicited DM when `open_dms` is false and no portal exists. Messages in an already-existing room still bridge.
- A secret is decrypted only in `LoadUserLogin`; it is never logged or placed in an event. A missing/decrypted failure leaves the login unauthenticated, not the bridge crashed.
- `LoadUserLogin` and `Init` perform no network I/O. Connection starts in `Connect` and is cancellable with `Disconnect`.
- Outbound text is durable before it becomes pending. Pending completion may link the original Matrix event to the remote ID, but must never post a duplicate room message if its pending mapping has expired.
- A capability may be advertised as fully supported only when both inbound conversion and the corresponding Matrix handler exist. Inbound parsing alone is not sufficient.
- HTML/formatting input is reduced to text until a restricted formatter is implemented. Never inject Matrix HTML into XMPP XML.
- Use `AttemptCount`-style migration-safe tests for ID mapping, sender identity (including own messages), DM policy and pending-send behavior. Integration tests must run against bridgev2, not only pure helpers.
- OMEMO commands only operate on accounts owned by the invoking Matrix user. Account JIDs, device fingerprints and trust state must be delivered in the bot DM, never in a bridged portal room. Automatic-disable notices are one per generation, contain no key material or ciphertext, and use a deterministic Matrix transaction ID.
