# bridgev2 connector — instructions for contributors and AI agents

Scope: Matrix-facing integration. `bridgev2` owns appservice auth, Matrix event sending, portals, spaces, login persistence and history. This package adapts XMPP accounts and events. It is the only production package besides `cmd` allowed to import bridgev2.

Owns: connector lifecycle, login/config flow, Matrix event conversion, portal and ghost policy, spaces, Matrix commands and notices, and wiring the engine to the store. Does not own: XML, session transport, feature validation, retry state machines or SQL. Those stay in `xmpp`, features and `engine`; Matrix conversion may call their models but must not recreate their rules.

Invariants:

- One login ID is one bare XMPP JID and has one owner. Never use a resourcepart as a login ID.
- Every portal key has `Receiver = login.ID`. Portals never span accounts.
- A direct portal sets `OtherUserID` to the peer, never to the login.
- An inbound event is queued through `QueueRemoteEvent`; do not call Matrix send methods from the engine goroutine.
- Incoming direct messages always create a portal. A first inbound DM from an unknown peer is marked as a `MessageRequest`; explicitly started chats and outbound messages are accepted. Accepting or replying (from Matrix or another XMPP client) clears the request.
- Blocking is scoped to an account and a bare peer JID. Local enforcement must work without XEP-0191; server synchronization is best effort and changes pushed by the server update existing portal `UserBlocked` state via queued bridge events, never direct Matrix calls. Derive portal state from effective `IsBlocked(peer.Bare())`, not from the raw entry, so domain and full-JID entries do not lie.
- Block-list addition/removal notices are sent by the bridge bot to the user's management room, never to a bridged portal room. Notices triggered from engine sink callbacks must not block the XMPP receive loop: queue portal updates and notice delivery off the callback, preserve their order, batch large server changes, and use a stable Matrix transaction ID for retries.
- A secret is decrypted only in `LoadUserLogin`; it is never logged or placed in an event. A missing/decrypted failure leaves the login unauthenticated, not the bridge crashed.
- `LoadUserLogin` and `Init` perform no network I/O. Connection starts in `Connect` and is cancellable with `Disconnect`.
- Automatic history sync is enabled by default. It imports only recently contacted users on first sync, bounds history for conversations new to the bridge, and must not bypass blocking, message-request or end-to-end-encryption policy.
- Outbound text is durable before it becomes pending. Pending completion may link the original Matrix event to the remote ID, but must never post a duplicate room message if its pending mapping has expired.
- A capability may be advertised as fully supported only when both inbound conversion and the corresponding Matrix handler exist. Inbound parsing alone is not sufficient.
- Typing is best-effort through the engine connection, never the durable outbox. Inbound typing is forwarded only for an existing portal. Presence commands report aggregated XMPP roster availability; never fabricate Matrix presence from it.
- HTML/formatting input is reduced to text until a restricted formatter is implemented. Never inject Matrix HTML into XMPP XML.
- Use `AttemptCount`-style migration-safe tests for ID mapping, sender identity (including own messages), DM policy and pending-send behavior. Integration tests must run against bridgev2, not only pure helpers.
- OMEMO commands only operate on accounts owned by the invoking Matrix user. Account JIDs, device fingerprints and trust state must be delivered in the bot DM, never in a bridged portal room. Automatic-disable notices are one per generation, contain no key material or ciphertext, and use a deterministic Matrix transaction ID. A chat-enabled notice is sent locally by the bridge bot in that direct Matrix DM when authenticated inbound OMEMO first encrypts the chat or automatic recovery succeeds for it, contains no account JID or trust/device details, is never sent over XMPP, and queues its Matrix I/O off the engine callback with a deterministic transaction ID. Every terminal outbound failure posts a local bridge-bot notice in the portal chat with simple wording and a deterministic transaction ID; never include account JIDs, device IDs, fingerprints or detailed trust state in that portal notice.
