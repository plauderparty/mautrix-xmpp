# Security model

## The bridge sees plaintext

Translation requires message content. OMEMO 2 and legacy OMEMO 0.3 are enabled by default per XMPP account, and the bridge is an OMEMO endpoint for that account: it decrypts before translating. Matrix appservice delivery or a double-puppeting client session likewise makes the content available to the bridge. Consequently:

- XMPP TLS protects the bridge-to-server hop.
- Matrix encryption protects the Matrix side up to the bridge.
- Neither provides end-to-end encryption between an XMPP client and a Matrix client through the bridge.

Treat the bridge host, its configuration and its database encryption key as one trust boundary. Self-host it if that boundary matters to you. Never describe it as end-to-end encrypted across protocols.

## Credentials

XMPP passwords are stored encrypted at rest using a key supplied separately from the database. The versioned ciphertext format and key requirements are defined in `src/features/security`. A backup without the key cannot restore logins; a backup of both the database and the key has the same sensitivity as the passwords.

The bridge must use STARTTLS or direct TLS with certificate verification before sending SASL credentials. TLS 1.2 is the minimum, certificate verification cannot be disabled, and caller TLS configuration is rejected if it weakens policy or names a different service domain. Channel binding is preferred when advertised. PLAIN authentication is never attempted without TLS. Certificate revocation (CRL/OCSP) is not fetched online; operators should monitor certificate validity and server configuration.

XEP-0198 resumption identifiers and the associated unacknowledged outbound stanza queue can continue an authenticated stream without SASL and contain message content, so they are encrypted with the same key and bound to the account. They are never logged and are removed on logout or server refusal. Invitation passwords are encrypted before entering the inbound spool, bound to the account and room, and cleared after acceptance or decline.

## Sender identity

- Sender identity for a direct message comes from the authenticated `from` bare JID, never from message text or a requested nickname.
- In a MUC the authenticated `from` room/nick address identifies the sender. Occupant IDs, nicks and real JIDs carried in a message's own extension elements are never trusted; the runtime resolves them against presence learned from the room service. A disclosed real JID is used only when the room's anonymity policy allows disclosure and configuration permits using it.
- A sender cannot mark a message as coming from the bridge account by copying its nick or supplying another occupant ID. Self-detection uses the account's confirmed occupant ID.
- An occupant cannot choose a ghost ID that collides with another ghost's real-JID identity.
- Matrix users cannot send as an arbitrary XMPP account. The connector looks up which login owns the portal and the message is sent through that login only.

## Input handling

All XML is parsed with namespace-aware tokenization and explicit depth, node, attribute and byte limits enforced by the session layer. Parsed stanzas enter a bounded queue; when it fills, reading pauses so the stream and TCP connection provide backpressure instead of allowing memory to grow without limit. Stream-management acknowledgements are validated and cannot advance past the number of stanzas sent.

File URLs are validated and restricted to configured schemes; the bridge does not fetch arbitrary local, loopback or special-purpose addresses, including IPv4-mapped and NAT64 forms, on behalf of a room member. Redirects are revalidated and proxies are disabled. Formatted text is converted through a restricted formatter, not injected as raw HTML.

## Logging

Message bodies, passwords, tokens and full stanza payloads are excluded from logs by default. URL paths, credentials, query strings and fragments are removed from transport errors before they are logged or returned. A centralized log redactor additionally replaces credential, token, password, secret, key and signature assignments (for example `client-key=...`) with placeholders such as `<client-key>`, `<token>` or `<password>` before any error field is serialized. Info logging is limited to lifecycle and operational transitions; detailed identifiers and diagnostics are logged only at debug level. Operational metrics contain counts and latencies, not content.

## Stored data

XMPP passwords, invitation passwords, resumable stream identifiers, unacknowledged resumption stanzas and OMEMO private keys/ratchet sessions are encrypted with the separately stored key (OMEMO uses a purpose-derived subkey and account-bound AAD). OMEMO 2 and legacy OMEMO state is deleted on logout after a best-effort removal of this bridge device from PEP.

OMEMO device identities are pinned on first sight, but new or changed devices cannot receive outbound content until trusted. A changed identity or a rejected device blocks encrypted traffic rather than replacing the pinned key. Unknown devices blocking a conversation are grouped into one durable decision listing numbered device identifiers and fingerprints: private one-to-one chats may show those details locally, while groups and shared rooms only receive a detail-free pointer to the owner's private bot chat. Answers select `all` listed devices, a comma- or space-separated set of prompt numbers, or `no` for all of them. Answers are local Matrix input and never sent over XMPP; without an answer, outbound content in the affected scope remains blocked. A prompt is presented only in response to an action in its affected conversation, and resolving one decision never exposes another queued prompt to an immediate repeated answer. The engine applies an answer only after validating the complete fingerprint snapshot of the selected devices, atomically across that selection; any changed, missing or conflicting device leaves the selection untouched. Unselected devices remain untrusted and are prompted on the next send, and an explicit rejection persists until changed by a command. Failed decryption and unsupported encrypted content never expose fallback bodies or clear-text attachments. Disabling OMEMO for a chat is sticky: plaintext is not sent in a conversation that has used OMEMO. Automatic disable notices are sent once per failure generation and contain no keys, ciphertext or message content. Inbound OMEMO may trigger one asynchronous recovery attempt per failure generation for accounts auto-disabled by unsupported PEP or setup failure; it never overrides explicit user disablement or integrity failures and never auto-trusts a peer device. Chat-enabled notices are local Matrix notices in the direct chat and contain no account JID, device identifier or trust details. Message content in pending queues is deleted when its delivery reaches a terminal outcome, not merely hidden from the user. A message held for an OMEMO approval decision retains its payload only until the decision resolves or 2 hours pass; expiry deletes the saved content and payload, retires the prompt and notifies the portal that the message was not sent. Leaving a room, having room membership ended, deleting a chat and logging out remove the connector-owned rows and in-memory pending caches scoped to that room or account. Expired invitations, capabilities, stream sessions, abandoned retry state and old echo markers are removed regularly, while active queued deliveries, unexpired resumable sessions and per-account block lists are preserved.
