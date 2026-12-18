# Security model

## The bridge sees plaintext

Translation requires message content. If an XMPP client uses OMEMO, the bridge is an OMEMO endpoint for that account and decrypts before translating. Matrix appservice delivery or a double-puppeting client session likewise makes the content available to the bridge. Consequently:

- XMPP TLS protects the bridge-to-server hop.
- Matrix encryption protects the Matrix side up to the bridge.
- Neither provides end-to-end encryption between an XMPP client and a Matrix client through the bridge.

Treat the bridge host, its configuration and its database encryption key as one trust boundary. Self-host it if that boundary matters to you. Never describe it as end-to-end encrypted across protocols.

## Credentials

XMPP passwords are stored encrypted at rest with AES-256-GCM using a key supplied separately from the database. The versioned ciphertext format is defined in `src/features/security`. A backup without the key cannot restore logins; a backup of both the database and the key has the same sensitivity as the passwords.

The bridge must use STARTTLS or direct TLS with certificate verification before sending SASL credentials. Channel binding is preferred when advertised. PLAIN authentication is never attempted without TLS.

XEP-0198 resumption identifiers can continue an authenticated stream without SASL, so they are encrypted with the same key and bound to the account. They are never logged and are removed on logout or server refusal. Invitation passwords are encrypted before entering the inbound spool, bound to the account and room, and cleared after acceptance or decline.

## Sender identity

- Sender identity for a direct message comes from the authenticated `from` bare JID, never from message text or a requested nickname.
- In a MUC the occupant JID identifies the sender. A disclosed real JID is used only when the room's anonymity policy allows disclosure and configuration permits using it.
- An occupant cannot choose a ghost ID that collides with another ghost's real-JID identity.
- Matrix users cannot send as an arbitrary XMPP account. The connector looks up which login owns the portal and the message is sent through that login only.

## Input handling

All XML is parsed with namespace-aware tokenization and explicit size limits enforced by the session layer. File URLs are validated and restricted to configured schemes; the bridge does not fetch arbitrary local or loopback URLs on behalf of a room member. Formatted text is converted through a restricted formatter, not injected as raw HTML.

## Logging

Message bodies, passwords, tokens and full stanza payloads are excluded from logs by default. Debug logging can enable identifiers and error text. Operational metrics contain counts and latencies, not content.
