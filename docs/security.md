# Security model

The bridge translates content, so it sees plaintext. OMEMO terminates here: XMPP TLS protects the bridge–server hop, Matrix encryption protects up to the bridge, and neither provides end-to-end encryption between an XMPP user and a Matrix user. Treat the host, config and key file as one trust boundary.

## Credentials and stored data

XMPP passwords, invitation passwords, resumable XEP-0198 session IDs/queues and OMEMO private/ratchet state are encrypted at rest with AES-256-GCM using a key kept outside the database. AAD binds secrets to account/purpose; OMEMO uses a purpose-derived subkey. Lose the key and saved logins cannot be restored (users log in again) and OMEMO stays disabled rather than regenerating identity. Back up database and key separately.

XEP-0198 resumption requires authenticated TLS/SASL; the client validates server features and handled counters. Resumption state is deleted on logout or server refusal. Never log passwords, tokens, stanza payloads, key material or full URLs; `src/internal/logsafe` redacts URL credentials/query/fragments and secret assignments. Info logs cover lifecycle/operational transitions; identifiers stay at debug.

## Transport and identity

- STARTTLS or direct TLS with certificate verification is mandatory before SASL; TLS 1.2 minimum, no insecure suites/renegotiation, verified service domain matches the account. Certificate revocation is not fetched online.
- Sender identity comes from the authenticated stanza `from`; direct messages use the bare JID, MUC messages use the room/nick or authenticated occupant identity. Message content, occupant IDs, nicks and embedded XML never prove identity.
- A MUC real JID is exposed only when disclosed by the server and `allow_real_jid` permits it. Hidden JIDs never enter portal identity.
- One login ID is one account owner; a Matrix user cannot send through another user's login.

## Input handling

XML uses namespace-aware parsing with depth, node, attribute and size limits; comments, processing instructions and directives are rejected per RFC 6120 §11.1. Inbound queues provide backpressure; stream-management counters cannot exceed sent stanzas. Attachment URLs allow only configured HTTP(S) schemes, reject credentials/private/loopback/special-purpose addresses (including IPv4-mapped/NAT64), re-check every redirect and disable proxies. Formatting goes through a restricted allowlist, never raw HTML injection.

## OMEMO trust and media

OMEMO 2 and legacy 0.3 are enabled by default per account and fail closed. Setup/verification failures disable an account with one notice per generation; reconnects never retry user-disabled or integrity-failed accounts. Unknown/new devices are pinned but block outbound content until trusted; wire-round trip verification compares full fingerprint snapshots atomically in the engine. Explicit rejection persists; identity changes are hard errors. Inbound messages may be decrypted from a new device for display but never auto-trust it. Other devices of the same account are trusted on first sight.

Unsupported or failed decryption never exposes fallback bodies or cleartext attachments. Direct encrypted mail is never downgraded: sticky per-chat encryption survives restarts, while explicit plaintext choice remains authoritative. Legacy OMEMO cannot carry body-less XEP-0444 reactions, so those reactions are sent as clear metadata on legacy-only chats and a definitely failed reaction addition is redacted locally in Matrix (only that reaction event, never its target message); message bodies, attachments and other controls remain encrypted or fail closed. Archived/carbon copies addressed to other devices are skipped silently. Held approval messages are deleted after two hours, and logout/chat deletion removes their snapshots and pending decisions. Device fingerprints and trust state are shown only in the owner's private bot chat, never in portals/groups.

## Failure and cleanup

Message-request state, block state, portal membership and pending caches are derived from durable state; callbacks queue Matrix work rather than blocking the XMPP receive loop. Terminal failures notify locally without leaking JIDs, device IDs, fingerprints or trust details. Logout/chat deletion removes connector-owned rows in the documented order while preserving required cleanup jobs.
