# Architecture

The bridge has three layers. Each layer has a narrow contract so that protocol mistakes, Matrix integration and delivery guarantees can be tested independently.

| Layer | Location | Responsibility |
| --- | --- | --- |
| Matrix integration | `src/connector` | `bridgev2` connector, login flow, Matrix conversions, spaces, capabilities |
| Account runtime | `src/engine` | Supervised reconnects, inbound spool and deduplication, per-portal outbox, archives, chat membership |
| XMPP | `src/xmpp/wire`, `src/xmpp/client`, `src/xmpp/conn` | Shared XML and stanza codecs, Mellium session establishment, stream acknowledgement, transport boundary |

Domain rules live under `src/features`. They do not depend on `bridgev2` or a live XMPP or database connection; even the policy-enforced media fetch primitive is isolated and tested on its own, which keeps feature rules deterministic and cheap to test. An independently movable XEP codec lives in a pure subpackage of its feature (for example `src/features/blocking/xep0191` and `src/features/contacts/roster`); codecs called directly by the shared message parser remain in `src/xmpp/wire` to avoid an import cycle. OMEMO's X3DH, Double Ratchet, SCE and legacy adapter live in `src/features/omemo`; PEP I/O and transactional integration live in `src/engine`, and the Matrix commands/notices live in `src/connector`.

The dependency direction and ownership rules are executable in `src/internal/archtest` and summarized in `src/AGENTS.md`. Every core boundary and feature directory has a local `AGENTS.md` contract.

## Identity and scope

An **XMPP account** is a bare JID owned by exactly one Matrix user. A Matrix user may own many accounts. The bridge login ID is the account's bare JID, so sharing one XMPP account between Matrix users is rejected by the login uniqueness rules.

A **portal** is always scoped to a login:

- direct chat: `dm:<peer bare JID>`, receiver = login ID
- MUC: `muc:<room bare JID>`, receiver = login ID

The same peer or room reached through two XMPP accounts is therefore two independent Matrix rooms. This avoids ambiguous attribution and mixed archives. Portals never cross account boundaries.

Remote users are Matrix ghosts. In a direct chat the ghost ID is `xmpp:<bare JID>`. In a MUC the occupant is the authoritative identity while a private real JID is hidden:

- if the room discloses the real JID and policy permits it: `xmpp:<bare JID>`
- otherwise: `muc:<room JID>/<occupant ID>`

The bridge must not reveal a real JID that the MUC hides.

## Message identity and delivery

A message can arrive directly, through a carbon, through MAM, or through more than one of these. It is delivered to Matrix at most once. The runtime tests all of a stanza's stable identifiers against the dedup store, and records every identifier as one event.

Direct messages, MAM copies and MUC private messages from a blocked JID are discarded before decryption or inbox persistence. Blocks are scoped to one account, enforced locally on inbound and outbound traffic (including known MUC private participants), and optionally synchronized with XEP-0191. Matrix actions persist locally before any network work; server-originated block pushes and reconnect reconciliation update the local list and existing portal state in order.

The other direction uses a durable outbox while the bridge process is alive:

1. The connector registers bridgev2's pending transaction and persists an intent with a bridge-generated origin ID.
2. A per-portal worker sends the stanza. Portals do not share a queue, so one room waiting for a join cannot block another conversation.
3. With XEP-0198, the transport waits until the server acknowledgement covers the stanza. Without it, the only available result is that the stream accepted the write; this degraded mode is logged and exposed separately in diagnostics.
4. A stream-management replay is allowed only for a stanza the server has not acknowledged. An ambiguous write is never blindly retried. A stanza error after acknowledgement is reported as a delivery failure.
5. A process restart does not replay an initial send that was waiting for acceptance. bridgev2's pending entry is process-local, so sending after a restart would create an unmapped remote message or invite a duplicate. The original Matrix event is given a failure/uncertain status and remains available for the user to retry.

No protocol can make the remote side exactly-once without its cooperation. The bridge never posts a second Matrix event to compensate for an uncertain XMPP send.

Identifiers have different roles:

- Matrix transaction ID: idempotency of writes to Matrix.
- bridge origin ID: idempotency of a bridge outbound XMPP message.
- XEP-0359 `origin-id`: the sender's stable identifier.
- XEP-0359 `stanza-id`: a server-assigned identifier, unique per archive.
- MAM archive ID: identifies one archived stanza.

A bare XMPP stanza `id` is not assumed unique across senders or time. It is used only together with the sender.

## Ordering and concurrency

There is one connection loop and one outbox worker per login. Messages within a portal are sent in outbox insertion order. Different logins and portals do not share a lock or a connection, so a slow server for one account does not delay another. Inbound handling is serialized per login to keep membership and archive updates ordered.

## State

`bridgev2` owns users, logins, portals, ghosts and bridged message metadata. The connector adds a child database with its own `mautrix_xmpp_version` upgrade table, managed through `dbutil.Upgrade` like other mautrix bridges. Its tables are:

- `outbox`: sends awaiting server acceptance and their per-portal order
- `inbox`: decoded inbound events persisted before their XMPP stanza is acknowledged
- `seen`: two-phase inbound identifier claims
- `bridge_origins`: bridge-sent origin IDs suppressed as echoes
- `mucs`: desired room memberships across restarts
- `refs`: raw XMPP stanza ID to bridge message ID mappings
- `cursors`: archive positions per account and conversation
- `caps`: expiring disco#info evidence for rooms and other entities
- `invites`: pending MUC invitations and their encrypted room passwords
- `stream_sessions`: encrypted XEP-0198 resumption identifiers, handled counts and unacknowledged outbound stanza queue
- `omemo_accounts`: sealed OMEMO 2/legacy identity and ratchet state plus desired/enabled status, failure generation and one-time notice state
- `omemo_prepared`: exact encrypted stanza bytes for an outbound job, committed atomically with ratchet advancement
- `omemo_chats`: sticky per-chat encryption policy
- `decision_request`: durable all/numbered/no choices that block affected outbound content until answered, including their private presentation room
- `deferred_inbound`: bounded encrypted inbound stanzas waiting for OMEMO setup before acknowledgement is complete
- `blocks`: per-account blocked JIDs and pending XEP-0191 synchronization state
- `contacts`: accepted XMPP contacts, pending subscription requests and durable subscription/revocation operations
- `spaces`: whether a user has joined their personal space and a bounded re-invite state
- `channels`: known portals and whether they are currently children of the personal space
- `cleanup_jobs`: durable Matrix channel/space deletion snapshots for logout
- `user_preference`: per-Matrix-user connector preferences that survive login changes

Outbox payloads are the source of truth for retries and must remain backwards-compatible across releases. Once a job is terminal its payload is cleared, and terminal bookkeeping rows, delivered or expired inbox rows, expired capabilities and stream sessions, stale invitations and old echo markers are removed by a periodic maintenance loop. Messages parked for an OMEMO decision expire separately after 2 hours: their outbox payload and replay snapshot are deleted, the prompt is retired and the user is notified that the message was not sent. Leaving a room, having membership ended by the room, deleting a chat or logging out removes all connector-owned rows for that conversation or account. Logout first copies the Matrix channel and personal-space IDs into `cleanup_jobs`; that job survives login deletion and removes Matrix channels before the personal space. It never performs XMPP membership or roster changes. Active queued jobs and unexpired resumption state are never removed by age. Personal-space lifecycle events are observed outside portal rooms through a narrow adapter boundary; missing framework hooks are listed in [mautrix-framework-improvements.md](mautrix-framework-improvements.md). `src/store/schema.sql` is the complete v1 baseline schema; later schema changes are numbered migrations and never edits to released tables. See [operations/upgrades.md](operations/upgrades.md). History backfill is paginated through MAM. With automatic history sync enabled (the default), the account discovers recently contacted direct-chat users from the archive, seeds a bounded tail for them, and stores an account-wide archive position. Reconnects import everything after that position for established conversations, while conversations first seen during catch-up use the configured initial-message limit. A server that lacks a global archive query can still use the per-chat MAM cursors; messages removed by server retention cannot be recovered.

## Deliberate limits

- XMPP server features are not uniform. A room exposes only features negotiated for that room and server.
- The bridge is single-active-instance per login. Running two bridge processes for the same login is unsupported because it would create two resources and race archive cursors.
- OMEMO, MIX, audio/video calls and ephemeral messaging are separate feature decisions, not properties of basic XMPP messaging. See `docs/features/advanced/README.md`.
