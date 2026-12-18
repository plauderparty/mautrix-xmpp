# Architecture

The bridge has three layers. Each layer has a narrow contract so that protocol mistakes, Matrix integration and delivery guarantees can be tested independently.

| Layer | Location | Responsibility |
| --- | --- | --- |
| Matrix integration | `src/connector` | `bridgev2` connector, login flow, Matrix conversions, spaces, capabilities |
| Account runtime | `src/runtime` | Reconnects, inbound deduplication, durable outbox, archives, chat membership |
| XMPP | `src/xmppwire`, `src/xmppclient` | Stanzas and XEPs, Mellium session establishment, transport |

Domain rules live under `src/features`. They do not depend on `bridgev2` or on a network connection, which makes them deterministic and cheap to test.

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

The other direction uses a durable outbox:

1. The connector persists an intent with a bridge-generated origin ID and returns a pending Matrix response.
2. A connection worker sends the stanza.
3. Only after the transport accepts the write is the outbox row marked sent and the pending Matrix event completed. This is a write acknowledgement, not a server persistence guarantee.
4. A crash before step 3 causes a resend with the same origin ID. A crash after sending but before marking may cause a duplicate in another XMPP client if that client does not deduplicate origin IDs. No protocol can make the remote side exactly-once without its cooperation. The bridge itself never duplicates the Matrix event or the bridge's own outbox.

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

- `outbox`: durable sends and delivery state
- `seen`: two-phase inbound identifier claims
- `bridge_origins`: bridge-sent origin IDs suppressed as echoes
- `mucs`: desired room memberships across restarts
- `refs`: raw XMPP stanza ID to bridge message ID mappings
- `cursors`: archive positions per account and conversation

Outbox payloads are the source of truth for retries and must remain backwards-compatible across releases. Schema changes are numbered migrations in `src/store/schema.sql`, not edits to released tables. See [operations/upgrades.md](operations/upgrades.md). History backfill is paginated through MAM; a stored MAM cursor is caught up after reconnect for chats that have been backfilled.

## Deliberate limits

- XMPP server features are not uniform. A room exposes only features negotiated for that room and server.
- The bridge is single-active-instance per login. Running two bridge processes for the same login is unsupported because it would create two resources and race archive cursors.
- OMEMO, MIX, audio/video calls and ephemeral messaging are separate feature decisions, not properties of basic XMPP messaging. See `docs/features/advanced/README.md`.
