# Architecture

Three layers keep protocol, Matrix and delivery rules independently testable:

| Layer | Path | Responsibility |
| --- | --- | --- |
| Matrix adapter | `src/connector` | bridgev2 connector, login flow, Matrix conversion, spaces, commands/notices |
| Account runtime | `src/engine` | reconnect loop, durable outbox/inbox, archive sync, MUC, blocking, OMEMO orchestration |
| XMPP | `src/xmpp/{wire,client,conn}` | bounded XML and stanza codecs, Mellium session/TLS/SASL, XEP-0198 transport contract |

Domain rules live in `src/features` and depend only on lower-level features and the standard library (nested XML codecs may import `xmpp/wire`). Direction and forbidden imports are enforced by `src/internal/archtest`; local `AGENTS.md` files carry ownership and invariants.

## Identity and scope

One XMPP account is one bare JID owned by one Matrix user. A portal is always scoped to a login: direct `dm:<peer bare JID>`, MUC `muc:<room bare JID>`, MUC private `pm:<room>/<occupant>`. The same peer reached by two accounts is two portals. Ghosts use `xmpp:<bare JID>` only when the room discloses the real JID and policy allows it; otherwise MUC occupants use room-scoped `muc:<room>/<occupant ID>` identities. Hidden real JIDs must not leak.

## Delivery and identity

A message can arrive live, via carbon and via MAM. All copies carry overlapping stable identifiers; the engine tests every key against the two-phase dedup store and delivers at most once. Content is never a dedup key. Archive ID, XEP-0359 stanza ID, origin ID and explicit remote ID have distinct roles; raw stanza IDs are used only with sender/chat scope where stronger IDs are absent.

Outbound sends become durable jobs in the `mautrix_xmpp_outbox` table before network I/O, with a stable origin ID. Per-portal workers preserve order; one portal's slow join does not block another. Without XEP-0198 completion means only that the socket accepted the write; with it, completion waits for server acknowledgement. Ambiguous writes are marked uncertain, never retried blindly. Prepared OMEMO ciphertext and ratchet state are committed together so retries resend identical bytes.

Inbound decoded events are persisted before the stanza is acknowledged, delivered through a claim, released on failure and committed only after bridgev2 accepts them. MAM/carbon copies are skipped for blocked JIDs before decryption or inbox persistence.

User avatars are synchronized outside the message pipeline. The engine keeps bounded per-JID avatar caches, fetches vCard/PEP data on its own worker session, publishes the owner's vCard/PEP/presence hash from a desired state, and reports verified changes through queued sink callbacks. The connector coalesces ghost updates and owns Matrix profile reconciliation; Matrix profile avatars are authoritative, with double puppeting as the proper Matrix-profile path for live XMPP-side owner changes and the owner ghost avatar as the no-double-puppet fallback.

## State

Connector tables use a child database with its own version table, managed through `dbutil`. See `src/store/schema.sql`, numbered `schema_v*.sql` migrations and `src/store/AGENTS.md` for the table list and retention rules. Active queued work, unexpired resumption state and per-account block lists are preserved; terminal rows, stale claims, invitations, capabilities, old echo markers and held OMEMO messages past their window are cleaned periodically. Deletion of a chat/account/space removes connector-owned rows and in-memory caches in the required order; logout cleanup jobs survive login deletion.

## Limits

- XMPP feature support varies by server and room; capabilities are advertised only when both inbound and outgoing paths exist.
- XEP-0198 resumption is optional; without it a successful write is not proof of delivery.
- One active bridge process per account; two writers would fork ratchet/presence state and race cursors.
- MUC configuration sync is limited to creation-time settings plus name/topic changes.
- See [protocols](protocols.md) for the implemented standards and known gaps.
