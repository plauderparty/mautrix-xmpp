> [!WARNING]
> Made with AI! This is currently in ALPHA-state and being developed. It is working reliable but not checked independently.

# mautrix-xmpp

A Matrix–XMPP bridge built on [mautrix-go](https://github.com/maunium/go): connect one or more XMPP accounts to Matrix.

## Features

| Feature | Description |
| --- | --- |
| Multiple XMPP accounts | Connect several accounts per Matrix user; portals, archives and blocks stay per account. |
| Direct chats | One-to-one messaging with message-request handling until accepted or answered. |
| Group chats (MUC) | Join/create rooms, membership/roles, topics, names, manual invitations, room avatars and occupant-scoped private messages. |
| Rich messaging | Replies, edits, retractions, reactions, read receipts, typing indicators and contact display names. |
| Media | XEP-0363 upload/download previews, OOB attachments and XEP-0454 encrypted direct-chat media. |
| Presence | Own-presence sync with configurable modes, entity capabilities and aggregated roster presence for accepted contacts. |
| User avatars | Matrix profile avatars sync to all linked XMPP accounts; XMPP contact avatars sync to Matrix ghosts via vCard/XEP-0153 and PEP/XEP-0084; double puppeting propagates live owner XMPP changes back to the Matrix profile. |
| OMEMO encryption | OMEMO 2 and legacy 0.3 direct chats with trust decisions, fingerprints, fail-closed policy and encrypted history/media. |
| Reliable delivery | Durable outbox, deduplication, retry, XEP-0198 acknowledgements and bounded MAM history catch-up. |
| Blocking | Local per-account blocking, optional XEP-0191 server sync and management-room notices. |
| Localization | English and German bot copy; per-user language override with commands unchanged. |

### Protocol support

The bridge implements the standards needed for a Matrix↔XMPP messaging bridge and refuses to claim features it cannot preserve faithfully. “Not feasible” means there is no interoperable standard or the bridge model cannot uphold the required guarantee. Standards not listed are not implemented. Detailed mappings and test references are in [docs/protocols.md](docs/protocols.md).

| Standard | Status | Notes |
| --- | --- | --- |
| RFC 6120 (core, TLS, SASL, streams, IQ) | Supported | Bounded XML, verified TLS, SCRAM/PLAIN after TLS, stream errors; comments, PIs and directives rejected. |
| RFC 6121 (stanzas, roster, presence) | Supported | Direct and group chat, subscriptions, roster and presence. |
| RFC 7622 (JIDs) | Supported | Parsing, normalization and IDNA; DNS is handled by transport discovery. |
| XEP-0030 (service discovery) | Supported | Server, room and component discovery with expiring cache entries. |
| XEP-0115 (entity capabilities) | Partial | Own node and querying; no persistent global caps cache. |
| XEP-0198 (stream management) | Supported | Acknowledgements, post-SASL resumption, bounded replay, expiry and 32-bit counter wrap. |
| XEP-0199 (ping) | Supported | Server and client liveness checks. |
| XEP-0280 / XEP-0297 (carbons / forwarding) | Supported | Live copies are deduplicated across carbon, MAM and direct delivery. |
| XEP-0313 / XEP-0059 (MAM / RSM) | Partial | Bounded catch-up and pagination; missing RSM fields use conservative fallbacks. |
| XEP-0359 (stanza IDs) | Supported | Archive, origin and stanza IDs are scoped and deduplicated. |
| XEP-0184 / XEP-0333 (receipts / markers) | Supported | Best-effort delivery and read markers. |
| XEP-0085 (chat states) | Supported | Typing indicators; ephemeral and never create portals. |
| XEP-0308 (message correction) | Partial | Edits work in plaintext and OMEMO 2; legacy OMEMO cannot carry them and fails visibly. |
| XEP-0424 / XEP-0444 / XEP-0461 (retraction / reaction / reply) | Partial | Full in plaintext and OMEMO 2; legacy OMEMO carries reactions/replies outside encryption and cannot retract. |
| XEP-0426 / XEP-0428 / XEP-0334 (fallback / hints) | Partial | Bounded fallback and hint handling; unsupported markup retains text. |
| XEP-0071 / XEP-0004 / XEP-0066 (XHTML / data forms / OOB) | Partial | Safe formatting subset and OOB media; unknown markup falls back to text. |
| XEP-0045 (multi-user chat) | Partial | Join/leave, occupants, roles, name, topic and mediated invitations; full room configuration is not mapped. |
| XEP-0249 (direct invitations) | Supported | Incoming invitations can be accepted or rejected in Matrix; XMPP defines no standard decline stanza for this format. |
| XEP-0363 (HTTP upload) | Supported | Discovery, size limits, PUT headers from the slot and SSRF-safe validation. |
| XEP-0191 (blocking) | Supported | Local enforcement, optional server list sync and reconnect reconciliation. |
| XEP-0054 / XEP-0153 (vCard / vCard avatar) | Supported | Bounded passive images and hash-preserving presence updates. |
| XEP-0084 / XEP-0163 (PEP user avatar) | Partial | Avatar data and metadata; pointer/third-party avatar extensions are not implemented. |
| XEP-0486 (room avatars) | Partial | Experimental room avatar sync where the room exposes compatible metadata. |
| XEP-0384 (OMEMO 2) | Partial | Direct chats, trust decisions and encrypted media; PEP subscriptions, heartbeats, opt-out and group encryption are planned. |
| Legacy OMEMO 0.3 | Partial | Direct chats with transactional ratchet state; metadata restrictions listed above. |
| XEP-0369 and related MIX standards | Planned | In scope when the room model can be represented without semantic loss. |
| XEP-0447 / XEP-0448 (stateless file sharing) | Planned | In scope for interoperable media exchange. |
| Voice/video calls (Jingle/XEP-0166 etc.) | Not feasible | Requires a media and signaling gateway, not messaging translation. |
| Polls | Not feasible | No sufficiently interoperable XMPP standard maps polls faithfully to Matrix. |
| Disappearing messages | Not feasible | Durable bridge queues and Matrix homeserver retention cannot uphold sender-controlled expiry end to end. |

Multi-account isolation is per login/bare JID. One bridge process may own many users, accounts and chats, but each account must have only one active writer process.

Protocol details and code/test references are in [docs/protocols.md](docs/protocols.md).

The bridge is a **trusted plaintext endpoint** for translation. OMEMO protects the XMPP leg to the bridge; Matrix encryption protects the Matrix leg to the bridge. Neither is end-to-end between an XMPP user and Matrix user. See [security](docs/security.md).

## Requirements

- Matrix homeserver with appservice support: **Tuwunel** (preferred) or **Synapse**.
- PostgreSQL for production (SQLite exists but is not for concurrent production use).
- XMPP accounts whose servers provide TLS. MAM, carbons, MUC, blocking and upload are optional and degrade as documented.
- Go version from `go.mod`, or Docker.

Run one bridge process per account set. Two replicas create duplicate resources and race archive cursors.

## Docker quick start

```sh
cp docker-compose.example.yaml docker-compose.yaml
sudo install -d -m 700 -o 65532 -g 65532 data
sudo openssl rand -base64 32 | sudo tee data/xmpp-encryption.key >/dev/null
sudo chown 65532:65532 data/xmpp-encryption.key && sudo chmod 600 data/xmpp-encryption.key
docker compose run --rm mautrix-xmpp -c /data/config.yaml -e
# Edit data/config.yaml (homeserver, appservice, PostgreSQL, encryption_key_file).
docker compose run --rm mautrix-xmpp -c /data/config.yaml -r /data/registration.yaml
docker compose up -d
```

Copy `network.xmpp.upload_service` if upload discovery misses the component; set `allow_real_jid` for disclosed real JIDs in non-anonymous rooms. Register `registration.yaml` with the homeserver and keep its secret private. Full options are in [deployment](docs/operations/deployment.md) and `src/connector/example-config.yaml`.

## Source quick start

```sh
go build -o mautrix-xmpp ./src/cmd/mautrix-xmpp
install -d -m 700 /var/lib/mautrix-xmpp
openssl rand -base64 32 > /var/lib/mautrix-xmpp/xmpp-encryption.key
chmod 600 /var/lib/mautrix-xmpp/xmpp-encryption.key
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -e
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

## Connect an account

1. Message the bot and choose the XMPP login option.
2. Enter the bare JID, group-chat nickname (`-` uses the JID local part), and password. Credentials are proven over TLS/SASL before encrypted storage.
3. Start a direct chat with `!xmpp start-chat <jid>`, join `muc:<room>@<service>`, or create `muc-new:<room>@<service>`.
4. Unsolicited DMs appear as message requests until accepted or answered. MUC invitations are manual. Use `!xmpp help`, `!xmpp help dev` and `!xmpp help <command>`; commands are limited to one per second per user.
5. Language defaults to English; `!xmpp language de` overrides it per user and `!xmpp language reset` clears it.

## Operations

- **Back up** the database, config, registration and encryption key separately. Without the key, logins cannot be restored and OMEMO stays disabled rather than regenerating identity.
- **Upgrade** by changing the image tag/binary then restarting. Migrations are forward-only; roll back only by restoring the previous database and matching key. See [releases](docs/operations/releases.md) and [upgrades](docs/operations/upgrades.md).
- **Monitor** reconnects and `mautrix_xmpp_outbox` rows in `dead` state. Never delete `queued`/`sending` rows manually; OMEMO approval rows expire after two hours. See [deployment](docs/operations/deployment.md).
- **Reset** is destructive: stop the bridge, drop/recreate the database schema, restart and log in again. The key file remains. Matrix rooms are not deleted automatically.

## Documentation

- [Deployment](docs/operations/deployment.md) · [Security](docs/security.md) · [Architecture](docs/architecture.md)
- [Features](docs/features/README.md) · [Protocol compliance map](docs/protocols.md)
- [Releases](docs/operations/releases.md) · [Upgrades](docs/operations/upgrades.md)
- [Framework gaps](docs/mautrix-framework-improvements.md)

## Development

```sh
./scripts/check.sh
```

Formatting, vet, race tests, build and release-helper checks run locally; CI does not run on push. See [releases](docs/operations/releases.md).

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
