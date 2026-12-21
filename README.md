> [!WARNING]
> **Early release:** back up the database, config and encryption key regularly. Do not use this bridge for irreplaceable conversations yet.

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

### Not supported

- OMEMO in group chats.
- Voice/video calls, polls and disappearing messages.
- MIX.
- XEP-0447/0448 stateless file sharing.
- Direct XEP-0249 room invitations.
- Complete MUC configuration sync beyond creation settings, name and topic.
- Full XEP-0384 PEP subscriptions, heartbeats, opt-out and group encryption.
- XEP-0198 resumption currently uses a non-compliant pre-auth flow and lacks counter wrap handling.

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
