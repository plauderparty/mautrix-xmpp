> [!WARNING]
> **ALPHA / Testing:** This AI-generated bridge is experimental and has not yet been validated against live Matrix and XMPP servers in this repository. Do not use it for important conversations—data loss is expected.

# mautrix-xmpp

mautrix-xmpp is a Matrix–XMPP bridge built on the [mautrix framework](https://github.com/mautrix/go), letting Matrix users connect and use one or more XMPP accounts from Matrix.

## Features

| Feature | Description |
|---|---|
| Multiple XMPP accounts | Connect several accounts without merging them; chats reached through different accounts remain separate in Matrix. |
| Direct chats | Message XMPP contacts from Matrix. New contacts appear as message requests until you accept them or reply. |
| Group chats | Join and create XMPP group rooms, with invitations accepted manually and room membership, roles, topics, and names reflected in Matrix. |
| Rich messaging | Exchange text, replies, edits, retractions, reactions, read receipts, typing indicators, and file attachments. |
| Message history | Load recent conversations and catch up on missed messages after reconnecting when your XMPP server supports it. |
| Reliable delivery | Retry outgoing messages and avoid showing duplicate copies of incoming messages. |
| OMEMO encryption | Encrypt direct chats with OMEMO, verify contacts' devices, and choose encryption behavior per chat. |
| Presence | Share availability between Matrix and XMPP where supported by your clients. |
| Blocking | Block and unblock XMPP users from Matrix, with synchronization to the XMPP server when available. |
| Contact management | Manage direct contacts through a personal Matrix space: removing a chat revokes the contact and reopens it as a message request. |

Some features depend on optional XMPP server support. Without message archive, carbon copies, group rooms, file uploads, or server-side blocking, the corresponding bridge features may be unavailable or reduced.

### Not supported

- OMEMO in group chats. Encrypted group-chat content is not displayed, and outgoing messages in those rooms are blocked. Edits, reactions, and replies are also unavailable in legacy OMEMO 0.3 chats.
- Voice and video calls, polls, and disappearing messages.
- Full formatting parity between Matrix and XMPP. Formatting is reduced to a safe subset with a plain-text fallback.
- Importing the history of one-to-one conversations held inside group rooms, including copies sent from other XMPP clients.
- Complete synchronization of group-room settings after a room is created.

See the [feature guide](docs/features/README.md) for detailed behavior and limitations.

## Requirements

- A Matrix homeserver with appservice support: **Tuwunel** (preferred) or **Synapse**.
- PostgreSQL for production. SQLite is available but is not intended for concurrent production use.
- One or more XMPP accounts on servers that support TLS.
- Docker, or the Go version declared in `go.mod` if you build from source.

## Quick start

Published container images are available at `ghcr.io/plauderparty/mautrix-xmpp`. Pin a release tag for reproducible deployments. Prebuilt Linux binaries are also available on GitHub Releases.

### Docker (recommended)

Copy the example Compose file and replace its image tag with the release you want to run:

```sh
cp docker-compose.example.yaml docker-compose.yaml
```

Prepare the data directory and encryption key with the ownership expected by the container:

```sh
sudo install -d -m 700 -o 65532 -g 65532 data
sudo openssl rand -base64 32 | sudo tee data/xmpp-encryption.key >/dev/null
sudo chown 65532:65532 data/xmpp-encryption.key
sudo chmod 600 data/xmpp-encryption.key
```

Generate the example configuration:

```sh
docker compose run --rm mautrix-xmpp -c /data/config.yaml -e
```

Edit `data/config.yaml` with your Matrix homeserver and appservice details, PostgreSQL connection string, and set `network.xmpp.encryption_key_file` to the mounted encryption key file. `network.xmpp.language` selects the bot language (`en` or `de`, default English). The available connector settings are documented in `src/connector/example-config.yaml`.

Set `network.xmpp.upload_service` if file-upload discovery does not find the right component, and `network.xmpp.allow_real_jid` if non-anonymous group rooms should use disclosed real XMPP addresses.

Generate the appservice registration:

```sh
docker compose run --rm mautrix-xmpp -c /data/config.yaml -r /data/registration.yaml
```

Register `data/registration.yaml` with your Tuwunel or Synapse homeserver, keeping its token secret, then start the bridge:

```sh
docker compose up -d
```

### From source

```sh
go build -o mautrix-xmpp ./src/cmd/mautrix-xmpp
install -d -m 700 /var/lib/mautrix-xmpp
openssl rand -base64 32 > /var/lib/mautrix-xmpp/xmpp-encryption.key
chmod 600 /var/lib/mautrix-xmpp/xmpp-encryption.key
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -e
```

Edit `/var/lib/mautrix-xmpp/config.yaml` and set `network.xmpp.encryption_key_file` to the key file created above. Then generate the registration:

```sh
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

Register the generated `registration.yaml` with your Tuwunel or Synapse homeserver, then start the bridge:

```sh
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml
```

For full deployment instructions, including homeserver registration, see the [deployment guide](docs/operations/deployment.md).

## Connect an XMPP account

1. Message the bridge bot in Matrix and choose the XMPP account login option.
2. Enter your XMPP address, a group-chat nickname (or `-` to use the address's local part), and your password. The bridge verifies the credentials over TLS before saving the password in encrypted form.
3. Start a direct chat with `!xmpp start-chat <jid>`.
4. Join a group room with `!xmpp start-chat muc:<room>@<service>`, or create one with `!xmpp start-chat muc-new:<room>@<service>`.

Use `help` in the management room for common commands, `help dev` for every command available to your account, and `help <command>` for detailed arguments. Commands are limited to one per second per Matrix user.

When you have more than one XMPP account connected, pass the account's XMPP address as the first argument so the bridge uses the right account.

Bridge messages, help, and login instructions are available in English and German. Set the server default with `network.xmpp.language`, or choose a personal language with `!xmpp language <en|de>` and clear it with `!xmpp language reset`. Command names and arguments are the same in every language.

Incoming group-room invitations are never accepted automatically. New direct contacts appear as message requests until you accept the request or reply; this status is tracked by the bridge because XMPP has no equivalent message-request handshake.

## Security and privacy

The bridge must read message content to translate between protocols, so it is a **trusted plaintext endpoint**. XMPP TLS protects the connection to the XMPP server, and Matrix encryption protects the Matrix side up to the bridge, but neither provides end-to-end encryption between an XMPP user and a Matrix user through the bridge.

OMEMO 2 and legacy OMEMO 0.3 are enabled by default for each XMPP account when the server supports them. OMEMO protects messages on the XMPP side up to the bridge, where they are decrypted; it does not extend end-to-end across the bridge. If the server lacks required support or setup fails, OMEMO is disabled for that account and the owner is notified once. Use `!xmpp omemo status` and `!xmpp omemo enable` to inspect or retry it. New or changed devices require your approval before encrypted traffic can continue, and messages that cannot be decrypted never fall back to plaintext.

XMPP passwords and OMEMO private state are encrypted at rest with a key stored separately from the database. Back up that key securely and separately from the database: without it, saved logins cannot be restored and OMEMO is disabled rather than regenerated. See the [security model](docs/security.md) for details.

## Operations

- **Backups:** Back up the database, bridge configuration, appservice registration, and encryption key. Store the key separately from the database.
- **Updates:** Back up first, then change the image tag or binary and restart. Database migrations are forward-only; to roll back, restore the previous database backup and matching encryption key before starting the older version. See [release operations](docs/operations/releases.md) and the [upgrade policy](docs/operations/upgrades.md).
- **Monitoring:** Watch logs for repeated connection failures and messages that cannot be delivered. A queued message stuck in the `dead` state needs operator attention, and pending or sending database rows must not be deleted manually.
- **Single process:** Run one bridge process for a given set of XMPP accounts. Multiple replicas open duplicate XMPP connections and interfere with message history synchronization.
- **Network exposure:** Expose the appservice listener only to your Matrix homeserver or a trusted reverse proxy. The provisioning API can add accounts and start chats, so it must be authenticated by the homeserver and appservice tokens.

## Reset the bridge database

Resetting the bridge database permanently deletes all bridge state, including XMPP logins and encrypted passwords, room and message mappings, OMEMO state, queued messages, and deduplication data. Back it up first if you need any of it. The separate encryption key file is not removed.

The bridge uses the PostgreSQL database configured in `database.uri` in `data/config.yaml` (or `/var/lib/mautrix-xmpp/config.yaml` for a source install). Every table in that database belongs to the bridge, so do not share it with another application. To start over with an empty schema, stop the bridge and run:

```sh
docker compose stop mautrix-xmpp

psql "postgres://user:password@host/database?sslmode=disable" <<'SQL'
DROP SCHEMA public CASCADE;
CREATE SCHEMA public;
SQL

docker compose start mautrix-xmpp
```

Replace the connection string with `database.uri` from your configuration. For a source installation, stop the bridge process instead of using `docker compose`. Run `psql` as the role in `database.uri`; if you use an administrator role instead, make sure the bridge role can create objects in the recreated `public` schema, for example by transferring schema ownership to it.

The bridge recreates all tables and runs migrations on its next start. Users must log in to their XMPP accounts again. Previously created Matrix rooms and bridge users remain on the homeserver until you remove them.

## Documentation

- [Deployment](docs/operations/deployment.md) — setup, configuration, registration, backups, and monitoring
- [Security model](docs/security.md) — trust boundary, credentials, identity, and stored data
- [Feature guide](docs/features/README.md) — detailed behavior, limits, and protocol support
- [Releases](docs/operations/releases.md) — versioning, images, and retention
- [Upgrades](docs/operations/upgrades.md) — dependency policy, upgrade checklist, and rollback

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
