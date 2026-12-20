> [!WARNING]
> **This project is AI-generated, experimental, and not suitable for usage yet.**
> Do not rely on it for real or important conversations. Use it for testing and evaluation only.
> Data WILL BE LOST eventually. So DO NOT USE.

# mautrix-xmpp

mautrix-xmpp is a Matrix–XMPP double-puppeting bridge built on [mautrix-go](https://github.com/mautrix/go) `bridgev2` and [Mellium XMPP](https://mellium.im/xmpp). It lets Matrix users connect one or more XMPP accounts and use them from Matrix.

Direct chats, MUC group rooms, replies, reactions, edits, retractions, receipts, typing and attachments bridge in both directions. Messages sent from your other XMPP clients also appear in Matrix, and messages sent from Matrix go out through the connected XMPP account. Each XMPP account stays separate and, when personal filtering spaces are enabled, gets its own private Matrix space.

The bridge has not yet been certified against a live Matrix homeserver and real XMPP servers in this repository. Verify it in a test deployment before trusting it with anything important.

## Security and privacy

The bridge is a **trusted plaintext endpoint**. It must receive or decrypt message content to translate it. TLS protects XMPP connections and Matrix encryption protects Matrix rooms, but there is no end-to-end encryption between an XMPP user and a Matrix user through this bridge.

OMEMO 2 and legacy OMEMO 0.3 are enabled by default for each XMPP account. OMEMO protects the XMPP leg from the XMPP server and federation up to this bridge, where content is decrypted; it does not extend end-to-end across the bridge. If the server lacks required PEP support or setup fails definitively, OMEMO is disabled for that account and the owner receives one Matrix notice. Use `!xmpp omemo status` and `!xmpp omemo enable` to inspect or retry it. Receiving OMEMO in a direct chat triggers one background setup retry per failure generation for an auto-disabled account; user-disabled and integrity-failed accounts never recover automatically. When inbound OMEMO enables encryption or recovery succeeds for a direct chat, the bridge sends one local notice in that Matrix DM. When new devices need approval, the bridge bot lists every device and fingerprint covered by one local decision. Reply `all`, the device numbers (for example `1, 3`), or `no` (`alle`/`nein` in German); until then, other outbound content in that conversation is blocked and repeats the prompt. Selected devices are validated atomically, unselected devices remain blocked and are prompted again on the next send, and the answered prompt is edited to its final result without auto-opening another queued decision. Details stay in a private one-to-one chat or the private bot chat; shared rooms receive only a pointer. Encrypted messages never fall back to their cleartext fallback body.

XMPP passwords and OMEMO private state are encrypted at rest using a separate key file and the encryption formats defined in `src/features/security` (OMEMO uses a purpose-derived subkey and account-bound AAD). Back up that key securely and separately from the database—without it, saved logins cannot be restored and OMEMO is disabled rather than regenerated. See [docs/security.md](docs/security.md) for the full security model.

## Features

- Connect multiple XMPP accounts per Matrix user. Accounts are never merged: a chat or room reached through two accounts produces two independent Matrix rooms.
- Log in with a bare JID and password. The bridge verifies the credentials over TLS/SASL before saving them.
- Bridge direct chats and MUC group rooms, including persistent room joins, occupant membership and power levels, room topics, and room-name changes. Incoming direct messages create rooms automatically; first contacts appear as message requests until accepted or replied to. MUC invitations appear as Matrix invitations and are only joined after you accept.
- Use the personal Matrix space as the control for direct contacts. Removing a direct chat from the space revokes the XMPP contact and reopens the chat as a message request; accepting it again re-subscribes. If you leave the space, the bridge re-invites you. Explicitly logging out deletes that account's Matrix channels and personal space; the XMPP account and its room memberships are left untouched so it can be connected again.
- Block and unblock XMPP users from their direct chat, with local filtering and optional XEP-0191 server synchronization. The bridge bot notifies you in its management room whenever a block entry is added or removed.
- Create MUC rooms explicitly, use occupant-scoped private messages, and sync passive room avatars where the XMPP server advertises support.
- Exchange text, replies, edits, retractions, reaction sets, delivery and read receipts, read markers, ephemeral typing notifications, and attachments via XEP-0363 uploads or OOB links. Typing never enters the durable send queue and chat states are advertised through disco#info.
- Backfill history through MAM, automatically discover recently contacted direct chats, and catch up on missed messages after reconnecting when the XMPP server supports it.
- Queue outgoing messages with retries and deduplicate inbound copies across live messages, carbons, and MAM.
- OMEMO 2 (with SCE content) and legacy OMEMO 0.3 for direct chats, with per-device trust, automatic setup and recovery, one-time failure notices, local chat-enabled notices, per-chat automatic/encrypted/plaintext policy, and Matrix commands (`!xmpp omemo status|enable|disable|devices|trust|verify|reject|reset|chat`).
- Automatic bidirectional presence: XMPP roster availability updates Matrix ghost presence, and the owner's Matrix presence drives the XMPP account's presence (`online`/`unavailable`/`offline` mapped to available/away). Use `!xmpp presence auto|online|away` to choose the mode and `!xmpp presence <contact>` to inspect cached roster availability. Matrix clients may not display ghost presence reliably.

MAM, carbons, MUC, and HTTP file upload are optional XMPP server features. Without them, the corresponding bridge features are unavailable or degraded.

### Not supported

- OMEMO in group chats, and edits/reactions/replies in legacy OMEMO 0.3 chats. Encrypted MUC content appears as a placeholder and such rooms fail closed for outbound content.
- MIX.
- Voice/video calls, polls, and disappearing messages.
- Full cross-protocol formatting parity. Formatting is limited to a safe subset with a plain-text fallback.
- Importing MUC private-message history or sent carbons for MUC private messages.
- Comprehensive MUC configuration synchronization after room creation.

See [docs/features/README.md](docs/features/README.md) for detailed behavior and limits.

## Requirements

- A Matrix homeserver with appservice support: **Tuwunel** (preferred) or **Synapse**.
- PostgreSQL for production. SQLite is available through `bridgev2` but is not intended for concurrent production use.
- One or more XMPP accounts on servers that provide TLS.
- The Go toolchain version declared in `go.mod` to build from source, or Docker.

## Quick start

Release images are published to `ghcr.io/plauderparty/mautrix-xmpp` with release tags and a rolling tag. The release workflow defines the versioning, supported platforms, and retention policy; pin a release tag for reproducible deployments. Prebuilt Linux binaries are also attached to GitHub Releases.

### Docker (recommended)

Copy the example Compose file and replace its image tag with the release tag you want to run:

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

Edit `data/config.yaml` with your homeserver and appservice details, PostgreSQL connection string, and set `network.xmpp.encryption_key_file` to the mounted encryption key file. `network.xmpp.language` selects the default interface language (`en` or `de`, default English). The available connector settings are documented in `src/connector/example-config.yaml`.

Optionally set `network.xmpp.upload_service` if XEP-0363 discovery does not find the upload component, and `network.xmpp.allow_real_jid` if non-anonymous MUC rooms should use disclosed real JIDs.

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

Edit `/var/lib/mautrix-xmpp/config.yaml`, setting `network.xmpp.encryption_key_file` to the key file created above, then generate the registration:

```sh
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

Register the generated `registration.yaml` with your Tuwunel or Synapse homeserver, then start the bridge:

```sh
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml
```

Full deployment instructions, including homeserver registration details, are in [docs/operations/deployment.md](docs/operations/deployment.md).

## Connect an XMPP account

1. Message the bridge bot in Matrix and choose the XMPP account login option.
2. Enter the bare JID, a group-chat nickname (or `-` to use the JID localpart), and the password. The bridge verifies the credentials over TLS/SASL before saving the encrypted password.
3. Start a direct chat from the bridge bot with `!xmpp start-chat <jid>`.
4. Join a MUC room with `!xmpp start-chat muc:<room>@<service>`, or create one with `!xmpp start-chat muc-new:<room>@<service>`.

Use `help` in the management room for the normal command list, `help dev` for every command available to your account, and `help <command>` for detailed argument descriptions. Commands are limited to one per second per Matrix user. Bridge messages, help and login instructions are available in English and German; choose the configured default with `network.xmpp.language`, or set a personal override with `!xmpp language <en|de>` and clear it with `!xmpp language reset`. Existing command names and arguments are identical in every language.

When you have more than one XMPP login, pass the login's bare JID as the first argument so the bridge uses the right account.

Unsolicited XMPP direct messages create a Matrix room marked as a message request; accepting the request or replying clears the request state. XMPP has no network-side message-request handshake, so this state is tracked by the bridge. Use the bridge block-user command or a supporting Matrix client to block a direct peer; blocking is enforced locally and synchronized with XEP-0191 when the server supports it. Incoming MUC invitations are never accepted automatically.

## Operations

- **Backups:** Back up the PostgreSQL database, bridge configuration, appservice registration, and the encryption key file. Store the key separately from the database. Without the key, saved XMPP passwords and OMEMO state cannot be decrypted.
- **Updates:** Back up first, change the image tag or binary, then restart. Database migrations are forward-only; to roll back, restore the previous database backup and matching encryption key before running the older version. See [release operations](docs/operations/releases.md) and [upgrade policy](docs/operations/upgrades.md).
- **Monitoring:** Watch logs for failed sends, dead-lettered outbox jobs, and repeated reconnects. A queued job stuck in the `dead` state needs operator attention. Do not manually delete pending or sending rows.
- **Single process:** Run one bridge process for a given set of XMPP logins. Running multiple replicas opens duplicate XMPP resources and races archive cursors.
- **Network exposure:** Expose the appservice listener only to the homeserver or a trusted reverse proxy. The provisioning API can add accounts and start chats and must be authenticated by the homeserver/appservice token.

## Reset the bridge database

Resetting the bridge database permanently deletes all bridge state, including XMPP logins and encrypted passwords, portal and message mappings, OMEMO state, queued messages, and deduplication data. Back it up first if you need any of it. The separate encryption key file is not removed.

The bridge uses the PostgreSQL database configured in `database.uri` in `data/config.yaml` (or `/var/lib/mautrix-xmpp/config.yaml` for a source install). Every table in that database belongs to the bridge—including the `bridgev2` tables (`user`, `portal`, `message`, and so on), the `mx_*` Matrix state tables, the `crypto_*` tables, and the `mautrix_xmpp_*` tables—so do not share the database with another application. To start over with an empty schema, stop the bridge and run:

```sh
docker compose stop mautrix-xmpp

psql "postgres://user:password@host/database?sslmode=disable" <<'SQL'
DROP SCHEMA public CASCADE;
CREATE SCHEMA public;
SQL

docker compose start mautrix-xmpp
```

Replace the connection string with `database.uri` from your configuration and, for a source installation, stop the bridge process instead of using `docker compose`. Run `psql` as the role in `database.uri`; if you use an administrator role instead, make sure the bridge role can create objects in the recreated `public` schema (for example, by transferring schema ownership to it). The bridge recreates all tables and runs migrations on its next start. Users must log in to their XMPP accounts again, and previously created Matrix rooms and ghosts remain on the homeserver until you clean them up.

## Documentation

- [Deployment](docs/operations/deployment.md) — setup, configuration, registration, backups, and monitoring
- [Security model](docs/security.md) — trust boundary, credentials, identity, and stored data
- [Feature map](docs/features/README.md) — detailed protocol behavior, limits, and tests
- [Releases](docs/operations/releases.md) — versioning, images, and retention
- [Upgrades](docs/operations/upgrades.md) — dependency policy, upgrade checklist, and rollback
- [Architecture](docs/architecture.md) — design and delivery guarantees

## Development

The Go version declared in `go.mod` and Python 3 are required. GitHub Actions only run when a release is started manually, so run the checks locally before committing:

```sh
git config core.hooksPath .githooks
./scripts/check.sh
```

The check script runs formatting, `go vet`, the test suite with the race detector, a source build, and the release helper tests. The pre-commit hook runs the same script; `git commit --no-verify` bypasses it when necessary.

See [docs/architecture.md](docs/architecture.md) and the per-feature guides in [docs/features/README.md](docs/features/README.md) for implementation details.

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
