# Deployment

## Requirements

- A Matrix homeserver with appservice support. Synapse is the recommended first target.
- PostgreSQL for the bridge database in production. The SQLite driver is available through `bridgev2` but is not intended for concurrent production use.
- XMPP accounts on servers that provide TLS. Message archive (MAM), carbons, MUC and HTTP upload are optional server features; without them the corresponding bridge features degrade as documented.
- The Go toolchain version declared in `go.mod` to build from source, or Docker.

The bridge is one process. Do not run two replicas for the same set of XMPP logins: each would open a second XMPP resource and race archive cursors.

## Deploy with Docker

Published release images use `ghcr.io/plauderparty/mautrix-xmpp` with release tags and a rolling tag. Pinning a release is recommended: the release workflow retains only the configured number of release images.

Copy `docker-compose.example.yaml` to `docker-compose.yaml` and replace its image tag with the chosen release if desired. The example mounts `./data`, runs as its configured container user, and publishes the appservice port only on loopback.

Prepare `/data` and the encryption key with the ownership from the example Compose service:

```sh
sudo install -d -m 700 -o 65532 -g 65532 data
sudo openssl rand -base64 32 | sudo tee data/xmpp-encryption.key >/dev/null
sudo chown 65532:65532 data/xmpp-encryption.key
sudo chmod 600 data/xmpp-encryption.key
```

Generate the example configuration with the same image and volume:

```sh
docker compose run --rm mautrix-xmpp -c /data/config.yaml -e
```

Configure `data/config.yaml` as described below, then generate the registration into the mounted directory:

```sh
docker compose run --rm mautrix-xmpp -c /data/config.yaml -r /data/registration.yaml
```

Register `data/registration.yaml` with the homeserver and start the service:

```sh
docker compose up -d
```

To upgrade later, back up first, change the image tag in `docker-compose.yaml`, then run `docker compose pull` and `docker compose up -d`. A rolling tag is also available, but following it does not make the deployed version obvious. See [release operations](releases.md) for retention and rollback limits.

## 1. Build and create the encryption key

```sh
go build -o mautrix-xmpp ./src/cmd/mautrix-xmpp
install -d -m 700 /var/lib/mautrix-xmpp
openssl rand -base64 32 > /var/lib/mautrix-xmpp/xmpp-encryption.key
chmod 600 /var/lib/mautrix-xmpp/xmpp-encryption.key
```

The key encrypts XMPP passwords and OMEMO private state. The key file format and permissions are enforced by `src/features/security`; it must not be stored in the bridge database and must be included in backups. Losing it requires every user to log in again and prevents decrypting saved OMEMO state.

## 2. Generate configuration and registration

```sh
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -e
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

With the examples in this guide the configuration is at `/var/lib/mautrix-xmpp/config.yaml`; when using Docker it is `data/config.yaml`. The generated configuration is commented. Fill in:

- homeserver address and domain, appservice listener/id/token, and bot username;
- the PostgreSQL connection string;
- `network.xmpp.encryption_key_file` set to the key path created above;
- optionally `network.xmpp.language` set to `en` (default) or `de` for the bridge bot language;
- optionally `network.xmpp.upload_service` if automatic XEP-0363 discovery does not find the component;
- `network.xmpp.allow_real_jid` if non-anonymous MUC rooms should use disclosed real JIDs.

Register `registration.yaml` with the homeserver. For Synapse, copy it to the configured appservice directory and reference it from `homeserver.yaml`; keep its token secret. It contains the appservice token, while the bridge database stores encrypted XMPP passwords and message mappings.

Start the bridge. On first start it runs `bridgev2` migrations and the connector's versioned `dbutil` upgrades, creating the `mautrix_xmpp_*` tables and the `mautrix_xmpp_version` table.

## 3. Log in and bridge chats

1. Message the bridge bot and use the login command to choose “XMPP account”.
2. Enter the bare JID, group-chat nickname (or `-` to use the JID localpart), and password. The bridge proves the credentials over TLS/SASL before saving the encrypted password.
3. Use the standard start-chat command for a direct chat: `!xmpp start-chat <jid>`.
4. Join a group room: `!xmpp start-chat muc:<room>@<service>`. Prefix with the XMPP login ID when the user has more than one account.
5. Each login gets a private space in the user's Matrix client. Portals are account-scoped and are added to that space.

Unsolicited XMPP DMs create portal rooms marked as message requests; accepting or replying clears the request. Blocking a direct peer is enforced locally and synchronized with XEP-0191 when the server supports it. Servers without XEP-0191 still support local blocking. MUC invitations are not accepted automatically.

## 4. Backups and monitoring

Back up:

- the PostgreSQL database, including `mautrix_xmpp_outbox`, `mautrix_xmpp_seen`, `mautrix_xmpp_mucs` and the reference/cursor tables;
- the encryption key file, separately (it also protects OMEMO private keys and ratchet sessions; without it, OMEMO is disabled rather than regenerated);
- the bridge configuration and appservice registration.

Watch logs for failed sends, dead-lettered outbox jobs and repeated reconnects. A queued job that stays in `mautrix_xmpp_outbox` with state `dead` needs operator attention; its `last_error` is diagnostic. Terminal rows keep only bookkeeping until the automatic retention window removes them; message payloads are cleared as soon as a send is terminal. Do not manually delete pending or sending rows. The bridge runs retention cleanup periodically and shortly after startup, so recovery after a manual database operation is not required. Messages held for an OMEMO approval decision are removed after 2 hours even if no answer arrives.

Health/status and provisioning endpoints are provided by `bridgev2`; expose the appservice listener only to the homeserver or trusted reverse proxy. The provisioning API can add accounts and start chats and must be authenticated by the homeserver/appservice token.
