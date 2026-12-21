# Operations: deployment

One bridge process per set of XMPP logins. Multiple replicas open duplicate XMPP resources and interfere with archive cursors. PostgreSQL is required for concurrent production use; SQLite is for tests/single-user only.

## Install and configure

Use the Docker steps in [README](../../README.md). For a source install:

```sh
go build -o mautrix-xmpp ./src/cmd/mautrix-xmpp
install -d -m 700 /var/lib/mautrix-xmpp
openssl rand -base64 32 > /var/lib/mautrix-xmpp/xmpp-encryption.key
chmod 600 /var/lib/mautrix-xmpp/xmpp-encryption.key
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -e
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

The key file must be a regular file, mode `0600`/`0400`, outside the database. It encrypts XMPP passwords, invitations, XEP-0198 resumption state and OMEMO private state. Back up database, config, registration and key separately. Required config: homeserver/appservice settings, PostgreSQL URI, `network.xmpp.encryption_key_file`; optional: `language` (`en`/`de`), `upload_service`, `allow_real_jid`, history/presence settings. See `src/connector/example-config.yaml`.

Register `registration.yaml` with Tuwunel/Synapse. Its appservice token is a homeserver credential: expose the listener only to the homeserver or trusted proxy. On first start bridgev2 migrations and the connector's versioned schema upgrades create the `mautrix_xmpp_*` tables.

## Use

Log in via the bridge bot, then use `!xmpp start-chat <jid>` for DMs or `muc:<room>@<service>` for MUC rooms. Each login gets a personal space when enabled. Unsolicited DMs become message requests until accepted/replied. Blocking is local by default and synced through XEP-0191 when advertised. Group invitations require manual acceptance. Use `!xmpp help dev` for the full command list and `!xmpp language` for per-user language.

## Backups and monitoring

Back up the PostgreSQL database, the encryption key, bridge config and registration. The key is the only way to decrypt saved logins/OMEMO state; losing it requires user logins again and leaves OMEMO disabled rather than regenerated.

Watch reconnects, failed sends and `mautrix_xmpp_outbox` rows in `dead` state. `last_error` is diagnostic. Never manually delete `queued` or `sending` rows; terminal payloads are cleared and retained rows expire automatically. OMEMO approval jobs expire after two hours and are cleaned up. Health/provisioning endpoints come from bridgev2 and must remain authenticated by the homeserver/appservice token.
