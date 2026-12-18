Attention: experimental! DO NOT USE!

# mautrix-xmpp

A Matrix–XMPP double-puppeting bridge built on [mautrix-go](https://github.com/mautrix/go) `bridgev2` and [Mellium XMPP](https://mellium.im/xmpp).

Log in to one or more XMPP accounts from Matrix. Direct chats, MUC rooms, replies, reactions, edits, retractions, receipts, typing and attachments bridge in both directions. Messages sent from your other XMPP clients appear in Matrix; each XMPP account gets a private Matrix space.

## Important security limit

The bridge is a **trusted plaintext endpoint**. It must receive or decrypt content to translate it. TLS protects XMPP hops and Matrix encryption protects Matrix rooms, but there is no end-to-end encryption between an XMPP user and a Matrix user through this bridge. OMEMO is not implemented, and encrypted XMPP messages are shown as unavailable content rather than bridging their fallback text. Read [docs/security.md](docs/security.md).

## What is implemented

- Multiple XMPP accounts per Matrix user, account-scoped portals and a private space per account.
- Password login with a real TLS/SASL probe; passwords encrypted at rest with AES-256-GCM using a separate key file.
- Durable outbox, reconnect/retry, two-phase inbound deduplication across live messages, carbons and MAM, and bridge-echo suppression.
- Direct chats and MUC rooms, persistent room joins, occupant membership/power levels and room subjects.
- Text, replies, edits, retractions, reaction sets, receipts, read markers, typing and attachments via XEP-0363 upload / OOB download with SSRF protections.
- MAM history backfill through `bridgev2` and archive catch-up after reconnect.
- Automated framework dependency pull requests through Renovate, with formatting, vet, race tests and SQL tests.

Not implemented: OMEMO, MIX, calls, polls, disappearing messages, MUC private messages, accepting MUC invitations, MUC room creation, MUC avatars, and cross-protocol formatting. See [docs/features/README.md](docs/features/README.md) for exact behavior and limits.

The code is covered by deterministic tests with fake Matrix/XMPP boundaries and a real SQLite store. It has not yet been certified against a live homeserver and real XMPP servers in this repository; do that before relying on it for important conversations. See [docs/operations/deployment.md](docs/operations/deployment.md).

## Quick start

Release images are published to `ghcr.io/plauderparty/mautrix-xmpp` with `latest` and version tags such as `26.12.1`. See [Docker deployment](docs/operations/deployment.md#deploy-with-docker) for a Compose setup and [release operations](docs/operations/releases.md) for versioning, updates and retention.

To build and run directly from the checkout:

```sh
go test -race ./src/...
go build -o mautrix-xmpp ./src/cmd/mautrix-xmpp
install -d -m 700 /var/lib/mautrix-xmpp
openssl rand -base64 32 > /var/lib/mautrix-xmpp/xmpp-encryption.key
chmod 600 /var/lib/mautrix-xmpp/xmpp-encryption.key
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -e
./mautrix-xmpp -c /var/lib/mautrix-xmpp/config.yaml -r /var/lib/mautrix-xmpp/registration.yaml
```

Configure the generated file, register the appservice with your homeserver, then start the bridge. Full steps: [docs/operations/deployment.md](docs/operations/deployment.md).

## Development

- `src/connector` — `bridgev2` connector and Matrix conversion
- `src/engine`, `src/xmppwire`, `src/xmppclient` — account runtime, protocol and Mellium transport
- `src/features/*` — independently tested domain rules; each directory contains an `AGENTS.md`
- `src/store` — PostgreSQL/SQLite persistence
- `docs/architecture.md` — design and delivery guarantees
- `docs/features` — feature matrix, limits and tests
- `docs/operations/upgrades.md` — dependency and framework upgrade policy

Dependencies are updated by Renovate. A new `maunium.net/go/mautrix` release opens a pull request and runs the checks, but is never auto-merged because `v0.x` minor releases may contain breaking changes.

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
