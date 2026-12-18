# Upgrades and framework updates

## Automated update flow

Renovate watches the Go module graph, including `maunium.net/go/mautrix`. It opens a pull request for each new release. Pushes and pull requests do not start GitHub Actions; run `scripts/check.sh` locally before committing or merging. It runs formatting, vet, the full unit/storage/protocol test suite with the race detector, a source build and the release helper tests. Container images and release binaries are built only for defined releases by the manually started release workflow; see [releases](releases.md).

`maunium.net/go/mautrix` is a `v0.x` module: a minor bump may contain breaking changes to `bridgev2` APIs, login steps, JSON handling or database migrations. Renovate therefore never auto-merges it. Passing checks are necessary but not sufficient; a person reviews the release notes and merges.

The repository deliberately does not use a custom release-polling workflow. Renovate already provides release detection, dependency grouping, deduplication and PR labels with less code to maintain.

The checks currently have no live Matrix/XMPP service containers and no populated-database binary-upgrade test. Those remain release verification steps until a dedicated integration workflow is added. Do not treat a green unit-test PR as proof that a framework migration works against a production database.

## Upgrade checklist

1. Read the upstream release notes and changelog.
2. Check the required Go version and build experiments. For example, `mautrix/go` v0.34.0 uses JSON v2 and requires `GOEXPERIMENT=jsonv2` on Go 1.26; Go 1.27 builds it without the experiment.
3. Run `scripts/check.sh` locally to run all unit, storage and protocol tests against the new module.
4. On a copy of production data, run a real Matrix homeserver plus XMPP integration test and start the new binary against a populated database from the previous release. Framework migrations run before connector startup.
5. Back up the database and encryption key.
6. Deploy, verify that every login reconnects and that queue depth returns to zero.
7. Check for messages that entered the dead-letter state after the deploy.

## Rollback

Code rollback after a schema migration is safe only if the old binary tolerates the new schema. Treat database migrations as forward-only. To roll back, restore the pre-upgrade database backup and the corresponding encryption key, then run the previous binary. Do not point an older binary at a database whose migration version it does not know.

## Outbox compatibility

Queued outbox payloads may survive a deploy. New binaries must continue to decode older payload versions. Remove support for a payload version only after no supported upgrade path can contain it. Tests in `src/features/reliability` cover decoding across versions.
