# Upgrades and framework updates

## Automation and checks

Renovate updates ordinary Go dependencies and groups low-risk patch updates. It is explicitly disabled for `maunium.net/go/mautrix`; the weekly **Mautrix Go Upgrade** workflow updates that module, runs format/vet/race/build checks, pushes its branch and opens a PR (draft when checks fail). Pushes/PRs created with `GITHUB_TOKEN` do not trigger normal CI; run:

```sh
./scripts/check.sh
```

before committing/merging. No checks workflow runs live Matrix/XMPP or populated-database upgrade tests.

## Upgrade checklist

1. Review upstream release notes/changelog and required Go/toolchain changes.
2. Run local checks against the new modules.
3. On a copy of production data, test a real homeserver/XMPP account and start the new binary against the previous database. Migrations must run before connector startup.
4. Back up database and encryption key.
5. Deploy; verify logins reconnect and queue depth returns to zero.
6. Watch for outbox jobs entering `dead`.

## Rollback

Treat database migrations as forward-only. To roll back code, restore the pre-upgrade database backup and matching encryption key, then run the previous binary. Do not point an old binary at a schema version it does not know. Outbox payload compatibility is covered by tests in the relevant feature package; never change decoding incompatibly for rows that may still be queued.
