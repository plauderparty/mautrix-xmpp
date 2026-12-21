# Releases

Releases are created only by manually running **Checks and releases** on `main`. Pushes/PRs do not run GitHub Actions; run [scripts/check.sh](../../scripts/check.sh) locally. See [README](../../README.md#development).

## Create or resume

1. Confirm the commit is on `main`.
2. Run **Checks and releases** on `main`, `resume` empty. The workflow runs format/vet/race/build/release-helper checks, reserves the next version, builds Linux binaries and the image, publishes the Release, then moves the rolling tag.
3. If a run fails after version reservation, rerun with the reserved version in `resume`; it reuses the recorded commit and version. A failure before reservation consumes nothing.
4. Never delete/recreate version tags or the ledger branch by hand.

A Release contains a GitHub Release, Linux binaries, checksums, GHCR image and moving rolling image tag. The binary/image version matches `mautrix-xmpp -v`. Release notes list commits since the previous version tag.

## Ledger and retention

The workflow stores last allocated month/build/version/commit in the ledger file on the internal ledger branch (`LEDGER_PATH` and `LEDGER_BRANCH` in `scripts/release/release.py`). Only the workflow writes it; protect it from deletion/force-push. The ledger is the numbering recovery record if tags expire.

After moving the rolling tag, the workflow keeps the newest `KEEP_RELEASES` releases and removes older release entries/assets, GHCR image versions and version tags as one restart-safe set. It never removes the rolling tag, current release, unrelated tags/releases/packages, or a multi-arch alias. Older commits remain in history and can be built by SHA.

## Repository setup

- Allow Actions to create releases/packages with job permissions.
- Make the GHCR package public after first publish and allow this repository to manage it.
- Protect the ledger branch from deletion/force-push without requiring PRs (the workflow commits directly).
- The arm64 build uses GitHub-hosted Linux runners.
