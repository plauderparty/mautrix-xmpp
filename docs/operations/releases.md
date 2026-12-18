# Releases

Releases are created only by manually running the **Checks and releases** workflow on `main`. Pushes and pull requests do not start GitHub Actions, so run the local checks before committing; see [Development](../../README.md#development).

## Creating a release

1. Confirm the intended commit is on `main`.
2. Open **Actions → Checks and releases → Run workflow**, choose `main`, leave `resume` empty, and run it.
3. The workflow runs the checks (formatting, vet, race tests, source build and release helper tests) on that commit. It then allocates the next version, reserves its tag, builds the binaries and image, and publishes them.

Versions use `YY.MM.N`: the two-digit year and zero-padded UTC month, followed by a build number starting at `1` each month. For example, the first release in December 2026 is `26.12.1`, the next is `26.12.2`, and January starts at `27.01.1`.

A release produces:

- a GitHub Release named after the version;
- `mautrix-xmpp-linux-amd64` and `mautrix-xmpp-linux-arm64`, statically linked Linux binaries;
- `sha256sums.txt`;
- `ghcr.io/plauderparty/mautrix-xmpp:<version>`, containing Linux amd64 and arm64;
- `ghcr.io/plauderparty/mautrix-xmpp:latest`, moved to the image only after the Release is published.

The image contains the same Linux binaries that are attached to the Release. Its version matches the release, and `mautrix-xmpp -v` reports that version.

The Release description lists every commit after the preceding version tag, including direct pushes and merge commits. The first release lists the repository history.

## Retrying a release

The version is reserved before building so a failed build cannot leave a published version tag with incomplete outputs. If a run fails after reservation, run the workflow again with the reserved version in the `resume` field. It uses the commit recorded in the ledger, finishes the same version, and does not allocate another number.

If the GitHub Release is already published, resuming it skips building and republishing the Release. It only finishes moving `latest` and running retention cleanup. Do not delete and recreate a version tag manually.

A failure before reservation has not consumed a version. A failure after updating the ledger has consumed it even if no Release was published; retry that version with `resume`, or leave a gap and let the next release use the following number.

## Version ledger and tags

Build numbers cannot be calculated from the retained tags alone because old version tags are deleted with their Releases. The workflow therefore stores the last allocated month, build number, version and commit in `release-state.json` on the internal `release-ledger` branch.

Only the release workflow updates that branch. It never appears as a Release or image. Keep the branch: deleting or resetting it loses the numbering history. Protect it against deletion and force pushes while still allowing the workflow to push normal commits. The branch's commit history is also a recovery record.

Version tags themselves are ordinary release outputs. The tag is created when the version is reserved and removed when that version leaves the retention window.

## Retention

After a new Release is published and `latest` is moved, the five newest published versions are kept. Older outputs are removed as one set:

1. the GitHub Release and all its assets;
2. the matching GHCR image version;
3. the Git version tag.

Only tags matching `YY.MM.N` and managed GHCR image versions are considered. Unrelated Releases, tags and package versions are untouched. A multi-architecture image and its `latest` alias count as one image. The cleanup is safe to resume and refuses to remove `latest` or the current Release.

The five retained versions keep their Release entries, images and tags. Older source commits remain in repository history but are no longer named by a tag. To return to an older commit, check it out by commit hash and build it locally.

## Repository setup

The workflow uses only GitHub Actions, GitHub Releases, GHCR and the repository's built-in `GITHUB_TOKEN`; no personal access token or external CI is required.

One-time repository configuration:

- Allow GitHub Actions to use the job-level `contents: write` and `packages: write` permissions declared in the workflow.
- After the first image is published, set the `mautrix-xmpp` GHCR package visibility to public so users can pull it without authenticating. Also allow this repository to manage the package.
- Add a branch ruleset for `release-ledger` that blocks deletion and force pushes. Do not require pull requests for updates to that branch or the workflow will be unable to record versions.
- The Linux arm64 build uses the GitHub-hosted `ubuntu-24.04-arm` runner. No self-hosted runners are needed.

The release workflow creates any missing `release-ledger` branch from the selected `main` commit. Its first update adds `release-state.json`.
