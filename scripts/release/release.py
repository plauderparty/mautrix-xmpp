#!/usr/bin/env python3
"""Release version allocation, notes and retention helpers.

The published version tags, releases and images are all pruned to a small
retention window.  Number allocation therefore lives in a separate, durable
file on the release-ledger branch.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import html
import json
import os
import re
import subprocess
import sys
from typing import Any, Iterable
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

API_URL = "https://api.github.com"
LEDGER_BRANCH = "release-ledger"
LEDGER_PATH = "release-state.json"
PACKAGE_NAME = "mautrix-xmpp"
KEEP_RELEASES = 5
VERSION_RE = re.compile(r"^(\d{2})\.(\d{2})\.([1-9]\d*)$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
LEDGER_SCHEMA = 1


class ReleaseError(RuntimeError):
    pass


class GitHubError(ReleaseError):
    def __init__(self, method: str, path: str, status: int, detail: str):
        self.status = status
        self.detail = detail
        super().__init__(f"GitHub API {method} {path} returned {status}: {detail}")


def parse_version(version: str) -> tuple[int, int, int]:
    match = VERSION_RE.fullmatch(version)
    if not match:
        raise ReleaseError(f"invalid release version {version!r}; expected YY.MM.N")
    yy, month, build = (int(part) for part in match.groups())
    if not 1 <= month <= 12:
        raise ReleaseError(f"invalid month in release version {version!r}")
    return yy, month, build


def format_version(year: int, month: int, build: int) -> str:
    if not 1 <= month <= 12:
        raise ReleaseError(f"invalid month {month}")
    if build < 1:
        raise ReleaseError(f"invalid build number {build}")
    return f"{year % 100:02d}.{month:02d}.{build}"


def empty_ledger() -> dict[str, Any]:
    return {
        "schema": LEDGER_SCHEMA,
        "year": 0,
        "month": 0,
        "build": 0,
        "version": "",
        "commit": "",
    }


def validate_ledger(value: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("schema") != LEDGER_SCHEMA:
        raise ReleaseError("release ledger has an unsupported schema")
    state = empty_ledger()
    state.update(value)
    for key in ("schema", "year", "month", "build"):
        if not isinstance(state[key], int) or isinstance(state[key], bool):
            raise ReleaseError(f"release ledger field {key!r} must be an integer")
    if state["year"] < 0 or not 0 <= state["month"] <= 12 or state["build"] < 0:
        raise ReleaseError("release ledger has invalid date/count fields")
    if state["build"] == 0:
        if state["version"] or state["commit"]:
            raise ReleaseError("release ledger has a version without a build number")
    else:
        expected_version = format_version(state["year"], state["month"], state["build"])
        if state["version"] != expected_version:
            raise ReleaseError("release ledger version does not match its date/count")
        if not isinstance(state["commit"], str) or not SHA_RE.fullmatch(state["commit"]):
            raise ReleaseError("release ledger commit is invalid")
    return state


def next_ledger_state(state: dict[str, Any], now: datetime, commit: str) -> dict[str, Any]:
    if not SHA_RE.fullmatch(commit):
        raise ReleaseError(f"invalid commit SHA {commit!r}")
    current_month = (now.year, now.month)
    previous_month = (state["year"], state["month"])
    if state["build"] == 0:
        build = 1
    elif current_month == previous_month:
        build = state["build"] + 1
    elif current_month > previous_month:
        build = 1
    else:
        raise ReleaseError(
            "current UTC month is earlier than the release ledger; refusing to reuse build numbers"
        )
    version = format_version(now.year, now.month, build)
    return {
        "schema": LEDGER_SCHEMA,
        "year": now.year,
        "month": now.month,
        "build": build,
        "version": version,
        "commit": commit,
    }


def encode_ledger(state: dict[str, Any]) -> str:
    return json.dumps(state, indent=2, sort_keys=True) + "\n"


class GitHub:
    def __init__(self, token: str):
        self.token = token

    def request(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        allowed: tuple[int, ...] = (200,),
    ) -> tuple[int, Any | None]:
        data = None
        headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "mautrix-xmpp-release",
        }
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        request = Request(
            f"{API_URL}{path}", data=data, headers=headers, method=method
        )
        try:
            with urlopen(request, timeout=60) as response:
                raw = response.read()
                if not raw:
                    return response.status, None
                return response.status, json.loads(raw)
        except HTTPError as error:
            raw = error.read().decode(errors="replace")
            if error.code in allowed:
                try:
                    return error.code, json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    return error.code, raw
            raise GitHubError(method, path, error.code, raw) from error

    def get(self, path: str, allowed: tuple[int, ...] = (200,)) -> tuple[int, Any | None]:
        return self.request("GET", path, allowed=allowed)

    def delete(self, path: str) -> None:
        self.request("DELETE", path, allowed=(204, 404))

    def paged(self, path: str) -> list[dict[str, Any]]:
        separator = "&" if "?" in path else "?"
        items: list[dict[str, Any]] = []
        page = 1
        while True:
            _, data = self.get(f"{path}{separator}per_page=100&page={page}")
            if not isinstance(data, list):
                raise ReleaseError(f"expected a list from GitHub API path {path}")
            items.extend(data)
            if len(data) < 100:
                return items
            page += 1


@dataclass
class LedgerFile:
    state: dict[str, Any]
    sha: str | None


def repo_owner(repo: str) -> str:
    owner, separator, name = repo.partition("/")
    if not separator or not owner or not name:
        raise ReleaseError(f"invalid repository name {repo!r}")
    return owner


def get_ledger(gh: GitHub, repo: str) -> LedgerFile:
    path = f"/repos/{repo}/contents/{LEDGER_PATH}?ref={quote(LEDGER_BRANCH)}"
    status, data = gh.get(path, allowed=(200, 404))
    if status == 404:
        return LedgerFile(empty_ledger(), None)
    if not isinstance(data, dict):
        raise ReleaseError("release ledger response is malformed")
    try:
        raw = base64.b64decode(data["content"])
        value = json.loads(raw)
        sha = data["sha"]
    except (KeyError, ValueError, TypeError) as error:
        raise ReleaseError("release ledger file is malformed") from error
    if not isinstance(sha, str):
        raise ReleaseError("release ledger file SHA is malformed")
    return LedgerFile(validate_ledger(value), sha)


def ensure_ledger_branch(gh: GitHub, repo: str, source_commit: str) -> None:
    path = f"/repos/{repo}/git/ref/heads/{LEDGER_BRANCH}"
    status, _ = gh.get(path, allowed=(200, 404))
    if status == 200:
        return
    status, _ = gh.request(
        "POST",
        f"/repos/{repo}/git/refs",
        {"ref": f"refs/heads/{LEDGER_BRANCH}", "sha": source_commit},
        allowed=(201, 422),
    )
    if status != 201:
        status, _ = gh.get(path, allowed=(200, 404))
        if status != 200:
            raise ReleaseError(f"could not create or find the {LEDGER_BRANCH} branch")


def write_ledger(
    gh: GitHub, repo: str, state: dict[str, Any], sha: str | None, source_commit: str
) -> bool:
    """Write the ledger with a compare-and-swap. Return False on a CAS conflict."""
    if sha is None:
        ensure_ledger_branch(gh, repo, source_commit)
    body: dict[str, Any] = {
        "message": f"Reserve mautrix-xmpp {state['version']}",
        "content": base64.b64encode(encode_ledger(state).encode()).decode(),
        "branch": LEDGER_BRANCH,
    }
    if sha is not None:
        body["sha"] = sha
    try:
        gh.request(
            "PUT", f"/repos/{repo}/contents/{LEDGER_PATH}", body, allowed=(200, 201)
        )
    except GitHubError as error:
        if error.status in (409, 422) and ("sha" in error.detail.lower() or "conflict" in error.detail.lower()):
            return False
        raise
    return True


def get_commit_tag(
    gh: GitHub, repo: str, tag: str
) -> tuple[str | None, bool]:
    """Return (peeled commit, exists) for a lightweight or annotated tag."""
    status, ref = gh.get(f"/repos/{repo}/git/ref/tags/{quote(tag)}", allowed=(200, 404))
    if status == 404:
        return None, False
    if not isinstance(ref, dict) or not isinstance(ref.get("object"), dict):
        raise ReleaseError(f"tag {tag} response is malformed")
    obj = ref["object"]
    target = obj.get("sha")
    if obj.get("type") == "commit":
        return target, True
    if obj.get("type") == "tag":
        status, annotated = gh.get(f"/repos/{repo}/git/tags/{target}")
        if status != 200 or not isinstance(annotated, dict):
            raise ReleaseError(f"tag {tag} points to an unreadable tag object")
        return annotated.get("object", {}).get("sha"), True
    raise ReleaseError(f"tag {tag} points to unexpected object type {obj.get('type')!r}")


def ensure_tag(gh: GitHub, repo: str, tag: str, commit: str) -> None:
    existing, exists = get_commit_tag(gh, repo, tag)
    if exists:
        if existing != commit:
            raise ReleaseError(
                f"tag {tag} already points to {existing}, not expected commit {commit}"
            )
        return
    _, ref = gh.request(
        "POST",
        f"/repos/{repo}/git/refs",
        {"ref": f"refs/tags/{tag}", "sha": commit},
        allowed=(201, 422),
    )
    if ref is None:
        existing, exists = get_commit_tag(gh, repo, tag)
        if not exists or existing != commit:
            raise ReleaseError(f"could not create tag {tag} at {commit}")


def release_for_tag(gh: GitHub, repo: str, tag: str) -> dict[str, Any] | None:
    status, release = gh.get(f"/repos/{repo}/releases/tags/{quote(tag)}", allowed=(200, 404))
    if status == 404:
        return None
    if not isinstance(release, dict):
        raise ReleaseError(f"release response for {tag} is malformed")
    return release


def write_outputs(values: dict[str, str]) -> None:
    target = os.environ.get("GITHUB_OUTPUT")
    if not target:
        for key, value in values.items():
            print(f"{key}={value}")
        return
    with open(target, "a", encoding="utf-8") as output:
        for key, value in values.items():
            if "\n" in value:
                raise ReleaseError(f"output {key!r} contains a newline")
            output.write(f"{key}={value}\n")


def require_main(ref: str) -> None:
    if ref != "refs/heads/main":
        raise ReleaseError("releases must be run from the main branch")


def plan_release(
    gh: GitHub, repo: str, ref: str, commit: str, resume: str | None, now: datetime
) -> dict[str, str]:
    require_main(ref)
    if not SHA_RE.fullmatch(commit):
        raise ReleaseError(f"invalid workflow commit SHA {commit!r}")
    ledger = get_ledger(gh, repo)
    if resume:
        version = resume
        parse_version(version)
        state = ledger.state
        if state["build"] == 0 or state["version"] != version:
            raise ReleaseError(
                f"cannot resume {version}: the ledger records {state['version'] or 'no version'}"
            )
        commit = state["commit"]
    else:
        version = next_ledger_state(ledger.state, now, commit)["version"]
        existing, exists = get_commit_tag(gh, repo, version)
        if exists:
            raise ReleaseError(f"cannot allocate {version}: tag already exists at {existing}")
    release = release_for_tag(gh, repo, version)
    published = bool(release and not release.get("draft", False))
    return {"version": version, "commit": commit, "published": "true" if published else "false"}


def reserve_release(
    gh: GitHub,
    repo: str,
    ref: str,
    commit: str,
    planned_version: str,
    resume: str | None,
    now: datetime,
) -> dict[str, str]:
    require_main(ref)
    parse_version(planned_version)
    if resume:
        if resume != planned_version:
            raise ReleaseError("resume version does not match the planned version")
        ledger = get_ledger(gh, repo)
        state = ledger.state
        if state["build"] == 0 or state["version"] != resume:
            raise ReleaseError(
                f"cannot resume {resume}: the ledger records {state['version'] or 'no version'}"
            )
        if state["commit"] != commit:
            raise ReleaseError("planned resume commit does not match the release ledger")
        ensure_tag(gh, repo, planned_version, commit)
        release = release_for_tag(gh, repo, planned_version)
        published = bool(release and not release.get("draft", False))
        return {
            "version": planned_version,
            "commit": commit,
            "published": "true" if published else "false",
        }

    for _ in range(5):
        ledger = get_ledger(gh, repo)
        state = next_ledger_state(ledger.state, now, commit)
        version = state["version"]
        if version != planned_version:
            raise ReleaseError(
                f"next version changed from {planned_version} to {version} while waiting for reservation"
            )
        existing, exists = get_commit_tag(gh, repo, version)
        if exists:
            raise ReleaseError(f"cannot allocate {version}: tag already exists at {existing}")
        if not write_ledger(gh, repo, state, ledger.sha, commit):
            continue
        ensure_tag(gh, repo, version, commit)
        return {"version": version, "commit": commit, "published": "false"}
    raise ReleaseError("could not update the release ledger after repeated conflicts")


def git_output(*args: str, cwd: str = ".") -> str:
    process = subprocess.run(
        ["git", *args], cwd=cwd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    return process.stdout.decode("utf-8", errors="replace")


def previous_version_tag(tags: Iterable[str], version: str) -> str | None:
    current = parse_version(version)
    candidates: list[tuple[tuple[int, int, int], str]] = []
    for tag in tags:
        try:
            parsed = parse_version(tag)
        except ReleaseError:
            continue
        if parsed < current:
            candidates.append((parsed, tag))
    return max(candidates)[1] if candidates else None


def render_notes(repo: str, version: str, commit: str, cwd: str = ".") -> str:
    parse_version(version)
    tags = git_output("tag", "--list", cwd=cwd).splitlines()
    previous = previous_version_tag(tags, version)
    commit_range = commit
    if previous:
        ancestor = subprocess.run(
            ["git", "merge-base", "--is-ancestor", previous, commit],
            cwd=cwd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if ancestor.returncode != 0:
            raise ReleaseError(
                f"previous release tag {previous} is not an ancestor of {commit}"
            )
        commit_range = f"{previous}..{commit}"

    raw = subprocess.run(
        ["git", "log", "--format=%H%x00%s%x00", commit_range],
        cwd=cwd,
        check=True,
        stdout=subprocess.PIPE,
    ).stdout
    fields = raw.split(b"\x00")
    lines: list[str] = []
    for index in range(0, len(fields) - 1, 2):
        full_hash = fields[index].strip(b"\r\n").decode("ascii", errors="strict")
        if not SHA_RE.fullmatch(full_hash):
            continue
        subject = fields[index + 1].decode("utf-8", errors="replace").strip("\r\n")
        safe_subject = html.escape(subject, quote=True).replace("@", "&#64;")
        lines.append(
            f"- [`{full_hash[:7]}`](https://github.com/{repo}/commit/{full_hash}) "
            f"<code>{safe_subject}</code>"
        )
    if not lines:
        lines.append("No commits.")
    return "\n".join(lines) + "\n"


@dataclass
class RetentionPlan:
    releases: list[dict[str, Any]]
    package_versions: list[dict[str, Any]]
    tags: list[str]
    keep: set[str]


def version_sort_key(tag: str) -> tuple[int, int, int]:
    return parse_version(tag)


def release_tags(releases: Iterable[dict[str, Any]]) -> list[str]:
    result: set[str] = set()
    for release in releases:
        tag = release.get("tag_name")
        if not isinstance(tag, str) or release.get("draft", False):
            continue
        try:
            parse_version(tag)
        except ReleaseError:
            continue
        result.add(tag)
    return sorted(result, key=version_sort_key, reverse=True)


def build_retention_plan(
    releases: list[dict[str, Any]],
    package_versions: list[dict[str, Any]],
    tags: Iterable[str],
    current: str,
    keep_count: int,
) -> RetentionPlan:
    parse_version(current)
    if keep_count < 1:
        raise ReleaseError("keep count must be at least one")
    kept = set(release_tags(releases)[:keep_count])
    if current not in kept:
        raise ReleaseError(
            f"current release {current} is not in the newest {keep_count} published releases"
        )
    old_releases = [
        release
        for release in releases
        if isinstance(release.get("tag_name"), str)
        and _is_managed(release["tag_name"])
        and release["tag_name"] not in kept
    ]
    delete_versions: list[dict[str, Any]] = []
    for package_version in package_versions:
        container = package_version.get("metadata", {}).get("container", {})
        image_tags = container.get("tags") or []
        version_tags = [tag for tag in image_tags if _is_managed(tag)]
        if not version_tags:
            continue
        if any(tag in kept for tag in version_tags):
            continue
        if "latest" in image_tags:
            raise ReleaseError(
                "latest points to an image outside the retention window; move latest before pruning"
            )
        delete_versions.append(package_version)
    delete_tags = sorted(
        (tag for tag in tags if _is_managed(tag) and tag not in kept),
        key=version_sort_key,
        reverse=True,
    )
    return RetentionPlan(old_releases, delete_versions, delete_tags, kept)


def _is_managed(tag: str) -> bool:
    try:
        parse_version(tag)
        return True
    except ReleaseError:
        return False


def package_versions_path(owner: str, package: str, owner_type: str) -> str:
    segment = "orgs" if owner_type == "Organization" else "users"
    return f"/{segment}/{quote(owner)}/packages/container/{quote(package)}/versions"


def prune_release_outputs(gh: GitHub, repo: str, current: str) -> None:
    owner = repo_owner(repo)
    _, owner_data = gh.get(f"/users/{quote(owner)}")
    if not isinstance(owner_data, dict) or owner_data.get("type") not in (
        "User",
        "Organization",
    ):
        raise ReleaseError(f"could not determine the owner type for {owner}")
    releases = gh.paged(f"/repos/{repo}/releases")
    tags = [tag["name"] for tag in gh.paged(f"/repos/{repo}/tags")]
    package_path = package_versions_path(owner, PACKAGE_NAME, owner_data["type"])
    package_versions = gh.paged(package_path)
    plan = build_retention_plan(
        releases, package_versions, tags, current, KEEP_RELEASES
    )

    for release in plan.releases:
        print(f"delete release {release['tag_name']} (id {release['id']})")
        gh.delete(f"/repos/{repo}/releases/{release['id']}")
    for package_version in plan.package_versions:
        image_tags = (
            package_version.get("metadata", {}).get("container", {}).get("tags") or []
        )
        print(f"delete image {package_version['id']} {', '.join(image_tags)}")
        gh.delete(f"{package_path}/{package_version['id']}")
    for tag in plan.tags:
        print(f"delete tag {tag}")
        gh.delete(f"/repos/{repo}/git/refs/tags/{quote(tag)}")


def command_plan(args: argparse.Namespace) -> None:
    gh = GitHub(os.environ["GITHUB_TOKEN"])
    values = plan_release(
        gh,
        args.repo,
        args.ref,
        args.sha,
        args.resume or None,
        datetime.now(timezone.utc),
    )
    write_outputs(values)


def command_reserve(args: argparse.Namespace) -> None:
    gh = GitHub(os.environ["GITHUB_TOKEN"])
    values = reserve_release(
        gh,
        args.repo,
        args.ref,
        args.commit,
        args.version,
        args.resume or None,
        datetime.now(timezone.utc),
    )
    write_outputs(values)


def command_notes(args: argparse.Namespace) -> None:
    notes = render_notes(args.repo, args.version, args.commit)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as output:
            output.write(notes)
    else:
        sys.stdout.write(notes)


def command_prune(args: argparse.Namespace) -> None:
    gh = GitHub(os.environ["GITHUB_TOKEN"])
    prune_release_outputs(gh, args.repo, args.version)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    plan = subparsers.add_parser("plan", help="calculate an unallocated release version")
    plan.add_argument("--repo", required=True)
    plan.add_argument("--ref", required=True)
    plan.add_argument("--sha", required=True)
    plan.add_argument("--resume")
    plan.set_defaults(func=command_plan)

    reserve = subparsers.add_parser("reserve", help="persist allocation and create the tag")
    reserve.add_argument("--repo", required=True)
    reserve.add_argument("--ref", required=True)
    reserve.add_argument("--commit", required=True)
    reserve.add_argument("--version", required=True)
    reserve.add_argument("--resume")
    reserve.set_defaults(func=command_reserve)

    notes = subparsers.add_parser("notes", help="render commits since the previous tag")
    notes.add_argument("--repo", required=True)
    notes.add_argument("--version", required=True)
    notes.add_argument("--commit", required=True)
    notes.add_argument("--output")
    notes.set_defaults(func=command_notes)

    prune = subparsers.add_parser("prune", help="apply release/image/tag retention")
    prune.add_argument("--repo", required=True)
    prune.add_argument("--version", required=True)
    prune.set_defaults(func=command_prune)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    try:
        args.func(args)
    except (ReleaseError, subprocess.CalledProcessError, KeyError) as error:
        print(f"release: {error}", file=sys.stderr)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
