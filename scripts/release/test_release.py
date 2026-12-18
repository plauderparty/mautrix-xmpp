from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release  # noqa: E402


def release_entry(tag: str, release_id: int, draft: bool = False) -> dict:
    return {"tag_name": tag, "id": release_id, "draft": draft}


def image_entry(version_id: int, *tags: str) -> dict:
    return {"id": version_id, "metadata": {"container": {"tags": list(tags)}}}


class VersionTests(unittest.TestCase):
    def test_parse_version(self):
        self.assertEqual(release.parse_version("26.12.1"), (26, 12, 1))
        self.assertEqual(release.parse_version("26.01.12"), (26, 1, 12))
        for invalid in ("v26.12.1", "26.13.1", "26.12.0", "26.12.01", "26.12"):
            with self.subTest(invalid=invalid), self.assertRaises(release.ReleaseError):
                release.parse_version(invalid)

    def test_same_month_increments(self):
        state = {
            "schema": 1,
            "year": 2026,
            "month": 12,
            "build": 2,
            "version": "26.12.2",
            "commit": "a" * 40,
        }
        result = release.next_ledger_state(
            state, datetime(2026, 12, 31, 23, 59, tzinfo=timezone.utc), "b" * 40
        )
        self.assertEqual(result["version"], "26.12.3")
        self.assertEqual(result["build"], 3)

    def test_new_month_resets_to_one(self):
        state = {
            "schema": 1,
            "year": 2026,
            "month": 12,
            "build": 2,
            "version": "26.12.2",
            "commit": "a" * 40,
        }
        result = release.next_ledger_state(
            state, datetime(2027, 1, 1, 0, 0, tzinfo=timezone.utc), "b" * 40
        )
        self.assertEqual(result["version"], "27.01.1")

    def test_clock_moving_back_does_not_reset_numbers(self):
        state = {
            "schema": 1,
            "year": 2026,
            "month": 12,
            "build": 2,
            "version": "26.12.2",
            "commit": "a" * 40,
        }
        with self.assertRaises(release.ReleaseError):
            release.next_ledger_state(
                state, datetime(2026, 11, 30, tzinfo=timezone.utc), "b" * 40
            )

    def test_previous_tag_ignores_other_tags(self):
        tags = ["v0.1", "26.11.4", "26.12.1", "26.12.3", "27.01.1", "latest"]
        self.assertEqual(release.previous_version_tag(tags, "26.12.3"), "26.12.1")
        self.assertEqual(release.previous_version_tag(["26.11.4"], "26.12.1"), "26.11.4")
        self.assertIsNone(release.previous_version_tag(["27.01.1"], "26.12.1"))

    def test_ledger_validation(self):
        valid = {
            "schema": 1,
            "year": 2026,
            "month": 12,
            "build": 3,
            "version": "26.12.3",
            "commit": "a" * 40,
        }
        self.assertEqual(release.validate_ledger(valid), valid)
        broken = dict(valid, version="26.12.2")
        with self.assertRaises(release.ReleaseError):
            release.validate_ledger(broken)


class NotesTests(unittest.TestCase):
    def git(self, directory: Path, *args: str) -> str:
        env = dict(
            os.environ,
            GIT_AUTHOR_NAME="Test",
            GIT_AUTHOR_EMAIL="test@example.com",
            GIT_COMMITTER_NAME="Test",
            GIT_COMMITTER_EMAIL="test@example.com",
        )
        return subprocess.check_output(
            ["git", *args],
            cwd=directory,
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        )

    def test_notes_include_every_commit_including_merges(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.git(directory, "init", "-b", "main")
            (directory / "file").write_text("one\n")
            self.git(directory, "add", "file")
            self.git(directory, "commit", "-m", "first")
            self.git(directory, "tag", "26.11.1")
            (directory / "file").write_text("two\n")
            self.git(directory, "commit", "-am", "second <unsafe> @user")
            self.git(directory, "checkout", "-b", "topic", "HEAD~1")
            (directory / "other").write_text("three\n")
            self.git(directory, "add", "other")
            self.git(directory, "commit", "-m", "topic commit")
            self.git(directory, "checkout", "main")
            self.git(directory, "merge", "--no-ff", "topic", "-m", "merge topic")
            head = self.git(directory, "rev-parse", "HEAD").strip()

            notes = release.render_notes(
                "owner/repo", "26.12.1", head, cwd=str(directory)
            )
            self.assertIn("second &lt;unsafe&gt; &#64;user", notes)
            self.assertIn("topic commit", notes)
            self.assertIn("merge topic", notes)
            self.assertIn("[`", notes)
            self.assertEqual(notes.count("https://github.com/owner/repo/commit/"), 3)
            self.assertNotIn("first", notes)

    def test_first_release_lists_full_history(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.git(directory, "init", "-b", "main")
            (directory / "file").write_text("one\n")
            self.git(directory, "add", "file")
            self.git(directory, "commit", "-m", "first")
            head = self.git(directory, "rev-parse", "HEAD").strip()
            notes = release.render_notes(
                "owner/repo", "26.12.1", head, cwd=str(directory)
            )
            self.assertIn("first", notes)


class RetentionTests(unittest.TestCase):
    def inputs(self):
        releases = [release_entry(f"26.12.{number}", number) for number in range(1, 8)]
        images = [image_entry(number, f"26.12.{number}") for number in range(1, 8)]
        images[-1]["metadata"]["container"]["tags"].append("latest")
        tags = [f"26.12.{number}" for number in range(1, 8)] + ["unrelated"]
        return releases, images, tags

    def test_keeps_five_and_prunes_all_three_kinds(self):
        releases, images, tags = self.inputs()
        plan = release.build_retention_plan(releases, images, tags, "26.12.7", 5)
        self.assertEqual(plan.keep, {f"26.12.{number}" for number in range(3, 8)})
        self.assertEqual({item["tag_name"] for item in plan.releases}, {"26.12.1", "26.12.2"})
        self.assertEqual({item["id"] for item in plan.package_versions}, {1, 2})
        self.assertEqual(plan.tags, ["26.12.2", "26.12.1"])
        self.assertNotIn("unrelated", plan.tags)

    def test_shared_image_with_retained_tag_is_kept(self):
        releases, images, tags = self.inputs()
        images[0]["metadata"]["container"]["tags"].append("26.12.3")
        plan = release.build_retention_plan(releases, images, tags, "26.12.7", 5)
        self.assertNotIn(images[0], plan.package_versions)

    def test_latest_cannot_be_deleted(self):
        releases, images, tags = self.inputs()
        images[0]["metadata"]["container"]["tags"].append("latest")
        with self.assertRaises(release.ReleaseError):
            release.build_retention_plan(releases, images, tags, "26.12.7", 5)

    def test_current_release_must_be_retained(self):
        releases, images, tags = self.inputs()
        with self.assertRaises(release.ReleaseError):
            release.build_retention_plan(releases, images, tags, "26.12.1", 5)

    def test_drafts_do_not_count_as_published_versions(self):
        releases, images, tags = self.inputs()
        releases.append(release_entry("26.12.8", 8, draft=True))
        plan = release.build_retention_plan(releases, images, tags, "26.12.7", 5)
        self.assertEqual(plan.keep, {f"26.12.{number}" for number in range(3, 8)})


class FakeGitHub(release.GitHub):
    def __init__(self):
        super().__init__("test-token")
        self.files: dict[str, tuple[dict, str]] = {}
        self.refs: dict[str, str] = {}
        self.releases: dict[str, dict] = {}
        self.counter = 0

    def request(self, method, path, body=None, allowed=(200,)):
        status, data = self._handle(method, path, body)
        if status not in allowed:
            raise release.GitHubError(method, path, status, str(data))
        return status, data

    def _handle(self, method, path, body):
        prefix = "/repos/owner/repo"
        if method == "GET" and path.startswith(prefix + "/contents/release-state.json"):
            if "release-state.json" not in self.files:
                return 404, {"message": "Not Found"}
            state, sha = self.files["release-state.json"]
            content = release.base64.b64encode(release.encode_ledger(state).encode()).decode()
            return 200, {"content": content, "sha": sha}
        if method == "GET" and path == prefix + "/git/ref/heads/release-ledger":
            if "refs/heads/release-ledger" not in self.refs:
                return 404, {"message": "Not Found"}
            return 200, {"object": {"sha": self.refs["refs/heads/release-ledger"]}}
        if method == "POST" and path == prefix + "/git/refs":
            ref = body["ref"]
            if ref in self.refs:
                return 422, {"message": "Reference already exists"}
            self.refs[ref] = body["sha"]
            return 201, {"ref": ref, "object": {"sha": body["sha"]}}
        if method == "PUT" and path == prefix + "/contents/release-state.json":
            if "refs/heads/release-ledger" not in self.refs:
                return 404, {"message": "Branch not found"}
            existing = self.files.get("release-state.json")
            if existing is not None and body.get("sha") != existing[1]:
                return 409, {"message": "sha does not match"}
            if existing is None and body.get("sha") is not None:
                return 409, {"message": "sha does not match"}
            state = json.loads(release.base64.b64decode(body["content"]))
            self.counter += 1
            self.files["release-state.json"] = (state, f"file-sha-{self.counter}")
            return (200 if existing else 201), {"content": {"sha": f"file-sha-{self.counter}"}}
        if method == "GET" and path.startswith(prefix + "/git/ref/tags/"):
            target = path.rsplit("/", 1)[1]
            ref = self.refs.get(f"refs/tags/{target}")
            if ref is None:
                return 404, {"message": "Not Found"}
            return 200, {"object": {"sha": ref, "type": "commit"}}
        if method == "GET" and path.startswith(prefix + "/releases/tags/"):
            target = path.rsplit("/", 1)[1]
            if target not in self.releases:
                return 404, {"message": "Not Found"}
            return 200, self.releases[target]
        raise AssertionError(f"unexpected request {method} {path}")


class AllocationTests(unittest.TestCase):
    def test_plan_reserve_and_resume(self):
        gh = FakeGitHub()
        first = "a" * 40
        planned = release.plan_release(
            gh, "owner/repo", "refs/heads/main", first, None,
            datetime(2026, 12, 18, tzinfo=timezone.utc),
        )
        self.assertEqual(planned, {"version": "26.12.1", "commit": first, "published": "false"})
        reserved = release.reserve_release(
            gh, "owner/repo", "refs/heads/main", first, "26.12.1", None,
            datetime(2026, 12, 18, tzinfo=timezone.utc),
        )
        self.assertEqual(reserved["version"], "26.12.1")
        self.assertEqual(gh.refs["refs/tags/26.12.1"], first)
        self.assertEqual(gh.files["release-state.json"][0]["commit"], first)

        second = "b" * 40
        planned = release.plan_release(
            gh, "owner/repo", "refs/heads/main", second, None,
            datetime(2026, 12, 19, tzinfo=timezone.utc),
        )
        self.assertEqual(planned["version"], "26.12.2")

        resumed = release.plan_release(
            gh, "owner/repo", "refs/heads/main", second, "26.12.1",
            datetime(2027, 1, 1, tzinfo=timezone.utc),
        )
        self.assertEqual(resumed["commit"], first)
        self.assertEqual(resumed["version"], "26.12.1")
        with self.assertRaises(release.ReleaseError):
            release.plan_release(
                gh, "owner/repo", "refs/heads/main", second, "26.12.2",
                datetime(2027, 1, 1, tzinfo=timezone.utc),
            )

        next_year = release.reserve_release(
            gh, "owner/repo", "refs/heads/main", second, "27.01.1", None,
            datetime(2027, 1, 1, tzinfo=timezone.utc),
        )
        self.assertEqual(next_year["version"], "27.01.1")
        self.assertEqual(gh.refs["refs/tags/27.01.1"], second)

    def test_non_main_ref_is_rejected(self):
        gh = FakeGitHub()
        with self.assertRaises(release.ReleaseError):
            release.plan_release(
                gh, "owner/repo", "refs/heads/topic", "a" * 40, None,
                datetime(2026, 12, 18, tzinfo=timezone.utc),
            )


if __name__ == "__main__":
    unittest.main()
