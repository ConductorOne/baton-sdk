#!/usr/bin/env python3
"""Run with FLEET_WORKFLOWS_DIR pointing to the workflow's pinned fleet checkout."""
import copy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import tarfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parent.parent


def yaml_document(path):
    return json.loads(subprocess.check_output(["yq", ".", str(path)], text=True))


def workflow(name):
    return yaml_document(ROOT / ".github/workflows" / name)


def step(document, name, job):
    return next(item for item in document["jobs"][job]["steps"] if item.get("name") == name)


def run(command, directory, **env):
    return subprocess.run(["bash", "-euo", "pipefail", "-c", command], cwd=directory,
                          env=dict(os.environ, **env), text=True, capture_output=True)


def git(directory, *args):
    return subprocess.check_output(["git", "-C", str(directory), *args], text=True).strip()


class ReleaseWorkflowsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.release = workflow("release.yaml")
        cls.update = workflow("update-hardcoded-version.yaml")
        cls.goreleaser = yaml_document(ROOT / ".goreleaser.yaml")

    def test_fleet_tag_matrix(self):
        fleet = Path(os.environ["FLEET_WORKFLOWS_DIR"]).resolve()
        checkout = step(self.release, "Checkout release validation", "validate-tag")
        self.assertEqual(git(fleet, "rev-parse", "HEAD"), checkout["with"]["ref"])
        spec = importlib.util.spec_from_file_location("fleet_tests", fleet / "scripts/test-release-tag.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as temp:
            module.ROOT = Path(temp)
            (module.ROOT / "_workflows").symlink_to(fleet, target_is_directory=True)
            matrix = module.ReleaseTagTests()
            matrix.command = step(self.release, "Validate release tag", "validate-tag")["run"]
            matrix.exercise()
            matrix.test_real_curl_http_boundary()
            matrix.test_behavior_matrix_catches_mutations()
        command = step(self.release, "Refuse tag deletion", "validate-tag")["run"]
        for deleted in ("true", "", "false"):
            self.assertEqual(run(command, ROOT, DELETED=deleted).returncode == 0, deleted == "false")

    def assert_workflow_contract(self, release, update, goreleaser):
        self.assertEqual(goreleaser["release"]["prerelease"], "auto")
        self.assertEqual(goreleaser["brews"][0]["skip_upload"], "auto")
        self.assertEqual(release["on"], {"push": {"tags": ["v*"]}})
        self.assertEqual(release["permissions"], {"contents": "read"})
        self.assertEqual(release["jobs"]["release"]["needs"], "validate-tag")
        validation = release["jobs"]["validate-tag"]
        self.assertNotIn("secrets.", json.dumps(validation))
        self.assertNotIn("permissions", validation)
        context = step(release, "Validate release tag", "validate-tag")["env"]
        self.assertEqual(context["GH_TOKEN"], "${{ github.token }}")
        self.assertEqual(context["TAG"], "${{ github.ref_name }}")
        self.assertEqual(context["DEFAULT_BRANCH"], "${{ github.event.repository.default_branch }}")
        checkout = step(release, "Checkout code", "release")
        self.assertEqual(checkout["with"], {"ref": "${{ github.sha }}", "path": "_caller", "fetch-depth": 0,
                                           "persist-credentials": False})
        self.assertEqual(release["jobs"]["release"]["defaults"]["run"]["working-directory"], "_caller")
        steps = release["jobs"]["release"]["steps"]
        check = step(release, "Verify release checkout", "release")
        for item in steps[:steps.index(check) + 1]:
            self.assertNotIn("secrets.", json.dumps(item))
        self.assertLess(steps.index(check), steps.index(step(release, "Import Keychain Certs", "release")))
        token = step(release, "Mint baton-ci app token", "release")
        self.assertEqual(token["with"]["repositories"].split(), ["baton-sdk", "homebrew-baton"])
        self.assertEqual({key: value for key, value in token["with"].items() if key.startswith("permission-")},
                         {"permission-contents": "write"})
        releaser = step(release, "Run GoReleaser", "release")
        self.assertEqual(steps[steps.index(token) + 1], releaser)
        self.assertEqual(releaser["env"]["GORELEASER_CURRENT_TAG"], "${{ github.ref_name }}")
        self.assertEqual(update["on"], {"release": {"types": ["published"]}})
        self.assertEqual(update["permissions"], {"contents": "read"})
        self.assertEqual(update["jobs"]["update-sdk-version"]["if"], "github.event.release.prerelease == false")
        update_steps = update["jobs"]["update-sdk-version"]["steps"]
        prepare = step(update, "Prepare SDK version", "update-sdk-version")
        update_token = step(update, "Mint baton-ci app token", "update-sdk-version")
        self.assertLess(update_steps.index(prepare), update_steps.index(update_token))
        self.assertEqual(update_token["with"]["repositories"], "baton-sdk")
        self.assertEqual(update_token["with"]["permission-contents"], "write")
        for document, jobs in ((release, release["jobs"]), (update, update["jobs"]),
                               (workflow("govulncheck.yaml"), ["publish"])):
            for job in jobs:
                for item in document["jobs"][job]["steps"]:
                    if "uses" in item:
                        self.assertRegex(item["uses"], r"@[0-9a-f]{40}$")

    def test_workflow_contract(self):
        self.assert_workflow_contract(self.release, self.update, self.goreleaser)
        for mutation in ("job dependency", "checkout token", "tag binding", "prerelease", "permissions",
                         "release prerelease", "formula prerelease"):
            release, update, goreleaser = (copy.deepcopy(document)
                                          for document in (self.release, self.update, self.goreleaser))
            if mutation == "job dependency":
                release["jobs"]["release"]["needs"] = "other"
            elif mutation == "checkout token":
                step(release, "Checkout code", "release")["with"]["token"] = "app-token"
            elif mutation == "tag binding":
                del step(release, "Run GoReleaser", "release")["env"]["GORELEASER_CURRENT_TAG"]
            elif mutation == "prerelease":
                update["jobs"]["update-sdk-version"]["if"] = "true"
            elif mutation == "release prerelease":
                del goreleaser["release"]["prerelease"]
            elif mutation == "formula prerelease":
                del goreleaser["brews"][0]["skip_upload"]
            else:
                release["permissions"]["contents"] = "write"
            with self.subTest(mutation=mutation), self.assertRaises((AssertionError, KeyError)):
                self.assert_workflow_contract(release, update, goreleaser)

    def test_checkout_commit_and_annotated_tag(self):
        command = step(self.release, "Verify release checkout", "release")["run"]
        with tempfile.TemporaryDirectory() as temp:
            git(temp, "init", "-q")
            git(temp, "config", "user.name", "Fixture")
            git(temp, "config", "user.email", "fixture@example.com")
            git(temp, "commit", "--allow-empty", "-qm", "first")
            first = git(temp, "rev-parse", "HEAD")
            git(temp, "tag", "v1.0.0")
            git(temp, "tag", "-am", "annotated", "v1.0.1")
            git(temp, "commit", "--allow-empty", "-qm", "second")
            second = git(temp, "rev-parse", "HEAD")
            for head, tag, sha, expected in (
                    (first, "v1.0.0", first, True), (first, "v1.0.1", first, True),
                    (second, "v1.0.1", first, False), (second, "v1.0.0", second, False),
                    (first, "missing", first, False)):
                git(temp, "checkout", "-q", head)
                result = run(command, temp, TAG=tag, EVENT_SHA=sha)
                self.assertEqual(result.returncode == 0, expected, result.stdout + result.stderr)

    @unittest.skipUnless(os.environ.get("GORELEASER"), "Set GORELEASER to run the real tag-selection check")
    def test_goreleaser_selects_explicit_tag(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            git(root, "init", "-q")
            git(root, "config", "user.name", "Fixture")
            git(root, "config", "user.email", "fixture@example.com")
            (root / "go.mod").write_text("module example.com/releasefixture\n\ngo 1.27.4\n")
            (root / "main.go").write_text("package main\n\nfunc main() {}\n")
            (root / ".goreleaser.yaml").write_text(
                "version: 2\nproject_name: fixture\nbuilds:\n  - goos: [linux]\n    goarch: [arm64]\n")
            git(root, "add", ".")
            git(root, "commit", "-qm", "fixture")
            git(root, "remote", "add", "origin", "https://github.com/example/releasefixture.git")
            git(root, "tag", "v1.2.3")
            git(root, "tag", "-am", "annotated", "v9.8.7")
            binding = step(self.release, "Run GoReleaser", "release")["env"]["GORELEASER_CURRENT_TAG"]
            self.assertEqual(binding, "${{ github.ref_name }}")
            for tag in ("v1.2.3", "v9.8.7"):
                result = subprocess.run(
                    [os.environ["GORELEASER"], "release", "--snapshot", "--clean"],
                    cwd=root, env=dict(os.environ, GORELEASER_CURRENT_TAG=tag, GOTOOLCHAIN="local"),
                    text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                metadata = json.loads((root / "dist/metadata.json").read_text())
                self.assertEqual(metadata["tag"], tag)

    def test_final_release_membership(self):
        command = step(self.update, "Validate final release", "update-sdk-version")["run"]
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / "gh"
            binary.write_text('''#!/usr/bin/env bash
set -eu
printf '%s\n' "$*" >> "$CALLS"
if [[ "$2" == */commits/* ]]; then
  printf '%s\n' "$COMMIT"
else
  printf '%s\n' "$COMPARISON"
fi
exit "$API_EXIT"
''')
            binary.chmod(0o755)
            for tag, commit, body, api_exit, expected in (
                    ("v1.2.3", "a" * 40, '{"status":"behind","ahead_by":0}', "0", True),
                    ("v1.2.3+build-x", "a" * 40, '{"status":"identical","ahead_by":0}', "0", True),
                    ("v1.2.3", "a" * 40, '{"status":"ahead","ahead_by":1}', "0", False),
                    ("v1.2.3", "a" * 40, '{"status":"diverged","ahead_by":1}', "0", False),
                    ("v1.2.3", "a" * 40, '{"status":"behind","ahead_by":"0"}', "0", False),
                    ("v1.2.3", "a" * 40, '', "0", False),
                    ("v1.2.3", "a" * 40, '{}', "0", False),
                    ("v1.2.3", "a" * 40, '{"status":"behind","ahead_by":0}', "1", False),
                    ("v1.2.3", "null", '{}', "0", False),
                    ("v01.2.3", "a" * 40, '{}', "0", False),
                    ("v1.2.3-rc.1", "a" * 40, '{}', "0", False),
                    ('v1.2.3"; exit 0', "a" * 40, '{}', "0", False)):
                result = run(command, temp, TAG=tag, PATH=f"{temp}:{os.environ['PATH']}",
                             GITHUB_REPOSITORY="example/sdk", GH_TOKEN="fixture", COMMIT=commit,
                             COMPARISON=body, API_EXIT=api_exit, CALLS=str(Path(temp) / "calls"))
                self.assertEqual(result.returncode == 0, expected, (tag, body, result.stdout + result.stderr))

    def test_version_update_is_monotonic(self):
        command = step(self.update, "Prepare SDK version", "update-sdk-version")["run"]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / "pkg/sdk/version.go"
            path.parent.mkdir(parents=True)
            output = root / "output"
            for current, tag, changed, succeeds in (
                    ("v1.2.3", "v1.2.4", True, True), ("v1.2.3", "v1.10.0", True, True),
                    ("v1.10.0", "v1.2.3", False, True), ("v1.2.3", "v1.2.3", False, True),
                    ("v1.2.3", "v1.2.3+build", False, True), ("v1.2.3", "v1.2.4+build-x", True, True),
                    ("v1.2.3", "v1.2.4-rc.1", False, False), ("v1.2.3", "v01.2.4", False, False),
                    ("bad", "v1.2.4", False, False)):
                before = f'package sdk\n\nconst Version = "{current}"\n'
                path.write_text(before)
                output.unlink(missing_ok=True)
                result = run(command, root, TAG=tag, GITHUB_OUTPUT=str(output))
                self.assertEqual(result.returncode == 0, succeeds, result.stdout + result.stderr)
                self.assertEqual(output.exists(), changed)
                self.assertEqual(path.read_text(), f'package sdk\n\nconst Version = "{tag}"\n' if changed else before)

    @unittest.skipUnless(os.environ.get("SDK_SNAPSHOT_DIST"), "Set SDK_SNAPSHOT_DIST to inspect the SDK snapshot")
    def test_snapshot_archive_names_and_contents(self):
        dist = Path(os.environ["SDK_SNAPSHOT_DIST"])
        version = json.loads((dist / "metadata.json").read_text())["version"]
        expected = {
            f"baton-v{version}-linux-amd64.tar.gz": ["baton"],
            f"baton-v{version}-linux-arm64.tar.gz": ["baton"],
            f"baton-v{version}-darwin-amd64.zip": ["baton"],
            f"baton-v{version}-darwin-arm64.zip": ["baton"],
            f"baton-v{version}-windows-amd64.zip": ["baton.exe"],
        }
        archives = {path.name for path in dist.iterdir() if path.suffix in (".gz", ".zip")}
        self.assertEqual(archives, set(expected))
        for name, contents in expected.items():
            if name.endswith(".zip"):
                with zipfile.ZipFile(dist / name) as archive:
                    self.assertEqual(archive.namelist(), contents)
            else:
                with tarfile.open(dist / name) as archive:
                    self.assertEqual(archive.getnames(), contents)

    def test_version_push_refuses_concurrent_main_update(self):
        prepare = step(self.update, "Prepare SDK version", "update-sdk-version")["run"]
        commit = step(self.update, "Commit SDK version", "update-sdk-version")["run"]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            origin, first, second = (root / name for name in ("origin", "first", "second"))
            git(root, "init", "--bare", "-q", "--initial-branch=main", str(origin))
            git(root, "clone", "-q", str(origin), str(first))
            git(first, "config", "user.name", "Fixture")
            git(first, "config", "user.email", "fixture@example.com")
            path = first / "pkg/sdk/version.go"
            path.parent.mkdir(parents=True)
            path.write_text('package sdk\n\nconst Version = "v1.2.3"\n')
            git(first, "add", ".")
            git(first, "commit", "-qm", "initial")
            git(first, "push", "-q", "origin", "main")
            git(root, "clone", "-q", str(origin), str(second))
            for directory, tag in ((first, "v1.2.4"), (second, "v1.2.5")):
                self.assertEqual(run(prepare, directory, TAG=tag, GITHUB_OUTPUT=str(root / "output")).returncode, 0)
            self.assertEqual(run(commit, first, TAG="v1.2.4", GH_TOKEN="fixture").returncode, 0)
            result = run(commit, second, TAG="v1.2.5", GH_TOKEN="fixture")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("rejected", result.stderr)
            self.assertIn('"v1.2.4"', git(origin, "show", "main:pkg/sdk/version.go"))


if __name__ == "__main__":
    unittest.main()
