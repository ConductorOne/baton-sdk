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

    def assert_workflow_contract(self, release, goreleaser):
        self.assertEqual(goreleaser["release"]["prerelease"], "auto")
        self.assertNotIn("brews", goreleaser)
        self.assertEqual(goreleaser["release"]["ids"], ["linux-archive", "darwin-archive", "windows-archive"])
        self.assertFalse((ROOT / ".github/workflows/update-hardcoded-version.yaml").exists())
        self.assertEqual(release["on"], {"push": {"tags": ["v*"]}})
        self.assertEqual(release["permissions"], {"contents": "read"})
        self.assertEqual(release["jobs"]["release"]["needs"], "validate-tag")
        self.assertEqual(release["jobs"]["release"]["permissions"], {"contents": "write"})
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
        releaser = step(release, "Run GoReleaser", "release")
        self.assertEqual(releaser["env"]["GITHUB_TOKEN"], "${{ github.token }}")
        self.assertEqual(releaser["env"]["GORELEASER_CURRENT_TAG"], "${{ github.ref_name }}")
        self.assertNotIn("create-github-app-token", json.dumps(release))
        scan = workflow("govulncheck.yaml")
        self.assertEqual(scan["on"], {"schedule": [{"cron": "0 9 * * 3"}], "workflow_dispatch": None})
        self.assertEqual(scan["permissions"], {"contents": "read"})
        self.assertEqual(list(scan["jobs"]), ["scan", "notify-failure"])
        self.assertEqual(step(scan, "Checkout code", "scan")["with"],
                         {"ref": "${{ github.sha }}", "persist-credentials": False})
        self.assertNotIn("secrets.", json.dumps(scan["jobs"]["scan"]))
        notification = scan["jobs"]["notify-failure"]
        self.assertEqual(notification["needs"], "scan")
        self.assertEqual(notification["if"], "failure()")
        self.assertEqual(notification["permissions"], {})
        self.assertEqual(len(notification["steps"]), 1)
        send = notification["steps"][0]
        self.assertEqual(send["uses"], "masci/datadog@aadd4fb98a29438db71fae50c698cad8bc782ad3")
        self.assertEqual(send["with"]["api-key"], "${{ secrets.DATADOG_API_KEY }}")
        self.assertEqual(send["with"]["api-url"], "https://us3.datadoghq.com/")
        self.assertNotIn("needs.scan.outputs", json.dumps(notification))
        self.assertEqual(json.dumps(notification).count("secrets."), 1)
        event = json.loads(subprocess.check_output(
            ["yq", "."], input=send["with"]["events"], text=True))[0]
        self.assertEqual(event["alert_type"], "error")
        self.assertEqual(event["title"], "Baton SDK Vulnerability Scan Failed")
        self.assertEqual(event["host"], "${{ github.repository_owner }}")
        self.assertEqual(event["tags"], ["github_repository:${{ github.repository }}", "github_workflow:baton-sdk-govulncheck"])
        self.assertIn("${{ github.server_url }}/${{ github.repository }}/actions/runs/${{ github.run_id }}", event["text"])
        self.assertIn("**Repository:** `${{ github.repository }}`", event["text"])
        self.assertIn("**Workflow:** `${{ github.workflow }}`", event["text"])
        self.assertNotIn("govulncheck-fix.sh", json.dumps(scan))
        for document, jobs in ((release, release["jobs"]), (scan, scan["jobs"])):
            for job in jobs:
                for item in document["jobs"][job]["steps"]:
                    if "uses" in item:
                        self.assertRegex(item["uses"], r"@[0-9a-f]{40}$")

    def test_workflow_contract(self):
        self.assert_workflow_contract(self.release, self.goreleaser)
        for mutation in ("job dependency", "checkout token", "tag binding", "permissions", "release prerelease"):
            release, goreleaser = (copy.deepcopy(document)
                                  for document in (self.release, self.goreleaser))
            if mutation == "job dependency":
                release["jobs"]["release"]["needs"] = "other"
            elif mutation == "checkout token":
                step(release, "Checkout code", "release")["with"]["token"] = "app-token"
            elif mutation == "tag binding":
                del step(release, "Run GoReleaser", "release")["env"]["GORELEASER_CURRENT_TAG"]
            elif mutation == "release prerelease":
                del goreleaser["release"]["prerelease"]
            else:
                release["permissions"]["contents"] = "write"
            with self.subTest(mutation=mutation), self.assertRaises((AssertionError, KeyError)):
                self.assert_workflow_contract(release, goreleaser)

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

    def test_scan_report(self):
        command = step(workflow("govulncheck.yaml"), "Report reachable vulnerabilities", "scan")["run"]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            scanner = root / "govulncheck"
            scanner.write_text('#!/bin/sh\necho "reachable finding, Go fix, and unfixed finding"\nexit "$SCAN_STATUS"\n')
            scanner.chmod(0o755)
            for status in (0, 3, 1):
                summary = root / f"summary-{status}.md"
                result = run(command, root, PATH=f"{root}:{os.environ['PATH']}", RUNNER_TEMP=temp,
                             GITHUB_STEP_SUMMARY=str(summary), SCAN_STATUS=str(status))
                self.assertEqual(result.returncode == 0, status == 0, result.stdout + result.stderr)
                self.assertIn("reachable finding, Go fix, and unfixed finding", summary.read_text())
                self.assertIn("manual go directive update", summary.read_text())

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


if __name__ == "__main__":
    unittest.main()
