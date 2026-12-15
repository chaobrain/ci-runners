"""Regression tests for the controller's cross-run test-map store."""

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

from client_paths import CI_CLIENT_DIR, add_client_paths

add_client_paths()
from test_map_store import TestMapStore, write_selection


class TestMapStoreTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.checkout = self.root / "checkout"
        self.checkout.mkdir()
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "CI test")
        self.git("config", "user.email", "ci@example.invalid")
        self.base = self.commit("base")
        self.main = self.commit("main")
        self.git("checkout", "-q", "-b", "other", self.base)
        self.other = self.commit("other")
        self.git("checkout", "-q", "main")
        self.head = self.commit("head")
        self.store = TestMapStore(self.root / "core")
        self.destination = self.root / "download" / "test_map.json"

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.checkout, text=True).strip()

    def commit(self, message):
        (self.checkout / "source.txt").write_text(message)
        self.git("add", "source.txt")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def publish(self, sha, version=3, repository="org/project", branch="main", extra=None):
        source = self.root / "map.json"
        doc = {"sha": sha, "version": version, "files": {"case": extra}}
        source.write_text(json.dumps(doc))
        return self.store.publish(repository, branch, sha, source), doc

    def fetch(self, version=3, repository="org/project", branch="main"):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return self.store.fetch(repository, branch, self.checkout, version, self.destination)

    def test_selects_latest_compatible_ancestor_and_isolates_repositories(self):
        old, _ = self.publish(self.base)
        good, doc = self.publish(self.main)
        incompatible, _ = self.publish(self.head, version=4)
        divergent, _ = self.publish(self.other)
        self.publish(self.head, repository="another/project")
        self.publish(self.head, branch="release/next")
        for i, path in enumerate((old, good, incompatible, divergent), 1):
            os.utime(path, ns=(i, i))
        self.assertEqual(self.fetch(), self.main)
        self.assertEqual(json.loads(self.destination.read_text()), doc)
        self.assertEqual(self.fetch(version=4), self.head)
        self.assertEqual(self.fetch(repository="another/project"), self.head)
        self.assertEqual(self.fetch(branch="release/next"), self.head)
        self.assertEqual(good, self.root / "core/persistent/test_maps/org/project/main" / f"{self.main}.json")

    def test_missing_map_clears_previous_download_and_result_cleanup_is_independent(self):
        _, doc = self.publish(self.base)
        self.assertEqual(self.fetch(), self.base)
        self.assertEqual(json.loads(self.destination.read_text()), doc)
        result = self.root / "core/result/old-run"
        result.mkdir(parents=True)
        (result / "test_map.json").write_text("old")
        (result / "test_map.json").unlink()
        result.rmdir()
        self.assertEqual(self.fetch(), self.base)
        self.assertIsNone(self.fetch(repository="org/no-history"))
        self.assertFalse(self.destination.exists())

    def test_corrupt_map_is_not_used_and_sha_must_match(self):
        old, doc = self.publish(self.base)
        bad, _ = self.publish(self.main)
        bad.write_text("not JSON")
        os.utime(old, ns=(1, 1))
        self.assertEqual(self.fetch(), self.base)
        self.assertEqual(json.loads(self.destination.read_text()), doc)
        self.destination.unlink()
        source = self.root / "mismatch.json"
        source.write_text(json.dumps({"sha": self.base, "version": 3}))
        with self.assertRaisesRegex(ValueError, "commit"):
            self.store.publish("org/project", "main", self.head, source)
        with self.assertRaises(ValueError):
            self.store.publish("../project", "main", self.base, source)
        with self.assertRaises(ValueError):
            self.store.publish("org/project", "..", self.base, source)

    def test_republish_same_commit_atomically_replaces_the_map(self):
        original, _ = self.publish(self.base, extra="old")
        new, doc = self.publish(self.base, extra="new")
        self.assertEqual(new, original)
        self.assertEqual(self.fetch(), self.base)
        self.assertEqual(json.loads(self.destination.read_text()), doc)
        self.assertEqual(list(original.parent.iterdir()), [original])

    def test_cli_publish_and_fetch(self):
        script = CI_CLIENT_DIR / "test_map_store.py"
        source = self.root / "source-map.json"
        doc = {"sha": self.main, "version": 3, "files": {}}
        source.write_text(json.dumps(doc))
        cmd = [sys.executable, str(script), "--core-root", str(self.root / "core")]
        identity = ["--repository", "org/project", "--branch", "main"]
        subprocess.run(
            [*cmd, "publish", *identity, "--sha", self.main, "--source", str(source)], check=True, capture_output=True
        )
        completed = subprocess.run(
            [
                *cmd,
                "fetch",
                *identity,
                "--checkout",
                str(self.checkout),
                "--version",
                "3",
                "--destination",
                str(self.destination),
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        self.assertIn(self.main, completed.stdout)
        self.assertEqual(json.loads(self.destination.read_text()), doc)

    def bundle(self, sha, version=1, payload=b"opaque database bytes"):
        source = self.root / "baseline.zip"
        with zipfile.ZipFile(source, "w") as archive:
            archive.writestr("manifest.json", json.dumps({"sha": sha, "version": version}))
            archive.writestr("db/part.sqlite", payload)
        return source

    def test_bundle_storage_is_opaque_and_compatible_with_json_maps(self):
        old = self.store.publish_bundle("org/project", "main", self.base, self.bundle(self.base))
        source = self.bundle(self.main, payload=b"\x00\x01database with arbitrary content")
        expected = source.read_bytes()
        good = self.store.publish_bundle("org/project", "main", self.main, source)
        incompatible = self.store.publish_bundle("org/project", "main", self.head, self.bundle(self.head, 2))
        divergent = self.store.publish_bundle("org/project", "main", self.other, self.bundle(self.other))
        self.publish(self.main)
        for index, path in enumerate((old, good, incompatible, divergent), 1):
            os.utime(path, ns=(index, index))
        destination = self.root / "download" / "baseline.zip"
        self.assertEqual(self.store.fetch_bundle("org/project", "main", self.checkout, 1, destination), self.main)
        self.assertEqual(destination.read_bytes(), expected)
        self.assertEqual(self.fetch(), self.main)
        self.assertEqual(good.suffix, ".zip")
        self.assertIsNone(self.store.fetch_bundle("org/project", "main", self.checkout, 9, destination))
        self.assertFalse(destination.exists())

    def test_bundle_manifest_and_corruption_are_checked_without_extracting(self):
        good = self.store.publish_bundle("org/project", "main", self.base, self.bundle(self.base))
        newer = self.store.publish_bundle("org/project", "main", self.main, self.bundle(self.main))
        newer.write_bytes(b"invalid ZIP")
        destination = self.root / "download" / "baseline.zip"
        self.assertEqual(self.store.fetch_bundle("org/project", "main", self.checkout, 1, destination), self.base)
        self.assertEqual(destination.read_bytes(), good.read_bytes())
        with self.assertRaisesRegex(ValueError, "commit"):
            self.store.publish_bundle("org/project", "main", self.head, self.bundle(self.base))
        source = self.root / "missing-manifest.zip"
        with zipfile.ZipFile(source, "w") as archive:
            archive.writestr("db/part.sqlite", "opaque")
        with self.assertRaisesRegex(ValueError, "manifest"):
            self.store.publish_bundle("org/project", "main", self.head, source)
        with self.assertRaises(ValueError):
            self.store.publish_bundle("org/project", "main", self.head, newer)

    def test_bundle_cli_round_trip_and_atomic_replacement(self):
        script = CI_CLIENT_DIR / "test_map_store.py"
        command = [sys.executable, str(script), "--core-root", str(self.root / "core")]
        identity = ["--repository", "org/project", "--branch", "main"]
        for payload in (b"old", b"new"):
            source = self.bundle(self.main, payload=payload)
            subprocess.run([*command, "publish-bundle", *identity, "--sha", self.main, "--source", str(source)],
                           check=True, capture_output=True)
        destination = self.root / "download" / "baseline.zip"
        subprocess.run([*command, "fetch-bundle", *identity, "--checkout", str(self.checkout), "--version", "1",
                        "--destination", str(destination)], check=True, capture_output=True)
        self.assertEqual(destination.read_bytes(), source.read_bytes())
        with zipfile.ZipFile(destination) as archive:
            self.assertEqual(archive.read("db/part.sqlite"), b"new")
        self.assertEqual(len(list(self.store.directory("org/project", "main").glob("*.zip"))), 1)

    def test_selection_is_preserved_in_the_run_result_only(self):
        report = self.root / "core/result/run"
        report.mkdir(parents=True)
        selection = {"repository": "org/project", "mode": "affected", "shards": [0], "map_sha": self.base}
        write_selection(report, selection)
        self.assertEqual(json.loads((report / "selection.json").read_text()), selection)
        self.assertFalse((self.root / "core/persistent").exists())

    def test_additive_deployment_keeps_existing_controller_configuration(self):
        # The development tree is separate from the portable controller bundle.
        directory = Path(__file__).resolve().parents[1]
        installer = directory / "deploy.py"
        if not installer.is_file():
            installer = directory.parents[1] / "deployment/core.py"
        spec = importlib.util.spec_from_file_location("core_deploy", installer)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        core = self.root / "core"
        runtime = core / "runner/submitter"
        runtime.mkdir(parents=True)
        config = runtime / "controller.toml"
        config.write_text("existing configuration")
        module.install_controller_programs(core, directory)
        self.assertTrue((core / "persistent/test_maps").is_dir())
        self.assertEqual(config.read_text(), "existing configuration")
        for program in (CI_CLIENT_DIR / "ci_client.py", CI_CLIENT_DIR / "test_map_store.py"):
            self.assertEqual((runtime / program.name).read_bytes(), program.read_bytes())


if __name__ == "__main__":
    unittest.main()
