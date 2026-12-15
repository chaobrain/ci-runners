"""End-to-end local API tests; every mutation is in a temporary directory."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.dataset_writer import FileSys_Core, FileSys_PostprocessError
from file_sys.metadata_store import Metadata_Load
from file_sys.nfs_acl import ACL_Check, ACL_Get, ACL_Grant
from permission_server.permissions import Permission_Core


@unittest.skipUnless(importlib.util.find_spec("posix1e"), "real pylibacl is required")
class FileSys_CoreTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        base = Path(self.temporary.name)
        base.chmod(0o755)
        self.state = FileSys_State(
            base / "storage", base / "state",
            clock=lambda: datetime(2026, 12, 11, tzinfo=timezone.utc),
        )
        uid, gid = os.geteuid(), os.getegid()
        self.users = {
            "admin": Identity_Actor("admin", uid + 100001, gid + 100001, role="admin"),
            "local": Identity_Actor("local", uid, gid, tuple(os.getgroups())),
            "reader": Identity_Actor("reader", uid + 100002, gid + 100002),
            "outsider": Identity_Actor("outsider", uid + 100003, gid + 100003),
        }
        self.permissions = Permission_Core(self.state, self.users, {})
        self.core = FileSys_Core(self.state, self.permissions)
        self.source = self.state.workspace_root / "prepared"
        self.source.mkdir()
        self.source.joinpath("data.txt").write_text("original", encoding="utf-8")
        self.source.joinpath("data.txt").chmod(0o777)
        self.source.joinpath("nested").mkdir()
        self.source.joinpath("nested", "more.txt").write_text("more", encoding="utf-8")

    def _test_container(self, name="example", *, release=False):
        path = self.state.dataset_root / ("release" if release else "non-release") / name
        self.core.Directory_Create("admin", path)
        self.permissions.Permission_Add("admin", path, "user", "local")
        return path

    def _test_logs(self, name="file_operations.log"):
        return [json.loads(line) for line in (self.state.state_dir / name).read_text().splitlines()]

    def test_admin_container_and_denied_operations(self):
        path = self._test_container()
        self.assertEqual(self.core.Directory_List("admin", path.parent), [path.name])
        self.assertEqual(self.state.State_Read("index.json", None)["datasets"], [])
        self.assertNotIn("loaded_at", Metadata_Load(self.state)["datasets"][path.name])
        with self.assertRaises(PermissionError):
            self.core.Directory_Create("local", path.parent / "forbidden")
        with self.assertRaises(PermissionError):
            self.core.Directory_List("outsider", path)
        with self.assertRaises(PermissionError):
            self.core.Directory_Delete("outsider", path)
        self.assertTrue(path.exists())
        self.assertEqual(self.state.State_Read("acl.json", None)[str(path)], ACL_Get(path))
        self.assertEqual([item["result"] for item in self._test_logs()][-3:], ["failure"] * 3)

    def test_dataset_submission_has_real_inherited_read_acl_and_metadata(self):
        container = self._test_container()
        self.permissions.Permission_Add("admin", container, "user", "reader")
        result = Path(self.core.Dataset_Submit(
            "local", self.source, "example", "v1", published_at="2025-01-02", notes="test",
        ))
        self.assertEqual(result.parent, container)
        self.assertEqual(result.joinpath("data.txt").read_text(), "original")
        reader = self.users["reader"]
        for path in (result, result / "nested", result / "data.txt", result / "nested/more.txt"):
            self.assertTrue(ACL_Check(path, reader.uid, reader.gid, reader.groups))
            acl = ACL_Get(path)["access_acl"]
            entry = next(item for item in acl
                         if item["tag"] == "user" and item["id"] == reader.uid)
            mask = next(item["permissions"] for item in acl if item["tag"] == "mask")
            effective = "".join(bit if bit in entry["permissions"] and bit in mask else "-" for bit in "rwx")
            self.assertEqual(effective, "r-x" if path.is_dir() else "r--")
        self.assertFalse((result / "data.txt").stat().st_mode & 0o111)
        record = self.state.State_Read("index.json", None)["datasets"][0]
        self.assertEqual(record["path"], str(result))
        self.assertEqual(record["dataset_name"], "example")
        self.assertEqual(record["published_at"], "2025-01-02")
        self.assertEqual(record["loaded_at"], "2026-12-11T00:00:00+00:00")
        self.assertEqual(record["notes"], "test")
        self.source.joinpath("data.txt").write_text("changed")
        with self.assertRaises(FileExistsError):
            self.core.Dataset_Submit("local", self.source, "example", "v1")
        self.assertEqual(result.joinpath("data.txt").read_text(), "original")
        self.assertEqual(self._test_logs()[-1]["result"], "failure")

    def test_experiment_submission_and_delete_preserve_parent_grant(self):
        project = self.state.experiment_root / "project"
        self.core.Directory_Create("admin", project)
        experiment = project / "exp"
        self.core.Directory_Create("admin", experiment)
        self.permissions.Permission_Add("admin", project, "user", "local")
        run = Path(self.core.Experiment_Submit("local", self.source, "project", "exp", "run1"))
        self.assertEqual(run, experiment / "run1")
        self.assertEqual(self.state.State_Read("index.json", None)["experiments"], [
            {"project": "project", "experiment_id": "exp", "run_id": "run1", "path": str(run)},
        ])
        self.core.Directory_Delete("local", run)
        self.assertTrue(project.exists())
        self.assertFalse(run.exists())
        self.assertIn(str(project), self.state.State_Read("acl.json", None))
        self.assertEqual(self.state.State_Read("index.json", None)["experiments"], [])

    def test_same_name_shared_id_and_deleted_grants(self):
        release = self._test_container(release=True)
        custom = self._test_container(release=False)
        dataset_id = Metadata_Load(self.state)["datasets"]["example"]["dataset_id"]
        self.core.Dataset_Submit("local", self.source, "example", "v1", release=True)
        self.core.Dataset_Submit("local", self.source, "example", "v1", release=False)
        self.assertEqual({item["dataset_id"] for item in self.state.State_Read("index.json", None)["datasets"]},
                         {dataset_id})
        before = self.state.State_Read("grants.json", [])
        self.core.Directory_Delete("local", release)
        self.assertNotIn(str(release), self.state.State_Read("acl.json", None))
        self.assertIn(str(custom), self.state.State_Read("acl.json", None))
        self.assertEqual(Metadata_Load(self.state)["datasets"]["example"]["dataset_id"], dataset_id)
        events = self.state.State_Read("grants.json", [])
        self.assertEqual(events[:len(before)], before)
        self.assertTrue(any(event["operation"] == "path_deleted" for event in events[len(before):]))
        self.core.Directory_Delete("local", custom)
        self.assertEqual(self.state.State_Read("acl.json", None), {})
        self.assertEqual(Metadata_Load(self.state), {"datasets": {}, "versions": {}})
        self.core.Directory_Create("admin", custom)
        self.assertNotEqual(Metadata_Load(self.state)["datasets"]["example"]["dataset_id"], dataset_id)

    def test_cross_uid_source_read_is_denied_without_actual_identity(self):
        container = self._test_container()
        reader = self.users["reader"]
        self.permissions.Permission_Add("admin", container, "user", "reader")
        # A valid source ACL is not permission to substitute the writer's UID.
        ACL_Grant(self.state.workspace_root, "user", reader.uid)
        self.assertTrue(self.permissions.Permission_Check("reader", "read", self.source, internal=True))
        self.assertTrue(self.permissions.Permission_Check("reader", "submit", container / "v1", internal=True))
        with self.assertRaisesRegex(PermissionError, "identity switching"):
            self.core.Dataset_Submit("reader", self.source, "example", "v1")
        self.assertFalse(container.joinpath("v1").exists())

    def test_failed_copy_keeps_old_index_and_no_final_version(self):
        container = self._test_container()
        previous = self.state.State_Read("index.json", None)
        self.source.joinpath("link").symlink_to(self.source / "data.txt")
        with self.assertRaises(ValueError):
            self.core.Dataset_Submit("local", self.source, "example", "bad")
        self.assertEqual(list(container.iterdir()), [])
        self.assertEqual(self.state.State_Read("index.json", None), previous)
        self.assertEqual(Metadata_Load(self.state)["versions"], {})
        self.assertEqual(self._test_logs()[-1]["result"], "failure")

    def test_metadata_failure_rolls_back_only_new_version(self):
        container = self._test_container()
        self.core.Dataset_Submit("local", self.source, "example", "existing")
        previous = self.state.State_Read("index.json", None)
        with patch("file_sys.dataset_writer.Metadata_Record", side_effect=OSError("failed")):
            with self.assertRaises(FileSys_PostprocessError) as caught:
                self.core.Dataset_Submit("local", self.source, "example", "new")
        self.assertFalse(caught.exception.data_committed)
        self.assertEqual([p.name for p in container.iterdir()], ["existing"])
        self.assertEqual(self.state.State_Read("index.json", None), previous)

    def test_index_failure_keeps_committed_version_and_can_rebuild(self):
        container = self._test_container()
        previous = self.state.State_Read("index.json", None)
        with patch("file_sys.dataset_writer.Index_Build", side_effect=OSError("scan failed")):
            with self.assertRaises(FileSys_PostprocessError) as caught:
                self.core.Dataset_Submit("local", self.source, "example", "v1")
        self.assertTrue(caught.exception.data_committed)
        self.assertTrue(container.joinpath("v1/data.txt").exists())
        self.assertEqual(self.state.State_Read("index.json", None), previous)
        self.assertEqual(self._test_logs()[-1]["data_committed"], True)
        rebuilt = self.core.Index_Rebuild("admin")
        self.assertEqual(rebuilt["datasets"][0]["version"], "v1")
        with self.assertRaises(FileExistsError):
            self.core.Dataset_Submit("local", self.source, "example", "v1")

    def test_acl_export_failure_preserves_previous_snapshot(self):
        container = self._test_container()
        previous = self.state.State_Read("acl.json", None)
        with patch("permission_server.permissions.ACL_Get", side_effect=OSError("ACL unavailable")):
            with self.assertRaises(FileSys_PostprocessError) as caught:
                self.core.Directory_List("admin", container)
        self.assertFalse(caught.exception.data_committed)
        self.assertEqual(self.state.State_Read("acl.json", None), previous)
        self.assertFalse(self._test_logs()[-1]["acl_snapshot_current"])
        self.assertFalse(self._test_logs("permission.log")[-1]["snapshot_current"])

    def test_partial_delete_cleans_confirmed_absent_paths_only(self):
        project = self.state.experiment_root / "project"
        self.core.Directory_Create("admin", project)
        deleted, retained = project / "deleted", project / "retained"
        for path in (deleted, retained):
            self.core.Directory_Create("admin", path)
            self.permissions.Permission_Add("admin", path, "user", "reader")
        original_rmtree = shutil.rmtree

        def _partial_delete(path):
            original_rmtree(deleted)
            raise OSError("partial deletion")

        with patch("file_sys.dataset_writer.shutil.rmtree", side_effect=_partial_delete):
            with self.assertRaises(OSError):
                self.core.Directory_Delete("admin", project)
        snapshot = self.state.State_Read("acl.json", None)
        self.assertNotIn(str(deleted), snapshot)
        self.assertIn(str(retained), snapshot)
        self.assertTrue(retained.exists())
        reader = self.users["reader"]
        self.assertTrue(ACL_Check(retained, reader.uid, reader.gid))

    def test_root_and_outside_mutations_are_rejected(self):
        for path in (self.state.workspace_root, self.state.dataset_root, *self.state.data_roots):
            with self.assertRaises(ValueError):
                self.core.Directory_Delete("admin", path)
            self.assertTrue(path.exists())
        with self.assertRaises(ValueError):
            self.core.Dataset_Submit("admin", self.source, "../outside", "v1")

    def test_source_configuration_cannot_expose_service_state(self):
        with self.assertRaisesRegex(ValueError, "private service state"):
            FileSys_State(self.state.root, self.state.state_dir, source_roots=(self.state.root.parent,))

    def test_concurrent_local_submits_do_not_replace_version(self):
        self._test_container()

        def _submit_once(_):
            try:
                self.core.Dataset_Submit("local", self.source, "example", "v1")
            except FileExistsError:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual(sorted(executor.map(_submit_once, range(2))), [False, True])
        self.assertEqual(len(self.state.State_Read("index.json", None)["datasets"]), 1)


if __name__ == "__main__":
    unittest.main()
