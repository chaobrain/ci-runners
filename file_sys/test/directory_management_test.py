"""Test directory management with actual ACLs in isolated temporary storage."""

import json
import os
from pathlib import Path
import tempfile
import unittest

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.dataset_writer import FileSys_Core
from file_sys.nfs_acl import ACL_Check, ACL_Get, posix1e
from permission_server.permissions import Permission_Core


@unittest.skipUnless(posix1e is not None, "real ACL tests require pylibacl")
class FileSys_DirectoryManagementTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        base = Path(self.temporary.name)
        base.chmod(0o755)

        # Match an existing public share and workspace before the local core
        # bootstraps its database structure.
        self.root = base / "share_space"
        self.root.mkdir(mode=0o777)
        public_acl = posix1e.ACL(text="u::rwx,g::rwx,o::rwx")
        public_acl.applyto(str(self.root), posix1e.ACL_TYPE_ACCESS)
        public_acl.applyto(str(self.root), posix1e.ACL_TYPE_DEFAULT)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir(mode=0o777)
        self.initial_acl = {path: ACL_Get(path) for path in (self.root, self.workspace)}

        self.state = FileSys_State(self.root, base / "state")
        uid, gid = os.geteuid(), os.getegid()
        self.users = {
            "admin": Identity_Actor("admin", uid + 100001, gid + 100001, role="admin"),
            "local": Identity_Actor("local", uid, gid, tuple(os.getgroups())),
            "outsider": Identity_Actor("outsider", uid + 100002, gid + 100002),
        }
        self.permissions = Permission_Core(self.state, self.users, {})
        self.core = FileSys_Core(self.state, self.permissions)

    def _test_public(self, path):
        acl = ACL_Get(path)
        for field in ("access_acl", "default_acl"):
            entries = {item["tag"]: item["permissions"] for item in acl[field]}
            for tag in ("user_obj", "group_obj", "other"):
                self.assertEqual(entries.get(tag), "rwx", (path, field, tag))
            self.assertEqual(entries.get("mask", "rwx"), "rwx")
        outsider = self.users["outsider"]
        self.assertTrue(ACL_Check(path, outsider.uid, outsider.gid))

    def test_create_requested_public_directories(self):
        experiments = self.state.experiment_root
        project = experiments / "example"
        buffer = self.workspace / "buffer"
        resource = self.workspace / "compute_resource"
        for path in (experiments, project, buffer, resource):
            self.assertEqual(self.core.Directory_Create("admin", path, public=True), str(path))
            self._test_public(path)

        self.assertEqual(self.core.Directory_List("admin", experiments), ["example"])
        self.assertEqual(self.core.Directory_List("local", self.workspace),
                         ["buffer", "compute_resource"])
        for path, acl in self.initial_acl.items():
            self.assertEqual(ACL_Get(path), acl)

        # Only the newly initialized database ancestor gets search access.
        outsider = self.users["outsider"]
        database = self.state.database_root
        self.assertTrue(ACL_Check(database, outsider.uid, outsider.gid, access="traverse"))
        self.assertFalse(ACL_Check(database, outsider.uid, outsider.gid))
        inherited = buffer / "nested"
        inherited.mkdir(mode=0o777)
        self._test_public(inherited)
        file = inherited / "output.txt"
        file.write_text("data", encoding="utf-8")
        entries = {item["tag"]: item["permissions"] for item in ACL_Get(file)["access_acl"]}
        for tag in ("user_obj", "group_obj", "other"):
            self.assertEqual(entries[tag], "rw-")
        self.assertTrue(ACL_Check(file, outsider.uid, outsider.gid))

    def test_workspace_operations_preserve_managed_records(self):
        project = self.state.experiment_root / "managed"
        self.core.Directory_Create("admin", project)
        self.permissions.Permission_Add("admin", project, "user", "local")
        records = {name: self.state.State_Read(name, None)
                   for name in ("grants.json", "acl.json", "index.json", "metadata.json")}

        directory = self.workspace / "temporary"
        nested = directory / "nested"
        self.core.Directory_Create("admin", directory, public=True)
        self.core.Directory_Create("admin", nested)
        self.assertEqual(self.core.Directory_List("admin", directory), ["nested"])
        self.assertEqual(self.core.Directory_Delete("admin", directory), str(directory))
        self.assertFalse(directory.exists())
        for name, value in records.items():
            self.assertEqual(self.state.State_Read(name, None), value)

        file_log = [json.loads(line) for line in
                    (self.state.state_dir / "file_operations.log").read_text().splitlines()]
        permission_log = [json.loads(line) for line in
                          (self.state.state_dir / "permission.log").read_text().splitlines()]
        expected = ["create", "create", "list", "delete"]
        self.assertEqual([record["operation"] for record in file_log[-4:]], expected)
        self.assertEqual([record["operation"] for record in permission_log[-4:]], expected)
        self.assertTrue(all(record["result"] == "success" and record["acl_snapshot_current"]
                            for record in file_log[-4:]))
        self.assertTrue(all(record["result"] == "success" and record["snapshot_current"]
                            for record in permission_log[-4:]))

    def test_workspace_mutation_requires_admin(self):
        directory = self.workspace / "created_by_admin"
        forbidden = self.workspace / "forbidden"
        self.core.Directory_Create("admin", directory, public=True)
        with self.assertRaises(PermissionError):
            self.core.Directory_Create("local", forbidden)
        with self.assertRaises(PermissionError):
            self.core.Directory_Delete("local", directory)
        self.assertFalse(forbidden.exists())
        self.assertTrue(directory.is_dir())

    def test_fixed_roots_and_outside_paths_are_protected(self):
        for path in (self.root, self.state.workspace_root, self.state.database_root,
                     self.state.dataset_root, *self.state.data_roots):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.core.Directory_Delete("admin", path)
            self.assertTrue(path.is_dir())
        outside = self.root.parent / "outside"
        with self.assertRaises(ValueError):
            self.core.Directory_Create("admin", outside, public=True)
        self.assertFalse(outside.exists())
        self.assertTrue(self.state.state_dir.is_dir())
        with self.assertRaises(ValueError):
            self.core.Directory_Delete("admin", self.state.state_dir)

    def test_existing_directory_acl_is_not_replaced(self):
        private = self.workspace / "existing"
        private.mkdir(mode=0o700)
        initial = ACL_Get(private)
        with self.assertRaises(FileExistsError):
            self.core.Directory_Create("admin", private, public=True)
        self.assertEqual(ACL_Get(private), initial)

        experiments = self.state.experiment_root
        self.core.Directory_Create("admin", experiments, public=True)
        public_acl = ACL_Get(experiments)
        with self.assertRaises(FileExistsError):
            self.core.Directory_Create("admin", experiments, public=True)
        self.assertEqual(ACL_Get(experiments), public_acl)

    def test_existing_private_parent_is_not_opened(self):
        private = self.workspace / "private"
        private.mkdir(mode=0o700)
        initial = ACL_Get(private)
        target = private / "example"
        with self.assertRaises(PermissionError):
            self.core.Directory_Create("admin", target, public=True)
        self.assertEqual(ACL_Get(private), initial)
        self.assertFalse(target.exists())

    def test_existing_bootstrap_root_is_not_opened(self):
        experiments = self.state.experiment_root
        initial = ACL_Get(experiments)
        database_acl = ACL_Get(self.state.database_root)
        state = FileSys_State(self.root, self.state.state_dir)
        core = FileSys_Core(state, Permission_Core(state, self.users, {}))
        with self.assertRaises(FileExistsError):
            core.Directory_Create("admin", experiments, public=True)
        self.assertEqual(ACL_Get(experiments), initial)
        self.assertEqual(ACL_Get(state.database_root), database_acl)


if __name__ == "__main__":
    unittest.main()
