"""Real Linux filesystem ACL acceptance tests; only temporary paths are used."""
import os
from pathlib import Path
import tempfile
import unittest

from file_sys.nfs_acl import ACL_Check, ACL_Expose, ACL_Get, ACL_Grant, ACL_Revoke, ACL_SetPublic, posix1e


@unittest.skipUnless(posix1e is not None, "real ACL tests require pylibacl")
class ACL_Test(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.root.chmod(0o755)
        self.directory = self.root / "data"
        self.directory.mkdir(mode=0o700)
        self.file = self.directory / "file.txt"
        self.file.write_text("data", encoding="utf-8")
        self.file.chmod(0o600)
        self.user = os.getuid() + 100000
        self.group = os.getgid() + 100000

    def _test_entry(self, path, tag, identifier=None, *, default=False):
        snapshot = ACL_Get(path)
        entries = snapshot["default_acl"] if default else snapshot["access_acl"]
        return next((entry["permissions"] for entry in entries
                     if entry["tag"] == tag and entry["id"] == identifier), None)

    def _test_set_access(self, path, text):
        posix1e.ACL(text=text).applyto(str(path), posix1e.ACL_TYPE_ACCESS)

    def test_recursive_grant_inheritance_and_revoke(self):
        self.assertFalse(ACL_Check(self.file, self.user, self.group))
        ACL_Grant(self.directory, "user", self.user)
        self.assertEqual(ACL_Get(self.directory)["owner_uid"], os.getuid())
        self.assertEqual(self._test_entry(self.directory, "user", self.user), "r-x")
        self.assertEqual(self._test_entry(self.directory, "user", self.user, default=True), "r-x")
        self.assertEqual(self._test_entry(self.file, "user", self.user), "r--")
        self.assertTrue(ACL_Check(self.file, self.user, self.group))
        child = self.directory / "new"
        child.mkdir(mode=0o777)
        new_file = child / "created.txt"
        new_file.write_text("new", encoding="utf-8")
        self.assertTrue(ACL_Check(new_file, self.user, self.group))
        self.assertNotIn("w", self._test_entry(new_file, "mask"))
        ACL_Revoke(self.directory, "user", self.user)
        for item in (self.directory, self.file, child, new_file):
            self.assertIsNone(self._test_entry(item, "user", self.user))
            self.assertFalse(ACL_Check(item, self.user, self.group))
        self.assertIsNone(self._test_entry(child, "user", self.user, default=True))

    def test_group_and_named_user_precedence(self):
        ACL_Grant(self.directory, "group", self.group)
        self.assertTrue(ACL_Check(self.file, self.user, self.group + 1, (self.group,)))
        self.assertFalse(ACL_Check(self.file, self.user, self.group + 1))
        self._test_set_access(self.file, f"u::rw-,u:{self.user}:---,g::---,g:{self.group}:r--,m::r--,o::---")
        self.assertFalse(ACL_Check(self.file, self.user, self.group))
        self.assertTrue(ACL_Check(self.file, self.user + 1, self.group))
        ACL_Revoke(self.directory, "group", self.group)
        self.assertFalse(ACL_Check(self.file, self.user + 1, self.group))

    def test_mask_expansion_preserves_existing_effective_rights(self):
        other_user = self.user + 1
        self._test_set_access(self.directory,
                              f"u::rwx,u:{other_user}:rwx,g::---,m::r--,o::---")
        self.assertFalse(ACL_Check(self.directory, other_user, self.group, "traverse"))
        ACL_Grant(self.directory, "user", self.user, recursive=False)
        self.assertTrue(ACL_Check(self.directory, self.user, self.group))
        self.assertFalse(ACL_Check(self.directory, other_user, self.group, "traverse"))
        self.assertEqual(self._test_entry(self.directory, "user", other_user), "rw-")
        ACL_Revoke(self.directory, "user", self.user, recursive=False)
        self.assertFalse(ACL_Check(self.directory, other_user, self.group, "traverse"))

    def test_ancestor_traversal_only_and_preserve_existing_entry(self):
        ACL_Grant(self.file, "user", self.user)
        self.assertFalse(ACL_Check(self.file, self.user, self.group))
        self.assertTrue(ACL_Check(self.file, self.user, self.group, ancestors=False))
        ACL_Grant(self.directory, "user", self.user, access="traverse")
        self.assertTrue(ACL_Check(self.file, self.user, self.group))
        self.assertFalse(ACL_Check(self.directory, self.user, self.group))
        self.assertEqual(ACL_Get(self.directory)["default_acl"], [])
        ACL_Revoke(self.directory, "user", self.user, access="traverse")
        self.assertFalse(ACL_Check(self.file, self.user, self.group))
        self._test_set_access(self.directory,
                              f"u::rwx,u:{self.user}:r--,g::---,m::r--,o::---")
        ACL_Grant(self.directory, "user", self.user, access="traverse")
        ACL_Revoke(self.directory, "user", self.user, access="traverse")
        self.assertEqual(self._test_entry(self.directory, "user", self.user), "r--")
        self._test_set_access(self.directory,
                              f"u::rwx,u:{self.user}:---,g::---,m::---,o::r-x")
        ACL_Grant(self.directory, "user", self.user, access="traverse")
        ACL_Revoke(self.directory, "user", self.user, access="traverse", preserve_empty=True)
        self.assertEqual(self._test_entry(self.directory, "user", self.user), "---")
        self.assertFalse(ACL_Check(self.directory, self.user, self.group))

    def test_service_owner_grant_keeps_write_rights(self):
        ACL_Grant(self.directory, "user", os.getuid())
        self.assertEqual(self._test_entry(self.directory, "user_obj"), "rwx")
        self.assertEqual(self._test_entry(self.file, "user_obj"), "rw-")
        ACL_Revoke(self.directory, "user", os.getuid())
        self.assertEqual(self._test_entry(self.directory, "user_obj"), "rwx")
        self.assertEqual(self._test_entry(self.file, "user_obj"), "rw-")

    def test_staging_expose_inherits_default_acl(self):
        ACL_Grant(self.directory, "user", self.user)
        stage = self.directory / "stage"
        stage.mkdir(mode=0o700)
        child = stage / "child.txt"
        child.write_text("payload", encoding="utf-8")
        self.assertFalse(ACL_Check(child, self.user, self.group))
        self.assertEqual(self._test_entry(stage, "mask"), "---")
        ACL_Expose(stage, self.directory)
        self.assertTrue(ACL_Check(child, self.user, self.group))
        self.assertEqual(ACL_Get(stage)["access_acl"], ACL_Get(self.directory)["default_acl"])

    def test_expose_when_parent_has_no_default_acl(self):
        stage = self.directory / "stage"
        stage.mkdir(mode=0o700)
        ACL_Expose(stage, self.directory)
        self.assertEqual(stage.stat().st_mode & 0o777, 0o700)
        self.assertFalse(ACL_Check(stage, self.user, self.group))

    def test_public_directory_acl_and_inheritance(self):
        ACL_Grant(self.directory, "user", self.user, recursive=False)
        ACL_SetPublic(self.directory)
        expected = [
            {"tag": tag, "id": None, "permissions": "rwx"}
            for tag in ("user_obj", "group_obj", "other")
        ]
        self.assertEqual(ACL_Get(self.directory)["access_acl"], expected)
        self.assertEqual(ACL_Get(self.directory)["default_acl"], expected)
        self.assertEqual(self.directory.stat().st_mode & 0o777, 0o777)
        self.assertTrue(ACL_Check(self.directory, self.user, self.group))
        child = self.directory / "child"
        child.mkdir(mode=0o777)
        self.assertEqual(ACL_Get(child)["access_acl"], expected)
        self.assertEqual(ACL_Get(child)["default_acl"], expected)

    def test_public_traverse_preserves_default_acl(self):
        ACL_Grant(self.directory, "user", self.user, recursive=False)
        defaults = ACL_Get(self.directory)["default_acl"]
        ACL_SetPublic(self.directory, traverse_only=True)
        self.assertEqual(ACL_Get(self.directory)["access_acl"], [
            {"tag": "user_obj", "id": None, "permissions": "rwx"},
            {"tag": "group_obj", "id": None, "permissions": "--x"},
            {"tag": "other", "id": None, "permissions": "--x"},
        ])
        self.assertEqual(ACL_Get(self.directory)["default_acl"], defaults)
        self.assertTrue(ACL_Check(self.directory, self.user, self.group, access="traverse"))
        self.assertFalse(ACL_Check(self.directory, self.user, self.group))

    def test_public_acl_rejects_non_directory(self):
        before = ACL_Get(self.file)
        with self.assertRaises(ValueError):
            ACL_SetPublic(self.file)
        self.assertEqual(ACL_Get(self.file), before)
        before = ACL_Get(self.directory)
        link = self.root / "link"
        link.symlink_to(self.directory, target_is_directory=True)
        with self.assertRaises(ValueError):
            ACL_SetPublic(link)
        self.assertEqual(ACL_Get(self.directory), before)

    def test_symlink_and_missing_paths_are_rejected(self):
        other = self.root / "other"
        other.mkdir(mode=0o700)
        target = other / "file.txt"
        target.write_text("unchanged", encoding="utf-8")
        target.chmod(0o600)
        before = ACL_Get(target)
        link = self.directory / "link"
        link.symlink_to(other, target_is_directory=True)
        with self.assertRaises(ValueError):
            ACL_Grant(link / "file.txt", "user", self.user)
        with self.assertRaises(ValueError):
            ACL_Grant(link, "user", self.user)
        self.assertFalse(ACL_Check(link / "file.txt", self.user, self.group))
        self.assertFalse(ACL_Check(other / "missing", self.user, self.group))
        self.assertEqual(ACL_Get(target), before)


if __name__ == "__main__":
    unittest.main()
