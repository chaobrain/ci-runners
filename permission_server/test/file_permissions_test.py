"""Local permission core tests against real Linux ACLs and temporary storage."""
from datetime import datetime, timedelta, timezone
from importlib.util import find_spec
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import Mock, patch

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.nfs_acl import ACL_Check, ACL_Get, ACL_Grant
from permission_server.permissions import Permission_Core


@unittest.skipUnless(find_spec("posix1e"), "real ACL tests require pylibacl")
class Permission_CoreTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        base = Path(self.temporary.name)
        base.chmod(0o755)
        self.now = datetime(2026, 12, 11, tzinfo=timezone.utc)
        self.state = FileSys_State(base / "nfs", base / "private", clock=lambda: self.now)
        self.users = {
            "admin": Identity_Actor("admin", os.geteuid(), os.getegid(), tuple(os.getgroups()), "admin"),
            "alice": Identity_Actor("alice", 35001, 35001, (35010,)),
            "bob": Identity_Actor("bob", 35002, 35002, (35010,)),
            "other": Identity_Actor("other", 35003, 35003),
        }
        self.core = Permission_Core(self.state, self.users, {"readers": 35010})
        self.container = self.state.dataset_root / "release" / "example"
        self.container.mkdir(mode=0o700)
        self.first = self.container / "v1"
        self.second = self.container / "v2"
        for path in (self.first, self.second):
            path.mkdir(mode=0o700)
            (path / "data.txt").write_text("data", encoding="utf-8")
            (path / "data.txt").chmod(0o600)

    def _test_events(self):
        return self.state.State_Read("grants.json", [])

    def _test_snapshot(self):
        return self.state.State_Read("acl.json", {})

    def _test_logs(self):
        return [
            json.loads(line) for line in (self.state.state_dir / "permission.log")
            .read_text(encoding="utf-8").splitlines()
        ]

    def _test_readable(self, path, actor):
        identity = self.users[actor]
        return ACL_Check(path, identity.uid, identity.gid, identity.groups)

    def _test_ancestor_x(self, path, actor):
        identity = self.users[actor]
        return ACL_Check(
            path, identity.uid, identity.gid, identity.groups,
            access="traverse", ancestors=False,
        )

    def test_permission_grant_and_actual_inheritance(self):
        grant = self.core.Permission_Add("admin", self.first, "user", "alice")
        self.assertTrue(grant)
        self.assertTrue(self._test_readable(self.first, "alice"))
        self.assertTrue(self._test_readable(self.first / "data.txt", "alice"))
        self.assertFalse(self._test_readable(self.second, "alice"))
        self.assertFalse(self._test_readable(self.first, "bob"))
        child = self.first / "new"
        child.mkdir()
        (child / "new.txt").write_text("new", encoding="utf-8")
        self.assertTrue(self._test_readable(child / "new.txt", "alice"))
        self.assertEqual(self._test_snapshot(), {str(self.first): ACL_Get(self.first)})
        self.assertTrue(self.core.Permission_Check("alice", "submit", self.first / "additional"))
        self.assertFalse(self.core.Permission_Check("alice", "submit", self.container / "v3"))
        self.assertFalse(self.core.Permission_Check("alice", "create", self.container / "v3"))
        self.assertEqual(self._test_logs()[-1]["result"], "error")
        self.assertTrue(self._test_logs()[-1]["snapshot_current"])

    def test_permission_rejects_shared_uid_between_distinct_users(self):
        alice = self.users["alice"]
        aliases = {**self.users, "alias": Identity_Actor("alias", alice.uid, alice.gid)}
        with self.assertRaisesRegex(ValueError, "distinct UIDs"):
            Permission_Core(self.state, aliases, {})

    def test_permission_overlap_and_duplicate(self):
        grant = self.core.Permission_Add("admin", self.first, "user", "alice")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.core.Permission_Add("admin", self.first, "user", "alice")
        with self.assertRaisesRegex(ValueError, "contain"):
            self.core.Permission_Add("admin", self.container, "user", "bob")
        with self.assertRaisesRegex(ValueError, "contain"):
            self.core.Permission_Add("admin", self.first / "data.txt", "user", "bob")
        with self.assertRaises(ValueError):
            self.core.Permission_Add("admin", self.second, "user", "alice", permissions=["list"])
        with self.assertRaises(PermissionError):
            self.core.Permission_Add("alice", self.second, "user", "alice")
        self.assertEqual(set(self._test_snapshot()), {str(self.first)})
        self.core.Permission_Remove("admin", grant)
        self.assertFalse(self._test_readable(self.first, "alice"))
        # A revoked path remains registered until the actual path is deleted.
        self.assertIn(str(self.first), self._test_snapshot())
        with self.assertRaisesRegex(ValueError, "contain"):
            self.core.Permission_Add("admin", self.container, "user", "bob")

    def test_permission_sibling_and_group_ancestor_access(self):
        first = self.core.Permission_Add("admin", self.first, "user", "alice")
        second = self.core.Permission_Add("admin", self.second, "user", "alice")
        group = self.core.Permission_Add("admin", self.first, "group", "readers")
        self.assertTrue(self._test_readable(self.first, "bob"))
        self.assertFalse(self._test_readable(self.second, "bob"))
        self.core.Permission_Remove("admin", first)
        self.assertTrue(self._test_readable(self.first, "alice"))  # group still grants read
        self.assertTrue(self._test_readable(self.second, "alice"))
        self.core.Permission_Remove("admin", group)
        self.assertFalse(self._test_readable(self.first, "bob"))
        self.assertFalse(self._test_readable(self.first, "alice"))
        self.assertTrue(self._test_readable(self.second, "alice"))
        self.core.Permission_Remove("admin", second)
        self.assertFalse(self._test_ancestor_x(self.container, "alice"))

    def test_permission_preserves_existing_ancestor_search(self):
        ACL_Grant(self.container, "user", self.users["alice"].uid, access="traverse", recursive=False)
        grant = self.core.Permission_Add("admin", self.first, "user", "alice")
        self.core.Permission_Remove("admin", grant)
        self.assertTrue(self._test_ancestor_x(self.container, "alice"))
        self.assertFalse(self._test_readable(self.first, "alice"))

    def test_permission_set_supersedes_and_expiration_retries(self):
        original = self.core.Permission_Add("admin", self.first, "user", "alice", duration=5)
        changed = self.core.Permission_Set("admin", self.first, "user", "alice", duration=60)
        self.assertNotEqual(original, changed)
        self.now += timedelta(seconds=6)
        self.assertEqual(self.core.Permission_Expire(), [])
        self.assertTrue(self._test_readable(self.first, "alice"))
        self.now += timedelta(seconds=54)
        with patch("permission_server.permissions.ACL_Revoke", side_effect=OSError("temporary error")):
            self.assertEqual(self.core.Permission_Expire(), [])
        self.assertTrue(self._test_readable(self.first, "alice"))
        self.assertEqual(self._test_logs()[-1]["result"], "error")
        self.assertEqual(self.core.Permission_Expire(), [changed])
        self.assertFalse(self._test_readable(self.first, "alice"))
        self.assertTrue(any(event["operation"] == "remove" and event["result"] == "error"
                            for event in self._test_events()))
        self.assertTrue(any(event.get("grant_id") == original and event["result"] == "success"
                            for event in self._test_events()))

    def test_permission_failure_registered_and_set_repairs(self):
        def _test_grant_failure(path, subject_type, subject_id, access="read", recursive=True):
            if access == "read":
                ACL_Grant(path, subject_type, subject_id, recursive=False)
                raise OSError("partial grant")
            return ACL_Grant(path, subject_type, subject_id, access=access, recursive=recursive)

        with patch("permission_server.permissions.ACL_Grant", side_effect=_test_grant_failure):
            with self.assertRaisesRegex(OSError, "partial grant"):
                self.core.Permission_Add("admin", self.first, "user", "alice")
        self.assertEqual(self._test_snapshot(), {str(self.first): ACL_Get(self.first)})
        self.assertFalse(self._test_readable(self.first / "data.txt", "alice"))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.core.Permission_Add("admin", self.first, "user", "alice")
        self.core.Permission_Set("admin", self.first, "user", "alice")
        self.assertTrue(self._test_readable(self.first / "data.txt", "alice"))
        self.assertTrue(any(event["result"] == "error" for event in self._test_events()))

    def test_permission_deleted_paths_only_and_history_preserved(self):
        first = self.core.Permission_Add("admin", self.first, "user", "alice")
        second = self.core.Permission_Add("admin", self.second, "user", "alice")
        prior = self._test_events()
        shutil.rmtree(self.first)
        self.core.Permission_Finalize(
            "admin", "delete", self.container, success=False,
            error="partial directory deletion", deleted_path=self.container,
        )
        updated = self._test_events()
        self.assertEqual(updated[:len(prior)], prior)
        self.assertIn(str(self.second), self._test_snapshot())
        self.assertNotIn(str(self.first), self._test_snapshot())
        self.assertTrue(self._test_readable(self.second, "alice"))
        self.assertTrue(any(event["operation"] == "path_deleted" and event.get("grant_id") == first
                            for event in updated))
        self.assertFalse(any(event["operation"] == "path_deleted" and event.get("grant_id") == second
                             for event in updated))
        shutil.rmtree(self.container)
        self.core.Permission_Finalize(
            "admin", "delete", self.container, success=True, deleted_path=self.container,
        )
        self.assertEqual(self._test_snapshot(), {})
        self.assertFalse(self._test_ancestor_x(self.state.root, "alice"))

    def test_permission_preserves_managed_parent_after_child_delete(self):
        parent = self.core.Permission_Add("admin", self.container, "user", "alice")
        prior = self._test_events()
        shutil.rmtree(self.first)
        self.core.Permission_Finalize(
            "alice", "delete", self.first, success=True, deleted_path=self.first,
        )
        self.assertEqual(self._test_events(), prior)
        self.assertEqual(self._test_snapshot(), {str(self.container): ACL_Get(self.container)})
        self.assertTrue(self._test_readable(self.second, "alice"))
        self.core.Permission_Remove("admin", parent)
        self.assertFalse(self._test_readable(self.second, "alice"))

    def test_permission_snapshot_failure_preserves_previous(self):
        self.core.Permission_Add("admin", self.first, "user", "alice")
        original = self._test_snapshot()
        with patch("permission_server.permissions.ACL_Get", side_effect=OSError("unavailable ACL")):
            with self.assertRaisesRegex(RuntimeError, "snapshot export failed"):
                self.core.Permission_Check("bob", "create", self.container / "v3")
        self.assertEqual(self._test_snapshot(), original)
        self.assertFalse(self._test_logs()[-1]["snapshot_current"])
        self.assertEqual(self._test_logs()[-1]["result"], "error")

    def test_permission_local_queries_have_no_side_effects(self):
        grant = self.core.Permission_Add("admin", self.first, "user", "alice")
        before = {name: (self.state.state_dir / name).read_bytes()
                  for name in ("acl.json", "grants.json", "permission.log")}
        snapshot = self.core.Permission_ACLSnapshot()
        grants = self.core.Permission_ListGrants()
        self.assertEqual(snapshot, {str(self.first): ACL_Get(self.first)})
        self.assertEqual([item["grant_id"] for item in grants], [grant])
        # The returned JSON objects are detached from the persisted state.
        snapshot.clear()
        grants[0]["subject"] = "changed"
        self.assertEqual(self.core.Permission_ListGrants()[0]["subject"], "alice")
        self.assertEqual(before, {name: (self.state.state_dir / name).read_bytes() for name in before})

    def test_permission_list_grants_excludes_failed_replaced_and_revoked(self):
        self.core.Permission_Add("admin", self.first, "user", "alice", duration=5)
        replacement = self.core.Permission_Set("admin", self.first, "user", "alice", duration=10)
        with patch("permission_server.permissions.ACL_Grant", side_effect=OSError("failed")):
            with self.assertRaises(OSError):
                self.core.Permission_Add("admin", self.second, "user", "bob")
        self.assertEqual([item["grant_id"] for item in self.core.Permission_ListGrants()], [replacement])
        self.now += timedelta(seconds=11)
        # Until revocation succeeds, an expired grant remains in the record view.
        self.assertEqual([item["grant_id"] for item in self.core.Permission_ListGrants()], [replacement])
        self.assertEqual(self.core.Permission_Expire(), [replacement])
        self.assertEqual(self.core.Permission_ListGrants(), [])

    def test_permission_periodic_export_overwrites_only_acl_snapshot(self):
        self.core.Permission_Add("admin", self.first, "user", "alice")
        history = self._test_events()
        old_snapshot = self.core.Permission_ACLSnapshot()
        ACL_Grant(self.first, "user", self.users["bob"].uid)
        self.assertEqual(self.core.Permission_ACLSnapshot(), old_snapshot)
        self.assertNotEqual(self.core.Permission_ExportACL(), old_snapshot)
        self.assertEqual(self._test_events(), history)
        self.assertEqual(self._test_logs()[-1]["operation"], "export_acl")
        stop = Mock()
        stop.is_set.return_value = False
        waits = []

        def _wait(seconds):
            waits.append(seconds)
            if len(waits) == 1:
                # Simulate an actual ACL change between maintenance ticks.
                ACL_Grant(self.first, "user", self.users["other"].uid)
                return False
            return True

        stop.wait.side_effect = _wait
        self.core.Permission_ExpirationLoop(stop)
        self.assertEqual(waits, [5, 5])
        self.assertEqual(self.core.Permission_ACLSnapshot(), {str(self.first): ACL_Get(self.first)})
        self.assertEqual(self._test_events(), history)
        self.assertEqual([item["operation"] for item in self._test_logs()[-2:]], ["expire", "expire"])

    def test_permission_export_failure_keeps_last_complete_snapshot(self):
        self.core.Permission_Add("admin", self.first, "user", "alice")
        snapshot, history = self.core.Permission_ACLSnapshot(), self._test_events()
        with patch("permission_server.permissions.ACL_Get", side_effect=OSError("unavailable")):
            with self.assertRaisesRegex(RuntimeError, "snapshot export failed"):
                self.core.Permission_ExportACL()
        self.assertEqual(self.core.Permission_ACLSnapshot(), snapshot)
        self.assertEqual(self._test_events(), history)
        self.assertFalse(self._test_logs()[-1]["snapshot_current"])

    def test_permission_primary_error_not_masked_by_snapshot_failure(self):
        self.core.Permission_Add("admin", self.first, "user", "alice")
        with patch("permission_server.permissions.ACL_Get", side_effect=OSError("snapshot failure")):
            with self.assertRaises(PermissionError) as rejected:
                self.core.Permission_Get("alice", self.first)
        self.assertIn("finalization also failed", rejected.exception.__notes__[0])
        self.assertIn("administrator permission required", self._test_logs()[-1]["error"])

    def test_permission_deleted_path_cleanup_can_retry(self):
        grant = self.core.Permission_Add("admin", self.first, "user", "alice")
        prior = self._test_events()
        prior_snapshot = self._test_snapshot()
        shutil.rmtree(self.first)
        with patch("permission_server.permissions.ACL_Revoke", side_effect=OSError("temporary failure")):
            with self.assertRaisesRegex(RuntimeError, "deletion cleanup failed"):
                self.core.Permission_Finalize(
                    "admin", "delete", self.first, success=True, deleted_path=self.first,
                )
        self.assertEqual(self._test_events(), prior)
        self.assertEqual(self._test_snapshot(), prior_snapshot)
        self.assertFalse(self._test_logs()[-1]["snapshot_current"])
        # A trusted local caller can re-run completion for the same absent
        # path; no data deletion or grant recreation is required.
        self.core.Permission_Finalize(
            "admin", "delete_retry", self.first, success=True, deleted_path=self.first,
        )
        self.assertEqual(self._test_snapshot(), {})
        self.assertFalse(self._test_ancestor_x(self.state.root, "alice"))
        self.assertTrue(any(event["operation"] == "path_deleted" and event.get("grant_id") == grant
                            for event in self._test_events()))

    def test_permission_source_read_and_invalid_path(self):
        source = self.state.workspace_root / "source"
        source.mkdir(mode=0o700)
        self.assertTrue(self.core.Permission_Check("admin", "read", source))
        self.assertFalse(self.core.Permission_Check("alice", "read", source))
        with self.assertRaises(ValueError):
            self.core.Permission_Add("admin", source, "user", "alice")
        with self.assertRaises(PermissionError):
            self.core.Permission_Check("unknown", "read", source)
        self.assertEqual(self._test_snapshot(), {})
        self.assertTrue(all(record["snapshot_current"] for record in self._test_logs()))


if __name__ == "__main__":
    unittest.main()
