"""Independent local permission management for the controlled data filesystem.

The identity table is supplied by trusted in-process callers.  The grant journal
records management state and deadlines; actual filesystem ACLs decide access.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.nfs_acl import ACL_Check, ACL_Get, ACL_Grant, ACL_Revoke


class Permission_Core:
    """Coordinate ACL changes, grant history and snapshots under a shared lock.

    A platform user has one trusted UID. Distinct platform users must not
    share a UID because Linux cannot isolate such users by POSIX ACLs.
    Duplicate grants use numeric identities.
    """

    def __init__(
        self,
        state: FileSys_State,
        users: dict[str, Identity_Actor],
        groups: dict[str, int],
    ):
        self.state = state
        self.users = dict(users)
        self.groups = dict(groups)
        if any(not isinstance(identity, Identity_Actor) or name != identity.user
               for name, identity in self.users.items()):
            raise ValueError("invalid trusted user mapping")
        if len({identity.uid for identity in self.users.values()}) != len(self.users):
            raise ValueError("distinct platform users must have distinct UIDs")
        if any(type(gid) is not int or gid < 0 for gid in self.groups.values()):
            raise ValueError("invalid trusted group mapping")
        with self.state.lock:
            if self._permission_absent(self.state.state_dir / "grants.json"):
                self.state.State_Write("grants.json", [])
            if self._permission_absent(self.state.state_dir / "acl.json"):
                paths, _ = self._permission_replay()
                self.state.State_Write("acl.json", {str(path): ACL_Get(path) for path in sorted(paths)})

    def Permission_Identity(self, actor: str) -> Identity_Actor:
        identity = self.users.get(actor)
        if identity is None:
            raise PermissionError("unknown actor")
        return identity

    def _permission_admin(self, actor: str) -> None:
        if self.Permission_Identity(actor).role != "admin":
            raise PermissionError("administrator permission required")

    def _permission_subject(self, subject_type, subject) -> int:
        if subject_type == "user":
            return self.Permission_Identity(subject).uid
        if subject_type == "group" and subject in self.groups:
            return self.groups[subject]
        raise ValueError("unknown user or group subject")

    def _permission_history(self) -> list:
        events = self.state.State_Read("grants.json", [])
        if not isinstance(events, list) or any(not isinstance(event, dict) for event in events):
            raise ValueError("invalid grant history")
        return events

    def _permission_record(self, actor, operation, **fields) -> dict:
        return {
            "actor": actor,
            "operation": operation,
            "time": self.state.Time_Now(),
            **fields,
        }

    def _permission_append(self, *events) -> None:
        self.state.State_Write("grants.json", self._permission_history() + list(events))

    def _permission_replay(self):
        """Retain registered paths and both active and interrupted grant attempts."""
        paths, grants = set(), {}
        for event in self._permission_history():
            operation, result = event["operation"], event["result"]
            if operation not in ("register", "add", "set", "remove", "path_deleted"):
                raise ValueError("unknown grant history operation")
            if result not in ("pending", "success", "error"):
                raise ValueError("invalid grant history result")
            if operation == "register" and result == "success":
                target = self.state.Path_Data(event["path"], allow_root=True)
                if any(target != path and (target.is_relative_to(path) or path.is_relative_to(target))
                       for path in paths):
                    raise ValueError("overlapping registered grant paths")
                paths.add(target)
            elif operation in ("add", "set"):
                target = self.state.Path_Data(event["path"], allow_root=True)
                if target not in paths or any(
                    Path(entry["path"]) not in target.parents
                    or not Path(entry["path"]).is_relative_to(self.state.root)
                    for entry in event["ancestors"]
                ):
                    raise ValueError("invalid registered grant path or derived ancestor")
                if result == "success":
                    for previous in event.get("replaces", []):
                        grants.pop(previous, None)
                if result in ("pending", "error", "success"):
                    grants[event["grant_id"]] = event
            elif operation == "remove" and result == "success":
                grants.pop(event["grant_id"], None)
            elif operation == "path_deleted" and result == "success":
                path = self.state.Path_Data(event["path"], allow_root=True)
                paths.discard(path)
                grants = {
                    grant_id: grant for grant_id, grant in grants.items()
                    if Path(grant["path"]) != path
                }
        return paths, grants

    def _permission_grant_key(self, grant) -> tuple:
        return grant["path"], grant["subject_type"], grant["subject_id"]

    def _permission_ancestor_entries(self, grants, subject_type, subject_id) -> dict:
        entries = {}
        for grant in grants:
            if (grant["subject_type"], grant["subject_id"]) == (subject_type, subject_id):
                for parent in grant.get("ancestors", []):
                    path = parent["path"]
                    entries[path] = entries.get(path, False) or parent["preserve_empty"]
        return entries

    def _permission_parent_plan(self, path, subject_type, subject_id, grants) -> list:
        # A parent x ACL is derived from its descendant registrations.  It is
        # not itself a separately registered read grant.
        existing = self._permission_ancestor_entries(grants, subject_type, subject_id)
        result = []
        for parent in reversed(path.parents):
            if not parent.is_relative_to(self.state.root):
                continue
            name = str(parent)
            if name in existing:
                result.append({"path": name, "preserve_empty": existing[name]})
                continue
            acl = ACL_Get(parent)
            entries = acl["access_acl"]
            named = next(
                (entry for entry in entries
                 if entry["tag"] == subject_type and entry["id"] == subject_id),
                None,
            )
            mask = next((entry["permissions"] for entry in entries if entry["tag"] == "mask"), "rwx")
            if named is not None and "x" in named["permissions"] and "x" in mask:
                continue
            if subject_type == "user" and subject_id == acl["owner_uid"]:
                # Linux uses the owner entry rather than a named user entry.
                continue
            result.append({"path": name, "preserve_empty": named is not None})
        return result

    def _permission_release_parents(self, removed, remaining) -> None:
        """Drop only derived x permissions that no other grant still needs."""
        subjects = {(grant["subject_type"], grant["subject_id"]) for grant in removed}
        for subject_type, subject_id in subjects:
            previous = self._permission_ancestor_entries(removed, subject_type, subject_id)
            retained = self._permission_ancestor_entries(remaining, subject_type, subject_id)
            for name, preserve_empty in sorted(
                previous.items(), key=lambda item: len(Path(item[0]).parts), reverse=True
            ):
                if name in retained or self._permission_absent(Path(name)):
                    continue
                ACL_Revoke(
                    Path(name), subject_type, subject_id, recursive=False,
                    access="traverse", preserve_empty=preserve_empty,
                )

    def _permission_absent(self, path: Path) -> bool:
        try:
            path.lstat()
        except FileNotFoundError:
            return True
        return False

    def _permission_cleanup_deleted(self, actor, deleted_path) -> None:
        deleted = self.state.Path_Data(deleted_path, must_exist=False)
        paths, grants = self._permission_replay()
        removed_paths = sorted(
            path for path in paths
            if path.is_relative_to(deleted) and self._permission_absent(path)
        )
        if not removed_paths:
            return
        removed_set = set(removed_paths)
        removed = [grant for grant in grants.values() if Path(grant["path"]) in removed_set]
        retained = [grant for grant in grants.values() if Path(grant["path"]) not in removed_set]
        events = []
        for path in removed_paths:
            matching = [grant for grant in removed if Path(grant["path"]) == path]
            if not matching:
                events.append(self._permission_record(
                    actor, "path_deleted", path=str(path), result="success",
                ))
            for grant in matching:
                events.append(self._permission_record(
                    actor, "path_deleted", path=str(path), grant_id=grant["grant_id"],
                    result="success",
                ))
        # Keep the grant records available for an idempotent cleanup retry if
        # removing a derived parent permission fails. A failed refresh must
        # not silently discard the previous complete snapshot.
        self._permission_release_parents(removed, retained)
        self._permission_append(*events)

    def Permission_Finalize(self, actor, operation, path, *, success, error=None, deleted_path=None) -> None:
        """Finalize a top-level operation, including failures and denials."""
        with self.state.lock:
            post_errors = []
            if deleted_path is not None:
                try:
                    self._permission_cleanup_deleted(actor, deleted_path)
                except Exception as exc:
                    post_errors.append(f"ACL deletion cleanup failed: {exc}")
            snapshot_current = False
            try:
                paths, _ = self._permission_replay()
                snapshot = {str(path): ACL_Get(path) for path in sorted(paths)}
                self.state.State_Write("acl.json", snapshot)
                snapshot_current = True
            except Exception as exc:
                post_errors.append(f"ACL snapshot export failed: {exc}")
            record = self._permission_record(
                actor, operation, path=None if path is None else str(path),
                result="success" if success and not post_errors else "error",
                snapshot_current=snapshot_current,
            )
            if error is not None:
                record["error"] = str(error)
            if post_errors:
                record["post_errors"] = post_errors
            self.state.Log_Append("permission.log", record)
            if post_errors:
                raise RuntimeError("; ".join(post_errors))

    @contextmanager
    def _permission_operation(self, actor, operation, path=None):
        with self.state.lock:
            outcome = {"path": path, "success": True, "error": None}
            try:
                yield outcome
            except Exception as exc:
                outcome.update(success=False, error=str(exc))
                try:
                    self.Permission_Finalize(actor, operation, **outcome)
                except Exception as post_error:
                    exc.add_note(f"Permission finalization also failed: {post_error}")
                raise
            else:
                self.Permission_Finalize(actor, operation, **outcome)

    def Permission_Get(self, actor, path) -> dict:
        with self._permission_operation(actor, "get", path) as outcome:
            self._permission_admin(actor)
            target = self.state.Path_Data(path, allow_root=True, must_exist=True)
            outcome["path"] = target
            return ACL_Get(target)

    def Permission_ACLSnapshot(self) -> dict:
        """Read the last complete exported ACL snapshot; trusted local query only."""
        with self.state.lock:
            snapshot = self.state.State_Read("acl.json", None)
            if not isinstance(snapshot, dict):
                raise ValueError("ACL snapshot unavailable or invalid")
            return snapshot

    def Permission_ListGrants(self) -> list[dict]:
        """Read successful grants not yet revoked or terminated by deletion."""
        with self.state.lock:
            _, grants = self._permission_replay()
            return sorted(
                (grant for grant in grants.values() if grant["result"] == "success"),
                key=lambda grant: (grant["path"], grant["subject_type"], grant["subject"], grant["grant_id"]),
            )

    def Permission_ExportACL(self) -> dict:
        """Refresh the complete ACL snapshot from the filesystem, without changing grants."""
        with self.state.lock:
            self.Permission_Finalize("maintenance", "export_acl", None, success=True)
            return self.Permission_ACLSnapshot()

    def _permission_grant(self, actor, path, subject_type, subject, permissions, duration, *, replace) -> str:
        self._permission_admin(actor)
        if not isinstance(permissions, (list, tuple)) or tuple(permissions) != ("read",):
            raise ValueError("only unified read authorization is supported")
        if duration is not None and (type(duration) is not int or duration <= 0):
            raise ValueError("duration must be a positive integer or None")
        target = self.state.Path_Data(path, allow_root=True, must_exist=True)
        subject_id = self._permission_subject(subject_type, subject)
        paths, grants = self._permission_replay()
        if target not in paths and any(
            target.is_relative_to(other) or other.is_relative_to(target) for other in paths
        ):
            raise ValueError("managed paths must not contain one another")
        key = (str(target), subject_type, subject_id)
        previous = [
            grant["grant_id"] for grant in grants.values()
            if self._permission_grant_key(grant) == key
        ]
        if previous and not replace:
            raise ValueError("duplicate grant; use Permission_Set")
        # Once a path or its ancestors participate in dynamic authorization,
        # they are no longer eligible for bootstrap-only public initialization.
        self.state.created_directories.difference_update((target, *target.parents))
        if target not in paths:
            self._permission_append(self._permission_record(
                actor, "register", path=str(target), result="success",
            ))
        ancestors = self._permission_parent_plan(target, subject_type, subject_id, grants.values())
        grant_id = uuid4().hex
        operation = "set" if replace else "add"
        grant = self._permission_record(
            actor, operation, grant_id=grant_id, path=str(target), subject_type=subject_type,
            subject=subject, subject_id=subject_id, permissions=["read"], duration=duration,
            ancestors=ancestors, replaces=previous, result="pending",
        )
        self._permission_append(grant)
        try:
            for parent in ancestors:
                ACL_Grant(
                    Path(parent["path"]), subject_type, subject_id,
                    access="traverse", recursive=False,
                )
            ACL_Grant(target, subject_type, subject_id, recursive=True)
            if subject_type == "user" and not self._permission_access(target, self.Permission_Identity(subject)):
                raise PermissionError("grant applied but the user's actual path is not readable")
        except Exception as exc:
            self._permission_append({
                **grant, "time": self.state.Time_Now(), "result": "error", "error": str(exc),
            })
            raise
        granted_at = self.state.Time_Now()
        self._permission_append({
            **grant, "time": granted_at, "result": "success", "granted_at": granted_at,
        })
        return grant_id

    def Permission_Add(self, actor, path, subject_type, subject, permissions=("read",), duration=None) -> str:
        with self._permission_operation(actor, "add", path):
            return self._permission_grant(
                actor, path, subject_type, subject, permissions, duration, replace=False,
            )

    def Permission_Set(self, actor, path, subject_type, subject, permissions=("read",), duration=None) -> str:
        with self._permission_operation(actor, "set", path):
            return self._permission_grant(
                actor, path, subject_type, subject, permissions, duration, replace=True,
            )

    def _permission_remove(self, actor, grant_id) -> None:
        _, grants = self._permission_replay()
        if grant_id not in grants:
            raise ValueError("grant is not active or awaiting repair")
        grant = grants[grant_id]
        key = self._permission_grant_key(grant)
        removed = [item for item in grants.values() if self._permission_grant_key(item) == key]
        retained = [item for item in grants.values() if self._permission_grant_key(item) != key]
        # A failed replacement and its earlier grant share one actual ACL
        # entry. Revoking this entry terminates both, rather than retaining
        # an unfinished grant as a source of undeclared access.
        target = self.state.Path_Data(grant["path"], allow_root=True, must_exist=True)
        try:
            ACL_Revoke(target, grant["subject_type"], grant["subject_id"], recursive=True)
            self._permission_release_parents(removed, retained)
        except Exception as exc:
            self._permission_append(self._permission_record(
                actor, "remove", grant_id=grant_id, path=str(target),
                result="error", error=str(exc),
            ))
            raise
        self._permission_append(*(
            self._permission_record(
                actor, "remove", grant_id=item["grant_id"], path=str(target), result="success",
            ) for item in removed
        ))

    def Permission_Remove(self, actor, grant_id) -> None:
        with self._permission_operation(actor, "remove") as outcome:
            self._permission_admin(actor)
            _, grants = self._permission_replay()
            if grant_id in grants:
                outcome["path"] = grants[grant_id]["path"]
            self._permission_remove(actor, grant_id)

    def _permission_time(self, value) -> datetime:
        moment = datetime.fromisoformat(value) if isinstance(value, str) else value
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("an ISO 8601 timezone-aware time is required")
        return moment.astimezone(timezone.utc)

    def Permission_Expire(self, now=None) -> list[str]:
        """Revoke all due successful grants. Failed revocations are retried."""
        with self._permission_operation("expiration", "expire") as outcome:
            moment = self._permission_time(self.state.Time_Now() if now is None else now)
            _, grants = self._permission_replay()
            expired, errors = [], []
            for grant_id, grant in grants.items():
                duration = grant.get("duration")
                if grant["result"] != "success" or duration is None:
                    continue
                if (moment - self._permission_time(grant["granted_at"])).total_seconds() < duration:
                    continue
                try:
                    self._permission_remove("expiration", grant_id)
                    expired.append(grant_id)
                except Exception as exc:
                    errors.append(f"{grant_id}: {exc}")
            if errors:
                outcome.update(success=False, error="; ".join(errors))
            return expired

    def Permission_ExpirationLoop(self, stop_event) -> None:
        """Refresh ACLs and check expiry immediately, then every five seconds."""
        while not stop_event.is_set():
            try:
                self.Permission_Expire()
            except Exception:
                # Finalization records errors; the next iteration retries.
                pass
            if stop_event.wait(5):
                break

    def _permission_access(self, path, identity, access="read") -> bool:
        return ACL_Check(path, identity.uid, identity.gid, identity.groups, access=access)

    def _permission_check(self, actor, operation, path) -> bool:
        identity = self.Permission_Identity(actor)
        if operation == "list":
            target = self.state.Path_Directory(path, allow_root=True, must_exist=True)
            return identity.role == "admin" or self._permission_access(target, identity)
        if operation == "read":
            try:
                target = self.state.Path_Data(path, allow_root=True, must_exist=True)
            except (ValueError, PermissionError):
                target = self.state.Path_Source(path, must_exist=True)
            return self._permission_access(target, identity)
        if operation == "create":
            self.state.Path_Directory(path, allow_root=True)
            return identity.role == "admin"
        if operation == "delete":
            target = self.state.Path_Directory(path, must_exist=True)
        elif operation == "submit":
            target = self.state.Path_Data(path)
        else:
            raise ValueError("unknown file operation")
        if identity.role == "admin":
            return True
        if operation == "delete" and not self.state.Path_IsManaged(target):
            return False
        paths, _ = self._permission_replay()
        if not self._permission_absent(target) and self._permission_access(target, identity):
            return True
        return any(
            target.is_relative_to(registered) and self._permission_access(registered, identity)
            for registered in sorted(paths, key=lambda item: len(item.parts), reverse=True)
        )

    def Permission_Check(self, actor, operation, path, *, internal=False) -> bool:
        """Authorize an operation using actual filesystem ACLs, not the snapshot."""
        if internal:
            with self.state.lock:
                return self._permission_check(actor, operation, path)
        with self._permission_operation(actor, f"check_{operation}", path) as outcome:
            allowed = self._permission_check(actor, operation, path)
            if not allowed:
                outcome.update(success=False, error="permission denied")
            return allowed
