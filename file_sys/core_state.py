"""Shared local configuration, trusted identities and serialized state I/O."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import tempfile
from threading import RLock


@dataclass(frozen=True)
class Identity_Actor:
    user: str
    uid: int
    gid: int
    groups: tuple[int, ...] = ()
    role: str = "user"

    def __post_init__(self):
        groups = tuple(sorted(set(self.groups)))
        if (not isinstance(self.user, str) or not self.user or self.role not in ("user", "admin")
                or any(type(value) is not int or value < 0 for value in (self.uid, self.gid, *groups))):
            raise ValueError("invalid trusted identity")
        object.__setattr__(self, "groups", groups)

    def Identity_IsActual(self) -> bool:
        """No cross-UID impersonation in the local Python-only implementation."""
        return (self.uid == os.geteuid() and self.gid == os.getegid()
                and set(self.groups) - {self.gid} == set(os.getgroups()) - {self.gid})


def _path_checked(path, *, must_exist=False) -> Path:
    path = Path(path)
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("an absolute path without parent traversal is required")
    # Managed storage and local configuration must not contain symbolic links.
    for candidate in (*reversed(path.parents), path):
        try:
            mode = candidate.lstat().st_mode
        except FileNotFoundError:
            if must_exist:
                raise
            break
        if stat.S_ISLNK(mode):
            raise ValueError("symbolic links are not supported")
    return path


class FileSys_State:
    """One instance is shared by the local writer and permission core."""

    def __init__(self, root, state_dir, *, source_roots=None, clock=None):
        self.root = _path_checked(root)
        self.state_dir = _path_checked(state_dir)
        if (self.root.is_relative_to(self.state_dir) or self.state_dir.is_relative_to(self.root)):
            raise ValueError("state directory must be separate from shared storage")
        self.workspace_root = self.root / "workspace"
        self.database_root = self.root / "database"
        self.dataset_root = self.database_root / "datasets"
        self.experiment_root = self.database_root / "experiments"
        self.data_roots = (self.dataset_root / "release", self.dataset_root / "non-release",
                           self.experiment_root)
        self.fixed_directory_roots = (self.workspace_root, self.database_root, self.dataset_root,
                                      *self.data_roots)
        self.source_roots = tuple(_path_checked(path) for path in (
            source_roots if source_roots is not None else (self.workspace_root,)))
        if not self.source_roots:
            raise ValueError("at least one source root is required")
        if any(path.is_relative_to(self.state_dir) or self.state_dir.is_relative_to(path)
               for path in self.source_roots):
            raise ValueError("source roots must not expose private service state")
        self.lock = RLock()
        self._clock = clock if clock is not None else lambda: datetime.now(timezone.utc)
        # Track newly initialized storage roots so explicit public initialization
        # never changes the permissions of existing directories.
        self.created_directories = set()
        for path in (self.root, *self.fixed_directory_roots, self.state_dir):
            _path_checked(path)
            try:
                path.mkdir(mode=0o700, parents=True)
            except FileExistsError:
                if not path.is_dir():
                    raise
            else:
                if path != self.state_dir:
                    self.created_directories.add(path)
        if self.state_dir.stat().st_mode & 0o077:
            raise PermissionError("state directory must be private to the service identity")

    def Path_Data(self, path, *, allow_root=False, must_exist=False) -> Path:
        path = _path_checked(path, must_exist=must_exist)
        fixed = (self.dataset_root, *self.data_roots)
        if path in fixed:
            if not allow_root:
                raise ValueError("fixed data root cannot be modified")
        elif not any(path.is_relative_to(root) for root in self.data_roots):
            raise ValueError("path is outside the managed data areas")
        return path

    def Path_Directory(self, path, *, allow_root=False, must_exist=False) -> Path:
        """Validate a directory API target independently of the dynamic ACL scope."""
        path = _path_checked(path, must_exist=must_exist)
        if not any(path.is_relative_to(root) for root in (self.workspace_root, self.database_root)):
            raise ValueError("path is outside the supported directory areas")
        if path in self.fixed_directory_roots and not allow_root:
            raise ValueError("fixed directory root cannot be modified")
        return path

    def Path_IsManaged(self, path) -> bool:
        """Identify paths in the existing dataset/experiment management scope."""
        path = _path_checked(path)
        return path == self.dataset_root or any(path.is_relative_to(root) for root in self.data_roots)

    def Path_Source(self, path, *, must_exist=True) -> Path:
        path = _path_checked(path, must_exist=must_exist)
        if not any(path.is_relative_to(root) for root in self.source_roots):
            raise ValueError("path is outside the configured source roots")
        return path

    def _state_path(self, name: str) -> Path:
        if not isinstance(name, str) or Path(name).name != name or name in ("", ".", ".."):
            raise ValueError("invalid state file name")
        return _path_checked(self.state_dir / name)

    def State_Read(self, name: str, default):
        with self.lock:
            path = self._state_path(name)
            try:
                with path.open(encoding="utf-8") as stream:
                    return json.load(stream)
            except FileNotFoundError:
                return deepcopy(default)

    def State_Write(self, name: str, value) -> None:
        """Replace a complete JSON file; an incomplete write never replaces it."""
        with self.lock:
            path = self._state_path(name)
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.state_dir,
                                                 prefix=".state-", delete=False) as stream:
                    temporary = Path(stream.name)
                    json.dump(value, stream, ensure_ascii=False, allow_nan=False, indent=2)
                    stream.write("\n")
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, path)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)

    def Log_Append(self, name: str, record: dict) -> None:
        with self.lock:
            path = self._state_path(name)
            line = json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n"
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as stream:
                stream.write(line)
                stream.flush()
                os.fsync(stream.fileno())

    def Time_Now(self) -> str:
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise ValueError("clock must return a timezone-aware datetime")
        return now.astimezone(timezone.utc).isoformat()
