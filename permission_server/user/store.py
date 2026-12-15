"""Serialize readers and writers, replaying interrupted two-file commits before reads."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import tempfile

from ..common import InvalidRequest, Json_Decode, PermissionStoreError, Value_Digest, Value_Identifier
from .authentication import User_Valid
from .management import MODULES


def _store_validate(accounts, grants):
    if (not isinstance(accounts, dict) or set(accounts) != {"users"} or not isinstance(accounts["users"], dict)
            or not isinstance(grants, dict) or not MODULES.keys() <= grants.keys() <= MODULES.keys() | {"reporter_token_sha256"}
            or "reporter_token_sha256" in grants and not Value_Digest(grants["reporter_token_sha256"])):
        raise PermissionStoreError("invalid tables")
    users = accounts["users"]
    names, digests = set(), {grants.get("reporter_token_sha256")}
    for user_id, row in users.items():
        if (not Value_Identifier(user_id) or not User_Valid(row) or row["username"] in names
                or row["password_sha256"] in digests):
            raise PermissionStoreError("invalid account")
        names.add(row["username"])
        digests.add(row["password_sha256"])
    for module, valid in MODULES.items():
        table = grants[module]
        if (not isinstance(table, dict) or not table.keys() <= users.keys()
                or not all(valid(grant) for grant in table.values())):
            raise PermissionStoreError("invalid grant")
    for field in ("linux_user", "uid"):
        if len({grant["identity"][field] for grant in grants["compute"].values()}) != len(grants["compute"]):
            raise PermissionStoreError("duplicate identity")


class User_Store:
    def __init__(self, path):
        self.path = Path(path)
        self.users_path = self.path.with_name("users.json")
        self.journal = self.path.with_name(".permissions.pending")
        self.usage_path = self.path.with_suffix(".usage.jsonl")
        if self.path == self.users_path:
            raise PermissionStoreError("separate tables required")

    def _store_sync(self):
        directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def _store_write(self, path, data):
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write((json.dumps(data, indent=2, allow_nan=False) + "\n").encode())
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(path)
            self._store_sync()
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _store_apply(self, accounts, grants):
        self._store_write(self.users_path, accounts)
        self._store_write(self.path, grants)
        self.journal.unlink()
        self._store_sync()

    @contextmanager
    def Store_Open(self, *, initialize=False, write=False):
        try:
            if initialize:
                self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(self.path.with_name(".permissions.lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "r+b") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                if self.journal.exists():
                    pending = Json_Decode(self.journal.read_bytes())
                    if not isinstance(pending, list) or len(pending) != 2:
                        raise PermissionStoreError("invalid pending update")
                    _store_validate(*pending)
                    self._store_apply(*pending)
                if initialize and not self.path.exists() and not self.users_path.exists():
                    accounts, grants = {"users": {}}, {key: {} for key in MODULES}
                else:
                    accounts = Json_Decode(self.users_path.read_bytes())
                    grants = Json_Decode(self.path.read_bytes())
                    _store_validate(accounts, grants)
                before = json.dumps([accounts, grants]) if write or initialize else None
                yield accounts["users"], grants
                if before is not None and before != json.dumps([accounts, grants]):
                    _store_validate(accounts, grants)
                    self._store_write(self.journal, [accounts, grants])
                    self._store_apply(accounts, grants)
        except InvalidRequest:
            raise
        except (OSError, ValueError, RecursionError) as exc:
            raise PermissionStoreError("permission tables unavailable or invalid") from exc
