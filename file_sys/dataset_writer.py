"""Controlled local directory and data operations; no network entry points."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
import tempfile

from .build_index import Index_Build
from .metadata_store import (
    Metadata_Delete, Metadata_Load, Metadata_Record, Metadata_Register, Metadata_Validate,
)
from .nfs_acl import ACL_Expose, ACL_Get, ACL_SetPublic


class FileSys_PostprocessError(RuntimeError):
    """The operation changed storage, but a subsequent record update failed."""

    def __init__(self, message, *, data_committed):
        super().__init__(message)
        self.data_committed = data_committed


def _path_component(value):
    if (not isinstance(value, str) or not value or value.startswith(".")
            or "/" in value or "\\" in value or "\0" in value):
        raise ValueError("invalid data directory name")
    return value


def _path_absent(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    return False


def _source_open(path):
    """Open the source directory without following links, including its parents."""
    fd = os.open("/", os.O_PATH | os.O_DIRECTORY)
    try:
        for index, name in enumerate(path.parts[1:]):
            flags = os.O_DIRECTORY | os.O_NOFOLLOW
            flags |= os.O_RDONLY if index == len(path.parts) - 2 else os.O_PATH
            next_fd = os.open(name, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def _copy_source(source, destination, *, inherit):
    """Copy regular data under the actual reader identity, not source permissions."""

    def _copy_directory(fd, target):
        for name in sorted(os.listdir(fd)):
            mode = os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode
            child = target / name
            if stat.S_ISDIR(mode):
                nested = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    child.mkdir(mode=0o777 if inherit else 0o700)
                    _copy_directory(nested, child)
                finally:
                    os.close(nested)
            elif stat.S_ISREG(mode):
                source_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                with os.fdopen(source_fd, "rb") as reader:
                    if not stat.S_ISREG(os.fstat(reader.fileno()).st_mode):
                        raise ValueError("source must contain only regular files and directories")
                    target_fd = os.open(child, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                        0o666 if inherit else 0o600)
                    with os.fdopen(target_fd, "wb") as writer:
                        shutil.copyfileobj(reader, writer)
            else:
                raise ValueError("source must contain only regular files and directories")

    fd = _source_open(source)
    try:
        _copy_directory(fd, destination)
    finally:
        os.close(fd)


class FileSys_Core:
    """One synchronous core, sharing state and a lock with Permission_Core."""

    def __init__(self, state, permissions):
        if permissions.state is not state:
            raise ValueError("file and permission core must share one state instance")
        self.state = state
        self.permissions = permissions

    def _file_require(self, actor, operation, path):
        if not self.permissions.Permission_Check(actor, operation, path, internal=True):
            raise PermissionError(f"{operation} permission denied")

    def _reader_require(self, actor):
        identity = self.permissions.Permission_Identity(actor)
        if not identity.Identity_IsActual():
            raise PermissionError("actual reader UID/GID differs; identity switching is not configured")

    def _data_path(self, path, *, allow_root=False, must_exist=False):
        path = self.state.Path_Data(path, allow_root=allow_root, must_exist=must_exist)
        if any(name.startswith(".") for name in path.relative_to(self.state.database_root).parts):
            raise ValueError("internal staging directories are not data targets")
        return path

    def _directory_path(self, path, *, allow_root=False, must_exist=False):
        path = self.state.Path_Directory(path, allow_root=allow_root, must_exist=must_exist)
        if any(name.startswith(".") for name in path.relative_to(self.state.root).parts):
            raise ValueError("internal staging directories are not directory targets")
        return path

    def _directory_public_parents(self, target):
        """Only newly initialized parents may be opened for necessary traversal."""
        pending = []
        for parent in reversed(target.parents):
            if not parent.is_relative_to(self.state.root):
                continue
            entries = ACL_Get(parent)["access_acl"]
            mask = next((entry["permissions"] for entry in entries if entry["tag"] == "mask"), "rwx")
            traversable = all(
                "x" in entry["permissions"] and
                (entry["tag"] in ("user_obj", "other") or "x" in mask)
                for entry in entries if entry["tag"] != "mask"
            )
            if traversable:
                continue
            if parent not in self.state.created_directories:
                raise PermissionError(f"existing parent is not publicly traversable: {parent}")
            pending.append(parent)
        for parent in pending:
            ACL_SetPublic(parent, traverse_only=True)

    def _file_run(self, actor, operation, path, action, *, source=None):
        """Finish each top-level operation exactly once, including rejection/failure."""
        with self.state.lock:
            record = {
                "actor": actor, "operation": operation, "path": str(path),
                "time": self.state.Time_Now(), "data_committed": False,
            }
            if source is not None:
                record["source"] = str(source)
            failure = None
            result = None
            try:
                result = action(record)
            except Exception as error:
                failure = error
            try:
                self.permissions.Permission_Finalize(
                    actor, operation, record["path"], success=failure is None,
                    error=type(failure).__name__ if failure else None,
                    deleted_path=record.get("deleted_path"),
                )
                record["acl_snapshot_current"] = True
            except Exception as error:
                record["acl_snapshot_current"] = False
                record["acl_error"] = type(error).__name__
                if failure is None:
                    failure = FileSys_PostprocessError(
                        "ACL finalization failed", data_committed=record["data_committed"])
                    failure.__cause__ = error
            record["result"] = "success" if failure is None else "failure"
            if failure is not None:
                record["error"] = type(failure).__name__
            try:
                self.state.Log_Append("file_operations.log", record)
            except Exception as error:
                if failure is None:
                    raise FileSys_PostprocessError(
                        "file operation log update failed", data_committed=record["data_committed"]) from error
                failure.add_note("file operation log update failed")
            if failure is not None:
                raise failure
            return result

    def _index_update(self, record):
        try:
            Index_Build(self.state)
        except Exception as error:
            raise FileSys_PostprocessError(
                "index rebuild failed", data_committed=record["data_committed"]) from error

    def Directory_List(self, actor, path):
        def _list(record):
            target = self._directory_path(path, allow_root=True, must_exist=True)
            self._file_require(actor, "list", target)
            admin = self.permissions.Permission_Identity(actor).role == "admin"
            if not admin:
                self._reader_require(actor)
            if not target.is_dir():
                raise NotADirectoryError(target)
            return sorted(child.name for child in target.iterdir()
                          if not child.name.startswith(".") and child.is_dir() and not child.is_symlink()
                          and (admin or self.permissions.Permission_Check(actor, "list", child, internal=True)))

        return self._file_run(actor, "list", path, _list)

    def Directory_Create(self, actor, path, *, public=False):
        def _create(record):
            if type(public) is not bool:
                raise ValueError("public must be a boolean")
            target = self._directory_path(path, allow_root=public)
            self._file_require(actor, "create", target)
            managed = self.state.Path_IsManaged(target)
            dataset = target.is_relative_to(self.state.dataset_root)
            exists = not _path_absent(target)
            # The state constructor creates fixed roots. Only an empty root
            # created by this instance can still be explicitly initialized public.
            initialized = (exists and public and target in self.state.fixed_directory_roots
                           and target in self.state.created_directories and target.is_dir()
                           and not any(target.iterdir()))
            if exists and not initialized:
                raise FileExistsError(target)
            if managed and not initialized:
                parents = self.state.dataset_root if dataset else self.state.experiment_root
                parts = target.relative_to(parents).parts
                if (dataset and len(parts) != 2) or (not dataset and len(parts) not in (1, 2)):
                    raise ValueError("create a dataset or experiment container, not a loaded version/run")
            _path_component(target.name)
            if not target.parent.is_dir():
                raise FileNotFoundError(target.parent)
            if public:
                self._directory_public_parents(target)
            if not initialized:
                target.mkdir(mode=0o700 if public or not ACL_Get(target.parent)["default_acl"] else 0o777)
            record["data_committed"] = True
            record["public"] = public
            if public:
                try:
                    ACL_SetPublic(target)
                except Exception:
                    if not initialized:
                        target.rmdir()
                        record["data_committed"] = False
                    raise
            self.state.created_directories.discard(target)
            if dataset and not initialized:
                try:
                    Metadata_Register(self.state, target)
                except Exception:
                    target.rmdir()
                    record["data_committed"] = False
                    Metadata_Delete(self.state, target)
                    raise
            if managed:
                self._index_update(record)
            return str(target)

        return self._file_run(actor, "create", path, _create)

    def Directory_Delete(self, actor, path):
        def _delete(record):
            target = self._directory_path(path, must_exist=True)
            self._file_require(actor, "delete", target)
            if not target.is_dir():
                raise NotADirectoryError(target)
            managed = self.state.Path_IsManaged(target)
            # Workspace/static directories do not have ACL registrations.
            if managed:
                record["deleted_path"] = str(target)
            try:
                shutil.rmtree(target)
            except Exception:
                record["data_committed"] = _path_absent(target)
                if managed:
                    try:
                        Metadata_Delete(self.state, target)
                    except Exception as error:
                        record["metadata_cleanup_error"] = type(error).__name__
                raise
            record["data_committed"] = True
            if managed:
                try:
                    Metadata_Delete(self.state, target)
                except Exception as error:
                    raise FileSys_PostprocessError("metadata cleanup failed", data_committed=True) from error
                self._index_update(record)
            return str(target)

        return self._file_run(actor, "delete", path, _delete)

    def _data_prepare(self, actor, source, target):
        source = self.state.Path_Source(source)
        self._file_require(actor, "read", source)
        self._file_require(actor, "submit", target)
        self._reader_require(actor)
        if not source.is_dir() or not target.parent.is_dir():
            raise NotADirectoryError("source and target parent must exist as directories")
        if not _path_absent(target):
            raise FileExistsError(target)
        if target.is_relative_to(source):
            raise ValueError("target cannot be inside its source")
        return source

    def _data_publish(self, source, target, record):
        stage = Path(tempfile.mkdtemp(prefix=".stage-", dir=target.parent))
        try:
            inherit = bool(ACL_Get(target.parent)["default_acl"])
            _copy_source(source, stage, inherit=inherit)
            ACL_Expose(stage, target.parent)
            if not _path_absent(target):
                raise FileExistsError(target)
            stage.rename(target)
            record["data_committed"] = True
        finally:
            if not _path_absent(stage):
                shutil.rmtree(stage)

    def Dataset_Submit(self, actor, source, dataset, version, *, release=False,
                       published_at=None, notes=""):
        def _submit(record):
            if type(release) is not bool:
                raise ValueError("release must be a boolean")
            target = self._data_path(self.state.dataset_root / ("release" if release else "non-release")
                                     / _path_component(dataset) / _path_component(version))
            record["path"] = str(target)
            source_path = self._data_prepare(actor, source, target)
            Metadata_Validate(published_at, notes)
            metadata = Metadata_Load(self.state)
            registered = metadata["datasets"].get(dataset, {}).get("containers", [])
            if target.parent.relative_to(self.state.root).as_posix() not in registered:
                raise ValueError("administrator must create and register the dataset container first")
            if target.relative_to(self.state.root).as_posix() in metadata["versions"]:
                raise FileExistsError(target)
            self._data_publish(source_path, target, record)
            try:
                Metadata_Record(self.state, target, published_at, notes)
            except Exception as error:
                # This is a newly published version, never a replacement of existing data.
                try:
                    shutil.rmtree(target)
                    record["data_committed"] = False
                    Metadata_Delete(self.state, target)
                except Exception as cleanup_error:
                    record["metadata_cleanup_error"] = type(cleanup_error).__name__
                raise FileSys_PostprocessError(
                    "metadata update failed", data_committed=record["data_committed"]) from error
            self._index_update(record)
            return str(target)

        return self._file_run(actor, "submit", self.state.dataset_root, _submit, source=source)

    def Experiment_Submit(self, actor, source, project, experiment_id, run_id):
        def _submit(record):
            target = self._data_path(self.state.experiment_root / _path_component(project)
                                     / _path_component(experiment_id) / _path_component(run_id))
            record["path"] = str(target)
            source_path = self._data_prepare(actor, source, target)
            self._data_publish(source_path, target, record)
            self._index_update(record)
            return str(target)

        return self._file_run(actor, "submit", self.state.experiment_root, _submit, source=source)

    def Index_Rebuild(self, actor):
        def _rebuild(record):
            if self.permissions.Permission_Identity(actor).role != "admin":
                raise PermissionError("administrator required")
            return Index_Build(self.state)

        return self._file_run(actor, "index", self.state.database_root, _rebuild)
