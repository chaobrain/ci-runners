"""Central, file-backed metadata for dataset containers and loaded versions."""
from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import stat
from uuid import uuid4


_metadata_file = "metadata.json"
_metadata_fields = {
    "dataset_name", "dataset_id", "version", "published_at", "loaded_at", "notes",
}
_metadata_categories = {"release", "non-release"}


def Metadata_Validate(published_at=None, notes=""):
    """Validate submission metadata before publishing a new version."""
    if not isinstance(notes, str):
        raise ValueError("notes must be a string")
    if published_at is None:
        return None, notes
    if not isinstance(published_at, str):
        raise ValueError("published_at must be an ISO 8601 date or timestamp")
    try:
        if len(published_at) == 10:
            published_at = date.fromisoformat(published_at).isoformat()
        else:
            publication = datetime.fromisoformat(published_at)
            if publication.utcoffset() is None:
                raise ValueError("missing timezone")
            published_at = publication.astimezone(timezone.utc).isoformat()
    except ValueError as error:
        raise ValueError("published_at must be an ISO 8601 date or timestamp with timezone") from error
    return published_at, notes


def _metadata_location(state, path, depth, *, must_exist=False):
    path = state.Path_Data(path, must_exist=must_exist)
    parts = path.relative_to(state.dataset_root).parts
    if (len(parts) != depth or parts[0] not in _metadata_categories
            or any(name.startswith(".") for name in parts[1:])):
        raise ValueError("invalid dataset container or version path")
    if must_exist and not stat.S_ISDIR(path.stat().st_mode):
        raise NotADirectoryError(path)
    return path, parts


def _metadata_stored_path(state, key, depth):
    if not isinstance(key, str):
        raise ValueError("invalid metadata path")
    path, parts = _metadata_location(state, state.root / key, depth)
    if path.relative_to(state.root).as_posix() != key:
        raise ValueError("metadata paths must be canonical and root-relative")
    return path, parts


def _metadata_exists(path):
    """Treat only confirmed absence as absence, not an inaccessible path."""
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISDIR(mode):
        raise ValueError(f"expected a data directory: {path}")
    return True


def Metadata_Load(state):
    """Read and validate the central registry without changing it."""
    with state.lock:
        data = state.State_Read(_metadata_file, {"datasets": {}, "versions": {}})
        if (not isinstance(data, dict) or set(data) != {"datasets", "versions"}
                or any(not isinstance(data[key], dict) for key in data)):
            raise ValueError("invalid metadata registry")
        datasets = data["datasets"]
        ids = set()
        containers = set()
        for name, dataset in datasets.items():
            if (not isinstance(dataset, dict) or set(dataset) != {"dataset_id", "containers"}
                    or not isinstance(dataset["dataset_id"], str)
                    or not dataset["dataset_id"] or dataset["dataset_id"] in ids
                    or not isinstance(dataset["containers"], list) or not dataset["containers"]):
                raise ValueError("invalid dataset metadata")
            ids.add(dataset["dataset_id"])
            for key in dataset["containers"]:
                _, parts = _metadata_stored_path(state, key, 2)
                if parts[1] != name or key in containers:
                    raise ValueError("inconsistent dataset container metadata")
                containers.add(key)
        for key, version in data["versions"].items():
            path, parts = _metadata_stored_path(state, key, 3)
            dataset = datasets.get(parts[1])
            if (not isinstance(version, dict) or set(version) != _metadata_fields
                    or dataset is None or path.parent.relative_to(state.root).as_posix() not in containers
                    or version["dataset_name"] != parts[1]
                    or version["dataset_id"] != dataset["dataset_id"]
                    or version["version"] != parts[2]):
                raise ValueError("inconsistent dataset version metadata")
            Metadata_Validate(version["published_at"], version["notes"])
            try:
                loaded = datetime.fromisoformat(version["loaded_at"])
                if loaded.utcoffset() is None:
                    raise ValueError("missing timezone")
            except (ValueError, TypeError) as error:
                raise ValueError("invalid loaded_at timestamp") from error
        return data


def Metadata_Register(state, path):
    """Register an already-created container; reuse the ID for the same name."""
    with state.lock:
        path, parts = _metadata_location(state, path, 2, must_exist=True)
        name = parts[1]
        key = path.relative_to(state.root).as_posix()
        data = Metadata_Load(state)
        dataset = data["datasets"].get(name)
        if dataset is None:
            dataset = {"dataset_id": str(uuid4()), "containers": []}
            data["datasets"][name] = dataset
        if key not in dataset["containers"]:
            dataset["containers"].append(key)
            dataset["containers"].sort()
            state.State_Write(_metadata_file, data)
        return dataset["dataset_id"]


def Metadata_Record(state, path, published_at=None, notes=""):
    """Record one successfully loaded version, without replacing any version."""
    published_at, notes = Metadata_Validate(published_at, notes)
    with state.lock:
        path, parts = _metadata_location(state, path, 3, must_exist=True)
        data = Metadata_Load(state)
        name, version = parts[1:]
        dataset = data["datasets"].get(name)
        container = path.parent.relative_to(state.root).as_posix()
        if dataset is None or container not in dataset["containers"]:
            raise ValueError("dataset container must be registered first")
        key = path.relative_to(state.root).as_posix()
        if key in data["versions"]:
            raise FileExistsError(path)
        record = {
            "dataset_name": name,
            "dataset_id": dataset["dataset_id"],
            "version": version,
            "published_at": published_at,
            "loaded_at": state.Time_Now(),
            "notes": notes,
        }
        data["versions"][key] = record
        state.State_Write(_metadata_file, data)
        return record


def Metadata_Delete(state, path):
    """Forget metadata under the target only where data is confirmed absent."""
    with state.lock:
        path = state.Path_Data(path)
        if not path.is_relative_to(state.dataset_root):
            return
        data = Metadata_Load(state)
        changed = False
        for key in tuple(data["versions"]):
            version_path, _ = _metadata_stored_path(state, key, 3)
            if version_path.is_relative_to(path) and not _metadata_exists(version_path):
                del data["versions"][key]
                changed = True
        for name, dataset in tuple(data["datasets"].items()):
            retained = []
            for key in dataset["containers"]:
                container, _ = _metadata_stored_path(state, key, 2)
                if container.is_relative_to(path) and not _metadata_exists(container):
                    changed = True
                else:
                    retained.append(key)
            if retained:
                dataset["containers"] = retained
            else:
                del data["datasets"][name]
        if changed:
            state.State_Write(_metadata_file, data)
