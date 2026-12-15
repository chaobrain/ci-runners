"""Rebuild the JSON data index from the actual structured directories."""
from __future__ import annotations

import os
import stat

from .metadata_store import Metadata_Load


def _index_directories(state, path):
    # Enumerating must succeed; an unavailable NFS directory is not empty.
    path = state.Path_Data(path, allow_root=True, must_exist=True)
    if not stat.S_ISDIR(path.stat().st_mode):
        raise NotADirectoryError(path)
    for entry in sorted(path.iterdir()):
        # Temporary staged copies are hidden and never indexable.
        if entry.name.startswith("."):
            continue
        mode = entry.lstat().st_mode
        if stat.S_ISLNK(mode):
            raise ValueError(f"symbolic link in indexed structure: {entry}")
        if stat.S_ISDIR(mode):
            yield state.Path_Data(entry, must_exist=True)


def _index_leaf_readable(path):
    # Leaf contents are not indexed individually, but a leaf that cannot
    # be opened must also fail the scan rather than replace a valid index.
    with os.scandir(path):
        pass


def _index_datasets(state, metadata):
    datasets = metadata["datasets"]
    versions = metadata["versions"]
    indexed = []
    seen_containers = set()
    seen_versions = set()
    for category in ("release", "non-release"):
        for container in _index_directories(state, state.dataset_root / category):
            key = container.relative_to(state.root).as_posix()
            dataset = datasets.get(container.name)
            if dataset is None or key not in dataset["containers"]:
                raise ValueError(f"dataset container lacks metadata: {container}")
            seen_containers.add(key)
            for version in _index_directories(state, container):
                key = version.relative_to(state.root).as_posix()
                if key not in versions:
                    raise ValueError(f"dataset version lacks metadata: {version}")
                _index_leaf_readable(version)
                seen_versions.add(key)
                indexed.append({**versions[key], "release": category == "release", "path": str(version)})
    registered = {key for dataset in datasets.values() for key in dataset["containers"]}
    if seen_containers != registered or seen_versions != set(versions):
        raise ValueError("metadata registry does not match actual dataset directories")
    return indexed


def _index_experiments(state):
    indexed = []
    for project in _index_directories(state, state.experiment_root):
        for experiment in _index_directories(state, project):
            for run in _index_directories(state, experiment):
                _index_leaf_readable(run)
                indexed.append({
                    "project": project.name,
                    "experiment_id": experiment.name,
                    "run_id": run.name,
                    "path": str(run),
                })
    return indexed


def Index_Build(state):
    """Publish only a complete index; all scan/read errors leave the old index intact."""
    with state.lock:
        metadata = Metadata_Load(state)
        index = {
            "datasets": _index_datasets(state, metadata),
            "experiments": _index_experiments(state),
        }
        state.State_Write("index.json", index)
        return index
