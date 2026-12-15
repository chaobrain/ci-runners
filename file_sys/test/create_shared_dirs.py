"""Explicit local API bootstrap for the requested shared directories.

This is an operator script, not an automatic unittest. No direct mkdir/chmod
or directory deletion is performed here; existing directories are not opened.
"""

import argparse
import getpass
import os
from pathlib import Path

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.dataset_writer import FileSys_Core
from file_sys.nfs_acl import ACL_Get
from permission_server.permissions import Permission_Core


def _directory_public(path):
    acl = ACL_Get(path)
    for entries in (acl["access_acl"], acl["default_acl"]):
        mask = next((entry["permissions"] for entry in entries if entry["tag"] == "mask"), "rwx")
        for tag in ("user_obj", "group_obj", "other"):
            if not any(entry["tag"] == tag and entry["permissions"] == "rwx" for entry in entries):
                return False
        if mask != "rwx" or any(entry["permissions"] != "rwx" for entry in entries if entry["tag"] != "mask"):
            return False
    return True


def Bootstrap_Create(root, state_dir, *, experiment_name="example"):
    root = Path(root).resolve(strict=True)
    state_dir = Path(state_dir).absolute()
    if not experiment_name or experiment_name.startswith(".") or Path(experiment_name).name != experiment_name:
        raise ValueError("experiment_name must be one directory name")
    targets = (
        root / "database" / "experiments",
        root / "database" / "experiments" / experiment_name,
        root / "workspace" / "buffer",
        root / "workspace" / "compute_resource",
    )
    existing = set()
    for path in targets:
        if path.exists():
            if not path.is_dir() or not _directory_public(path):
                raise FileExistsError(f"existing directory is not fully public; not changing it: {path}")
            existing.add(path)
    root_acl = ACL_Get(root)
    workspace = root / "workspace"
    workspace_acl = ACL_Get(workspace) if workspace.exists() else None
    state = FileSys_State(root, state_dir)
    actor = Identity_Actor(getpass.getuser(), os.geteuid(), os.getegid(), tuple(os.getgroups()), "admin")
    permissions = Permission_Core(state, {actor.user: actor}, {})
    files = FileSys_Core(state, permissions)
    for target in targets:
        if target not in existing:
            files.Directory_Create(actor.user, target, public=True)
        if not _directory_public(target):
            raise RuntimeError(f"public ACL verification failed: {target}")
        print(f"{'EXISTS' if target in existing else 'CREATED'} {target} (public access/default ACL verified)")
    if ACL_Get(root) != root_acl or (workspace_acl is not None and ACL_Get(workspace) != workspace_acl):
        raise RuntimeError("existing shared root/workspace ACL changed unexpectedly")
    print(f"State directory: {state.state_dir}")
    return [str(path) for path in targets]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--experiment-name", default="example")
    args = parser.parse_args()
    Bootstrap_Create(args.root, args.state_dir, experiment_name=args.experiment_name)
