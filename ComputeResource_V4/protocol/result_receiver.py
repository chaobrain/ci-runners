"""Publish a Workflow on Linux. Also run over SSH with archive_transfer bundled."""
import ctypes
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile

if __name__ != "__main__":
    from archive_transfer import Archive_Extract


def Delivery_ValidatePath(value):
    path = Path(value)
    if (path.anchor != "/" or not path.name or ".." in path.parts or "\0" in str(path)
            or {"dataset", "datasets", "experiments"} & set(path.parts)):
        raise ValueError("invalid or protected result directory")
    return path


def _delivery_parent(target):
    """Pin the parent without following symlinks, including after admission."""
    flags = os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open("/", flags | os.O_PATH)
    try:
        for ancestor in reversed(target.parents[:-1]):
            access = os.O_RDONLY if ancestor == target.parent else os.O_PATH
            child = os.open(ancestor.name, flags | access, dir_fd=parent)
            os.close(parent)
            parent = child
        return parent
    except BaseException:
        os.close(parent)
        raise


def _delivery_extract(stream, tree):
    class _Delivery_Reader:
        remaining = int(stream.readline(22))

        def read(self, size):
            data = stream.read(size)
            self.remaining -= len(data)
            return data

    reader = _Delivery_Reader()
    Archive_Extract(reader, tree)
    while reader.read(65536):
        pass
    if reader.remaining:
        raise ValueError("incomplete delivery archive")


def Delivery_Publish(root, target, *, source=None, uid=None, stream=None):
    root, target = Delivery_ValidatePath(root), Delivery_ValidatePath(target)
    if not target.parent.is_relative_to(root):
        raise ValueError("destination outside authorized root")
    parent = _delivery_parent(target)
    try:
        # Keep staging private even when its final files already have read ACLs.
        with tempfile.TemporaryDirectory(dir=f"/proc/self/fd/{parent}") as staging:
            stage_fd = os.open(staging, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                if os.fstat(stage_fd).st_uid != os.geteuid():
                    raise PermissionError("invalid staging directory")
                tree = Path(f"/proc/self/fd/{stage_fd}/tree")
                if source is None:
                    tree.mkdir(mode=0o700)
                    _delivery_extract(stream, tree)
                else:
                    shutil.copytree(source, tree, symlinks=True, copy_function=shutil.copyfile)
                _delivery_permissions(tree, uid, stage_fd)
                # RENAME_NOREPLACE protects even an existing empty directory.
                rename = ctypes.CDLL(None, use_errno=True).renameat2
                if rename(stage_fd, b"tree", parent, os.fsencode(target.name), 1):
                    error = ctypes.get_errno()
                    raise OSError(error, os.strerror(error))
                os.fsync(parent)
            finally:
                os.close(stage_fd)
    finally:
        os.close(parent)


def _delivery_permissions(tree, uid, stage_fd):
    for directory, _, files in os.walk(tree, followlinks=False):
        os.chmod(directory, 0o700)
        for name in files:
            path = Path(directory) / name
            if not path.is_symlink():
                if not stat.S_ISREG(path.lstat().st_mode):
                    raise ValueError("unsupported result file")
                path.chmod(0o600)
    if uid is not None and uid != os.geteuid():
        subprocess.run(["setfacl", "-R", "-P", "--set", f"u::rwX,u:{uid}:rX,g::---,o::---", str(tree)],
                       pass_fds=(stage_fd,), check=True, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    header = json.loads(sys.stdin.buffer.readline(65536))
    Delivery_Publish(header["root"], header["path"], stream=sys.stdin.buffer)
    print("delivered")
