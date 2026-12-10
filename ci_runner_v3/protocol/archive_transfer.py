"""Extraction of native Slurm source and result archives into private staging."""

from pathlib import Path, PurePosixPath
import os
import shutil
import tarfile


def Archive_Extract(stream, destination):
    """Preserve symbolic links as entries, never as extraction destinations.

    The caller owns the staging directory. Link targets need not exist (and
    may refer to files on the site's shared filesystem). No archive member
    can create or modify anything through a link.
    """
    root = Path(destination)
    if root.is_symlink() or not root.is_dir() or any(root.iterdir()):
        raise ValueError("archive destination must be an empty staging directory")
    directories = {}

    def _archive_destination(name):
        relative = PurePosixPath(name)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("archive member escapes staging directory")
        target = root
        for part in relative.parts[:-1]:
            target /= part
            if target.is_symlink():
                raise ValueError("archive member has a symbolic-link ancestor")
            target.mkdir(mode=0o700, exist_ok=True)
        return root.joinpath(*relative.parts)

    with tarfile.open(fileobj=stream, mode="r|*") as archive:
        for member in archive:
            target = _archive_destination(member.name)
            if member.isdir():
                if target.is_symlink():
                    raise ValueError("archive directory is a symbolic link")
                target.mkdir(mode=0o700, exist_ok=True)
                if target != root:
                    directories[target] = member
                continue
            if target == root or os.path.lexists(target):
                raise ValueError("archive member already exists")
            if member.issym():
                target.symlink_to(member.linkname)
            elif member.islnk():
                # Hard links are only valid to a real file already unpacked
                # inside this staging directory.
                linked_file = _archive_destination(member.linkname)
                if linked_file.is_symlink() or not linked_file.is_file():
                    raise ValueError("invalid archive hard link")
                os.link(linked_file, target, follow_symlinks=False)
            elif member.isfile():
                with archive.extractfile(member) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
                target.chmod((member.mode & 0o755) | 0o600)
                os.utime(target, (member.mtime, member.mtime))
            else:
                raise ValueError("unsupported archive member type")
    # Set directory metadata last, after children have been created.
    for directory, member in sorted(directories.items(), key=lambda pair: len(pair[0].parts), reverse=True):
        directory.chmod((member.mode & 0o755) | 0o700)
        os.utime(directory, (member.mtime, member.mtime))
