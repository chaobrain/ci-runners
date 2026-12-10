"""Persist versioned test maps on the V3 controller, independently of run reports.

The repository builds and validates the dependency map. This store knows only
its version and Git commit; it does not interpret test dependencies.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from urllib.parse import quote


def component(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", value) or value in (".", ".."):
        raise ValueError(f"Invalid repository component: {value!r}")
    return value


def branch_component(branch: str) -> str:
    if not branch or branch in (".", "..") or any(ord(c) < 32 or ord(c) == 127 for c in branch):
        raise ValueError(f"Invalid branch: {branch!r}")
    # Keep branch names containing '/' in one directory.
    return quote(branch, safe="")


def is_sha(value: str) -> bool:
    return re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value) is not None


def map_version(data: bytes, sha: str) -> int:
    if not is_sha(sha):
        raise ValueError(f"Expected a full Git commit SHA: {sha!r}")
    doc = json.loads(data)
    if not isinstance(doc, dict) or doc.get("sha") != sha:
        raise ValueError(f"Test map commit does not match {sha}")
    version = doc.get("version")
    if type(version) is not int or version < 1:
        raise ValueError("Test map must declare a positive integer version")
    return version


def bundle_version(data: bytes, sha: str) -> int:
    """Inspect only the manifest of an opaque, repository-owned baseline ZIP."""
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            if archive.namelist().count("manifest.json") != 1:
                raise ValueError("Baseline bundle must have one root manifest.json")
            return map_version(archive.read("manifest.json"), sha)
    except (zipfile.BadZipFile, RuntimeError, NotImplementedError) as error:
        raise ValueError(f"Invalid baseline bundle: {error}") from error


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            # Keep the controller's inherited group/ACL access when a map is
            # migrated by another authorized operator on the host.
            os.fchmod(stream.fileno(), 0o660)
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def write_selection(report_dir: Path, selection: dict) -> None:
    """Persist the caller's selection for this run, not as a reusable map."""
    if not isinstance(selection, dict):
        raise TypeError("Workflow selection must be a JSON object")
    atomic_write(report_dir / "selection.json", (json.dumps(selection, ensure_ascii=False, indent=2) + "\n").encode())


class TestMapStore:
    __test__ = False  # pytest also scans this CLI module by filename.

    def __init__(self, core_root: Path):
        self.root = core_root / "persistent" / "test_maps"

    def directory(self, repository: str, branch: str) -> Path:
        owner, project = repository.split("/")
        return self.root / component(owner.lower()) / component(project.lower()) / branch_component(branch)

    def publish(self, repository: str, branch: str, sha: str, source: Path) -> Path:
        return self._publish(repository, branch, sha, source, ".json", map_version)

    def publish_bundle(self, repository: str, branch: str, sha: str, source: Path) -> Path:
        return self._publish(repository, branch, sha, source, ".zip", bundle_version)

    def _publish(self, repository, branch, sha, source, suffix, version_of):
        data = source.read_bytes()
        version_of(data, sha)
        destination = self.directory(repository, branch) / f"{sha}{suffix}"
        atomic_write(destination, data)
        return destination

    def fetch(self, repository: str, branch: str, checkout: Path, version: int, destination: Path) -> str | None:
        """Download the newest published compatible map that is an ancestor of checkout HEAD."""
        return self._fetch(repository, branch, checkout, version, destination, ".json", map_version)

    def fetch_bundle(self, repository: str, branch: str, checkout: Path, version: int, destination: Path) -> str | None:
        """Download an opaque baseline bundle without extracting its contents."""
        return self._fetch(repository, branch, checkout, version, destination, ".zip", bundle_version)

    def _fetch(self, repository, branch, checkout, version, destination, suffix, version_of):
        if destination.resolve().is_relative_to(self.root.resolve()):
            raise ValueError("A downloaded map must be outside the persistent store")
        head = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD"], cwd=checkout, text=True).strip()
        directory = self.directory(repository, branch)
        try:
            candidates = [p for p in directory.iterdir() if p.suffix == suffix and is_sha(p.stem) and p.is_file()]
        except FileNotFoundError:
            candidates = []
        # Publication time is also the ordering used by the former artifact
        # reader. Never trust a new map just because it is the newest file.
        for path in sorted(candidates, key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True):
            sha = path.stem
            result = subprocess.run(
                ["git", "merge-base", "--is-ancestor", sha, head], cwd=checkout, capture_output=True, check=False
            )
            if result.returncode in (1, 128):  # not an ancestor, or that commit is absent from this checkout
                continue
            result.check_returncode()
            try:
                data = path.read_bytes()
            except FileNotFoundError:
                continue
            try:
                if version_of(data, sha) != version:
                    continue
            except (ValueError, UnicodeError) as error:
                print(f"test map: ignoring invalid V3 map {path.name}: {error}", file=sys.stderr)
                continue
            atomic_write(destination, data)
            print(f"test map: V3 {repository}/{branch} at {sha}", flush=True)
            return sha
        # A previous attempt's temporary download must not be mistaken for a
        # usable map when this checkout has no matching baseline.
        destination.unlink(missing_ok=True)
        print(f"test map: no compatible V3 map for {repository}/{branch}", flush=True)
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core-root", type=Path, default=Path(__file__).resolve().parents[2])
    commands = parser.add_subparsers(dest="command", required=True)
    publish = commands.add_parser("publish", help="store a validated full-run map")
    fetch = commands.add_parser("fetch", help="choose a map for the current Git checkout")
    publish_bundle = commands.add_parser("publish-bundle", help="store an opaque baseline ZIP")
    fetch_bundle = commands.add_parser("fetch-bundle", help="choose a baseline ZIP for the current Git checkout")
    for command in (publish, fetch, publish_bundle, fetch_bundle):
        command.add_argument("--repository", required=True, help="owner/repository")
        command.add_argument("--branch", required=True)
    for command in (publish, publish_bundle):
        command.add_argument("--sha", required=True)
        command.add_argument("--source", type=Path, required=True)
    for command in (fetch, fetch_bundle):
        command.add_argument("--checkout", type=Path, required=True)
        command.add_argument("--version", type=int, required=True)
        command.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    try:
        store = TestMapStore(args.core_root)
        if args.command in ("publish", "publish-bundle"):
            publish_map = store.publish_bundle if args.command == "publish-bundle" else store.publish
            path = publish_map(args.repository, args.branch, args.sha, args.source)
            print(f"test map: persisted {path}", flush=True)
        else:
            fetch_map = store.fetch_bundle if args.command == "fetch-bundle" else store.fetch
            fetch_map(args.repository, args.branch, args.checkout, args.version, args.destination)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"test map: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
