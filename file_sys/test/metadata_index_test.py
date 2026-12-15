"""Local filesystem tests for concentrated metadata and index rebuilding."""
from datetime import datetime, timedelta
from pathlib import Path
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch
from uuid import UUID

from file_sys.build_index import Index_Build
from file_sys.core_state import FileSys_State
from file_sys.metadata_store import (
    Metadata_Delete, Metadata_Load, Metadata_Record, Metadata_Register,
    Metadata_Validate,
)


class Metadata_IndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = Path(self.temp.name)
        root = base / "nfs"
        root.mkdir()
        self.state = FileSys_State(root, base / "state")
        for path in self.state.data_roots:
            path.mkdir(parents=True, exist_ok=True)
        self.state.workspace_root.mkdir(parents=True, exist_ok=True)

    def _container_create(self, category, name="atlas"):
        path = self.state.dataset_root / category / name
        path.mkdir()
        return path, Metadata_Register(self.state, path)

    def _version_create(self, container, name="v1", **fields):
        path = container / name
        path.mkdir()
        return path, Metadata_Record(self.state, path, **fields)

    def test_shared_id_and_six_fields(self):
        release, dataset_id = self._container_create("release")
        private, shared_id = self._container_create("non-release")
        _, other_id = self._container_create("release", "different")
        self.assertEqual(shared_id, dataset_id)
        self.assertNotEqual(other_id, dataset_id)
        self.assertEqual(UUID(dataset_id).version, 4)
        self.assertEqual(Index_Build(self.state)["datasets"], [])

        path, record = self._version_create(
            release, published_at="2026-01-01T08:00:00+08:00", notes="upstream"
        )
        self.assertEqual(set(record), {
            "dataset_name", "dataset_id", "version", "published_at", "loaded_at", "notes",
        })
        self.assertEqual(record["dataset_name"], "atlas")
        self.assertEqual(record["version"], "v1")
        self.assertEqual(record["dataset_id"], dataset_id)
        self.assertEqual(record["published_at"], "2026-01-01T00:00:00+00:00")
        self.assertEqual(datetime.fromisoformat(record["loaded_at"]).utcoffset(), timedelta(0))
        custom, custom_record = self._version_create(private)
        self.assertIsNone(custom_record["published_at"])
        self.assertEqual(custom_record["notes"], "")
        self.assertEqual(custom_record["dataset_id"], dataset_id)

        indexed = Index_Build(self.state)["datasets"]
        self.assertEqual(indexed, [
            {**record, "release": True, "path": str(path)},
            {**custom_record, "release": False, "path": str(custom)},
        ])
        with self.assertRaises(FileExistsError):
            Metadata_Record(self.state, path)

    def test_no_loaded_record_before_success(self):
        container, _ = self._container_create("release")
        before = Metadata_Load(self.state)
        with self.assertRaises(FileNotFoundError):
            Metadata_Record(self.state, container / "not_loaded")
        self.assertEqual(Metadata_Load(self.state), before)
        self.assertEqual(Metadata_Validate("2026-01-01"), ("2026-01-01", ""))
        with self.assertRaises(ValueError):
            Metadata_Validate("not a date")
        with self.assertRaises(ValueError):
            Metadata_Validate("2026-01-01T12:30:00")
        with self.assertRaises(ValueError):
            Metadata_Validate(None, notes=None)

    def test_registration_requires_real_dataset_container(self):
        missing = self.state.dataset_root / "release" / "missing"
        with self.assertRaises(FileNotFoundError):
            Metadata_Register(self.state, missing)
        project = self.state.experiment_root / "project"
        project.mkdir()
        with self.assertRaises(ValueError):
            Metadata_Register(self.state, project)
        unknown = self.state.dataset_root / "release" / "unknown"
        (unknown / "v1").mkdir(parents=True)
        with self.assertRaises(ValueError):
            Metadata_Record(self.state, unknown / "v1")

    def test_delete_only_absent_entries_and_recreate_id(self):
        first, old_id = self._container_create("release")
        second, _ = self._container_create("non-release")
        old_version, _ = self._version_create(first)
        keep_version, _ = self._version_create(first, "v2")
        second_version, _ = self._version_create(second)

        shutil.rmtree(old_version)
        # An incomplete container deletion cannot end surviving records.
        Metadata_Delete(self.state, first)
        self.assertEqual({row["path"] for row in Index_Build(self.state)["datasets"]},
                         {str(keep_version), str(second_version)})
        shutil.rmtree(first)
        Metadata_Delete(self.state, first)
        self.assertEqual(Metadata_Load(self.state)["datasets"]["atlas"]["dataset_id"], old_id)
        self.assertEqual(Index_Build(self.state)["datasets"][0]["path"], str(second_version))
        shutil.rmtree(second)
        Metadata_Delete(self.state, second)
        self.assertEqual(Metadata_Load(self.state), {"datasets": {}, "versions": {}})
        self.assertEqual(Index_Build(self.state)["datasets"], [])
        _, new_id = self._container_create("release")
        self.assertNotEqual(old_id, new_id)

    def test_delete_does_not_treat_unreadable_path_as_absent(self):
        container, _ = self._container_create("release")
        path, _ = self._version_create(container)
        before = (self.state.state_dir / "metadata.json").read_bytes()
        original = Path.lstat

        def broken_lstat(target, *args, **kwargs):
            if target == path:
                raise PermissionError("unreadable path")
            return original(target, *args, **kwargs)

        with patch.object(Path, "lstat", broken_lstat):
            with self.assertRaises(PermissionError):
                Metadata_Delete(self.state, container)
        self.assertEqual((self.state.state_dir / "metadata.json").read_bytes(), before)

    def test_archive_structure_and_hidden_staging(self):
        container, _ = self._container_create("release")
        self._version_create(container)
        (container / ".stage-partial").mkdir()
        (self.state.dataset_root / "non-release" / ".stage-container").mkdir()
        run = self.state.experiment_root / "project" / "experiment" / "run1"
        run.mkdir(parents=True)
        (run.parent / ".stage-run").mkdir()
        (self.state.experiment_root / "empty_project" / "empty_experiment").mkdir(parents=True)
        (self.state.workspace_root / "ignored" / "nested").mkdir(parents=True)

        index = Index_Build(self.state)
        self.assertEqual(len(index["datasets"]), 1)
        self.assertEqual(index["experiments"], [{
            "project": "project", "experiment_id": "experiment", "run_id": "run1", "path": str(run),
        }])

    def test_index_preserved_on_inconsistent_and_unreadable_scan(self):
        container, _ = self._container_create("release")
        path, _ = self._version_create(container)
        Index_Build(self.state)
        index_path = self.state.state_dir / "index.json"
        previous = index_path.read_bytes()
        extra = container / "missing_metadata"
        extra.mkdir()
        with self.assertRaises(ValueError):
            Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)
        extra.rmdir()

        original = Path.iterdir

        def broken_iterdir(directory):
            if directory == self.state.experiment_root:
                raise PermissionError("unavailable directory")
            return original(directory)

        with patch.object(Path, "iterdir", broken_iterdir):
            with self.assertRaises(PermissionError):
                Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)

        original_scandir = os.scandir

        def broken_scandir(directory):
            if Path(directory) == path:
                raise PermissionError("unavailable leaf directory")
            return original_scandir(directory)

        with patch("file_sys.build_index.os.scandir", broken_scandir):
            with self.assertRaises(PermissionError):
                Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)

        shutil.rmtree(path)
        with self.assertRaises(ValueError):
            Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)

    def test_index_rejects_symlinks_and_corrupt_metadata(self):
        container, _ = self._container_create("release")
        path, _ = self._version_create(container)
        Index_Build(self.state)
        index_path = self.state.state_dir / "index.json"
        previous = index_path.read_bytes()
        external = container / "link"
        external.symlink_to(path, target_is_directory=True)
        with self.assertRaises(ValueError):
            Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)
        external.unlink()
        metadata = Metadata_Load(self.state)
        metadata["versions"][path.relative_to(self.state.root).as_posix()]["dataset_id"] = "bad_id"
        self.state.State_Write("metadata.json", metadata)
        with self.assertRaises(ValueError):
            Index_Build(self.state)
        self.assertEqual(index_path.read_bytes(), previous)


if __name__ == "__main__":
    unittest.main()
