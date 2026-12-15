"""Verify the file submitter's local API contract without the network framework."""

from pathlib import Path
import unittest
from unittest.mock import Mock

from file_sys.submitter import File_Submitter


class File_SubmitterTest(unittest.TestCase):
    def setUp(self):
        self.service = Mock()
        self.submitter = File_Submitter(self.service)
        self.source = "/storage/workspace/prepared"

    def test_dataset_arguments_and_result(self):
        self.service.Dataset_Submit.return_value = "/storage/database/datasets/release/example/v1"
        result = self.submitter.Dataset_Submit(
            "member", self.source, "example", "v1",
            release=True, published_at="2026-01-01", notes="sample",
        )
        self.service.Dataset_Submit.assert_called_once_with(
            "member", self.source, "example", "v1",
            release=True, published_at="2026-01-01", notes="sample",
        )
        self.assertEqual(result, self.service.Dataset_Submit.return_value)

    def test_dataset_defaults(self):
        self.submitter.Dataset_Submit("member", self.source, "example", "v1")
        self.service.Dataset_Submit.assert_called_once_with(
            "member", self.source, "example", "v1",
            release=False, published_at=None, notes="",
        )

    def test_experiment_arguments_and_result(self):
        self.service.Experiment_Submit.return_value = "/storage/database/experiments/project/experiment/run"
        result = self.submitter.Experiment_Submit(
            "member", self.source, "project", "experiment", "run",
        )
        self.service.Experiment_Submit.assert_called_once_with(
            "member", self.source, "project", "experiment", "run",
        )
        self.assertEqual(result, self.service.Experiment_Submit.return_value)

    def test_delete_uses_managed_path_validation(self):
        target = Path("/storage/database/datasets/release/example/v1")
        self.service.state.Path_Data.return_value = target
        self.service.Directory_Delete.return_value = str(target)
        self.assertEqual(self.submitter.Data_Delete("member", str(target)), str(target))
        self.service.state.Path_Data.assert_called_once_with(str(target))
        self.service.Directory_Delete.assert_called_once_with("member", target)

    def test_delete_invalid_path_stops_before_file_operation(self):
        error = ValueError("path is outside the managed data areas")
        self.service.state.Path_Data.side_effect = error
        with self.assertRaises(ValueError) as raised:
            self.submitter.Data_Delete("member", "/storage/workspace/prepared")
        self.assertIs(raised.exception, error)
        self.service.Directory_Delete.assert_not_called()

    def test_errors_propagate_without_retry(self):
        error = RuntimeError("file operation postprocessing failed")
        error.data_committed = True
        self.service.state.Path_Data.return_value = Path("/storage/database/experiments/project")
        self.service.Dataset_Submit.side_effect = error
        self.service.Experiment_Submit.side_effect = error
        self.service.Directory_Delete.side_effect = error
        for operation, arguments, service_call in (
            (self.submitter.Dataset_Submit, ("member", self.source, "example", "v1"), self.service.Dataset_Submit),
            (self.submitter.Experiment_Submit, ("member", self.source, "project", "experiment", "run"), self.service.Experiment_Submit),
            (self.submitter.Data_Delete, ("member", "/storage/database/experiments/project"), self.service.Directory_Delete),
        ):
            with self.subTest(operation=operation.__name__):
                with self.assertRaises(RuntimeError) as raised:
                    operation(*arguments)
                self.assertIs(raised.exception, error)
                self.assertTrue(raised.exception.data_committed)
                self.assertEqual(service_call.call_count, 1)


if __name__ == "__main__":
    unittest.main()
