import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from client_paths import add_client_paths

add_client_paths()
from ci_slurm_output import SlurmOutput
from ci.admission import validate_ci_reporting
from ci.report import combine_coverage, organize_ci_report


class ReportTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.report = self.root / "report"
        self.report.mkdir()
        self.checkout = self.root / "checkout"
        self.checkout.mkdir()
        (self.checkout / "pyproject.toml").touch()
        self.policy = {"version": 1}
        self.coverage_policy = {"version": "7.17.0", "config": "pyproject.toml", "minimum": 90}

    def task(self, name="task", *, group="plain", reports=None, state="PASSED"):
        directory = self.report / "node-a" / name
        directory.mkdir(parents=True)
        task = {"task_id": name, "group": group, "reports": reports or {}}
        row = {"task_id": name, "state": state, "exit_code": int(state != "PASSED"), "result_dir": str(directory)}
        return task, row, directory

    def write(self, directory, relative, content):
        path = directory / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def junit(self, directory, cases='<testcase classname="pkg.a_test" name="test_a"/>'):
        return self.write(directory, "temp/junit.xml", f'<testsuites><testsuite>{cases}</testsuite></testsuites>')

    def events(self, directory, *, failing=False):
        node = "pkg/a_test.py::test_a"
        events = [
            {"type": "sessionstart"},
            {"type": "report", "nodeid": node, "when": "setup", "duration": .5, "outcome": "passed"},
            {"type": "report", "nodeid": node, "when": "call", "duration": 2, "outcome": "failed" if failing else "passed", "line": 5},
            # A subtest call is already included in the 2s parent call.
            {"type": "report", "nodeid": node, "when": "call", "duration": .7, "outcome": "passed"},
            {"type": "report", "nodeid": node, "when": "teardown", "duration": .5, "outcome": "passed"},
            {"type": "report", "nodeid": "pkg/a_test.py::test_skip", "when": "setup", "duration": .1, "outcome": "skipped"},
            {"type": "report", "nodeid": "pkg/a_test.py::test_skip", "when": "teardown", "duration": .2, "outcome": "passed"},
            {"type": "sessionfinish", "counts": {"passed": int(not failing), "failed": int(failing), "skipped": 1}},
        ]
        return self.write(directory, "results/events.jsonl", "".join(json.dumps({"session_id": "session", **e}) + "\n" for e in events))

    def result(self, *pairs, reporting=None):
        tasks, rows = zip(*((task, row) for task, row, _ in pairs))
        return organize_ci_report(self.report, self.checkout, tasks, rows, reporting or self.policy)

    def test_declaration_validation(self):
        task, _, _ = self.task(reports={"junit": ["temp/**/*.xml"], "pytest_events": "results/events.jsonl"})
        context = {"reporting": self.policy}
        self.assertEqual(validate_ci_reporting([task], context, self.checkout), self.policy)
        self.assertIsNone(validate_ci_reporting([{}], {}, self.checkout))
        for invalid in (
            {**task, "group": ""},
            {**task, "reports": {"junit": ["../x.xml"]}},
            {**task, "reports": {"artifacts": {"../database": "temp/db"}}},
            {**task, "reports": {"coverage": "temp/cov"}},
            {**task, "reports": {"pytest_events": "temp/*.jsonl"}},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_ci_reporting([invalid], context, self.checkout)
        with self.assertRaisesRegex(ValueError, "legacy"):
            validate_ci_reporting([task], {**context, "workflow_report_steps": []}, self.checkout)
        with self.assertRaisesRegex(ValueError, "participating"):
            validate_ci_reporting([task], {"reporting": {**self.policy, "coverage": self.coverage_policy}}, self.checkout)

    def test_report_collects_junit_timing_and_opaque_artifacts(self):
        first = self.task(reports={"junit": ["temp/junit.xml"], "pytest_events": "results/events.jsonl",
                                   "artifacts": {"db": "temp/opaque.sqlite"}})
        _, _, directory = first
        self.junit(directory)
        self.events(directory)
        opaque = directory / "temp/opaque.sqlite"
        opaque.write_bytes(b"\x00\xff\x01opaque")
        second = self.task("another", group="other-env", reports={"pytest_events": "results/events.jsonl"})
        self.events(second[2])
        summary = self.result(first, second)
        self.assertEqual(summary["errors"], [])
        self.assertEqual(summary["tasks"]["task"]["pytest"], {"passed": 1, "failed": 0, "skipped": 1})
        self.assertTrue((self.report / "junit/task/temp/junit.xml").is_file())
        times = json.loads((self.report / "item_durations.json").read_text())
        self.assertEqual(times["plain"]["pkg/a_test.py::test_a"], 3)
        self.assertAlmostEqual(times["plain"]["pkg/a_test.py::test_skip"], .3)
        self.assertEqual(times["other-env"], times["plain"])
        manifest = json.loads((self.report / "artifacts.json").read_text())
        self.assertEqual(manifest, {"task": {"db": "node-a/task/temp/opaque.sqlite"}})
        self.assertEqual((self.report / manifest["task"]["db"]).read_bytes(), b"\x00\xff\x01opaque")

    def test_successful_job_cannot_omit_or_contradict_declared_reports(self):
        first = self.task(reports={"junit": ["temp/junit.xml"], "pytest_events": "results/events.jsonl",
                                   "artifacts": {"db": "temp/db"}})
        self.junit(first[2], '<testcase><failure message="wrong"/></testcase>')
        summary = self.result(first)
        self.assertTrue(any("missing declared pytest events" in e for e in summary["errors"]))
        self.assertTrue(any("JUnit reports failures despite" in e for e in summary["errors"]))
        self.assertTrue(any("missing declared artifact" in e for e in summary["errors"]))

    def test_declared_junit_must_exist_and_parse(self):
        first = self.task(reports={"junit": ["temp/junit.xml"]})
        self.assertTrue(self.result(first)["errors"])
        self.write(first[2], "temp/junit.xml", "<notxml")
        self.assertTrue(self.result(first)["errors"])
        self.write(first[2], "temp/junit.xml", "<unrelated/>")
        self.assertTrue(self.result(first)["errors"])

    def test_declared_artifact_cannot_escape_report_directory(self):
        first = self.task(reports={"artifacts": {"db": "database"}})
        outside = self.root / "other"
        outside.touch()
        (first[2] / "database").symlink_to(outside)
        summary = self.result(first)
        self.assertTrue(any("outside" in e for e in summary["errors"]))
        self.assertEqual(json.loads((self.report / "artifacts.json").read_text()), {})

    def test_incomplete_events_and_inconsistent_task_state_fail(self):
        first = self.task(reports={"pytest_events": "results/events.jsonl"})
        self.write(first[2], "results/events.jsonl", '{"session_id":"a","type":"sessionstart"}\n')
        self.assertTrue(any("complete sessions" in e for e in self.result(first)["errors"]))
        first[1]["state"] = "INFRA_ERROR"
        self.assertTrue(any("not PASSED" in e for e in self.result(first)["errors"]))

    def test_failure_annotations_are_normalized_once(self):
        first = self.task(state="FAILED", reports={"junit": ["temp/junit.xml"], "pytest_events": "results/events.jsonl"})
        self.events(first[2], failing=True)
        self.junit(first[2], '<testcase classname="pkg.a_test" name="test_a"><failure message="assert x"/></testcase>')
        summary = self.result(first)
        self.assertEqual(summary["tasks"]["task"]["failures"], [
            {"name": "pkg/a_test.py::test_a", "file": "pkg/a_test.py", "line": 5, "message": "assert x"}
        ])
        # Delete raw reports to prove formatter consumes the normalized report.
        (first[2] / "results/events.jsonl").unlink()
        (first[2] / "temp/junit.xml").unlink()
        row = {**first[1], "job_id": 1, "executor_name": "node-a"}
        output = io.StringIO()
        with redirect_stdout(output), patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "actions-summary")}):
            SlurmOutput([first[0]], {"repository_name": "repo", "workflow_name": "CI"}).finish(
                {"success": False, "report_dir": str(self.report), "job_results": [row]}, summary=summary,
            )
        self.assertIn("file=pkg/a_test.py,line=5::pkg/a_test.py::test_a — assert x", output.getvalue())
        self.assertIn("### Failed tests", (self.root / "actions-summary").read_text())

    def test_formatter_redacts_details_and_limits_workflow_progress(self):
        task = {"task_id": "check", "resources": {"cpus": 2}}
        folder = self.report / "private-node" / "42"
        folder.mkdir(parents=True)
        (folder / "console.log").write_text("::warning::literal\n/private/example/ci_task/source/workflow/pkg/test.py\n"
                                           "http://10.1.2.3/index private-node\n")
        job = {"task_id": "check", "executor_name": "private-node", "job_id": 42, "state": "RUNNING",
               "elapsed_seconds": 3, "result_dir": str(folder), "allocation": {},
               "progress": {"has_pytest": True, "passed": 1, "failed": 0, "skipped": 0}}
        other_task = task | {"task_id": "other"}
        other_job = job | {"task_id": "other", "job_id": 43}
        failed_job = job | {"progress": job["progress"] | {"failed": 1, "last_failed": "pkg/test.py::test_a"}}
        initial = {"type": "progress", "jobs": [job, other_job]}
        failure = {"type": "progress", "jobs": [failed_job]}
        heartbeat = {"type": "log", "event": "workflow_status", "phase": "EXECUTING",
                     "message": "EXECUTING: 0/2 jobs finished", "job_count": 2, "submitted": 2, "finished": 0}
        output = io.StringIO()
        renderer = SlurmOutput([task, other_task], {"repository_name": "repo", "workflow_name": "CI"})
        with redirect_stdout(output), patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "summary")}), \
                patch("ci_slurm_output.time.monotonic", return_value=0) as clock:
            renderer.handle(initial)
            self.assertEqual(output.getvalue().count("[workflow] Progress |"), 1)
            self.assertIn("::group::Running tasks (2)", output.getvalue())
            clock.return_value = 5
            renderer.handle(failure)
            self.assertIn("[check #42] Test failed: pkg/test.py::test_a", output.getvalue())
            renderer.handle(failure)
            clock.return_value = 59
            renderer.handle(heartbeat)
            self.assertEqual(output.getvalue().count("[workflow] Progress |"), 1)
            clock.return_value = 60
            renderer.handle(heartbeat)
            self.assertEqual(output.getvalue().count("[workflow] Progress |"), 2)
            clock.return_value = 120
            renderer.handle({"type": "progress", "jobs": [failed_job | {"elapsed_seconds": 123}]})
            renderer.handle(heartbeat)
            self.assertEqual(output.getvalue().count("[workflow] Progress |"), 2)
            finished = failed_job | {"state": "FAILED", "exit_code": 1}
            renderer.handle({"type": "log", "event": "job_state", "job": finished})
            self.assertIn("[check #42] FAILED", output.getvalue())
            renderer.finish({"success": False, "report_dir": str(self.report), "job_results": [finished]},
                            summary={"reports": {}, "errors": [], "tasks": {}})
        public = output.getvalue() + (self.root / "summary").read_text()
        self.assertEqual(public.count("[check #42] Test failed:"), 1)
        self.assertIn("::stop-commands::", public)
        self.assertIn("pkg/test.py", public)
        self.assertIn("node-1", public)
        for private in ("private-node", "/private/example", "10.1.2.3"):
            self.assertNotIn(private, public)

    def test_actions_summary_lists_failed_jobs_first_and_separates_queue_time(self):
        cases = {"passed": "PASSED", "failed": "FAILED", "infra": "INFRA_ERROR", "timeout": "TIMEOUT"}
        tasks = [{"task_id": name} for name in cases]
        jobs = [{"task_id": name, "state": state, "job_id": index, "queue_seconds": 20, "elapsed_seconds": 65}
                for index, (name, state) in enumerate(cases.items(), start=1)]
        summary = self.root / "actions-summary"
        renderer = SlurmOutput(tasks, {"repository_name": "repo", "workflow_name": "CI"})
        with redirect_stdout(io.StringIO()), patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
            renderer.finish({"success": False, "job_results": jobs})
        lines = summary.read_text().splitlines()
        table = [line.split("|")[1:-1] for line in lines if line.startswith("| ")]
        header, *rows = [[cell.strip() for cell in row] for row in table]
        self.assertCountEqual([row[0] for row in rows[:-1]], ["failed", "infra", "timeout"])
        self.assertEqual(rows[-1][0], "passed")
        self.assertEqual(rows[0][header.index("Queue")], "20s")
        self.assertEqual(rows[0][header.index("Elapsed")], "1m 05s")

    def test_coverage_merges_declared_inputs_and_permits_an_empty_shard(self):
        first = self.task(reports={"junit": ["temp/junit.xml"], "coverage": "temp/cov"})
        self.junit(first[2])
        coverage = self.write(first[2], "temp/cov", "opaque")
        second = self.task("other", reports={"junit": ["temp/junit.xml"], "coverage": "temp/cov"})
        self.junit(second[2], '<testcase><skipped/></testcase>')
        reporting = {**self.policy, "coverage": self.coverage_policy}
        with patch("ci.report.combine_coverage", return_value={"status": "PASSED", "total": "98%"}) as combine:
            summary = self.result(first, second, reporting=reporting)
            self.assertEqual(summary["errors"], [])
            combine.assert_called_once_with(self.report, self.checkout, self.coverage_policy, [coverage])
        self.junit(second[2])
        with patch("ci.report.combine_coverage") as combine:
            summary = self.result(first, second, reporting=reporting)
            self.assertTrue(any("missing coverage data" in e for e in summary["errors"]))
            combine.assert_not_called()

    def test_coverage_uses_declared_tool_threshold_and_fails_on_warning(self):
        completed = lambda code=0, out="", err="": subprocess.CompletedProcess([], code, out, err)
        input_file = self.root / "coverage.data"
        input_file.touch()
        with patch("ci.report.subprocess.run", side_effect=[completed(), completed(), completed(2, "TOTAL 10 2 80%\n")]) as run:
            result = combine_coverage(self.report, self.checkout, self.coverage_policy, [input_file])
            self.assertEqual(result["status"], "FAILED")
            self.assertIn("coverage==7.17.0", run.call_args_list[0].args[0])
            self.assertIn("--fail-under=90", run.call_args_list[2].args[0])
            self.assertIn("80%", (self.report / "coverage.txt").read_text())
        with patch("ci.report.subprocess.run", side_effect=[completed(), completed(err="partial combination")]):
            with self.assertRaisesRegex(ValueError, "partial combination"):
                combine_coverage(self.report, self.checkout, self.coverage_policy, [input_file])


if __name__ == "__main__":
    unittest.main()
