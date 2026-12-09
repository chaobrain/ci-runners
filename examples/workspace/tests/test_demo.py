import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


DEMO = Path(__file__).resolve().parents[1]


class MatrixDemoTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.work = Path(temporary.name)

    def submit(self, *args, **env):
        return subprocess.run(
            [sys.executable, str(DEMO / "submit.py"), *args],
            cwd=self.work, capture_output=True, text=True, timeout=10,
            env={**os.environ, "COMPUTE_SUBMITTER_PATH": str(self.work / "unused-cli"),
                 "COMPUTE_SUBMITTER_CONFIG": str(self.work / "unused.toml"),
                 "COMPUTE_SUBMITTER_TOKEN_FILE": str(self.work / "unused-token"), **env},
        )

    def test_preview_uses_only_the_job_folder_and_keeps_the_node_path(self):
        node_python = "/node/user env/bin/python"
        preview = self.submit("--python-path", node_python, "--print-json")
        self.assertEqual(preview.returncode, 0, preview.stderr)
        plan = json.loads(preview.stdout)
        self.assertEqual(set(plan), {"workflow_context", "task_list"})
        self.assertEqual(plan["workflow_context"], {
            "source": {"root": str(DEMO / "cluster_job")}, "environment": {"python_path": node_python},
        })
        self.assertEqual([t["task_inputs"]["parameters.json"]["scale"] for t in plan["task_list"]], [1, 2])
        for task in plan["task_list"]:
            self.assertEqual(task["command"], ["python", "run.py"])
            self.assertNotIn("task_id", task)

    def test_node_python_is_required_and_must_be_absolute(self):
        for args in ([], ["--python-path", "relative/bin/python"]):
            with self.subTest(args=args):
                response = self.submit("--print-json", *args)
                self.assertEqual(response.returncode, 2)
                self.assertIn("--python-path", response.stderr)

    def test_passes_custom_cases_to_the_compute_cli_and_returns_its_exit_code(self):
        cli = self.work / "compute cli.py"
        cli.write_text(
            "import json, sys\n"
            "print(json.dumps([sys.argv[1:], json.load(sys.stdin)]))\n"
            "raise SystemExit(7)\n", encoding="utf-8",
        )
        response = self.submit("--python-path", sys.executable, "--scales", "3", COMPUTE_SUBMITTER_PATH=str(cli))
        self.assertEqual(response.returncode, 7, response.stderr)
        args, plan = json.loads(response.stdout)
        self.assertEqual(args, ["submit", "--output-format", "jsonl"])
        task, = plan["task_list"]
        self.assertEqual(task["task_inputs"], {"parameters.json": {"scale": 3}})

    def test_each_case_writes_its_matrix_to_its_own_result_directory(self):
        preview = self.submit("--python-path", sys.executable, "--print-json")
        self.assertEqual(preview.returncode, 0, preview.stderr)
        plan = json.loads(preview.stdout)
        context = plan["workflow_context"]
        outputs = []
        for index, task in enumerate(plan["task_list"]):
            result_dir = self.work / f"job-{index}"
            result_dir.mkdir()
            for name, value in task["task_inputs"].items():
                (result_dir / name).write_text(json.dumps(value), encoding="utf-8")
            completed = subprocess.run(
                [context["environment"]["python_path"], *task["command"][1:]], cwd=context["source"]["root"],
                env={**os.environ, "CI_JOB_RESULT_DIR": str(result_dir)}, capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertIn(f"python={sys.executable}", completed.stdout)
            outputs.append(result_dir / "matrix_result.json")
        self.assertEqual([json.loads(p.read_text(encoding="utf-8")) for p in outputs], [
            {"scale": 1, "result": [[58, 64], [139, 154]]},
            {"scale": 2, "result": [[116, 128], [278, 308]]},
        ])


if __name__ == "__main__":
    unittest.main()
