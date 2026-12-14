"""Check the exported workspace offline without a controller or GPU."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


_TEMPLATE = Path(__file__).resolve().parents[1]


class Workspace_Test(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.work = self.root / "demo workspace"
        shutil.copytree(_TEMPLATE, self.work, ignore=shutil.ignore_patterns("__pycache__", "*.npz"))
        self.env = {**os.environ, "HOME": str(self.root), "PYTHONDONTWRITEBYTECODE": "1"}
        self.python = "/example env/bin/python"

    def _workspace_run(self, script, *args, expected=0):
        command = [str(self.work / script), *args]
        if script.endswith(".py"):
            command.insert(0, sys.executable)
        result = subprocess.run(command, cwd=self.root, env=self.env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, expected, result.stderr)
        return result

    def test_matrix_source_includes_only_requested_task(self):
        for task, folder, cards in (("A", "GPU_task_A", 1), ("B", "GPU_task_B", 3), ("C", "CPU_task_C", 0)):
            with self.subTest(task=task):
                (self.work / folder / "local_data.npz").touch()
                args = ["--python-path", self.python, "--print-json"]
                result = (self._workspace_run("submit_gpu_task_a.sh", *args) if task == "A"
                          else self._workspace_run("submit.py", task, *args))
                plan = json.loads(result.stdout)
                ctx = plan["workflow_context"]
                self.assertEqual(ctx["environment"], {"python_path": self.python})
                self.assertEqual(ctx["pool"], "local")
                self.assertNotIn("result_dir", ctx)
                self.assertEqual(ctx["source"]["root"], str(self.work))
                self.assertCountEqual(ctx["source"]["include"],
                                      ["task_support.py", f"{folder}/run.py", f"{folder}/local_data.npz"])
                job, = plan["task_list"]
                self.assertEqual(job["command"], ["python", "-u", "-m", folder + ".run"])
                self.assertEqual(job["resources"]["gpus"], cards)
                self.assertFalse({"node", "gpu_type", "partition", "gpu_group"} & job["resources"].keys())

    def test_missing_inputs_and_interpreter(self):
        result = self._workspace_run("submit.py", "A", "--python-path", self.python, "--print-json", expected=1)
        self.assertIn("generate_inputs.py", result.stderr)
        result = self._workspace_run("submit.py", "D", "--python-path", "relative/python", "--print-json", expected=1)
        self.assertIn("python-path", result.stderr)

    def test_console_demo_with_explicit_destination(self):
        result = self._workspace_run("submit.py", "D", "--python-path", self.python, "--node", "node-a",
                                     "--result-dir", str(self.root / "new"), "--print-json")
        plan = json.loads(result.stdout)
        self.assertEqual(plan["workflow_context"]["result_dir"], str(self.root / "new"))
        self.assertEqual(plan["workflow_context"]["source"]["root"], str(self.work / "GPU_task_D"))
        self.assertEqual(plan["task_list"][0]["resources"]["node"], "node-a")
        self.assertFalse((self.root / "new").exists())

    def test_sdk_failure_keeps_the_accepted_entrypoint(self):
        self.env["XDG_STATE_HOME"] = str(self.root)
        (self.work / "ComputeResource.py").write_text(
            "def Compute_Display():\n"
            "    return print\n"
            "def Compute_Submit(plan, *, config, on_event):\n"
            "    on_event(dict(accepted=True, workflow_id='example', task_ids=['task-0']))\n"
            "    return dict(success=False)\n", encoding="utf-8")
        result = self._workspace_run("submit.py", "D", "--python-path", self.python, expected=1)
        self.assertIn("example", result.stdout)
        record = json.loads((self.root / "ComputeResource/submissions/example.json").read_text())
        self.assertEqual(record["entrypoints"]["task-0"], str(self.work / "GPU_task_D/run.py"))

    def test_institution_uses_cpu_demo(self):
        result = self._workspace_run("submit_slurm.py", "--pool", "institution", "--partition", "cpu",
                                     "--python-path", self.python, "--print-json")
        plan = json.loads(result.stdout)
        ctx = plan["workflow_context"]
        self.assertEqual(ctx["pool"], "institution")
        self.assertEqual(ctx["source"]["root"], str(self.work / "CPU_task_E_Slurm"))
        job, = plan["task_list"]
        self.assertEqual(job["resources"], dict(cpus=1, gpus=0, minutes=5, memory="512M", partition="cpu"))
        run = subprocess.run([sys.executable, *job["command"][1:]], cwd=ctx["source"]["root"],
                             env={**self.env, "SLURM_JOB_ID": "12345"}, capture_output=True, text=True, check=True)
        self.assertIn("12345", run.stdout)
        self.assertIn("333383335000", run.stdout)
