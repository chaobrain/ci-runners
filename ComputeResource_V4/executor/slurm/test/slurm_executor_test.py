"""Offline checks for the institutional executor (no live Slurm required)."""
import base64
from datetime import datetime
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import slurm_executor
from archive_transfer import Archive_Extract


class SlurmExecutor_Tests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "source" / "wf"
        self.source.mkdir(parents=True)
        self.request = {
            "workflow_id": "wf",
            "task_id": "task-0",
            "command": ["python", "run.py"],
            "env": {"EXAMPLE": "value"},
            "resources": {
                "cpus": 2, "gpus": 1, "memory": "1G", "minutes": 10,
                "partition": "example-gpu", "gpu_type": "H100",
            },
        }
        self.settings = {
            "partitions": {
                "example-gpu": {"gpu_model": "H100", "gpus": 3},
                "cpu": {"ci": True, "gpus": 0},
            },
        }
        self.job_dir = self.root / "jobs" / "wf" / "task-0"

    def _executor_submit(self):
        replies = ["123;example"]
        if self.request.get("source") == "compute" and self.request["resources"]["gpus"]:
            self.settings["compute_accounts"] = {"alice": "fixture-alice"}
            self.settings["partitions"]["example-gpu"]["gres_type"] = "tesla"
            self.request["compute_user"] = "alice"
            self.request["resources"]["_gpu_quota"] = {"total": 2, "models": {"H100": 1}}
            replies[:0] = [
                "ClusterName = fixture\nAccountingStorageType = accounting_storage/slurmdbd\n"
                "AccountingStorageEnforce = limits\nAccountingStorageTRES = gres/gpu,gres/gpu:tesla",
                "fixture-alice|||gres/gpu=2,gres/gpu:tesla=1",
            ]
        with patch.object(slurm_executor, "_slurm_run", side_effect=replies) as run:
            response = slurm_executor.Slurm_Submit(self.root, self.request, self.settings)
        return response, run.call_args.args

    def _executor_completed(self, tres="cpu=3,mem=2G,gres/gpu=1,gres/gpu:tesla=1"):
        accounting = (f"123|COMPLETED|0:0|87|3|{tres}|node-example|"
                      "2026-12-10T10:00:00|2026-12-10T10:01:27|example-gpu|workflow=wf task=task-0")
        with patch.object(slurm_executor, "_slurm_run", side_effect=["", accounting]) as run:
            response = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
        self.assertEqual([call.args[0] for call in run.call_args_list], ["squeue", "sacct"])
        self.assertIn("--states=all", run.call_args_list[0].args)
        return response

    def test_executor_submit_native_batch(self):
        response, args = self._executor_submit()
        self.assertEqual(response["job_id"], 123)
        self.assertEqual(args[0], "sbatch")
        for option in ("--parsable", "--nodes=1", "--ntasks=1",
                       "--cpus-per-task=2", "--gpus=1", "--mem=1G", "--time=10",
                       "--partition=example-gpu"):
            self.assertIn(option, args)
        self.assertNotIn("--external", args)
        self.assertTrue((self.job_dir / "task.json").is_file())
        self.assertTrue((self.job_dir / "job.json").is_file())

    def test_executor_site_gpu_request_type_not_user_model(self):
        self.settings.update(account="example-account", qos="site-qos", gpu_request="gres", gpu_type="tesla")
        self.request["resources"].update(account="not-site-account", qos="not-site-qos")
        _, args = self._executor_submit()
        self.assertIn("--gres=gpu:tesla:1", args)
        self.assertIn("--account=example-account", args)
        self.assertIn("--qos=site-qos", args)
        self.assertNotIn("--account=not-site-account", args)
        self.assertNotIn("--qos=not-site-qos", args)
        self.assertFalse(any(arg.startswith("--gpus=") for arg in args))

    def test_executor_compute_uses_verified_account_and_typed_gpu(self):
        self.request["source"] = "compute"
        self.settings.update(account="example-account", gpu_request="gres")
        response, args = self._executor_submit()
        self.assertEqual(response["job_id"], 123)
        self.assertIn("--account=fixture-alice", args)
        self.assertIn("--gres=gpu:tesla:1", args)
        self.assertNotIn("--account=example-account", args)

    def test_executor_disabled_accounting_refuses_compute_gpu_before_submission(self):
        self.request.update(type="task", source="compute", compute_user="alice")
        self.request["resources"]["_gpu_quota"] = {"total": 2, "models": {"H100": 1}}
        self.settings.update(compute_accounts={"alice": "fixture-alice"}, gpu_type="tesla")
        config = "ClusterName = fixture\nAccountingStorageType = accounting_storage/none"
        with patch.object(slurm_executor, "_slurm_run", return_value=config) as run:
            response = slurm_executor.Executor_RPC(self.root, self.request, self.settings)
        self.assertEqual(response["state"], "NOT_SUBMITTED")
        self.assertIn("SlurmDBD", response["error"])
        self.assertEqual([call.args[0] for call in run.call_args_list], ["scontrol"])
        self.assertFalse((self.job_dir / "task.json").exists())

    def test_executor_pending_queue_uses_owned_jobs_and_slurm_reason(self):
        rows = "123|workflow=wf task=task-0|AssocGrpGRES\n124|unrelated|Priority"
        with patch.object(slurm_executor, "_slurm_run", return_value=rows) as run:
            response = slurm_executor.Executor_RPC(self.root, {"type": "pending_queue"}, self.settings)
        self.assertEqual(response, {"type": "pending_queue", "jobs": [
            {"job_id": 123, "workflow_id": "wf", "task_id": "task-0", "reason": "AssocGrpGRES"},
        ]})
        self.assertIn("--states=PENDING", run.call_args.args)
        self.assertIn("--me", run.call_args.args)

    def test_executor_running_query_uses_actual_allocation(self):
        self._executor_submit()
        queue = "RUNNING|node-example|workflow=wf task=task-0|None"
        allocation = ("123|RUNNING|0:0|5|3|cpu=3,mem=2G,gres/gpu=1,gres/gpu:tesla=1|node-example|"
                      "2026-12-10T10:00:00|Unknown|example-gpu|workflow=wf task=task-0")
        with patch.object(slurm_executor, "_slurm_run", side_effect=[queue, allocation]):
            response = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
        self.assertEqual(response["state"], "RUNNING")
        self.assertEqual(response["usage"]["cpus"], 3)
        self.assertEqual(response["usage"]["gpus"], {"H100": 1})

    def test_executor_query_completed_usage(self):
        self._executor_submit()
        response = self._executor_completed()
        self.assertEqual(response["type"], "done")
        self.assertEqual(response["state"], "COMPLETED")
        self.assertEqual(response["exit_code"], "0:0")
        usage = response["usage"]
        self.assertEqual(usage["elapsed_seconds"], 87)
        self.assertEqual(usage["cpus"], 3)
        self.assertEqual(usage["memory_mib"], 2048)
        self.assertEqual(usage["gpus"], {"H100": 1})
        self.assertIsNotNone(datetime.fromisoformat(usage["started_at"]).utcoffset())
        self.assertEqual(usage["alloc_tres"], "cpu=3,mem=2G,gres/gpu=1,gres/gpu:tesla=1")
        self.assertTrue((self.job_dir / "terminal.json").is_file())
        with patch.object(slurm_executor, "_slurm_run") as run:
            self.assertEqual(slurm_executor.Slurm_Query(self.root, self.request), response)
            run.assert_not_called()

    def test_executor_cancel_registered_job(self):
        self._executor_submit()
        with patch.object(slurm_executor, "_slurm_run", side_effect=["123|workflow=wf task=task-0", ""]) as run:
            response = slurm_executor.Slurm_Cancel(self.root, self.request, self.settings)
        self.assertEqual(response["type"], "cancel_requested")
        self.assertIn("--states=all", run.call_args_list[0].args)
        self.assertEqual(run.call_args.args, ("scancel", "123"))

    def test_executor_cancel_never_cancels_unrelated_job(self):
        self._executor_submit()
        with patch.object(slurm_executor, "_slurm_run", return_value="123|workflow=other task=task-0") as run:
            response = slurm_executor.Slurm_Cancel(self.root, self.request, self.settings)
        self.assertEqual(response["state"], "UNKNOWN")
        self.assertEqual([call.args[0] for call in run.call_args_list], ["squeue"])

    def test_executor_worker_preserves_slurm_environment(self):
        self.request.update(source="compute", python_path=sys.executable,
                            task_inputs={"inputs/argument.json": {"value": 17}})
        self.request["env"].update({"SLURM_JOB_ID": "321", "CUDA_VISIBLE_DEVICES": "5"})
        self._executor_submit()
        with patch.dict(os.environ, {"SLURM_JOB_ID": "123", "CUDA_VISIBLE_DEVICES": "0"}):
            with patch.object(slurm_executor.subprocess, "run",
                              return_value=subprocess.CompletedProcess([], 0)) as run:
                code = slurm_executor.Executor_RunTask(self.job_dir / "task.json")
        self.assertEqual(code, 0)
        environment = run.call_args.kwargs["env"]
        self.assertEqual(run.call_args.args[0], [sys.executable, "run.py"])
        self.assertEqual(environment["SLURM_JOB_ID"], "123")
        self.assertEqual(environment["CUDA_VISIBLE_DEVICES"], "0")
        self.assertEqual(environment["EXAMPLE"], "value")
        output = Path(environment["CI_JOB_RESULT_DIR"])
        self.assertEqual(output.stat().st_mode & 0o777, 0o777)
        self.assertEqual(self.job_dir.stat().st_mode & 0o777, 0o700)
        self.assertEqual(json.loads((output / "inputs/argument.json").read_text()), {"value": 17})

    def test_executor_ci_uses_workflow_venv(self):
        self.request.update(source="ci")
        self.request["resources"].update(gpus=0, partition="cpu")
        self.request["resources"].pop("gpu_type")
        self._executor_submit()

        def _executor_fake_process(command, **kwargs):
            if command[1:3] == ["-m", "venv"]:
                directory = Path(command[3])
                (directory / "bin").mkdir(parents=True)
                (directory / "bin" / "python").symlink_to(sys.executable)
                (directory / "pyvenv.cfg").touch()
                return subprocess.CompletedProcess(command, 0)
            environment = kwargs["env"]
            self.assertEqual(environment["CI_VENV_SCOPE"], "workflow")
            self.assertEqual(environment["CUDA_VISIBLE_DEVICES"], "")
            self.assertTrue(Path(environment["CI_PIP_LOCK"]).is_file())
            event = Path(environment["CI_PYTEST_EVENT_FILE"])
            event.write_text(json.dumps({"type": "sessionfinish", "counts": {
                "passed": 1, "failed": 0, "skipped": 0}}) + "\n")
            return subprocess.CompletedProcess(command, 0)

        with patch.dict(os.environ, {"SLURM_JOB_ID": "123", "CUDA_VISIBLE_DEVICES": "0"}):
            with patch.object(slurm_executor.subprocess, "run", side_effect=_executor_fake_process) as run:
                self.assertEqual(slurm_executor.Executor_RunTask(self.job_dir / "task.json"), 0)
                # Reusing the workflow environment never recreates it.
                self.assertEqual(slurm_executor.Executor_RunTask(self.job_dir / "task.json"), 0)
        self.assertEqual(sum(call.args[0][1:3] == ["-m", "venv"] for call in run.call_args_list), 1)
        with patch.object(slurm_executor, "_slurm_run", return_value="RUNNING|node-example|workflow=wf task=task-0"):
            response = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
        self.assertEqual(response["progress"]["passed"], 1)

    def test_executor_ci_rejects_gpu_before_intent(self):
        self.request.update(type="task", source="ci")
        with patch.object(slurm_executor, "_slurm_run") as run:
            response = slurm_executor.Executor_RPC(self.root, self.request, self.settings)
        run.assert_not_called()
        self.assertEqual(response["state"], "NOT_SUBMITTED")
        self.assertTrue(response["submission_known"])
        self.assertTrue(response["submission_refused"])
        self.assertFalse((self.job_dir / "task.json").exists())
        recovered = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
        self.assertTrue(recovered["submission_refused"])

    def test_executor_recover_lost_sbatch_reply_never_resubmits(self):
        def _executor_fake_slurm(*args, **kwargs):
            if args[0] == "sbatch":
                raise subprocess.TimeoutExpired(args, 30)
            if args[0] == "sacct":
                return ""
            if "--format=%i|%k" in args:
                return "123|workflow=wf task=task-0"
            return "PENDING|(null)|workflow=wf task=task-0|Resources"

        with patch.object(slurm_executor, "_slurm_run", side_effect=_executor_fake_slurm) as run:
            response = slurm_executor.Slurm_Submit(self.root, self.request, self.settings)
            self.assertEqual(response["state"], "UNKNOWN")
            self.assertTrue((self.job_dir / "task.json").is_file())
            self.assertFalse((self.job_dir / "job.json").exists())
            recovered = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
            self.assertEqual(recovered["job_id"], 123)
            self.assertEqual(recovered["state"], "PENDING")
            self.assertEqual(recovered["queue_reason"], "Resources")
            self.assertEqual(slurm_executor.Slurm_Submit(self.root, self.request, self.settings)["job_id"], 123)
        self.assertEqual(sum(call.args[0] == "sbatch" for call in run.call_args_list), 1)

    def test_executor_reconciliation_prevents_late_submission_after_missing_intent(self):
        with patch.object(slurm_executor, "_slurm_run") as run:
            response = slurm_executor.Slurm_Query(self.root, {**self.request, "settle_submission": True})
            self.assertTrue(response["submission_refused"])
            self.assertEqual(slurm_executor.Slurm_Submit(self.root, self.request, self.settings), response)
        run.assert_not_called()

    def test_executor_sbatch_explicit_refusal_is_durable(self):
        rejected = subprocess.CalledProcessError(
            1, ["sbatch"], stderr="sbatch: error: Batch job submission failed: Invalid partition name specified")
        with patch.object(slurm_executor, "_slurm_run", side_effect=rejected):
            response = slurm_executor.Slurm_Submit(self.root, self.request, self.settings)
        self.assertEqual(response["state"], "NOT_SUBMITTED")
        self.assertTrue(response["submission_refused"])
        with patch.object(slurm_executor, "_slurm_run") as run:
            recovered = slurm_executor.Slurm_Query(self.root, self.request, self.settings)
            run.assert_not_called()
        self.assertEqual(recovered, response)

    def test_executor_sbatch_transport_error_is_not_refusal(self):
        failure = subprocess.CalledProcessError(
            1, ["sbatch"], stderr="sbatch: error: Batch job submission failed: Socket timed out")
        with patch.object(slurm_executor, "_slurm_run", side_effect=failure):
            response = slurm_executor.Slurm_Submit(self.root, self.request, self.settings)
        self.assertEqual(response["state"], "UNKNOWN")
        self.assertFalse(response["submission_refused"])

    def test_executor_confirmed_terminal_with_late_usage_survives_cleanup(self):
        self._executor_submit()
        (self.job_dir / "result/console.log").write_text("complete log\n")
        response = self._executor_completed(tres="cpu=3,gres/gpu=1")
        self.assertEqual(response["type"], "done")
        self.assertIsNone(response["usage"])
        report = io.BytesIO()
        slurm_executor.Executor_SendReport(self.root, "wf", "task-0", report)
        self.assertGreater(len(report.getvalue()), 0)
        slurm_executor.Executor_Cleanup(self.root, "wf", "task-0")
        self.assertFalse((self.job_dir / "result").exists())
        self.assertNotIn("env", json.loads((self.job_dir / "task.json").read_text()))
        self.assertEqual(self._executor_completed()["usage"]["memory_mib"], 2048)

    def test_executor_cancel_before_allocation_reports_zero_usage(self):
        self._executor_submit()
        accounting = ("123|CANCELLED|0:0|0|0||None|Unknown|"
                      "2026-12-10T10:01:27|example-gpu|workflow=wf task=task-0")
        with patch.object(slurm_executor, "_slurm_run", side_effect=["", accounting]):
            response = slurm_executor.Slurm_Query(self.root, self.request)
        self.assertEqual(response["usage"]["gpus"], {})
        self.assertEqual(response["usage"]["elapsed_seconds"], 0)
        self.assertEqual(response["usage"]["memory_mib"], 0)

    def test_executor_source_report_and_console_roundtrip(self):
        # Stage another workflow to test independent SSH tar endpoints.
        archive_data = io.BytesIO()
        with tarfile.open(fileobj=archive_data, mode="w") as archive:
            source = b"print('hello')\n"
            entry = tarfile.TarInfo("run.py")
            entry.size = len(source)
            archive.addfile(entry, io.BytesIO(source))
            link = tarfile.TarInfo("optional-data")
            link.type = tarfile.SYMTYPE
            link.linkname = "/example/unmounted-data"
            archive.addfile(link)
        archive_data.seek(0)
        slurm_executor.Executor_ReceiveSource(self.root, "repository", "wf2", archive_data)
        self.assertTrue((self.root / "source/wf2/optional-data").is_symlink())
        self.assertEqual(os.readlink(self.root / "source/wf2/optional-data"), "/example/unmounted-data")
        self._executor_submit()
        result = self.job_dir / "result"
        (result / "console.log").write_bytes(b"abcdef")
        (result / "scratch").mkdir()
        (result / "scratch/artifact.tmp").write_text("temporary")
        with self.assertRaises(ValueError):
            slurm_executor.Executor_Cleanup(self.root, "wf", "task-0")
        with self.assertRaises(ValueError):
            slurm_executor.Executor_CleanupSource(self.root, "wf")
        response = slurm_executor.Executor_Console(self.root, {**self.request, "offset": 2})
        self.assertEqual(base64.b64decode(response["data"]), b"cdef")
        self.assertEqual(response["end_offset"], 6)
        self._executor_completed()
        report = io.BytesIO()
        slurm_executor.Executor_SendReport(self.root, "wf", "task-0", report)
        report.seek(0)
        staging = self.root / "unpacked"
        staging.mkdir()
        Archive_Extract(report, staging)
        self.assertEqual((staging / "123/console.log").read_bytes(), b"abcdef")
        self.assertFalse((staging / "123/scratch").exists())
        slurm_executor.Executor_Cleanup(self.root, "wf", "task-0")
        slurm_executor.Executor_CleanupSource(self.root, "wf")
        self.assertFalse(self.source.exists())
        self.assertTrue((self.job_dir / "job.json").exists())

    def test_executor_cli_batch_worker_roundtrip(self):
        # The fake Slurm client runs the real batch/worker subprocess. All
        # commands are explicitly taken from this test's temporary bin dir.
        binary_dir = self.root / "tools"
        binary_dir.mkdir()
        helper = binary_dir / "fake.py"
        helper.write_text(
            'import os, sys, subprocess\nfrom pathlib import Path\n'
            'name, *args = sys.argv[1:]\n'
            'if name == "sbatch":\n'
            '    batch = next(i for i, arg in enumerate(args) if arg.endswith("batch_job.sh"))\n'
            '    output = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--output="))\n'
            '    cwd = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--chdir="))\n'
            '    env = dict(os.environ, SLURM_JOB_ID="123")\n'
            '    with open(output, "wb") as stream:\n'
            '        result = subprocess.run(["sh", *args[batch:]], cwd=cwd, env=env, stdout=stream, stderr=stream)\n'
            '    Path(__file__).with_name("status").write_text(str(result.returncode))\n'
            '    print("123;example")\n'
            'elif name == "sacct":\n'
            '    code = int(Path(__file__).with_name("status").read_text())\n'
            '    state = "COMPLETED" if code == 0 else "FAILED"\n'
            '    print(f"123|{state}|{code}:0|2|2|cpu=2,mem=1G|example|"\n'
            '          "2026-12-10T10:00:00|2026-12-10T10:00:02|cpu|workflow=wf2 task=task-0|wf2-task-0")\n',
            encoding="utf-8",
        )
        for name in ("sbatch", "squeue", "sacct"):
            command = binary_dir / name
            command.write_text("#!/bin/sh\nexec " + shlex.join([sys.executable, str(helper), name]) + ' "$@"\n')
            command.chmod(0o700)
        config = self.root / "executor.toml"
        config.write_text(
            f'pool="example"\nexecutor_root={json.dumps(str(self.root))}\n'
            f'base_python_path={json.dumps(sys.executable)}\nslurm_bin_dir={json.dumps(str(binary_dir))}\n'
            '[partitions.cpu]\nci=true\ngpus=0\n'
        )
        launcher = [sys.executable, slurm_executor.__file__, "--config", str(config)]
        archive_data = io.BytesIO()
        code = (
            'import json, os\nfrom pathlib import Path\n'
            'result = Path(os.environ["CI_JOB_RESULT_DIR"])\n'
            'value = json.loads((result / "input.json").read_text())["value"]\n'
            '(result / "answer.txt").write_text(str(value * 2))\n'
            'print("worker executed")\n'
        ).encode()
        with tarfile.open(fileobj=archive_data, mode="w") as archive:
            member = tarfile.TarInfo("run.py")
            member.size = len(code)
            archive.addfile(member, io.BytesIO(code))
        subprocess.run([*launcher, "receive-source", "repository", "wf2"],
                       input=archive_data.getvalue(), check=True, timeout=10)

        def _executor_rpc(request):
            return json.loads(subprocess.run([*launcher, "rpc"], input=json.dumps(request).encode(),
                                             stdout=subprocess.PIPE, check=True, timeout=10).stdout)

        request = {"type": "task", "workflow_id": "wf2", "task_id": "task-0",
                   "source": "compute", "python_path": sys.executable, "command": ["python", "run.py"],
                   "resources": {"cpus": 2, "gpus": 0, "memory": "1G", "minutes": 5, "partition": "cpu"},
                   "task_inputs": {"input.json": {"value": 21}}}
        submitted = _executor_rpc(request)
        self.assertEqual(submitted["job_id"], 123, submitted)
        terminal = _executor_rpc({"type": "query_task", "workflow_id": "wf2", "task_id": "task-0"})
        self.assertEqual(terminal["exit_code"], "0:0")
        self.assertEqual(terminal["usage"]["memory_mib"], 1024)
        report = subprocess.run([*launcher, "send-report", "wf2", "task-0"],
                                stdout=subprocess.PIPE, check=True, timeout=10).stdout
        staging = self.root / "received-report"
        staging.mkdir()
        Archive_Extract(io.BytesIO(report), staging)
        self.assertEqual((staging / "123/answer.txt").read_text(), "42")
        self.assertIn("worker executed", (staging / "123/console.log").read_text())
        subprocess.run([*launcher, "cleanup", "wf2", "task-0"], check=True, timeout=10)
        subprocess.run([*launcher, "cleanup-source", "wf2"], check=True, timeout=10)
        self.assertFalse((self.root / "source/wf2").exists())


class ArchiveTransfer_Tests(unittest.TestCase):
    def test_archive_preserves_link_without_using_link_as_parent(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staging = root / "staging"
            staging.mkdir()
            external = root / "other"
            external.mkdir()
            packet = io.BytesIO()
            with tarfile.open(fileobj=packet, mode="w") as archive:
                link = tarfile.TarInfo("data")
                link.type = tarfile.SYMTYPE
                link.linkname = str(external)
                archive.addfile(link)
                content = b"fixture"
                file = tarfile.TarInfo("data/input")
                file.size = len(content)
                archive.addfile(file, io.BytesIO(content))
            packet.seek(0)
            with self.assertRaises(ValueError):
                Archive_Extract(packet, staging)
            self.assertTrue((staging / "data").is_symlink())
            self.assertFalse((external / "input").exists())


if __name__ == "__main__":
    unittest.main()
