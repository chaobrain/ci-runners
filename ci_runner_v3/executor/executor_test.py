#!/usr/bin/env python3
"""Local tests of the executor/worker contracts, without connecting to a cluster."""

import asyncio
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import executor
import job_worker


class ExecutorTests(unittest.TestCase):
    def config(self, root):
        return executor.ExecutorConfig(
            executor_name="node", executor_root_dir=root,
            base_python_path=Path(sys.executable), slurm_cpu_to_os_cpu={0: [0, 8], 1: 2},
            slurm_gpu_to_cuda_device={0: 1, 1: 0}, local_resource_groups={},
        )

    def test_resource_mapping(self):
        config = self.config(Path("/tmp/ci"))
        self.assertEqual(executor.resolve_local_job_resources(
            {"cpu_ids": [0, 1], "gpu_ids": [0], "memory": 64}, config,
        ), {"os_cpu_ids": [0, 8, 2], "cuda_device_ids": [1], "memory_limit": 64})

    def test_cleanup_only_after_every_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            device = executor.Executor(self.config(root))
            device.paths.ci_task_root.mkdir()
            device.paths.shared_venv_dir.mkdir()
            device.paths.pip_lock_path.touch()
            for workflow_id in ("one", "two"):
                device.device_workflows_by_id[workflow_id] = executor.DeviceWorkflow(
                    workflow_id, [], device.paths.device_workflow_result_root / workflow_id,
                )
            device.device_workflows_by_id["one"].device_report_uploaded = True
            device.clear_ci_task_if_all_workflows_finished()
            self.assertTrue(device.paths.shared_venv_dir.is_dir())
            device.device_workflows_by_id["two"].device_report_uploaded = True
            device.clear_ci_task_if_all_workflows_finished()
            self.assertEqual(list(device.paths.ci_task_root.iterdir()), [])
            self.assertTrue(device.paths.pip_lock_path.is_file())

    def test_report_transfer_keeps_progress_running(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            report_dir = device.paths.device_workflow_result_root / "one"
            workflow = executor.DeviceWorkflow("repo", [], report_dir)
            device.device_workflows_by_id["one"] = workflow
            device.device_workflows_by_id["two"] = executor.DeviceWorkflow("other", [7], root / "other")
            device.executor_jobs_by_slurm_id[7] = executor.JobState(
                7, "two", "job", "other", [], {}, {}, {}, latest_pytest_progress={"passed": 1},
            )
            transfer_started = asyncio.Event()
            progress_sent = asyncio.Event()

            async def send(message):
                if message["type"] == "report_ready":
                    self.assertEqual(message["workflow_id"], "one")
                    transfer_started.set()
                elif message["type"] == "progress":
                    self.assertEqual(message["jobs"][0]["job_id"], 7)
                    progress_sent.set()

            device.send_to_submitter = send
            with patch.object(executor, "PROGRESS_INTERVAL", 0.01):
                report_task = asyncio.create_task(device.finish_device_workflow("one"))
                progress_task = asyncio.create_task(device.report_executor_progress())
                try:
                    await asyncio.wait_for(transfer_started.wait(), 1)
                    await asyncio.wait_for(progress_sent.wait(), 1)
                    self.assertFalse(report_task.done())
                    self.assertFalse(workflow.device_report_uploaded)
                finally:
                    device.report_requests["one"].set_result(None)
                    await report_task
                    progress_task.cancel()
                    await asyncio.gather(progress_task, return_exceptions=True)
            self.assertTrue(workflow.device_report_uploaded)
            self.assertTrue(device.paths.ci_task_root.is_dir())

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_failed_report_ack_preserves_local_data(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            workflow = executor.DeviceWorkflow("repo", [], device.paths.device_workflow_result_root / "one")
            device.device_workflows_by_id["one"] = workflow

            async def send(message):
                self.assertEqual(message, {"type": "report_ready", "workflow_id": "one"})
                device.report_requests["one"].set_result("copy failed")

            device.send_to_submitter = send
            await device.finish_device_workflow("one")
            self.assertFalse(workflow.device_report_uploaded)
            self.assertTrue(workflow.device_workflow_result_dir.is_dir())

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_controller_pipe_and_tar_transfer(self):
        async def exercise(root):
            config_path = root / "executor.toml"
            config_path.write_text(f'executor_name="node"\nexecutor_root_dir={json.dumps(str(root))}\n'
                                   f'base_python_path={json.dumps(sys.executable)}\n'
                                   f'[slurm_cpu_to_os_cpu]\n"0"={min(os.sched_getaffinity(0))}\n'
                                   '[slurm_gpu_to_cuda_device]\n')
            program = [sys.executable, executor.__file__, "--config", str(config_path)]
            environment = WorkerTests().worker_environment(root)
            process = await asyncio.create_subprocess_exec(
                *program, "serve", stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                env=environment,
            )

            async def read():
                line = await asyncio.wait_for(process.stdout.readline(), 20)
                self.assertTrue(line, "Executor closed its controller channel")
                return json.loads(line)

            async def send(message):
                process.stdin.write((json.dumps(message) + "\n").encode())
                await process.stdin.drain()

            try:
                self.assertEqual(await read(), {"type": "ready", "executor_name": "node"})
                await send({
                    "type": "task", "job_id": 12, "workflow_id": "wf", "repository": "repo",
                    "task_id": "smoke", "command": ["python", "case.py"], "env": {}, "task_inputs": {},
                    "allocation": {"cpu_ids": [0], "gpu_ids": [], "memory": 128},
                })
                self.assertEqual(await read(), {"type": "source_request", "workflow_id": "wf", "repository": "repo"})
                archive_buffer = io.BytesIO()
                source = b"print('controller-pushed checkout')\n"
                with tarfile.open(fileobj=archive_buffer, mode="w") as archive:
                    member = tarfile.TarInfo("case.py")
                    member.size = len(source)
                    archive.addfile(member, io.BytesIO(source))
                transfer = subprocess.run([*program, "receive-source", "repo"], input=archive_buffer.getvalue(),
                                          capture_output=True, check=True)
                self.assertEqual(transfer.stdout, b"")
                await send({"type": "source_ready", "workflow_id": "wf", "repository": "repo", "error": None})
                message = await read()
                while message["type"] != "done":
                    self.assertEqual(message["type"], "progress")
                    message = await read()
                self.assertEqual(message, {"type": "done", "job_id": 12, "exit_code": 0})
                await send({"type": "finish", "workflow_id": "wf"})
                self.assertEqual(await read(), {"type": "report_ready", "workflow_id": "wf"})
                report = subprocess.run([*program, "send-report", "wf"], capture_output=True, check=True)
                with tarfile.open(fileobj=io.BytesIO(report.stdout), mode="r:") as archive:
                    self.assertEqual(archive.extractfile("12/console.log").read(), b"controller-pushed checkout\n")
                    self.assertFalse(any(name.startswith("12/scratch") for name in archive.getnames()))
                self.assertTrue((root / "ci_task/.venv").is_dir())
                await send({"type": "report_received", "workflow_id": "wf", "error": None})
                for _ in range(100):
                    if not list((root / "ci_task").iterdir()):
                        break
                    await asyncio.sleep(0.05)
                self.assertEqual(list((root / "ci_task").iterdir()), [])
                self.assertTrue((root / "pip.lock").is_file())
            finally:
                process.stdin.close()
                await asyncio.wait_for(process.wait(), 15)
            self.assertEqual(process.returncode, 0)

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))


class WorkerTests(unittest.TestCase):
    def test_subtest_failure_and_native_session_counts(self):
        progress = job_worker.PytestProgress()
        for outcome in ("passed", "failed", "passed"):
            progress.record_event(dict(type="report", session_id="legacy", nodeid="case", when="call", outcome=outcome))
        progress.record_event(dict(type="report", session_id="legacy", nodeid="case", when="teardown", outcome="passed"))
        self.assertEqual((progress.passed, progress.failed), (1, 1))
        progress.record_event(dict(type="sessionstart", session_id="native"))
        progress.record_event(dict(type="report", session_id="native", nodeid="case", when="call", outcome="failed",
                                   summary_category="failed", count_towards_summary=True))
        progress.record_event(dict(type="sessionfinish", session_id="native", counts=dict(passed=2, failed=2, skipped=1)))
        self.assertEqual((progress.passed, progress.failed, progress.skipped), (3, 3, 1))

    def test_pytest_completion_counts(self):
        def event(node, phase, result):
            return json.dumps({"session_id": "a", "type": "report", "nodeid": node,
                               "when": phase, "outcome": result}).encode() + b"\n"

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pytest-events.jsonl"
            path.write_bytes(event("passed", "call", "passed") + event("passed", "teardown", "passed") +
                             event("failed", "call", "failed") + event("failed", "teardown", "passed") +
                             event("skipped", "setup", "skipped") + event("skipped", "teardown", "passed")[:-1])
            progress = job_worker.PytestProgress()
            offset = job_worker.read_job_pytest_events(path, 0, progress)
            self.assertEqual((progress.passed, progress.failed, progress.skipped), (1, 1, 0))
            with path.open("ab") as stream:
                stream.write(b"\n")
            job_worker.read_job_pytest_events(path, offset, progress)
            self.assertEqual((progress.passed, progress.failed, progress.skipped), (1, 1, 1))
            self.assertEqual(progress.last_failed, "failed")

    def job_spec(self, root, command):
        return {
            "slurm_job_id": 1, "workflow_id": "workflow", "repository_source_dir": str(root),
            "job_result_dir": str(root / "job"), "shared_venv_python": str(root / "venv/bin/python"),
            "pip_lock_path": str(root / "pip.lock"), "task_command": command,
            "task_environment": {}, "task_inputs": {"temp/input.json": [1]},
            "local_job_resources": {"os_cpu_ids": [min(os.sched_getaffinity(0))],
                                    "cuda_device_ids": [], "memory_limit": 128},
        }

    def worker_environment(self, root):
        fake_bin = root / "bin"
        fake_bin.mkdir()
        systemd_run = fake_bin / "systemd-run"
        systemd_run.write_text('#!/bin/sh\nwhile [ "$1" != taskset ]; do shift; done\nexec "$@"\n')
        systemd_run.chmod(0o755)
        systemctl = fake_bin / "systemctl"
        systemctl.write_text('#!/bin/sh\nexit 0\n')
        systemctl.chmod(0o755)
        return {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"]}

    def test_worker_json_round_trip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            command = [sys.executable, "-c", """
import json, os, pathlib
assert os.environ['CUDA_VISIBLE_DEVICES'] == ''
assert os.environ['CUDA_DEVICE_ORDER'] == 'PCI_BUS_ID'
assert pathlib.Path(os.environ['RUNNER_TEMP'], 'input.json').exists()
pathlib.Path(os.environ['CI_PYTEST_EVENT_FILE']).write_text(json.dumps({
    'session_id': 'a', 'type': 'report', 'nodeid': 'test', 'when': 'teardown', 'outcome': 'passed',
}) + '\\n')
print('job output')
"""]
            process = subprocess.run(
                [sys.executable, job_worker.__file__], input=json.dumps(self.job_spec(root, command)),
                text=True, capture_output=True, env=self.worker_environment(root), check=True,
            )
            messages = [json.loads(line) for line in process.stdout.splitlines()]
            self.assertEqual(messages[-2]["progress"]["passed"], 1)
            self.assertEqual(messages[-1], {"type": "done", "exit_code": 0})
            self.assertEqual((root / "job/console.log").read_text(), "job output\n")

    def test_worker_cancellation_stops_command(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            command = [sys.executable, "-c", "import os,pathlib,time; pathlib.Path('test.pid').write_text(str(os.getpid())); time.sleep(30)"]
            with subprocess.Popen([sys.executable, job_worker.__file__], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True, env=self.worker_environment(root)) as process:
                process.stdin.write(json.dumps(self.job_spec(root, command)))
                process.stdin.close()
                try:
                    deadline = time.monotonic() + 5
                    while not (root / "test.pid").is_file() and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertTrue((root / "test.pid").is_file())
                finally:
                    process.terminate()
                    process.wait(timeout=10)
                messages = [json.loads(line) for line in process.stdout]
                self.assertEqual(messages[-1], {"type": "done", "exit_code": 143})
                with self.assertRaises(ProcessLookupError):
                    os.kill(int((root / "test.pid").read_text()), 0)


if __name__ == "__main__":
    unittest.main()
