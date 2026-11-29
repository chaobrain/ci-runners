#!/usr/bin/env python3
"""Local tests of the executor/worker contracts, without connecting to a cluster."""

import asyncio
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import executor
import job_worker


def create_venv_files(directory):
    """A minimal on-disk venv for testing initialization and failure handling."""
    (directory / "bin").mkdir(parents=True)
    (directory / "bin/python").touch()
    (directory / "bin/python").chmod(0o755)
    (directory / "pyvenv.cfg").touch()


def assigned_job(job_id, workflow_id, repository, command=None):
    return {
        "type": "task", "job_id": job_id, "workflow_id": workflow_id,
        "repository": repository, "task_id": f"test-{job_id}",
        "command": command or ["python", "case.py"], "env": {}, "task_inputs": {},
        "allocation": {"cpu_ids": [0], "gpu_ids": [], "memory": 128},
    }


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

    def test_repository_environment_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = executor.ExecutorPaths.from_config(self.config(root))
            for repository in ("braincell", "brainspike"):
                environment = paths.repository_environment(repository)
                expected = root / "ci_task/envs" / repository
                self.assertEqual(environment.venv_dir, expected / ".venv")
                self.assertEqual(environment.venv_python, expected / ".venv/bin/python")
                self.assertEqual(environment.pip_lock_path, expected / "pip.lock")
                self.assertEqual(environment.ready_marker, expected / ".venv-ready")
                self.assertEqual(environment, paths.repository_environment(repository))
            self.assertFalse(paths.repository_env_root.exists())
            for name in ("", ".", "..", "../other", "owner/repo", "/repo"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    paths.repository_environment(name)

    def test_failed_creation_retries_only_the_unready_repository(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            braincell = device.paths.repository_environment("braincell")
            brainspike = device.paths.repository_environment("brainspike")
            device.launch_job_worker = AsyncMock()
            messages = []
            creation_attempts = []

            async def prepare_source(job):
                job.repository_source_dir = device.paths.repository_source_root / job.repository_name

            async def send(message):
                messages.append((message, braincell.ready_marker.exists()))

            def create(command, **kwargs):
                self.assertEqual(command[:3], [sys.executable, "-m", "venv"])
                self.assertTrue(kwargs["check"])
                directory = Path(command[3])
                # Retrying a partial creation must not preserve its old files.
                self.assertFalse(directory.exists())
                create_venv_files(directory)
                creation_attempts.append(directory)
                if len(creation_attempts) == 1:
                    (directory / "partial").touch()
                    # bin/python and pyvenv.cfg can already exist when venv fails.
                    raise subprocess.CalledProcessError(1, command)
                if directory == brainspike.venv_dir:
                    (directory / "bs-dependency").touch()

            device.ensure_local_repository_source = prepare_source
            device.send_to_submitter = send
            for job_id, repository in ((1, "braincell"), (2, "brainspike"),
                                       (3, "braincell"), (4, "braincell"), (5, "brainspike")):
                assignment = assigned_job(job_id, repository, repository)
                if job_id == 4:
                    assignment["allocation"]["gpu_ids"] = [0]
                    assignment["env"]["CI_DEVICE"] = "cuda"
                device.accept_assigned_job(assignment)

            with patch.object(executor.subprocess, "run", side_effect=create):
                task = asyncio.create_task(device.prepare_queued_jobs())
                try:
                    await asyncio.wait_for(device.pending_job_queue.join(), 5)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

            self.assertEqual(messages, [
                ({"type": "done", "job_id": 1, "exit_code": 1,
                  "failure_kind": "infrastructure"}, False),
            ])
            self.assertEqual(creation_attempts, [
                braincell.venv_dir, brainspike.venv_dir, braincell.venv_dir,
            ])
            self.assertFalse((braincell.venv_dir / "partial").exists())
            self.assertTrue((brainspike.venv_dir / "bs-dependency").is_file())
            self.assertTrue(braincell.ready_marker.is_file())
            self.assertTrue(brainspike.ready_marker.is_file())
            launched = [call.args for call in device.launch_job_worker.await_args_list]
            self.assertEqual([job.slurm_job_id for job, _ in launched], [2, 3, 4, 5])
            for job, spec in launched:
                paths = braincell if job.repository_name == "braincell" else brainspike
                self.assertEqual(spec["shared_venv_python"], str(paths.venv_python))
                self.assertEqual(spec["pip_lock_path"], str(paths.pip_lock_path))
                self.assertEqual(spec["local_job_resources"]["cuda_device_ids"],
                                 [1] if job.slurm_job_id == 4 else [])

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_incomplete_venv_is_not_marked_ready(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory))
            paths = executor.ExecutorPaths.from_config(config).repository_environment("repo")
            with patch.object(executor.subprocess, "run"):
                with self.assertRaisesRegex(RuntimeError, "virtual environment was not created"):
                    executor.ensure_shared_venv(config, paths)
            self.assertFalse(paths.ready_marker.exists())

    def test_ready_repository_environment_is_not_rebuilt_if_damaged(self):
        for damaged in ("bin/python", "not executable", "pyvenv.cfg", "pip.lock", ".venv"):
            with self.subTest(damaged=damaged), tempfile.TemporaryDirectory() as directory:
                config = self.config(Path(directory))
                paths = executor.ExecutorPaths.from_config(config).repository_environment("repo")
                create_venv_files(paths.venv_dir)
                paths.pip_lock_path.touch()
                paths.ready_marker.touch()
                if damaged == ".venv":
                    shutil.rmtree(paths.venv_dir)
                elif damaged == "not executable":
                    paths.venv_python.chmod(0o644)
                elif damaged == "pip.lock":
                    paths.pip_lock_path.unlink()
                else:
                    (paths.venv_dir / damaged).unlink()
                with patch.object(executor.subprocess, "run") as create:
                    with self.assertRaisesRegex(RuntimeError, "Ready repository environment is incomplete"):
                        executor.ensure_shared_venv(config, paths)
                create.assert_not_called()
                self.assertTrue(paths.ready_marker.is_file())
                if damaged == "pip.lock":
                    self.assertFalse(paths.pip_lock_path.exists())

    def test_cleanup_only_after_every_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            device = executor.Executor(self.config(root))
            device.paths.ci_task_root.mkdir()
            environments = []
            device.paths.controller_pip_lock_path.touch()
            for workflow_id, repository in (("one", "braincell"), ("two", "brainspike")):
                paths = device.paths.repository_environment(repository)
                create_venv_files(paths.venv_dir)
                paths.pip_lock_path.touch()
                paths.ready_marker.touch()
                environments.append(paths)
                device.device_workflows_by_id[workflow_id] = executor.DeviceWorkflow(
                    repository, [], device.paths.device_workflow_result_root / workflow_id,
                )
            device.device_workflows_by_id["one"].device_report_uploaded = True
            device.clear_ci_task_if_all_workflows_finished()
            for paths in environments:
                self.assertTrue(paths.venv_dir.is_dir())
                self.assertTrue(paths.pip_lock_path.is_file())
                self.assertTrue(paths.ready_marker.is_file())
            device.device_workflows_by_id["two"].device_report_uploaded = True
            device.clear_ci_task_if_all_workflows_finished()
            self.assertEqual(list(device.paths.ci_task_root.iterdir()), [])
            self.assertTrue(device.paths.controller_pip_lock_path.is_file())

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
            device.device_workflows_by_id["two"] = executor.DeviceWorkflow(
                "other", [], device.paths.device_workflow_result_root / "two", device_report_uploaded=True,
            )
            environments = [device.paths.repository_environment(name) for name in ("repo", "other")]
            for paths in environments:
                create_venv_files(paths.venv_dir)
                paths.pip_lock_path.touch()
                paths.ready_marker.touch()

            async def send(message):
                self.assertEqual(message, {"type": "report_ready", "workflow_id": "one"})
                device.report_requests["one"].set_result("copy failed")

            device.send_to_submitter = send
            await device.finish_device_workflow("one")
            self.assertFalse(workflow.device_report_uploaded)
            self.assertTrue(workflow.device_workflow_result_dir.is_dir())
            for paths in environments:
                self.assertTrue(paths.venv_dir.is_dir())
                self.assertTrue(paths.pip_lock_path.is_file())
                self.assertTrue(paths.ready_marker.is_file())

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_controller_pipe_and_tar_transfer(self):
        async def exercise(root):
            ci_task_root = root / "ci_task"
            env_root = ci_task_root / "envs"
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

            async def expect(message_type, **fields):
                async with asyncio.timeout(30):
                    message = await read()
                    while message["type"] == "progress":
                        message = await read()
                    self.assertEqual(message, {"type": message_type, **fields})

            async def wait_until(condition, description):
                deadline = time.monotonic() + 15
                while not condition() and time.monotonic() < deadline:
                    await asyncio.sleep(0.05)
                self.assertTrue(condition(), description)

            async def submit(job_id, workflow_id, repository, mode):
                await send(assigned_job(job_id, workflow_id, repository,
                                        ["python", "case.py", mode, repository]))

            async def push_source(workflow_id, repository, version):
                await expect("source_request", workflow_id=workflow_id, repository=repository)
                # The fixture writes a tiny module to the actual venv's
                # site-packages instead of fetching any dependencies. One job
                # holds its install lock while jobs from both repos try theirs.
                source = f"source_version = {version!r}\n".encode() + b"""
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import sys
import sysconfig
import time

mode, repository = sys.argv[1:]
job_temp = Path(os.environ["RUNNER_TEMP"])
with Path(os.environ["CI_PIP_LOCK"]).open("r+") as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        acquired = True
    except BlockingIOError:
        acquired = False
    if mode in ("hold", "install"):
        assert acquired, "repository's install lock must be available"
        path = Path(sysconfig.get_path("purelib")) / f"ci_venv_fixture_{repository}.py"
        path.write_text("fixture = True\\n")
    if mode == "hold":
        (job_temp / "lock-held").touch()
        deadline = time.monotonic() + 60
        while not (job_temp / "release-lock").is_file():
            if time.monotonic() >= deadline:
                raise TimeoutError("fixture lock was not released")
            time.sleep(0.05)

(Path(os.environ["CI_TASK_TMP"]) / "scratch-only").touch()
print(json.dumps({
    "source": source_version,
    "prefix": sys.prefix,
    "virtual_env": os.environ["VIRTUAL_ENV"],
    "path_head": os.environ["PATH"].split(os.pathsep)[0],
    "pip_lock": os.environ["CI_PIP_LOCK"],
    "acquired": acquired,
    "packages": [name for name in ("braincell", "brainspike")
                 if importlib.util.find_spec(f"ci_venv_fixture_{name}") is not None],
}))
"""
                archive_buffer = io.BytesIO()
                with tarfile.open(fileobj=archive_buffer, mode="w") as archive:
                    member = tarfile.TarInfo("case.py")
                    member.size = len(source)
                    archive.addfile(member, io.BytesIO(source))
                transfer = subprocess.run([*program, "receive-source", repository],
                                          input=archive_buffer.getvalue(), capture_output=True, check=True)
                self.assertEqual(transfer.stdout, b"")
                await send({"type": "source_ready", "workflow_id": workflow_id,
                            "repository": repository, "error": None})

            logs = {}

            async def completed(job_id, repository, version, *, acquired, packages):
                await expect("done", job_id=job_id, exit_code=0)
                logs[job_id] = (ci_task_root / str(job_id) / "console.log").read_bytes()
                venv = env_root / repository / ".venv"
                self.assertEqual(json.loads(logs[job_id]), {
                    "source": version, "prefix": str(venv), "virtual_env": str(venv),
                    "path_head": str(venv / "bin"),
                    "pip_lock": str(venv.parent / "pip.lock"),
                    "acquired": acquired, "packages": packages,
                })

            async def finish(workflow_id, job_ids):
                await send({"type": "finish", "workflow_id": workflow_id})
                await expect("report_ready", workflow_id=workflow_id)
                report = subprocess.run([*program, "send-report", workflow_id],
                                        capture_output=True, check=True)
                with tarfile.open(fileobj=io.BytesIO(report.stdout), mode="r:") as archive:
                    expected_jobs = {str(job_id) for job_id in job_ids}
                    for job_id in job_ids:
                        self.assertEqual(archive.extractfile(f"{job_id}/console.log").read(), logs[job_id])
                    self.assertTrue(all(Path(name).parts[0] in expected_jobs
                                        for name in archive.getnames()))
                    self.assertFalse(any(len(Path(name).parts) > 1 and Path(name).parts[1] == "scratch"
                                         for name in archive.getnames()))
                await send({"type": "report_received", "workflow_id": workflow_id, "error": None})

            def assert_environments(*repositories):
                self.assertEqual({path.name for path in env_root.iterdir()}, set(repositories))
                for repository in repositories:
                    directory = env_root / repository
                    self.assertTrue((directory / ".venv/bin/python").is_file())
                    self.assertTrue((directory / "pip.lock").is_file())
                    self.assertTrue((directory / ".venv-ready").is_file())

            def task_data_cleared():
                try:
                    return not list(ci_task_root.iterdir())
                except FileNotFoundError:
                    return False

            release_lock = ci_task_root / "12/temp/release-lock"
            try:
                await expect("ready", executor_name="node")
                controller_lock = root / "pip.lock"
                control_lock_inode = controller_lock.stat().st_ino
                self.assertFalse(env_root.exists())
                # Upgrading does not reuse or migrate the former device venv.
                create_venv_files(ci_task_root / ".venv")

                await submit(12, "bc-one", "braincell", "hold")
                await push_source("bc-one", "braincell", "bc-v1")
                await wait_until((release_lock.parent / "lock-held").is_file, "BC job did not acquire its lock")
                assert_environments("braincell")

                await submit(13, "bc-one", "braincell", "probe")
                await completed(13, "braincell", "bc-v1", acquired=False, packages=["braincell"])

                # This install must complete while BC's first job holds its
                # lock. Neither the interpreter nor the pip lock is shared.
                await submit(21, "bs-one", "brainspike", "install")
                await push_source("bs-one", "brainspike", "bs-v1")
                await completed(21, "brainspike", "bs-v1", acquired=True, packages=["brainspike"])
                await submit(22, "bs-one", "brainspike", "probe")
                await completed(22, "brainspike", "bs-v1", acquired=True, packages=["brainspike"])
                assert_environments("braincell", "brainspike")
                await finish("bs-one", [21, 22])

                # Same-repository workflows are serial, but another repo is
                # still running. Refresh BS source and reuse its installed module.
                await submit(23, "bs-two", "brainspike", "probe")
                await push_source("bs-two", "brainspike", "bs-v2")
                await completed(23, "brainspike", "bs-v2", acquired=True, packages=["brainspike"])
                assert_environments("braincell", "brainspike")

                release_lock.touch()
                await completed(12, "braincell", "bc-v1", acquired=True, packages=["braincell"])
                await finish("bc-one", [12, 13])
                assert_environments("braincell", "brainspike")
                await finish("bs-two", [23])
                await wait_until(task_data_cleared, "all reported workflows must release task environments")
                self.assertEqual(controller_lock.stat().st_ino, control_lock_inode)

                # After the device is idle a fresh batch must install into a
                # new environment; the former repo module cannot be reused.
                await submit(31, "bc-next", "braincell", "probe")
                await push_source("bc-next", "braincell", "bc-v2")
                await completed(31, "braincell", "bc-v2", acquired=True, packages=[])
                assert_environments("braincell")
                await finish("bc-next", [31])
                await wait_until(task_data_cleared, "new batch did not release task environments")
                self.assertEqual(controller_lock.stat().st_ino, control_lock_inode)
            finally:
                if release_lock.parent.is_dir():
                    release_lock.touch()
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
