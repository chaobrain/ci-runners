"""Exercise GPU-isolated executor paths without sudo, GPUs or a controller."""
import asyncio
import io
import json
import os
from pathlib import Path
import sys
import tarfile
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, call, patch

import executor


class _Executor_IsolationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.settings = dict(executor_name="node", executor_root_dir=temp.name, base_python_path=sys.executable,
                             slurm_cpu_to_os_cpu={"0": 0}, slurm_gpu_to_cuda_device={"0": 1, "1": [0]})
        self.ci = dict(linux_user="ci", uid=os.geteuid() + 1, gid=123, groups=[])
        self.user = dict(linux_user="user", uid=os.geteuid() + 2, gid=124)
        self.uuids = [f"GPU-11111111-1111-1111-1111-{index:012d}" for index in (1, 2)]
        self.device = executor.Executor(executor.Executor_ParseConfig(dict(self.settings, gpu_isolation=True)))
        self.device.send_to_submitter = AsyncMock()

        def _fixture_verify(user, *, ci=False):
            self.assertEqual(ci, user == self.ci)
            return SimpleNamespace(pw_uid=user["uid"])

        verify = patch.object(executor, "Identity_Verify", side_effect=_fixture_verify)
        verify.start()
        self.addCleanup(verify.stop)

    def _job_assign(self, job_id=1, *, compute=False, gpu_ids=()):
        message = {"job_id": job_id, "workflow_id": "cs" if compute else "ci", "repository": "repo",
                   "task_id": f"test-{job_id}", "command": ["python", "case.py"], "env": {},
                   "allocation": {"cpu_ids": [0], "gpu_ids": list(gpu_ids), "memory": 64},
                   "identity": self.user, "gpu_isolation": False}
        if compute:
            message.update(source="compute", python_path=sys.executable, deadline_epoch=time.time() + 60)
        self.device.accept_assigned_job(message)
        return self.device.executor_jobs_by_slurm_id[job_id]

    def _gpu_probe(self):
        response = json.dumps({"identity": self.ci, "uuids": self.uuids}).encode()
        with patch.object(executor, "Launcher_Request", return_value=response):
            self.device._gpu_probe()

    async def test_node_policy(self):
        config = executor.Executor_ParseConfig(self.settings)
        self.assertFalse(config.gpu_isolation)
        for invalid in ({"gpu_isolation": 1}, {"compute_mode": "shared_direct"}, {"gpu_occupancy_monitor": False},
                        {"slurm_gpu_to_cuda_device": {"0": 1, "00": 0}}):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "gpu_isolation"):
                executor.Executor_ParseConfig(dict(self.settings, gpu_isolation=True) | invalid)
        with patch.object(executor, "GPU_POLICY_PATH", self.root), self.assertRaisesRegex(ValueError, "gpu_isolation"):
            await executor.Executor(config).run_executor()

    async def test_probe_before_ready(self):
        device = self.device
        device.open_controller_channel = AsyncMock()
        device.controller_input_transport = Mock()
        device.receive_submitter_messages = AsyncMock()
        device.report_gpu_occupancy = AsyncMock()
        with self.assertRaisesRegex(ValueError, "probe"):
            self._job_assign()
        for mapping, inventory in (({0: 2}, self.uuids), ({0: 0, 1: 0}, self.uuids), ({0: [0, 1]}, self.uuids),
                                   ({0: 0}, self.uuids * 2), ({0: 0}, ["bad"])):
            response = json.dumps({"identity": self.ci, "uuids": inventory}).encode()
            with self.subTest(mapping=mapping, inventory=inventory), \
                    patch.dict(device.config.slurm_gpu_to_cuda_device, mapping, clear=True), \
                    patch.object(executor, "Launcher_Request", return_value=response), self.assertRaises(ValueError):
                await device.run_executor()
        with patch.object(executor, "Launcher_Request", side_effect=RuntimeError), self.assertRaises(ValueError):
            await device.run_executor()
        device.send_to_submitter.assert_not_awaited()
        response = json.dumps({"identity": self.ci, "uuids": self.uuids}).encode()
        with patch.object(executor, "Launcher_Request", return_value=response) as probe:
            await asyncio.wait_for(device.run_executor(), 2)
        probe.assert_called_once_with({"operation": "gpu_probe"}, isolated=True)
        device.send_to_submitter.assert_awaited_once_with(
            {"type": "ready", "executor_name": "node", "compute_deadline_v3": True, "compute_identity_v1": True})

    async def test_assignment_and_workspace(self):
        self._gpu_probe()
        device = self.device
        device.launch_job_worker = AsyncMock()
        self._job_assign(gpu_ids=(0, 1))
        self._job_assign(2)
        self._job_assign(3, compute=True, gpu_ids=(1,))
        for workflow_id, workflow in device.device_workflows_by_id.items():
            workflow.source_ready = True
            device.paths.workflow_source(workflow_id).mkdir(parents=True)

        def _venv_create(command, **kwargs):
            if command[0] == sys.executable:
                self.assertEqual(command[1:4], ["-I", "-m", "venv"])
                directory = Path(command[-1])
                (directory / "bin").mkdir(parents=True)
                (directory / "bin/python").symlink_to(sys.executable)
                (directory / "pyvenv.cfg").touch()

        with patch.object(executor.subprocess, "run", side_effect=_venv_create) as run:
            preparation = asyncio.create_task(device.prepare_queued_jobs())
            try:
                await asyncio.wait_for(device.pending_job_queue.join(), 3)
            finally:
                preparation.cancel()
                await asyncio.gather(preparation, return_exceptions=True)
        device.send_to_submitter.assert_not_awaited()
        self.assertEqual(device.launch_job_worker.await_count, 3)
        for launched, identity, expected in zip(device.launch_job_worker.await_args_list,
                                               [self.ci, self.ci, self.user], [self.uuids[::-1], [], self.uuids[:1]]):
            job, spec = launched.args
            self.assertIs(spec["gpu_isolation"], True)
            self.assertEqual(spec["identity"], identity)
            self.assertEqual(spec["local_job_resources"]["gpu_uuids"], expected)
            self.assertEqual((job.job_result_dir / ".compute").read_text(), str(identity["uid"]))
            self.assertTrue((job.job_result_dir / "output").is_dir())
            self.assertEqual("shared_venv_python" in spec, identity == self.ci)
        commands = [item.args[0] for item in run.call_args_list]
        self.assertEqual(sum(command[0] == sys.executable for command in commands), 1)
        paths = device.paths.workflow_environment("ci")
        recursive = [cmd for cmd in commands if "-R" in cmd and str(paths.venv_dir) in cmd]
        self.assertEqual(len(recursive), 1)
        self.assertIn("-P", recursive[0])
        self.assertIn(str(device.paths.workflow_source("ci")), recursive[0])
        self.assertIn(f"u:{self.ci['uid']}:rwX", recursive[0][4])
        self.assertIn(["/usr/bin/setfacl", "-m", f"u:{self.ci['uid']}:rw-", str(paths.pip_lock_path)], commands)

    async def test_worker_stop_and_report(self):
        self._gpu_probe()
        device = self.device
        job = self._job_assign(gpu_ids=(1,))
        directory = device.create_job_result_dir(job)
        (directory / ".handoff-pending").touch()
        stream = asyncio.StreamReader()
        stream.feed_data(b'{"type":"worker_ready"}\n{"type":"done","exit_code":0}\n')
        stream.feed_eof()
        process = job.job_worker_process = Mock(stdout=stream, pid=42, returncode=None, wait=AsyncMock(return_value=0))
        device.stop_requested_job(job)
        process.terminate.assert_not_called()
        unit = "ci-job-1-42.service"
        with patch.object(executor, "check_gpu_occupancy", return_value={}) as check, \
                patch.object(executor.asyncio, "sleep", side_effect=asyncio.CancelledError), \
                self.assertRaises(asyncio.CancelledError):
            await device.report_gpu_occupancy()
        check.assert_called_once_with(device.config.slurm_gpu_to_cuda_device, {unit: frozenset({1})},
                                      isolated=True, exemptions=frozenset())
        with patch.object(executor, "confirm_scope_stopped") as confirm, patch.object(executor, "Launcher_Request") as grant:
            await device.monitor_job_worker(job)
        process.terminate.assert_called_once()
        self.assertEqual(confirm.call_args_list, [call(unit, isolated=True)] * 2)
        grant.assert_called_once_with({"operation": "gpu_grant", "identity": self.ci, "unit": unit, "resources": {},
                                       "gpu_isolation": True, "ci": True, "output": str(directory / "output")},
                                      135, isolated=True)
        self.assertFalse((directory / ".handoff-pending").exists())
        device.send_to_submitter.assert_awaited_with({"type": "done", "job_id": 1, "exit_code": 143})
        (directory / ".compute").write_text(str(os.geteuid()))
        (directory / "console.log").write_text("log")
        output = directory / "output"
        (output / "scratch").mkdir(parents=True)
        (output / "scratch/link").symlink_to(sys.executable)
        (output / "results").mkdir()
        (output / "results/data").write_text("data")
        workflow = device.device_workflows_by_id["ci"]
        device.collect_device_workflow_report(workflow)
        archive = io.BytesIO()
        executor.send_device_workflow_report(device.config, "ci", archive)
        archive.seek(0)
        with tarfile.open(fileobj=archive) as report:
            self.assertEqual(report.getnames(), ["1", "1/console.log", "1/results", "1/results/data"])
        self.assertIsNone(device.clear_workflow_resources("ci", workflow))
        self.assertFalse(workflow.device_workflow_result_dir.exists())

    async def test_worker_crash(self):
        self._gpu_probe()
        device = self.device
        device.fatal_failure = asyncio.get_running_loop().create_future()
        job = self._job_assign()
        stream = asyncio.StreamReader()
        stream.feed_eof()
        job.job_worker_process = Mock(stdout=stream, pid=42, wait=AsyncMock(return_value=-9))
        with patch.object(executor, "confirm_scope_stopped") as confirm, self.assertRaises(executor.ScopeCleanupError):
            await device.receive_job_worker_messages(job)
        confirm.assert_called_once_with("ci-job-1-42.service", isolated=True)
        device.send_to_submitter.assert_not_awaited()
        self.assertIsInstance(device.fatal_failure.result(), executor.ScopeCleanupError)
