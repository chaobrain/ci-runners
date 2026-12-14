"""Isolated tests for ordinary compute deadlines and service log collection."""
import asyncio
from dataclasses import replace
from datetime import datetime, timezone, timedelta
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

import executor
import job_worker
import compute_launcher
import shared_direct
from service_logs import ServiceLogStore


def config(root):
    return executor.ExecutorConfig("node-a", root, Path(sys.executable), {0: 0}, {}, {})


def assignment(job_id, workflow="wf", deadline=None, marker=True):
    job = {"source": "compute", "python_path": sys.executable, "job_id": job_id, "identity": {},
           "workflow_id": workflow, "repository": "repo", "task_id": f"task-{job_id}",
           "command": ["true"], "env": {}, "allocation": {"cpu_ids": [0], "gpu_ids": [], "memory": 64},
           "deadline_required": marker}
    if deadline is not None:
        job["deadline_epoch"] = deadline
    return job


class OrdinaryDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def test_stage3_requires_deadline_and_expired_task_never_prepares(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(config(Path(directory)))
            with self.assertRaisesRegex(ValueError, "deadline"):
                device.accept_assigned_job(assignment(1))
            with self.assertRaisesRegex(ValueError, "deadline"):
                device.accept_assigned_job(assignment(1, marker=False))
            with self.assertRaisesRegex(ValueError, "deadline"):
                device.accept_assigned_job(assignment(1, deadline=True))
            device.accept_assigned_job(assignment(1, deadline=time.time() - 1))
            device.ensure_local_repository_source = AsyncMock()
            device.launch_job_worker = AsyncMock()
            device.send_to_submitter = AsyncMock()
            task = asyncio.create_task(device.prepare_queued_jobs())
            try:
                await asyncio.wait_for(device.pending_job_queue.join(), 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            device.ensure_local_repository_source.assert_not_awaited()
            device.launch_job_worker.assert_not_awaited()
            device.send_to_submitter.assert_awaited_with(
                {"type": "done", "job_id": 1, "exit_code": 124, "failure_kind": "timeout", "cancelled": False})

    async def test_deadline_during_preparation_preserves_shared_source_future(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(config(Path(directory)))
            device.send_to_submitter = AsyncMock()
            device.accept_assigned_job(assignment(1, deadline=time.time() + 0.05))
            device.accept_assigned_job(assignment(2, deadline=time.time() + 60))
            first = device.executor_jobs_by_slurm_id[1]
            second = device.executor_jobs_by_slurm_id[2]
            await asyncio.wait_for(device.ensure_local_repository_source(first), 2)
            self.assertEqual(first.startup_exit_code(), 124)
            future = device.source_requests[("wf", "repo")]
            self.assertFalse(future.cancelled())
            self.assertFalse(future.done())
            destination = device.paths.workflow_source("wf")
            destination.mkdir(parents=True)
            future.set_result(None)
            self.assertEqual(await device.ensure_local_repository_source(second), destination)
            self.assertEqual(device.send_to_submitter.await_count, 1)
            self.assertNotIn(("wf", "repo"), device.source_requests)

    async def test_controller_timeout_and_cancel_are_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(config(Path(directory)))
            device.send_to_submitter = AsyncMock()
            device.accept_assigned_job(assignment(1, deadline=time.time() + 60))
            job = device.executor_jobs_by_slurm_id[1]
            preparing = asyncio.create_task(device.ensure_local_repository_source(job))
            await asyncio.sleep(0)
            device.stop_requested_job(job, timeout=True)
            await asyncio.wait_for(preparing, 2)
            self.assertEqual(job.startup_exit_code(), 124)
            self.assertFalse(job.cancel_requested)
            # A later cancellation cannot overwrite the first stop reason.
            device.stop_requested_job(job)
            self.assertTrue(job.timeout_requested)
            self.assertFalse(job.cancel_requested)

    async def test_deadline_monotonic_budget_is_passed_to_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(config(Path(directory)))
            device.accept_assigned_job(assignment(1, deadline=time.time() + 60))
            job = device.executor_jobs_by_slurm_id[1]
            self.assertIsNotNone(job.local_deadline)
            spec = device.build_job_spec(job, device.paths.workflow_environment("wf"))
            self.assertEqual(spec["deadline_epoch"], job.deadline_epoch)
            self.assertEqual(spec["deadline_monotonic"], job.local_deadline)
            self.assertNotIn("exclusive", spec)
            with patch.object(executor, "monotonic", return_value=job.local_deadline + 1), \
                    patch.object(executor, "time", return_value=job.deadline_epoch - 3600):
                self.assertEqual(job.startup_exit_code(), 124)


class SharedDirect_ExecutorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.device = executor.Executor(replace(config(self.root), compute_mode="shared_direct",
                                               slurm_cpu_to_os_cpu={0: min(os.sched_getaffinity(0))}))
        self.device.send_to_submitter = AsyncMock()
        self.message = assignment(1, deadline=time.time() + 30)
        del self.message["identity"]
        self.message["compute_mode"] = "shared_direct"

    def test_mode_cannot_be_selected_by_a_task(self):
        with self.assertRaisesRegex(ValueError, "compute_mode"):
            self.device.accept_assigned_job(assignment(1, deadline=time.time() + 30))
        with self.assertRaisesRegex(ValueError, "identity"):
            self.device.accept_assigned_job(dict(self.message, identity={}))
        with self.assertRaisesRegex(ValueError, "compute_mode"):
            executor.Executor(config(self.root)).accept_assigned_job(self.message)
        self.assertFalse(self.device.executor_jobs_by_slurm_id)

    async def test_receipt_report_during_disconnect(self):
        self.device.accept_assigned_job(self.message)
        job = self.device.executor_jobs_by_slurm_id[1]
        control = self.device.create_job_result_dir(job)
        (control / "console.log").write_text("ready")
        executor._output_prepare(job)
        self.assertEqual(control.stat().st_mode & 0o777, 0o700)
        self.assertEqual(job.shared_output.stat().st_mode & 0o777, 0o777)
        self.assertNotIn(control, job.shared_output.parents)
        (job.shared_output / "answer").write_text("ok")
        await self.device.record_job_completion(job, 0)
        stream = io.BytesIO()
        executor.send_device_workflow_report(self.device.config, "wf", stream, [("task-1", 1)])
        stream.seek(0)
        with tarfile.open(fileobj=stream) as report:
            self.assertEqual(report.getnames(), ["1", "1/console.log", "1/answer"])
            self.assertEqual(report.extractfile("1/answer").read(), b"ok")
        (job.shared_output / "link").symlink_to(control / "console.log")
        with self.assertRaises(OSError):
            executor.send_device_workflow_report(self.device.config, "wf", io.BytesIO(), [("task-1", 1)])
        self.assertTrue(job.shared_output.is_dir())

    async def test_crashed_worker_stops_child_before_receipt(self):
        marker = self.root / "pid"
        self.message["command"] = ["python", "-c",
            'import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)',
            str(marker)]
        self.device.accept_assigned_job(self.message)
        job = self.device.executor_jobs_by_slurm_id[1]
        self.device.create_job_result_dir(job)
        job.repository_source_dir = self.root
        job.local_job_resources = executor.resolve_local_job_resources(job.slurm_allocation, self.device.config)
        executor._output_prepare(job)
        spec = self.device.build_job_spec(job, self.device.paths.workflow_environment("wf"))
        with patch.dict(os.environ, PATH=str(self.root)):
            await self.device.launch_job_worker(job, spec)
        try:
            async with asyncio.timeout(5):
                while not marker.is_file() or not marker.read_text():
                    await asyncio.sleep(.01)
            job.job_worker_process.kill()
            await asyncio.wait_for(job.worker_monitor, 5)
            stat = Path("/proc") / marker.read_text() / "stat"
            self.assertTrue(not stat.exists() or stat.read_text().rsplit(") ", 1)[1].startswith("Z"))
            outcome = executor.read_task_outcome(self.device.paths, "wf", "task-1", 1)
            self.assertEqual(outcome["failure_kind"], "infrastructure")
        finally:
            await self.device.stop_job_worker(job)

    def test_group_reuse_does_not_signal_another_job(self):
        with patch("shared_direct.os.listdir", return_value=["201"]), \
                patch("shared_direct.os.getsid", return_value=100), \
                patch("shared_direct._session_stat", side_effect=[("S", 201, 100, 33), ("S", 201, 200, 35),
                                                                   ("S", 201, 200, 35)]), \
                patch("shared_direct.os.killpg") as kill:
            shared_direct.SharedDirect_Stop(100, 10)
            kill.assert_not_called()


class Launcher_IdentityTests(unittest.TestCase):
    def test_personalIdentityUsesLocalGroups(self):
        account = Mock(pw_name="fixture", pw_uid=21501, pw_gid=21502)
        identity = {"linux_user": "fixture", "uid": 21501, "gid": 21502}
        with patch.object(compute_launcher.pwd, "getpwnam", return_value=account), \
                patch.object(os, "geteuid", return_value=21501), patch.object(os, "getegid", return_value=21502), \
                patch.object(os, "getgrouplist") as account_groups, patch.object(os, "getgroups") as process_groups:
            self.assertIs(compute_launcher.Identity_Verify(identity, running=True), account)
            account_groups.assert_not_called()
            process_groups.assert_not_called()
            with patch.object(os, "getegid", return_value=21503), self.assertRaises(PermissionError):
                compute_launcher.Identity_Verify(identity, running=True)
            with patch.object(os, "geteuid", return_value=21504), self.assertRaises(PermissionError):
                compute_launcher.Identity_Verify(identity, running=True)

    def test_launcher_checks_identity_and_isolates_user_arguments(self):
        identity = {"linux_user": "fixture", "uid": 21501, "gid": 21502}
        account = Mock(pw_name="fixture", pw_uid=21501, pw_gid=21502)
        registry = {"fixture": {"uid": 21501, "gid": 21502}}
        request = {"operation": "run", "identity": identity, "unit": "ci-job-9-17.service",
                   "resources": {"os_cpu_ids": [2, 4], "memory_limit": 512},
                   "deadline": time.monotonic() + 60, "command": ["user-program"],
                   "env": {"PYTHONPATH": "user-directory"}}
        with patch.dict(os.environ, SUDO_UID="21504"), patch.object(os, "geteuid", return_value=0), \
                patch.object(compute_launcher.pwd, "getpwnam", return_value=account), \
                patch.object(Path, "read_bytes", return_value=json.dumps(registry).encode()), \
                patch.object(subprocess, "run", return_value=Mock(returncode=0)) as run:
            self.assertEqual(compute_launcher.Launcher_System(request), 0)
            args = run.call_args.args[0]
            for flag in ("--uid=21501", "--gid=21502", "--unit=ci-job-9-17.service", "MemoryMax=512M",
                         "AllowedCPUs=2,4", "KillMode=control-group", "NoNewPrivileges=yes"):
                self.assertIn(flag, args)
            self.assertNotIn("user-program", args)
            self.assertNotIn("PYTHONPATH", run.call_args.kwargs["env"])
            self.assertEqual(json.loads(run.call_args.kwargs["input"])["service_uid"], 21504)
            for invalid in ({"linux_user": "other"}, {"uid": 0}, {"uid": 21504}, {"gid": 21503}, {"groups": []}):
                with self.assertRaises(ValueError):
                    compute_launcher.Launcher_System(dict(request, identity={**identity, **invalid}))
            with self.assertRaises(PermissionError):
                compute_launcher.Identity_Verify(identity, running=True)
            with self.assertRaises(ValueError):
                compute_launcher.Launcher_System({"operation": "stop", "unit": "unrelated.service"})
            run.assert_called_once()

    def test_launcher_confirms_stop_of_exact_unit(self):
        request = {"operation": "stop", "unit": "ci-job-9-17.service"}
        with patch.dict(os.environ, SUDO_UID="21504"), patch.object(os, "geteuid", return_value=0), \
                patch.object(subprocess, "run") as run:
            run.return_value = Mock(returncode=0, stdout="LoadState=loaded\nActiveState=active\nSubState=running")
            with self.assertRaises(RuntimeError):
                compute_launcher.Launcher_System(request)
            self.assertEqual(run.call_args_list[0].args[0][-2:], ["stop", request["unit"]])
            run.return_value = Mock(returncode=4, stdout="LoadState=not-found\nActiveState=inactive\nSubState=dead")
            self.assertEqual(compute_launcher.Launcher_System(request), 0)

    def test_output_grants_service_acl_without_following_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "output"
            folder = output / "folder"
            folder.mkdir(mode=0o700, parents=True)
            artifact = folder / "file"
            artifact.touch(mode=0o600)
            service = os.geteuid() + 50
            compute_launcher._output_share(output, service)
            for path, rights in ((folder, "rwx"), (artifact, "r--")):
                acl = subprocess.check_output(["getfacl", "-cpn", path], text=True)
                self.assertIn(f"user:{service}:{rights}", acl)
                self.assertIn("other::---", acl)
                self.assertEqual(path.stat().st_uid, os.geteuid())
            outside = root / "private"
            outside.touch(mode=0o600)
            link = output / "link"
            for create in (link.symlink_to, link.hardlink_to):
                create(outside)
                with self.assertRaises(OSError):
                    compute_launcher._output_share(output, service)
                self.assertEqual(outside.stat().st_mode & 0o777, 0o600)
                link.unlink()


class WorkerDeadlineTests(unittest.TestCase):
    def test_missing_deadline_never_launches_even_without_marker(self):
        with patch.object(job_worker, "start_job_test_process") as start:
            with self.assertRaisesRegex(ValueError, "deadline"):
                job_worker.run_job_worker({"source": "compute"}, threading.Event())
        start.assert_not_called()

    def test_wall_clock_rollback_cannot_extend_local_budget(self):
        with patch.object(job_worker.time, "time", return_value=100), \
                patch.object(job_worker.time, "monotonic", return_value=200):
            self.assertEqual(job_worker.monotonic_deadline(150), 250)
        with patch.object(job_worker.time, "time", return_value=20), \
                patch.object(job_worker.time, "monotonic", return_value=210):
            self.assertEqual(job_worker.monotonic_deadline(150, 250), 250)

    def test_ordinary_timeout_uses_confirmed_stop_not_exclusive_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "started").touch()
            process = Mock()
            process.poll.return_value = None
            with patch.object(job_worker.selectors, "DefaultSelector"), \
                    patch.object(job_worker.time, "monotonic", return_value=100), \
                    patch.object(job_worker, "stop_job_test_process") as stop, \
                    patch.object(job_worker, "print", create=True):
                with self.assertRaises(job_worker.ComputeTimedOut):
                    job_worker.monitor_compute_process(process, "test.scope", root, threading.Event(), 99)
            stop.assert_called_once_with(process, "test.scope", strict=True)

    def test_launch_helper_will_not_start_after_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(compute_launcher, "Identity_Verify"), patch.object(job_worker.subprocess, "Popen") as launch:
                self.assertEqual(compute_launcher.Launcher_Child({"operation": "run", "identity": {},
                    "output": str(root), "deadline": time.monotonic() - 1}), 124)
            launch.assert_not_called()


class ServiceLogTests(unittest.TestCase):
    def test_durable_store_and_incremental_collection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            node = ServiceLogStore(root / "node/log.sqlite3", source="executor", node="node-a")
            central = ServiceLogStore(root / "controller/log.sqlite3")
            now = datetime.now(timezone.utc)
            with patch("service_logs.utc_now", return_value=now):
                central.emit("INFO", "scheduler ready")
                node.emit("INFO", "executor ready")
            node2 = ServiceLogStore(root / "node/log.sqlite3", source="executor", node="node-a")
            self.assertEqual(node2.generation, node.generation)
            node2.emit("WARNING", "GPU probe unavailable")
            page = node2.pull(**central.collector_state("node-a"), limit=1)
            self.assertTrue(page["has_more"])
            self.assertEqual(central.ingest_page("node-a", page), 1)
            self.assertEqual(central.ingest_page("node-a", page), 0)
            second = node2.pull(**central.collector_state("node-a"))
            self.assertEqual(central.ingest_page("node-a", second), 1)
            self.assertEqual(len(central.query()["logs"]), 3)
            central.mark_collection_error("node-a")
            self.assertTrue(central.query()["gaps"])
            self.assertEqual(central.ingest_page("node-a", node2.pull(**central.collector_state("node-a"))), 0)
            self.assertFalse(central.query()["gaps"])

    def test_bounded_retention_generation_and_partial_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            node = ServiceLogStore(root / "log.sqlite3", source="executor", node="node-a", max_records=2)
            central = ServiceLogStore(root / "central.sqlite3")
            for index in range(3):
                node.emit("INFO", str(index))
            page = node.pull(**central.collector_state("node-a"))
            self.assertEqual([row["seq"] for row in page["records"]], [2, 3])
            self.assertTrue(page["gap"])
            central.ingest_page("node-a", page)
            replacement = ServiceLogStore(root / "replacement.sqlite3", source="executor", node="node-a")
            replacement.emit("INFO", "replacement")
            central.ingest_page("node-a", replacement.pull(**central.collector_state("node-a")))
            self.assertEqual(len(central.query()["logs"]), 3)
            self.assertTrue(central.query()["gaps"])

    def test_half_open_time_range_stable_pagination_and_node_binding(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            central = ServiceLogStore(root / "logs.sqlite3")
            node = ServiceLogStore(root / "node.sqlite3", source="executor", node="node-a")
            now = datetime.now(timezone.utc)
            with patch("service_logs.utc_now", return_value=now - timedelta(seconds=1)):
                central.emit("INFO", "before")
            with patch("service_logs.utc_now", return_value=now):
                central.emit("INFO", "first")
                central.emit("INFO", "second")
                node.emit("INFO", "node record")
            with patch("service_logs.utc_now", return_value=now + timedelta(seconds=1)):
                central.emit("INFO", "at end")
            start, end = now.isoformat(), (now + timedelta(seconds=1)).isoformat()
            first = central.query(start, end, limit=1)
            with self.assertRaises(ValueError):
                central.ingest_page("wrong-node", node.pull())
            central.ingest_page("node-a", node.pull())
            second = central.query(start, end, cursor=first["next_cursor"])
            self.assertEqual([row["message"] for row in first["logs"] + second["logs"]], ["first", "second"])
            self.assertEqual(len(central.query(start, end)["logs"]), 3)
            for arguments in ({"start_time": "2026-01-01"}, {"start_time": end, "end_time": start},
                              {"limit": True}, {"cursor": "bad"}):
                with self.assertRaises(ValueError):
                    central.query(**arguments)

    def test_fixed_cli_cannot_read_caller_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "executor.toml"
            config_path.write_text(f'executor_name="node-a"\nexecutor_root_dir={json.dumps(str(root))}\n'
                                   f'base_python_path={json.dumps(sys.executable)}\n'
                                   '[slurm_cpu_to_os_cpu]\n[slurm_gpu_to_cuda_device]\n')
            executor.executor_service_logs(config(root)).emit("INFO", "ready")
            command = [sys.executable, "-B", executor.__file__, "--config", str(config_path), "service-logs"]
            reply = subprocess.run(command, input=json.dumps({"generation": None, "cursor": 0, "limit": 1}),
                                   text=True, capture_output=True, check=True)
            self.assertEqual(json.loads(reply.stdout)["records"][0]["message"], "ready")
            rejected = subprocess.run(command, input=json.dumps(
                {"generation": None, "cursor": 0, "limit": 1, "path": str(config_path)}),
                text=True, capture_output=True)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertEqual(rejected.stdout, "")


if __name__ == "__main__":
    unittest.main()
