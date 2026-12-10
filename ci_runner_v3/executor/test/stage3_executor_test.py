"""Isolated tests for ordinary compute deadlines and service log collection."""
import asyncio
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

import executor
import job_worker
from service_logs import ServiceLogStore


def config(root):
    return executor.ExecutorConfig("node-a", root, Path(sys.executable), {0: 0}, {}, {})


def assignment(job_id, workflow="wf", deadline=None, marker=True):
    job = {"source": "compute", "python_path": sys.executable, "job_id": job_id,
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
            with patch.object(job_worker.time, "monotonic", return_value=100), \
                    patch.object(job_worker, "stop_job_test_process") as stop, \
                    patch.object(job_worker, "confirm_scope_stopped") as confirm, \
                    patch.object(job_worker, "print", create=True):
                with self.assertRaises(job_worker.ComputeTimedOut):
                    job_worker.monitor_compute_process(process, "test.scope", root, threading.Event(), 99)
            stop.assert_called_once_with(process, "test.scope", strict=True)
            confirm.assert_called_once_with("test.scope")

    def test_launch_helper_will_not_start_after_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "command.json").write_text(json.dumps({
                "command": ["true"], "environment": {}, "deadline_monotonic": time.monotonic() - 1}))
            with patch.object(job_worker.subprocess, "Popen") as launch:
                self.assertEqual(job_worker.launch_compute_command(root), 124)
            launch.assert_not_called()
            self.assertTrue((root / "timed-out").is_file())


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
