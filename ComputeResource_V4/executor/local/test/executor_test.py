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
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import executor
import gpu_occupancy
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


def source_archive(files):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, content in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return stream.getvalue()


class GpuOccupancyTests(unittest.TestCase):
    # Intentionally reverse PCI order: NVIDIA's enumeration is not the map's
    # PCI_BUS_ID CUDA order. UUIDs are fictional GPU identities.
    gpu_a = "GPU-11111111-1111-1111-1111-111111111111"
    gpu_b = "GPU-22222222-2222-2222-2222-222222222222"
    gpu_c = "GPU-33333333-3333-3333-3333-333333333333"
    gpu_d = "GPU-44444444-4444-4444-4444-444444444444"
    inventory = "\n".join(f"{identity}, 00000000:{bus}:00.0"
                          for identity, bus in ((gpu_d, "40"), (gpu_c, "30"),
                                                (gpu_b, "20"), (gpu_a, "10")))

    def probe(self, mapping, processes, scopes, *, inventory=None, active=None, exemptions=frozenset()):
        with patch.object(gpu_occupancy.subprocess, "run", side_effect=[
            subprocess.CompletedProcess([], 0, self.inventory if inventory is None else inventory),
            subprocess.CompletedProcess([], 0, processes),
        ]) as query, patch.object(gpu_occupancy, "_process_scopes", side_effect=scopes):
            states = gpu_occupancy.check_gpu_occupancy(mapping, active or {}, exemptions=exemptions)
        if query.call_count == 2:
            fields = "gpu_uuid,pid,process_name" if exemptions else "gpu_uuid,pid"
            self.assertEqual([call.args[0] for call in query.call_args_list], [
                ["nvidia-smi", "--query-gpu=uuid,pci.bus_id", "--format=csv,noheader,nounits"],
                ["nvidia-smi", f"--query-compute-apps={fields}", "--format=csv,noheader,nounits"],
            ])
            for call in query.call_args_list:
                self.assertTrue(call.kwargs["check"])
                self.assertTrue(0 < call.kwargs["timeout"] <= gpu_occupancy.PROBE_TIMEOUT)
        return states

    def test_uuid_pci_mapping_and_scope_allocation(self):
        own_scope = "ci-job-12-100.scope"
        processes = "\n".join((
            f"{self.gpu_a}, 1000", f"{self.gpu_b}, 1001", f"{self.gpu_c}, 1002",
            f"{self.gpu_d}, 1003",
        ))
        scopes = {
            1000: {own_scope},                 # CI job on its correct card.
            1001: {own_scope},                 # Same CI job on an unassigned card.
            1002: {own_scope + "-other"},      # Not the exact known scope.
            1003: {"ordinary.scope"},          # External process.
        }
        self.assertEqual(self.probe(
            {0: [1], 1: 0, 2: 2}, processes, scopes.__getitem__, active={own_scope: {1}},
        ), {"0": "busy", "1": "free", "2": "busy"})

    def test_unknown_process_scope_and_external_process_override(self):
        def scopes(pid):
            if pid in (1000, 1001):
                raise PermissionError("proc cgroup unavailable")
            return {"not-ci"}
        processes = "\n".join((f"{self.gpu_a}, 1000", f"{self.gpu_b}, 1001", f"{self.gpu_b}, 1002"))
        self.assertEqual(self.probe({0: 0, 1: 1, 2: 2}, processes, scopes),
                         {"0": "unknown", "1": "busy", "2": "free"})
        active = {"ci-job-1-2.scope": {1}, "ci-job-2-3.scope": {1}}
        self.assertEqual(self.probe(
            {0: 0, 1: 1, 2: 2}, f"{self.gpu_a}, N/A\n{self.gpu_b}, 1000",
            lambda _pid: set(active), active=active,
        ), {"0": "unknown", "1": "unknown", "2": "free"})

    def test_gpu_exemption_checks_external_process_account(self):
        task_scope = "ci-job-3-4.scope"
        processes = "\n".join((
            f"{self.gpu_a}, 1000, /opt/desktop-helper",
            f"{self.gpu_b}, 1001, /opt/desktop-helper",
            f"{self.gpu_b}, 1002, python",
            f"{self.gpu_c}, 1003, /opt/desktop-helper",
        ))
        scopes = {pid: {"ordinary.scope"} for pid in (1000, 1001, 1002)}
        scopes[1003] = {task_scope}
        exemptions = frozenset({("desktop-helper", "fixture-user")})
        with patch.object(Path, "read_text", return_value="Uid:\t999\t1000\t1000\t1000\n"), \
                patch.object(gpu_occupancy.pwd, "getpwuid") as account:
            account.return_value = SimpleNamespace(pw_name="fixture-user")
            self.assertEqual(self.probe(
                {0: 0, 1: 1, 2: 2}, processes, scopes.__getitem__,
                active={task_scope: {0}}, exemptions=exemptions,
            ), {"0": "free", "1": "busy", "2": "busy"})
            self.assertEqual([call.args for call in account.call_args_list], [(1000,), (1000,)])
            account.return_value = SimpleNamespace(pw_name="other-user")
            self.assertEqual(self.probe(
                {0: 0}, processes, scopes.__getitem__, exemptions=exemptions,
            ), {"0": "busy"})
            account.side_effect = KeyError(1000)
            self.assertEqual(self.probe(
                {0: 0}, processes, scopes.__getitem__, exemptions=exemptions,
            ), {"0": "busy"})

    def test_failed_probe_does_not_report_free(self):
        for error in (OSError("missing command"), subprocess.TimeoutExpired("nvidia-smi", 2),
                      subprocess.CalledProcessError(1, "nvidia-smi")):
            for inventory_ok in (False, True):
                responses = [subprocess.CompletedProcess([], 0, self.inventory)] if inventory_ok else []
                with self.subTest(error=type(error), inventory_ok=inventory_ok), patch.object(
                    gpu_occupancy.subprocess, "run", side_effect=[*responses, error],
                ):
                    self.assertEqual(gpu_occupancy.check_gpu_occupancy({0: 0, 1: 1}, {}),
                                     {"0": "unknown", "1": "unknown"})

    def test_incomplete_or_ambiguous_queries_are_unknown(self):
        for inventory, mapping, processes in (
            ("", {0: 0, 1: 1}, ""),
            (self.inventory, {0: 0, 1: 4}, ""),
            (self.inventory, {0: 0, 1: 0}, ""),
            (self.inventory, {0: [0, 1], 1: 2}, ""),
            (self.inventory, {0: 0, 1: 1}, "malformed"),
            (self.inventory, {0: 0, 1: 1}, "GPU-not-in-inventory, 2000"),
            (f"{self.gpu_a}, 00000000:10:00.0\n{self.gpu_b}, 00000000:10:00.0", {0: 0, 1: 1}, ""),
        ):
            with self.subTest(inventory=inventory, mapping=mapping, processes=processes):
                self.assertEqual(self.probe(mapping, processes, {}, inventory=inventory),
                                 {"0": "unknown", "1": "unknown"})

    def test_process_cgroup_path_component_is_exact(self):
        with patch.object(Path, "read_text", return_value="0::/user.slice/ci-job-1-2.scope/child\n"):
            self.assertIn("ci-job-1-2.scope", gpu_occupancy._process_scopes(1000))
        with patch.object(Path, "read_text", return_value="0::/user.slice/ci-job-1-2.scope-extra\n"):
            self.assertNotIn("ci-job-1-2.scope", gpu_occupancy._process_scopes(1000))

    def test_no_configured_gpus_do_not_query(self):
        with patch.object(gpu_occupancy.subprocess, "run") as query:
            self.assertEqual(gpu_occupancy.check_gpu_occupancy({}, {}), {})
            query.assert_not_called()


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

    def test_gpu_monitor_config_defaults_enabled_and_validates_boolean(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "executor.toml"
            runtime = (f'executor_name="node"\nexecutor_root_dir={json.dumps(directory)}\n'
                       f'base_python_path={json.dumps(sys.executable)}\n')
            tables = "[slurm_cpu_to_os_cpu]\n[slurm_gpu_to_cuda_device]\n0 = 1\n"
            self.assertIs(self.config(Path(directory)).gpu_occupancy_monitor, True)
            for setting, expected in (("", True), ("gpu_occupancy_monitor = true\n", True),
                                      ("gpu_occupancy_monitor = false\n", False)):
                with self.subTest(setting=setting):
                    path.write_text(runtime + setting + tables)
                    self.assertIs(executor.load_executor_config(path).gpu_occupancy_monitor, expected)
            for value in ('"false"', "0", "1"):
                with self.subTest(value=value):
                    path.write_text(runtime + f"gpu_occupancy_monitor = {value}\n" + tables)
                    with self.assertRaisesRegex(ValueError, "gpu_occupancy_monitor must be a boolean"):
                        executor.load_executor_config(path)

    def test_gpu_exemption_config_is_loaded_for_this_node(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "executor.toml"
            path.write_text(f'executor_name="node"\nexecutor_root_dir={json.dumps(directory)}\n'
                            f'base_python_path={json.dumps(sys.executable)}\n'
                            "[slurm_cpu_to_os_cpu]\n[slurm_gpu_to_cuda_device]\n0 = 0\n")
            self.assertEqual(executor.load_executor_config(path).gpu_process_exemptions, frozenset())
            rules = path.with_name(gpu_occupancy.GPU_EXEMPTIONS_FILENAME)
            rules.write_text(json.dumps({"process_exemptions": [
                {"node": "node", "process_name": "desktop-helper", "user": "fixture-user"},
                {"node": "other-node", "process_name": "other-helper", "user": "fixture-user"},
            ]}))
            self.assertEqual(executor.load_executor_config(path).gpu_process_exemptions,
                             frozenset({("desktop-helper", "fixture-user")}))
            rules.write_text(json.dumps({"ignored_process_types": ["C+G"]}))
            with self.assertRaisesRegex(ValueError, "ignored_process_types"):
                executor.load_executor_config(path)

    def test_gpu_monitor_reports_immediately_then_every_three_seconds(self):
        async def exercise():
            exemptions = frozenset({("desktop-helper", "fixture-user")})
            config = replace(self.config(Path("/tmp/ci")), gpu_process_exemptions=exemptions)
            device = executor.Executor(config)
            for job_id in (1, 2):
                message = assigned_job(job_id, "workflow", "repo")
                message["allocation"]["gpu_ids"] = [0]
                device.accept_assigned_job(message)
                device.executor_jobs_by_slurm_id[job_id].job_worker_process = SimpleNamespace(pid=100 + job_id)
            device.executor_jobs_by_slurm_id[2].execution_exit_code = 0
            device.send_to_submitter = AsyncMock()
            states = {"0": "free", "1": "busy"}
            with patch.object(executor, "check_gpu_occupancy", side_effect=[states, RuntimeError()]) as probe, \
                    patch.object(executor, "monotonic", side_effect=[0.0, 0.25, 3.0, 3.25]), \
                    patch.object(executor.asyncio, "sleep", new=AsyncMock(
                        side_effect=[None, asyncio.CancelledError()])) as sleep:
                with self.assertRaises(asyncio.CancelledError):
                    await device.report_gpu_occupancy()

            self.assertEqual(executor.GPU_STATUS_INTERVAL, 3.0)
            self.assertEqual(probe.call_count, 2)
            for call in probe.call_args_list:
                self.assertEqual(call.args, ({0: 1, 1: 0}, {"ci-job-1-101.scope": frozenset({0})}))
                self.assertEqual(call.kwargs, {"isolated": False, "exemptions": exemptions})
            self.assertEqual([call.args[0] for call in device.send_to_submitter.await_args_list], [
                {"type": "gpu_status", "gpus": states},
                {"type": "gpu_status", "gpus": {"0": "unknown", "1": "unknown"}},
            ])
            self.assertEqual(sleep.await_count, 2)
            self.assertEqual([call.args[0] for call in sleep.await_args_list], [2.75, 2.75])
        asyncio.run(exercise())

    def test_disabled_gpu_monitor_reports_without_probing_or_classifying_processes(self):
        async def exercise():
            config = replace(self.config(Path("/tmp/ci")), gpu_occupancy_monitor=False)
            device = executor.Executor(config)
            message = assigned_job(1, "workflow", "repo")
            message["allocation"]["gpu_ids"] = [0]
            device.accept_assigned_job(message)
            device.executor_jobs_by_slurm_id[1].job_worker_process = SimpleNamespace(pid=101)
            device.send_to_submitter = AsyncMock()
            with patch.object(executor, "check_gpu_occupancy") as probe, \
                    patch.object(executor, "job_scope_name") as scope, \
                    patch.object(executor, "monotonic", side_effect=[0.0, 0.0, 3.0, 3.0]), \
                    patch.object(executor.asyncio, "sleep", new=AsyncMock(
                        side_effect=[None, asyncio.CancelledError()])) as sleep:
                with self.assertRaises(asyncio.CancelledError):
                    await device.report_gpu_occupancy()
            probe.assert_not_called()
            scope.assert_not_called()
            self.assertEqual([call.args[0] for call in device.send_to_submitter.await_args_list], [
                {"type": "gpu_status", "gpus": {"0": "disabled", "1": "disabled"}},
                {"type": "gpu_status", "gpus": {"0": "disabled", "1": "disabled"}},
            ])
            self.assertEqual([call.args[0] for call in sleep.await_args_list], [3.0, 3.0])
        asyncio.run(exercise())

    def test_gpu_monitor_startup_keeps_ready_message_and_skips_cpu_nodes(self):
        async def idle():
            await asyncio.Future()

        async def exercise(root, has_gpu, monitor_enabled):
            config = replace(self.config(root), gpu_occupancy_monitor=monitor_enabled)
            if not has_gpu:
                config = replace(config, slurm_gpu_to_cuda_device={})
            device = executor.Executor(config)
            device.controller_input_transport = Mock()
            device.open_controller_channel = AsyncMock()
            device.send_to_submitter = AsyncMock()
            device.receive_submitter_messages = AsyncMock(side_effect=idle if has_gpu else None)
            device.prepare_queued_jobs = AsyncMock(side_effect=idle)
            device.report_executor_progress = AsyncMock(side_effect=idle)
            device.finish_queued_workflows = AsyncMock(side_effect=idle)
            device.report_gpu_occupancy = AsyncMock()
            await asyncio.wait_for(device.run_executor(), 2)
            device.send_to_submitter.assert_awaited_once_with({"type": "ready", "executor_name": "node",
                                                               "compute_deadline_v3": True})
            self.assertEqual(device.report_gpu_occupancy.await_count, int(has_gpu))
            device.controller_input_transport.close.assert_called_once()

        with tempfile.TemporaryDirectory() as directory:
            for has_gpu in (False, True):
                for monitor_enabled in (False, True):
                    with self.subTest(has_gpu=has_gpu, monitor_enabled=monitor_enabled):
                        asyncio.run(exercise(Path(directory), has_gpu, monitor_enabled))

    def test_workflow_environment_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = executor.ExecutorPaths.from_config(self.config(root))
            for workflow_id in ("repo-one", "repo-two"):
                environment = paths.workflow_environment(workflow_id)
                expected = root / "ci_task/envs" / workflow_id
                self.assertEqual(environment.venv_dir, expected / ".venv")
                self.assertEqual(environment.venv_python, expected / ".venv/bin/python")
                self.assertEqual(environment.pip_lock_path, expected / "pip.lock")
                self.assertEqual(environment.ready_marker, expected / ".venv-ready")
                self.assertEqual(environment, paths.workflow_environment(workflow_id))
                self.assertEqual(paths.workflow_source(workflow_id), root / "ci_task/source" / workflow_id)
                self.assertEqual(paths.workflow_source_lock(workflow_id),
                                 root / "ci_task/source/.locks" / f"{workflow_id}.lock")
            self.assertFalse(paths.workflow_env_root.exists())
            for name in ("", ".", "..", "../other", "owner/repo", "/repo"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    paths.workflow_environment(name)

    def test_failed_creation_retries_only_the_unready_workflow(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            first = device.paths.workflow_environment("one")
            second = device.paths.workflow_environment("two")
            device.launch_job_worker = AsyncMock()
            messages = []
            creation_attempts = []

            async def prepare_source(job):
                job.repository_source_dir = device.paths.workflow_source(job.workflow_id)

            async def send(message):
                messages.append((message, first.ready_marker.exists()))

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
                if directory == second.venv_dir:
                    (directory / "second-dependency").touch()

            device.ensure_local_repository_source = prepare_source
            device.send_to_submitter = send
            for job_id, workflow_id in ((1, "one"), (2, "two"), (3, "one"), (4, "one"), (5, "two")):
                assignment = assigned_job(job_id, workflow_id, "repo")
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
                first.venv_dir, second.venv_dir, first.venv_dir,
            ])
            self.assertFalse((first.venv_dir / "partial").exists())
            self.assertTrue((second.venv_dir / "second-dependency").is_file())
            self.assertTrue(first.ready_marker.is_file())
            self.assertTrue(second.ready_marker.is_file())
            launched = [call.args for call in device.launch_job_worker.await_args_list]
            self.assertEqual([job.slurm_job_id for job, _ in launched], [2, 3, 4, 5])
            for job, spec in launched:
                paths = first if job.workflow_id == "one" else second
                self.assertEqual(spec["shared_venv_python"], str(paths.venv_python))
                self.assertEqual(spec["pip_lock_path"], str(paths.pip_lock_path))
                self.assertEqual(spec["venv_scope"], "workflow")
                self.assertEqual(spec["local_job_resources"]["cuda_device_ids"],
                                 [1] if job.slurm_job_id == 4 else [])

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_incomplete_venv_is_not_marked_ready(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory))
            paths = executor.ExecutorPaths.from_config(config).workflow_environment("one")
            with patch.object(executor.subprocess, "run"):
                with self.assertRaisesRegex(RuntimeError, "virtual environment was not created"):
                    executor.ensure_shared_venv(config, paths)
            self.assertFalse(paths.ready_marker.exists())

    def test_ready_workflow_environment_is_not_rebuilt_if_damaged(self):
        for damaged in ("bin/python", "not executable", "pyvenv.cfg", "pip.lock", ".venv"):
            with self.subTest(damaged=damaged), tempfile.TemporaryDirectory() as directory:
                config = self.config(Path(directory))
                paths = executor.ExecutorPaths.from_config(config).workflow_environment("one")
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
                    with self.assertRaisesRegex(RuntimeError, "Ready workflow environment is incomplete"):
                        executor.ensure_shared_venv(config, paths)
                create.assert_not_called()
                self.assertTrue(paths.ready_marker.is_file())
                if damaged == "pip.lock":
                    self.assertFalse(paths.pip_lock_path.exists())

    def test_preparation_never_rebuilds_a_previously_ready_environment(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            paths = device.paths.workflow_environment("one")
            device.send_to_submitter = AsyncMock()

            async def prepare_source(job):
                job.repository_source_dir = device.paths.workflow_source(job.workflow_id)

            async def launch(job, _spec):
                self.assertEqual(job.slurm_job_id, 1)
                paths.ready_marker.unlink()

            def create(command, **_kwargs):
                create_venv_files(Path(command[3]))
                (paths.venv_dir / "installed-package").touch()

            device.ensure_local_repository_source = prepare_source
            device.launch_job_worker = AsyncMock(side_effect=launch)
            device.accept_assigned_job(assigned_job(1, "one", "repo"))
            device.accept_assigned_job(assigned_job(2, "one", "repo"))
            with patch.object(executor.subprocess, "run", side_effect=create) as creator:
                task = asyncio.create_task(device.prepare_queued_jobs())
                try:
                    await asyncio.wait_for(device.pending_job_queue.join(), 5)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual(creator.call_count, 1)
            device.launch_job_worker.assert_awaited_once()
            self.assertTrue((paths.venv_dir / "installed-package").exists())
            device.send_to_submitter.assert_awaited_once_with({
                "type": "done", "job_id": 2, "exit_code": 1, "failure_kind": "infrastructure",
            })

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_source_transfer_publishes_only_complete_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory))
            paths = executor.ExecutorPaths.from_config(config)
            data = source_archive({"first.txt": b"first", "second.txt": b"x" * 4096})
            with self.assertRaises((tarfile.TarError, OSError)):
                executor.receive_repository_source(config, "repo", "one", io.BytesIO(data[:1541]))
            self.assertFalse(paths.workflow_source("one").exists())
            executor.receive_repository_source(config, "repo", "one", io.BytesIO(data))
            self.assertEqual((paths.workflow_source("one") / "second.txt").read_bytes(), b"x" * 4096)

    def test_source_transfer_never_replaces_published_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory))
            paths = executor.ExecutorPaths.from_config(config)
            with patch.object(executor.fcntl, "flock", wraps=executor.fcntl.flock) as lock:
                executor.receive_repository_source(config, "repo", "one", io.BytesIO(source_archive({"version": b"one"})))
            self.assertEqual(lock.call_count, 1)
            self.assertEqual(lock.call_args.args[1], executor.fcntl.LOCK_EX)
            with self.assertRaises(FileExistsError):
                executor.receive_repository_source(config, "repo", "one", io.BytesIO(source_archive({"version": b"other"})))
            self.assertEqual((paths.workflow_source("one") / "version").read_bytes(), b"one")

    def test_source_receiver_requires_workflow_id(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "executor.toml"
            config_path.write_text(f'executor_name="node"\nexecutor_root_dir={json.dumps(str(root))}\n'
                                   f'base_python_path={json.dumps(sys.executable)}\n'
                                   '[slurm_cpu_to_os_cpu]\n[slurm_gpu_to_cuda_device]\n')
            result = subprocess.run([sys.executable, executor.__file__, "--config", str(config_path),
                                     "receive-source", "repo"],
                                    input=source_archive({"file": b"sample"}), capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"workflow_id", result.stderr)
            self.assertFalse((root / "ci_task/source").exists())

    def test_ready_source_missing_is_not_requested_again(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            device.accept_assigned_job(assigned_job(1, "one", "repo"))
            device.device_workflows_by_id["one"].source_ready = True
            device.send_to_submitter = AsyncMock()
            with self.assertRaisesRegex(FileNotFoundError, "Ready workflow source is missing"):
                await asyncio.wait_for(device.ensure_local_repository_source(device.executor_jobs_by_slurm_id[1]), 1)
            device.send_to_submitter.assert_not_awaited()

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def workflow_fixture(self, device, workflow_id, job_id, *, exited=True):
        source = device.paths.workflow_source(workflow_id)
        source.mkdir(parents=True)
        (source / "version").write_text(workflow_id)
        lock = device.paths.workflow_source_lock(workflow_id)
        lock.parent.mkdir(parents=True, exist_ok=True)
        lock.touch()
        paths = device.paths.workflow_environment(workflow_id)
        create_venv_files(paths.venv_dir)
        paths.pip_lock_path.touch()
        paths.ready_marker.touch()
        result = device.paths.ci_task_root / str(job_id)
        result.mkdir()
        (result / "console.log").write_text(workflow_id)
        workflow = executor.DeviceWorkflow("repo", [job_id], device.paths.device_workflow_result_root / workflow_id,
                                           source_ready=True)
        device.device_workflows_by_id[workflow_id] = workflow
        device.executor_jobs_by_slurm_id[job_id] = executor.JobState(
            job_id, workflow_id, "test", "repo", [], {}, {}, {},
            repository_source_dir=source, job_result_dir=result, execution_exit_code=0 if exited else None,
        )
        return workflow

    def assert_workflow_resources(self, device, workflow_id, *, present):
        paths = device.paths.workflow_environment(workflow_id)
        for path in (device.paths.workflow_source(workflow_id), device.paths.workflow_source_lock(workflow_id),
                     paths.venv_dir, paths.pip_lock_path, paths.ready_marker):
            self.assertEqual(path.exists(), present, str(path))

    def test_cleanup_after_individual_report_keeps_active_workflow(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            first = self.workflow_fixture(device, "one", 1)
            second = self.workflow_fixture(device, "two", 2, exited=False)
            device.paths.controller_pip_lock_path.touch()
            control_lock_inode = device.paths.controller_pip_lock_path.stat().st_ino
            legacy = device.paths.ci_task_root / ".venv"
            legacy.mkdir()

            async def send(message):
                device.report_requests[message["workflow_id"]].set_result(None)

            device.send_to_submitter = send
            await device.finish_device_workflow("one")
            self.assert_workflow_resources(device, "one", present=False)
            self.assert_workflow_resources(device, "two", present=True)
            self.assertFalse(first.device_workflow_result_dir.exists())
            self.assertNotIn(1, device.executor_jobs_by_slurm_id)
            self.assertNotIn("one", device.device_workflows_by_id)
            self.assertIn("one", device.finished_workflow_ids)
            with self.assertRaisesRegex(ValueError, "already finished"):
                device.accept_assigned_job(assigned_job(3, "one", "repo"))
            self.assertIs(device.device_workflows_by_id["two"], second)
            self.assertIsNone(device.executor_jobs_by_slurm_id[2].execution_exit_code)
            self.assertTrue(device.executor_jobs_by_slurm_id[2].job_result_dir.is_dir())
            device.executor_jobs_by_slurm_id[2].execution_exit_code = 0
            await device.finish_device_workflow("two")
            self.assert_workflow_resources(device, "two", present=False)
            self.assertTrue(legacy.is_dir())
            self.assertEqual(device.paths.controller_pip_lock_path.stat().st_ino, control_lock_inode)

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_workflow_repository_and_finished_state_are_checked(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(self.config(Path(directory)))
            device.accept_assigned_job(assigned_job(1, "one", "repo"))
            with self.assertRaisesRegex(ValueError, "repository changed"):
                device.accept_assigned_job(assigned_job(2, "one", "other"))
            device.queue_workflow_report("one")
            device.queue_workflow_report("one")
            self.assertEqual(device.pending_workflow_report_queue.qsize(), 1)
            with self.assertRaisesRegex(ValueError, "already finished"):
                device.accept_assigned_job(assigned_job(2, "one", "repo"))

    def test_exclusive_owner_waits_for_active_report_and_precedes_deferred_work(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            self.workflow_fixture(device, "inflight", 1)
            self.workflow_fixture(device, "deferred", 2)
            report_started = asyncio.Event()
            pool_done = asyncio.Event()
            cleanup_done = asyncio.Event()
            launched = []
            reports = []

            async def send(message):
                if message["type"] == "report_ready":
                    workflow = message["workflow_id"]
                    reports.append(workflow)
                    if workflow == "inflight":
                        report_started.set()
                    else:
                        device.report_requests[workflow].set_result(None)
                elif message["type"] == "done" and message["job_id"] == 4:
                    pool_done.set()
                elif message["type"] == "workflow_cleanup_done":
                    self.assertEqual(message, {"type": "workflow_cleanup_done", "workflow_id": "pool"})
                    self.assert_workflow_resources(device, "pool", present=False)
                    cleanup_done.set()

            async def source(job):
                job.repository_source_dir = device.paths.workflow_source(job.workflow_id)
                job.repository_source_dir.mkdir(parents=True, exist_ok=True)

            async def launch(job, spec):
                launched.append(job.workflow_id)
                if job.workflow_id == "pool":
                    self.assertTrue(spec["exclusive"])
                    self.assertEqual(spec["deadline_epoch"], pool["deadline_epoch"])
                else:
                    self.assertNotIn("exclusive", spec)
                await device.record_job_completion(job, 0)

            device.send_to_submitter = send
            device.ensure_local_repository_source = source
            device.launch_job_worker = launch
            device.queue_workflow_report("inflight")
            report_loop = asyncio.create_task(device.finish_queued_workflows())
            prepare_loop = None
            try:
                await asyncio.wait_for(report_started.wait(), 2)
                device.queue_workflow_report("deferred")
                device.accept_assigned_job(assigned_job(3, "ordinary", "repo"))
                pool = {**assigned_job(4, "pool", "repo"), "exclusive": True,
                        "deadline_epoch": time.time() + 60}
                device.accept_assigned_job(pool)
                with self.assertRaisesRegex(ValueError, "Unexpected exclusive release"):
                    device.release_exclusive_workflow("pool")
                with patch.object(executor, "ensure_shared_venv"):
                    prepare_loop = asyncio.create_task(device.prepare_queued_jobs())
                    await asyncio.sleep(0)
                    self.assertEqual(launched, [])  # active ordinary report blocks the pool startup
                    self.assertFalse(device.prepare_allowed(4))
                    device.report_requests["inflight"].set_result(None)
                    await asyncio.wait_for(pool_done.wait(), 2)
                    self.assertEqual(launched, ["pool"])
                    self.assertEqual(reports, ["inflight"])
                    self.assertEqual(device.pending_job_queue.qsize(), 1)
                    # The pool report jumps the unrelated queued report and runs
                    # before releasing its node owner, so there is no deadlock.
                    device.queue_workflow_report("pool")
                    await asyncio.wait_for(cleanup_done.wait(), 2)
                    self.assertEqual(reports, ["inflight", "pool"])
                    self.assertEqual(launched, ["pool"])
                    self.assertEqual(device.exclusive_workflow_id, "pool")
                    self.assertTrue(device.exclusive_cleanup_done)
                    device.release_exclusive_workflow("pool")
                    await asyncio.wait_for(device.pending_job_queue.join(), 2)
                    await asyncio.wait_for(device.pending_workflow_report_queue.join(), 2)
                    self.assertEqual(launched, ["pool", "ordinary"])
                    self.assertEqual(reports, ["inflight", "pool", "deferred"])
            finally:
                tasks = [task for task in (report_loop, prepare_loop) if task is not None]
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_exclusive_report_failure_retains_data_and_requires_release_ack(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            workflow = self.workflow_fixture(device, "pool", 1)
            device.exclusive_workflow_id = "pool"
            messages = []

            async def send(message):
                messages.append(message)
                if message["type"] == "report_ready":
                    device.report_requests["pool"].set_result("copy failed")

            device.send_to_submitter = send
            await device.finish_device_workflow("pool")
            self.assertEqual(messages[-1], {"type": "workflow_cleanup_done", "workflow_id": "pool",
                                            "error": "copy failed"})
            self.assertFalse(workflow.device_report_uploaded)
            self.assert_workflow_resources(device, "pool", present=True)
            self.assertFalse(device.report_allowed("ordinary"))
            device.release_exclusive_workflow("pool")
            self.assertTrue(device.report_allowed("ordinary"))

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_exclusive_owner_waits_for_already_started_ordinary_preparation_and_worker(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            device.send_to_submitter = AsyncMock()
            preparing = asyncio.Event()
            resume = asyncio.Event()
            ordinary_launched = asyncio.Event()
            pool_launched = asyncio.Event()

            async def source(job):
                if job.workflow_id == "ordinary":
                    preparing.set()
                    await resume.wait()
                job.repository_source_dir = device.paths.workflow_source(job.workflow_id)

            async def launch(job, _spec):
                if job.workflow_id == "ordinary":
                    job.job_worker_process = SimpleNamespace(pid=123)
                    ordinary_launched.set()
                else:
                    pool_launched.set()

            device.ensure_local_repository_source = source
            device.launch_job_worker = launch
            device.accept_assigned_job(assigned_job(1, "ordinary", "repo"))
            with patch.object(executor, "ensure_shared_venv"):
                task = asyncio.create_task(device.prepare_queued_jobs())
                try:
                    await asyncio.wait_for(preparing.wait(), 2)
                    device.accept_assigned_job({**assigned_job(2, "pool", "repo"), "exclusive": True,
                                                "deadline_epoch": time.time() + 60})
                    self.assertFalse(pool_launched.is_set())
                    resume.set()
                    await asyncio.wait_for(ordinary_launched.wait(), 2)
                    self.assertFalse(pool_launched.is_set())
                    self.assertFalse(device.prepare_allowed(2))
                    await device.record_job_completion(device.executor_jobs_by_slurm_id[1], 0)
                    await asyncio.wait_for(pool_launched.wait(), 2)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_exclusive_expired_before_launch_never_prepares_source(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            device.send_to_submitter = AsyncMock()
            device.ensure_local_repository_source = AsyncMock()
            device.launch_job_worker = AsyncMock()
            device.accept_assigned_job({**assigned_job(1, "pool", "repo"), "exclusive": True,
                                        "deadline_epoch": time.time() - 1})
            task = asyncio.create_task(device.prepare_queued_jobs())
            try:
                await asyncio.wait_for(device.pending_job_queue.join(), 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            device.ensure_local_repository_source.assert_not_awaited()
            device.launch_job_worker.assert_not_awaited()
            device.send_to_submitter.assert_awaited_once_with({"type": "done", "job_id": 1, "exit_code": 124})
            self.assertEqual(device.exclusive_workflow_id, "pool")

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_exclusive_unconfirmed_scope_or_worker_crash_never_acknowledges_done(self):
        async def exercise(root, scope_error, worker_done):
            device = executor.Executor(self.config(root))
            device.send_to_submitter = AsyncMock()
            device.fatal_failure = asyncio.get_running_loop().create_future()
            device.accept_assigned_job({**assigned_job(1, "pool", "repo"), "exclusive": True,
                                        "deadline_epoch": time.time() + 60})
            job = device.executor_jobs_by_slurm_id[1]
            stream = asyncio.StreamReader()
            if worker_done:
                stream.feed_data(b'{"type":"done","exit_code":0}\n')
            stream.feed_eof()
            job.job_worker_process = SimpleNamespace(stdout=stream, wait=AsyncMock(return_value=0), pid=123)
            with patch.object(executor, "confirm_scope_stopped", side_effect=scope_error):
                with self.assertRaises(job_worker.ScopeCleanupError):
                    await device.receive_job_worker_messages(job)
            device.send_to_submitter.assert_not_awaited()
            self.assertIsNone(job.execution_exit_code)
            self.assertEqual(device.exclusive_workflow_id, "pool")
            self.assertIsInstance(device.fatal_failure.result(), job_worker.ScopeCleanupError)

        with tempfile.TemporaryDirectory() as directory:
            for error, done in ((job_worker.ScopeCleanupError("unknown"), True), (None, False)):
                asyncio.run(exercise(Path(directory), error, done))

    def test_exclusive_worker_monitor_failures_signal_service_shutdown(self):
        async def exercise(root, exclusive, failure):
            device = executor.Executor(self.config(root))
            device.fatal_failure = asyncio.get_running_loop().create_future()
            assignment = assigned_job(1, "pool", "repo")
            if exclusive:
                assignment.update(exclusive=True, deadline_epoch=time.time() + 60)
            device.accept_assigned_job(assignment)
            job = device.executor_jobs_by_slurm_id[1]
            stream = asyncio.StreamReader()
            error = TimeoutError("worker refused to stop") if failure == "stop" else OSError(failure)
            if failure == "stop":
                stream.feed_data(b'{invalid worker JSON}\n')
                device.stop_job_worker = AsyncMock(side_effect=error)
            else:
                stream.feed_data(b'{"type":"done","exit_code":0}\n')
            stream.feed_eof()
            job.job_worker_process = SimpleNamespace(
                stdout=stream, wait=AsyncMock(side_effect=error if failure == "wait" else None, return_value=0), pid=123,
            )
            device.send_to_submitter = AsyncMock(side_effect=error if failure == "send" else None)
            with patch.object(executor, "confirm_scope_stopped"):
                with self.assertRaises(type(error)) as raised:
                    await device.receive_job_worker_messages(job)
            self.assertIs(raised.exception, error)
            self.assertEqual(device.fatal_failure.done(), exclusive)
            if exclusive:
                self.assertIs(device.fatal_failure.result(), error)
                self.assertEqual(device.exclusive_workflow_id, "pool")
            else:
                device.fatal_failure.cancel()

        with tempfile.TemporaryDirectory() as directory:
            for exclusive in (False, True):
                for failure in ("stop", "wait", "send"):
                    with self.subTest(exclusive=exclusive, failure=failure):
                        asyncio.run(exercise(Path(directory), exclusive, failure))

    def test_cancellation_is_limited_to_the_selected_workflow(self):
        with tempfile.TemporaryDirectory() as directory:
            device = executor.Executor(self.config(Path(directory)))
            self.workflow_fixture(device, "one", 1, exited=False)
            self.workflow_fixture(device, "two", 2, exited=False)
            device.stop_cancelled_workflow_jobs("one")
            self.assertTrue(device.executor_jobs_by_slurm_id[1].cancel_requested)
            self.assertFalse(device.executor_jobs_by_slurm_id[2].cancel_requested)
            self.assert_workflow_resources(device, "two", present=True)

    def test_compute_cancel_checks_all_ids_and_waits_for_worker_ready(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            device.send_to_submitter = AsyncMock()
            for job_id in (1, 2):
                device.accept_assigned_job(assigned_job(job_id, "one", "repo") |
                                           {"source": "compute", "python_path": sys.executable, "identity": {},
                                            "deadline_epoch": time.time() + 60})
            device.accept_assigned_job(assigned_job(3, "ci", "repo"))
            target = device.executor_jobs_by_slurm_id[2]
            target.job_worker_process = Mock(returncode=None)
            reader = device.submitter_read_stream = asyncio.StreamReader()
            for workflow, task, job in [("one", "test-1", 2), ("other", "test-2", 2),
                                        ("ci", "test-3", 3), ("one", "test-2", 2)]:
                reader.feed_data((json.dumps({"type": "cancel_task", "workflow_id": workflow, "task_id": task,
                                              "job_id": job}) + "\n").encode())
            reader.feed_eof()
            await device.receive_submitter_messages()
            self.assertEqual([args.args[0]["type"] for args in device.send_to_submitter.await_args_list],
                             ["cancel_task_error"] * 3)
            self.assertEqual([job.cancel_requested for job in device.executor_jobs_by_slurm_id.values()],
                             [False, True, False])
            target.job_worker_process.terminate.assert_not_called()
            self.assertEqual(target.startup_exit_code(), 143)
            target.worker_ready = True
            device.stop_requested_job(target)
            target.job_worker_process.terminate.assert_called_once_with()
        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_completion_receipt_survives_a_failed_final_console_write(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            device.accept_assigned_job(assigned_job(17, "one", "repo") |
                                       {"source": "compute", "python_path": sys.executable, "identity": {}, "stream_console": True,
                                        "deadline_epoch": time.time() + 60})
            job = device.executor_jobs_by_slurm_id[17]
            device.create_job_result_dir(job)
            (job.job_result_dir / "console.log").write_bytes(b"last\n")
            device.send_to_submitter = AsyncMock(side_effect=BrokenPipeError)
            with self.assertRaises(BrokenPipeError):
                await device.record_job_completion(job, 143)
            self.assertEqual(device.send_to_submitter.await_args.args[0]["type"], "console")
            report = executor.read_task_outcome(device.paths, "one", "test-17", 17)
            self.assertEqual((report["exit_code"], report["cancelled"]), (143, False))
            with self.assertRaises(ValueError):
                executor.read_task_outcome(device.paths, "one", "other", 17)
        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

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
            first = self.workflow_fixture(device, "one", 1)
            second = self.workflow_fixture(device, "two", 2)

            async def send(message):
                self.assertEqual(message["type"], "report_ready")
                workflow_id = message["workflow_id"]
                self.assertNotIn("error", message)
                device.report_requests[workflow_id].set_result("copy failed" if workflow_id == "one" else None)

            device.send_to_submitter = send
            await device.finish_device_workflow("one")
            await device.finish_device_workflow("two")
            self.assertFalse(first.device_report_uploaded)
            self.assertTrue(first.device_workflow_result_dir.is_dir())
            self.assert_workflow_resources(device, "one", present=True)
            self.assert_workflow_resources(device, "two", present=False)
            self.assertFalse(second.device_workflow_result_dir.exists())
            self.assertTrue(first.closed)
            with self.assertRaisesRegex(ValueError, "already finished"):
                device.accept_assigned_job(assigned_job(3, "one", "repo"))

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_report_collection_error_keeps_data_and_other_workflows_running(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            first = self.workflow_fixture(device, "one", 1)
            self.workflow_fixture(device, "two", 2)
            collect = device.collect_device_workflow_report
            messages = []

            def collect_report(workflow):
                if workflow is first:
                    raise OSError("cannot collect report")
                return collect(workflow)

            async def send(message):
                messages.append(message)
                device.report_requests[message["workflow_id"]].set_result(message.get("error"))

            device.collect_device_workflow_report = collect_report
            device.send_to_submitter = send
            await device.finish_device_workflow("one")
            await device.finish_device_workflow("two")
            self.assertEqual(messages, [
                {"type": "report_ready", "workflow_id": "one", "error": "cannot collect report"},
                {"type": "report_ready", "workflow_id": "two"},
            ])
            self.assert_workflow_resources(device, "one", present=True)
            self.assert_workflow_resources(device, "two", present=False)
            self.assertTrue(device.executor_jobs_by_slurm_id[1].job_result_dir.is_dir())

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(exercise(Path(directory)))

    def test_cleanup_error_does_not_interrupt_other_workflows(self):
        async def exercise(root):
            device = executor.Executor(self.config(root))
            self.workflow_fixture(device, "one", 1)
            self.workflow_fixture(device, "two", 2)
            blocked = device.paths.workflow_environment("one").venv_dir.parent
            remove = shutil.rmtree

            def remove_tree(path, *args, **kwargs):
                if path == blocked:
                    raise PermissionError("cannot remove environment")
                return remove(path, *args, **kwargs)

            async def send(message):
                device.report_requests[message["workflow_id"]].set_result(None)

            device.send_to_submitter = send
            with patch.object(executor.shutil, "rmtree", side_effect=remove_tree):
                await device.finish_device_workflow("one")
                await device.finish_device_workflow("two")
            self.assertTrue(blocked.is_dir())
            self.assertFalse(device.paths.workflow_source("one").exists())
            self.assertNotIn("one", device.device_workflows_by_id)
            self.assert_workflow_resources(device, "two", present=False)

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
                # holds its workflow lock while another workflow of the same
                # repository installs into its own environment.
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
        assert acquired, "workflow's install lock must be available"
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
assert Path("source-version.txt").read_text() == source_version
print(json.dumps({
    "source": source_version,
    "source_dir": str(Path.cwd()),
    "prefix": sys.prefix,
    "virtual_env": os.environ["VIRTUAL_ENV"],
    "path_head": os.environ["PATH"].split(os.pathsep)[0],
    "pip_lock": os.environ["CI_PIP_LOCK"],
    "acquired": acquired,
    "packages": [name for name in ("braincell", "brainspike")
                 if importlib.util.find_spec(f"ci_venv_fixture_{name}") is not None],
}))
"""
                transfer = subprocess.run([*program, "receive-source", repository, workflow_id],
                                          input=source_archive({"case.py": source, "source-version.txt": version.encode()}),
                                          capture_output=True, check=True)
                self.assertEqual(transfer.stdout, b"")
                await send({"type": "source_ready", "workflow_id": workflow_id,
                            "repository": repository, "error": None})

            logs = {}

            async def completed(job_id, workflow_id, version, *, acquired, packages):
                await expect("done", job_id=job_id, exit_code=0)
                logs[job_id] = (ci_task_root / str(job_id) / "console.log").read_bytes()
                venv = env_root / workflow_id / ".venv"
                self.assertEqual(json.loads(logs[job_id]), {
                    "source": version, "source_dir": str(ci_task_root / "source" / workflow_id),
                    "prefix": str(venv), "virtual_env": str(venv),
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

            def assert_environments(*workflow_ids):
                self.assertEqual({path.name for path in env_root.iterdir()}, set(workflow_ids))
                for workflow_id in workflow_ids:
                    directory = env_root / workflow_id
                    self.assertTrue((directory / ".venv/bin/python").is_file())
                    self.assertTrue((directory / "pip.lock").is_file())
                    self.assertTrue((directory / ".venv-ready").is_file())

            def workflow_data_cleared(workflow_id):
                return all(not path.exists() for path in (
                    ci_task_root / "source" / workflow_id, env_root / workflow_id,
                    ci_task_root / "result" / workflow_id,
                    ci_task_root / "source/.locks" / f"{workflow_id}.lock",
                ))

            release_lock = ci_task_root / "12/temp/release-lock"
            try:
                await expect("ready", executor_name="node", compute_deadline_v3=True)
                controller_lock = root / "pip.lock"
                control_lock_inode = controller_lock.stat().st_ino
                self.assertFalse(env_root.exists())
                # Upgrading does not reuse or migrate the former device venv.
                create_venv_files(ci_task_root / ".venv")

                await submit(12, "bc-one", "braincell", "hold")
                await push_source("bc-one", "braincell", "bc-v1")
                await wait_until((release_lock.parent / "lock-held").is_file, "BC job did not acquire its lock")
                assert_environments("bc-one")

                await submit(13, "bc-one", "braincell", "probe")
                await completed(13, "bc-one", "bc-v1", acquired=False, packages=["braincell"])

                # A different workflow of the same repository can prepare and
                # run on this node while the first still holds its lock.
                await submit(21, "bc-two", "braincell", "probe")
                await push_source("bc-two", "braincell", "bc-v2")
                await completed(21, "bc-two", "bc-v2", acquired=True, packages=[])
                await submit(22, "bc-two", "braincell", "install")
                await completed(22, "bc-two", "bc-v2", acquired=True, packages=["braincell"])
                await submit(23, "bc-two", "braincell", "probe")
                await completed(23, "bc-two", "bc-v2", acquired=True, packages=["braincell"])
                assert_environments("bc-one", "bc-two")
                await finish("bc-two", [21, 22, 23])
                await wait_until(lambda: workflow_data_cleared("bc-two"), "finished workflow not cleaned up")
                assert_environments("bc-one")
                self.assertTrue((ci_task_root / "source/bc-one/source-version.txt").is_file())

                release_lock.touch()
                await completed(12, "bc-one", "bc-v1", acquired=True, packages=["braincell"])
                await finish("bc-one", [12, 13])
                await wait_until(lambda: workflow_data_cleared("bc-one"), "first workflow not cleaned up")
                assert_environments()
                self.assertTrue((ci_task_root / ".venv").is_dir())
                self.assertEqual(controller_lock.stat().st_ino, control_lock_inode)

                # After the device is idle a fresh batch must install into a
                # new environment; the former repo module cannot be reused.
                await submit(31, "bc-next", "braincell", "probe")
                await push_source("bc-next", "braincell", "bc-v2")
                await completed(31, "bc-next", "bc-v2", acquired=True, packages=[])
                assert_environments("bc-next")
                await finish("bc-next", [31])
                await wait_until(lambda: workflow_data_cleared("bc-next"), "new workflow not cleaned up")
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
    def test_ci_worker_uses_only_the_declared_pytest_events(self):
        for filename in (None, "artifacts/custom.jsonl"):
            with self.subTest(filename=filename), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                command = [sys.executable, "-c",
                           'import os,pathlib; path=os.environ.get("CI_PYTEST_EVENT_FILE"); '
                           'print(pathlib.Path(path).relative_to(os.environ["CI_JOB_RESULT_DIR"]) if path else "plain")']
                spec = self.job_spec(root, command) | {"pytest_event_file": filename}
                run = subprocess.run([sys.executable, job_worker.__file__], input=json.dumps(spec), text=True,
                                     capture_output=True, env=self.worker_environment(root), check=True)
                messages = [json.loads(line)["type"] for line in run.stdout.splitlines()]
                self.assertEqual(messages, ["progress", "progress", "done"] if filename else ["started", "done"])
                self.assertEqual((root / "job/console.log").read_text().strip(), filename or "plain")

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
            "pip_lock_path": str(root / "pip.lock"), "venv_scope": "workflow", "task_command": command,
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
        systemctl.write_text('#!/bin/sh\nif [ "$2" = show ]; then\n'
                             'printf "LoadState=not-found\\nActiveState=inactive\\nSubState=dead\\n"\nfi\nexit 0\n')
        systemctl.chmod(0o755)
        return {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"]}

    def test_worker_environment_scope_is_authoritative_and_legacy_safe(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            spec = self.job_spec(root, ["true"])
            spec["task_environment"] = {"CI_VENV_SCOPE": "repository",
                                        "VIRTUAL_ENV": "/wrong", "CI_PIP_LOCK": "/wrong"}
            env = job_worker.build_job_environment(spec)
            self.assertEqual(env["CI_VENV_SCOPE"], "workflow")
            self.assertEqual(env["VIRTUAL_ENV"], str(root / "venv"))
            self.assertEqual(env["CI_PIP_LOCK"], str(root / "pip.lock"))
            del spec["venv_scope"]
            spec["task_environment"]["CI_VENV_SCOPE"] = "workflow"
            self.assertEqual(job_worker.build_job_environment(spec)["CI_VENV_SCOPE"], "repository")
            spec["venv_scope"] = "unknown"
            with self.assertRaises(ValueError):
                job_worker.build_job_environment(spec)

    def test_worker_json_round_trip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            command = [sys.executable, "-c", """
import json, os, pathlib
assert os.environ['CUDA_VISIBLE_DEVICES'] == ''
assert os.environ['CUDA_DEVICE_ORDER'] == 'PCI_BUS_ID'
assert os.environ['CI_VENV_SCOPE'] == 'workflow'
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

    def test_exclusive_scope_confirmation_rejects_unknown_or_active_state(self):
        scope = "ci-job-1-123.scope"
        for output, successful in (
            ("LoadState=loaded\nActiveState=inactive\nSubState=dead\n", True),
            ("LoadState=not-found\nActiveState=inactive\nSubState=dead\n", True),
            ("LoadState=loaded\nActiveState=active\nSubState=running\n", False), ("", False),
        ):
            with self.subTest(output=output), patch.object(job_worker.subprocess, "run", side_effect=[
                subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 0, stdout=output),
            ]) as run:
                if successful:
                    job_worker.confirm_scope_stopped(scope)
                else:
                    with self.assertRaises(job_worker.ScopeCleanupError):
                        job_worker.confirm_scope_stopped(scope)
                self.assertEqual(run.call_args_list[0].args[0], ["systemctl", "--user", "stop", scope])
                self.assertEqual(run.call_args_list[1].args[0][:4], ["systemctl", "--user", "show", scope])

    def test_exclusive_normal_exit_verifies_scope_even_when_launcher_already_exited(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = {**self.job_spec(Path(directory), ["true"]), "exclusive": True,
                    "deadline_epoch": time.time() + 60}
            process = Mock()
            process.poll.return_value = 0
            with patch.object(job_worker, "start_job_test_process", return_value=process), \
                    patch.object(job_worker, "monitor_job_test_process", return_value=0), \
                    patch.object(job_worker, "confirm_scope_stopped") as confirm:
                self.assertEqual(job_worker.run_job_worker(spec, threading.Event()), 0)
                confirm.assert_called_once_with(job_worker.job_scope_name(1, os.getpid()))

    def test_exclusive_soft_deadline_stops_work_and_preserves_timeout_result(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            command = [sys.executable, "-c", "import os,pathlib,time; pathlib.Path('test.pid').write_text(str(os.getpid())); time.sleep(30)"]
            spec = {**self.job_spec(root, command), "exclusive": True,
                    "deadline_epoch": time.time() + 2}
            process = subprocess.run([sys.executable, job_worker.__file__], input=json.dumps(spec),
                                     text=True, capture_output=True, env=self.worker_environment(root), timeout=10)
            self.assertEqual(process.returncode, 124, process.stderr)
            self.assertEqual(json.loads(process.stdout.splitlines()[-1]), {"type": "done", "exit_code": 124})
            self.assertTrue((root / "test.pid").is_file())
            with self.assertRaises(ProcessLookupError):
                os.kill(int((root / "test.pid").read_text()), 0)


if __name__ == "__main__":
    unittest.main()
