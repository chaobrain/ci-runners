import asyncio
import io
import json
import os
import shlex
import tarfile
import tempfile
import time
import unittest
from dataclasses import replace
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

from submitter import (
    Slurm,
    SlurmJob,
    Submitter,
    SubmitterConfig,
    executor_ssh_command,
    parse_slurm_job_allocation,
    prepare_repository_source,
    slurm_resource_args,
    submit_ci_task_list,
)


class MemoryWriter:
    def __init__(self):
        self.messages = []

    def write(self, data):
        self.messages.append(json.loads(data))

    async def drain(self):
        pass

    def close(self):
        pass


def config(root):
    return SubmitterConfig(root, root / "slurm/bin", root / "slurm/etc/slurm.conf", frozenset({"node-a"}),
                           cpu_partitions="cpu", gpu_partitions="gpu")


class SlurmAllocationTest(unittest.IsolatedAsyncioTestCase):
    def test_partition_comes_from_configuration_or_explicit_request(self):
        settings = replace(config(Path("/tmp")), cpu_partitions="", gpu_partitions="")
        resources = {"cpus": 2, "gpus": 0, "memory": "1G", "minutes": 5}
        with self.assertRaisesRegex(ValueError, "no Slurm partition"):
            slurm_resource_args(settings, resources)
        self.assertIn("--partition=chosen", slurm_resource_args(settings, {**resources, "partition": "chosen"}))

    def test_parse_concrete_cpu_gpu_and_memory_allocations(self):
        resources = {"cpus": 4, "gpus": 2}
        self.assertEqual(parse_slurm_job_allocation(
            "JobId=42 JobState=RUNNING\n    Nodes=node-a CPU_IDs=2-3,10-11 Mem=16384 GRES=gpu:example-gpu:2(IDX:1,3)\n",
            resources,
        ), {"executor_name": "node-a", "cpu_ids": [2, 3, 10, 11], "gpu_ids": [1, 3], "memory": 16384})
        self.assertEqual(parse_slurm_job_allocation(
            "    Nodes=node-a CPU_IDs=4-5 Mem=8192 GRES=\n", {"cpus": 2, "gpus": 0},
        )["gpu_ids"], [])

    async def test_submit_external_job_and_query(self):
        slurm = Slurm(config(Path("/tmp")))
        slurm.run = AsyncMock(return_value="42;cluster\n")
        resources = {"cpus": 2, "gpus": 2, "memory": "16G", "minutes": 30, "node": "node-a"}
        self.assertEqual(await slurm.submit_slurm_external_job(resources, "wf", "task"), 42)
        command = slurm.run.await_args.args
        for arg in ("sbatch", "--external", "--parsable", "--nodes=1", "--cpus-per-task=2",
                    "--gres=gpu:2", "--nodelist=node-a", "--partition=gpu"):
            self.assertIn(arg, command)
        slurm.run.return_value = "42|RUNNING\n43|PENDING\n"
        self.assertEqual(await slurm.query_slurm_jobs({42}), {42: "RUNNING"})

    def test_controller_initiated_ssh_command(self):
        settings = replace(config(Path("/tmp/core space")), executors={
            "node-a": {"ssh_target": "runner@node", "executor_root": "/tmp/executor space"},
        })
        command = executor_ssh_command(settings, "node-a", "receive-source", "repo", "workflow-one")
        self.assertEqual(command[:-1], [
            "ssh", "-T", "-i", "/tmp/core space/ssh/node-a/id_ed25519", "-o", "IdentitiesOnly=yes",
            "-o", "BatchMode=yes", "runner@node",
        ])
        self.assertEqual(shlex.split(command[-1]), ["/tmp/executor space/executor/run.sh", "receive-source", "repo", "workflow-one"])


class SubmitterClientTest(unittest.TestCase):
    def test_selection_is_saved_when_the_daemon_accepts_even_a_failing_run(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = config(Path(directory))
            workflow_id = "20261128-120000-repo-CI"
            report = settings.workflow_result_root / workflow_id
            report.mkdir(parents=True)
            messages = [{"type": "submitted", "workflow_id": workflow_id, "report_dir": str(report)},
                        {"type": "result", "success": False, "report_dir": str(report)}]
            response = b"".join((json.dumps(message) + "\n").encode() for message in messages)
            selection = {"mode": "affected", "selected_tests": ["pkg/a_test.py"], "shards": [0]}
            output = io.BytesIO()
            with patch("submitter.connect_submitter") as connect, \
                    patch("submitter.sys.stdout", SimpleNamespace(buffer=output)):
                connection = connect.return_value.__enter__.return_value
                connection.makefile.return_value = io.BytesIO(response)
                self.assertEqual(submit_ci_task_list(settings, [], {"selection": selection}), 1)
            self.assertEqual(json.loads((report / "selection.json").read_text()), selection)
            self.assertEqual(output.getvalue(), response)

    def test_actions_output_formats_once_and_returns_declared_reports(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            settings = config(root)
            workflow_id = "workflow-one"
            report = settings.workflow_result_root / workflow_id
            report.mkdir(parents=True)
            summary = {"tasks": {"check": {"pytest": {"passed": 1}, "failures": []}},
                       "reports": {"junit": {"status": "COLLECTED"}}, "errors": []}
            (report / "summary.json").write_text(json.dumps(summary))
            (report / "item_durations.json").write_text("{}")
            (report / "artifacts.json").write_text("{}")
            messages = [{"type": "submitted", "workflow_id": workflow_id, "report_dir": str(report)},
                        {"type": "result", "workflow_id": workflow_id, "success": True, "report_dir": str(report),
                         "job_results": [{"task_id": "check", "state": "PASSED"}]}]
            response = b"".join((json.dumps(message) + "\n").encode() for message in messages)
            tasks = [{"task_id": "check", "resources": {"cpus": 1}}]
            context = {"repository_name": "repo", "workflow_name": "CI", "reporting": {"version": 1}}
            output = io.StringIO()
            with patch("submitter.connect_submitter") as connect, redirect_stdout(output), \
                    patch.dict(os.environ, {"GITHUB_OUTPUT": str(root / "outputs"),
                                            "GITHUB_STEP_SUMMARY": str(root / "summary")}):
                connection = connect.return_value.__enter__.return_value
                connection.makefile.return_value = io.BytesIO(response)
                self.assertEqual(submit_ci_task_list(settings, tasks, context, "actions"), 0)
            self.assertIn("Slurm CI: Passed", output.getvalue())
            self.assertNotIn('"type": "result"', output.getvalue())
            self.assertIn("1 passed", (root / "summary").read_text())
            outputs = dict(line.split("=", 1) for line in (root / "outputs").read_text().splitlines())
            self.assertEqual(outputs, {"report_dir": str(report), "summary_report": str(report / "summary.json"),
                                       "item_durations": str(report / "item_durations.json"),
                                       "artifacts_manifest": str(report / "artifacts.json")})
            # A newer CLI must not accept success from an older daemon which
            # ignored the 3.1 reporting declarations.
            (report / "item_durations.json").unlink()
            with patch("submitter.connect_submitter") as connect, redirect_stdout(io.StringIO()), \
                    patch.dict(os.environ, {"GITHUB_OUTPUT": str(root / "outputs"),
                                            "GITHUB_STEP_SUMMARY": str(root / "summary")}):
                connection = connect.return_value.__enter__.return_value
                connection.makefile.return_value = io.BytesIO(response)
                self.assertEqual(submit_ci_task_list(settings, tasks, context, "actions"), 1)


class WorkflowSourceTest(unittest.TestCase):
    def test_snapshot_is_prepared_once_without_replacing_it(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            checkout = root / "checkout"
            checkout.mkdir()
            (checkout / "version").write_text("first")
            (checkout / ".venv").mkdir()
            destination = root / "source" / "one"
            prepare_repository_source(checkout, destination)
            self.assertFalse((destination / ".venv").exists())
            (checkout / "version").write_text("second")
            with self.assertRaises(FileExistsError):
                prepare_repository_source(checkout, destination)
            self.assertEqual((destination / "version").read_text(), "first")

    def test_snapshot_excludes_controller_python_caches(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            checkout = root / "checkout"
            excluded = (".venv/bin/python", ".pytest_cache/v/cache/nodeids",
                        "package/__pycache__/module.cpython-313.pyc",
                        "package/__pycache__/test_module.cpython-313-pytest-9.1.1.pyc",
                        "package/.pytest_cache/README.md", "package/legacy.pyc", "legacy.pyo")
            retained = ("pyproject.toml", "package/module.py", "package/test_module.py",
                        "package/data/expected.json", "package/data/example.pyc.txt")
            for relative in (*excluded, *retained):
                path = checkout / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(relative)
            destination = root / "source" / "one"
            prepare_repository_source(checkout, destination)
            for relative in (".venv", ".pytest_cache", "package/__pycache__", "package/.pytest_cache"):
                with self.subTest(excluded_directory=relative):
                    self.assertFalse((destination / relative).exists())
            for relative in excluded:
                with self.subTest(excluded=relative):
                    self.assertFalse((destination / relative).exists())
                    self.assertEqual((checkout / relative).read_text(), relative)
            for relative in retained:
                with self.subTest(retained=relative):
                    self.assertEqual((destination / relative).read_text(), relative)

    def test_failed_snapshot_copy_is_not_published(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            checkout = root / "checkout"
            checkout.mkdir()
            destination = root / "source" / "one"

            def interrupted_copy(_checkout, staging, **_kwargs):
                staging.mkdir()
                (staging / "partial").touch()
                raise OSError("copy interrupted")

            with patch("submitter.shutil.copytree", side_effect=interrupted_copy):
                with self.assertRaisesRegex(OSError, "copy interrupted"):
                    prepare_repository_source(checkout, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(destination.parent.iterdir()), [])


class WorkflowIdentifierTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        checkout = root / "checkout"
        checkout.mkdir()
        self.submitter = Submitter(config(root))
        self.tasks = [{"task_id": "test", "command": ["python3", "-m", "pytest"],
                       "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}}]
        self.context = {"repository_name": "repo", "workflow_name": "Main CI",
                        "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(checkout)}
        self.prefix = "20261127-120000-repo-Main-CI-"

    async def enqueue(self, writer=None):
        return await self.submitter.enqueue_ci_task_list(self.tasks, self.context, writer or MemoryWriter())

    async def test_generic_reports_participate_in_the_final_verdict(self):
        task = {**self.tasks[0], "group": "reference", "reports": {"artifacts": {"database": "temp/db"}}}
        for present in (True, False):
            writer = MemoryWriter()
            workflow = await self.submitter.enqueue_ci_task_list(
                [task], {**self.context, "reporting": {"version": 1}}, writer,
            )
            job_id = 101 + int(present)
            workflow.slurm_job_ids.append(job_id)
            job = SlurmJob(job_id, workflow.workflow_id, task,
                           {"executor_name": "node-a", "cpu_ids": [0], "gpu_ids": [], "memory": 1024})
            job.dispatched_to_executor = job.finished = True
            job.execution_exit_code = 0
            job.conclusion = "PASSED"
            self.submitter.slurm_jobs_by_id[job_id] = job
            directory = workflow.workflow_result_dir / "node-a" / str(job_id) / "temp"
            directory.mkdir(parents=True)
            if present:
                (directory / "db").write_bytes(b"opaque")
            await self.submitter.finalize_workflow(workflow)
            result = writer.messages[-1]
            self.assertEqual(result["success"], present)
            self.assertEqual(result["job_results"][0]["group"], "reference")
            summary = json.loads((workflow.workflow_result_dir / "summary.json").read_text())
            self.assertEqual(bool(summary["errors"]), not present)
            self.assertEqual(json.loads((workflow.workflow_result_dir / "artifacts.json").read_text()),
                             {"test": {"database": f"node-a/{job_id}/temp/db"}} if present else {})

    async def test_same_second_submissions_reserve_different_results(self):
        writers = [MemoryWriter(), MemoryWriter()]
        first, second = await asyncio.gather(*(self.enqueue(writer) for writer in writers))
        self.assertNotEqual(first.workflow_id, second.workflow_id)
        for workflow, writer in zip((first, second), writers):
            self.assertRegex(workflow.workflow_id, rf"^{self.prefix}[0-9a-f]{{32}}$")
            self.assertTrue(workflow.workflow_result_dir.is_dir())
            self.assertIs(self.submitter.workflows_by_id[workflow.workflow_id], workflow)
            self.assertEqual(writer.messages[0]["workflow_id"], workflow.workflow_id)
            self.assertEqual(writer.messages[0]["report_dir"], str(workflow.workflow_result_dir))
        self.assertNotEqual(first.workflow_result_dir, second.workflow_result_dir)
        self.assertNotEqual(first.repository_source_dir, second.repository_source_dir)
        for workflow in (first, second):
            self.assertEqual(workflow.repository_source_dir,
                             self.submitter.config.repository_source_root / workflow.workflow_id)
        self.assertEqual(list(self.submitter.pending_workflow_queue), [first.workflow_id, second.workflow_id])

    async def test_same_repository_workflows_prepare_and_submit_independently(self):
        checkout = Path(self.context["ci_checkout_dir"])
        (checkout / "version").write_text("first")
        other_checkout = checkout.with_name("other-checkout")
        other_checkout.mkdir()
        (other_checkout / "version").write_text("second")
        first = await self.enqueue()
        second = await self.submitter.enqueue_ci_task_list(
            self.tasks, {**self.context, "ci_checkout_dir": str(other_checkout)}, MemoryWriter(),
        )
        self.submitter.slurm.submit_slurm_external_job = AsyncMock(side_effect=[101, 102])
        await self.submitter.submit_queued_ci_workflows()
        await asyncio.gather(*self.submitter.background_tasks)
        self.assertEqual(list(self.submitter.pending_workflow_queue), [])
        for workflow, version in ((first, "first"), (second, "second")):
            self.assertEqual(workflow.workflow_phase, "EXECUTING")
            self.assertTrue(workflow.source_prepared)
            self.assertEqual((workflow.repository_source_dir / "version").read_text(), version)
            self.assertEqual(len(workflow.slurm_job_ids), 1)
            self.assertEqual(self.submitter.slurm_jobs_by_id[workflow.slurm_job_ids[0]].workflow_id,
                             workflow.workflow_id)
        job = self.submitter.slurm_jobs_by_id[first.slurm_job_ids[0]]
        job.finished = True
        job.execution_exit_code = 0
        first.workflow_phase = "COLLECTING_REPORTS"
        await self.submitter.finalize_workflow(first)
        self.assertFalse(first.repository_source_dir.exists())
        self.assertEqual((second.repository_source_dir / "version").read_text(), "second")
        self.assertEqual(second.workflow_phase, "EXECUTING")

    async def test_cancellation_releases_only_the_selected_workflow(self):
        first, second = await self.enqueue(), await self.enqueue()
        self.submitter.slurm.submit_slurm_external_job = AsyncMock(side_effect=[101, 102])
        self.submitter.slurm.release_slurm_job = AsyncMock()
        await self.submitter.submit_queued_ci_workflows()
        await asyncio.gather(*self.submitter.background_tasks)
        await self.submitter.cancel_ci_workflow(first, "cancelled by client", kind="cancelled")
        await asyncio.gather(*self.submitter.background_tasks)
        self.submitter.slurm.release_slurm_job.assert_awaited_once_with(first.slurm_job_ids[0])
        self.assertTrue(first.cancelled)
        self.assertEqual(first.workflow_phase, "FINISHED")
        self.assertFalse(second.cancelled)
        self.assertEqual(second.workflow_phase, "EXECUTING")
        self.assertFalse(self.submitter.slurm_jobs_by_id[second.slurm_job_ids[0]].finished)
        self.assertTrue(second.repository_source_dir.is_dir())

    async def test_report_commands_serialize_without_blocking_workflow_submission(self):
        first, second = await self.enqueue(), await self.enqueue()
        first_started, release_first, second_waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
        events = []

        async def report_commands(workflow, _index):
            events.append((workflow.workflow_id, "start"))
            if workflow is first:
                first_started.set()
                await release_first.wait()
            events.append((workflow.workflow_id, "end"))

        async def second_report():
            second_waiting.set()
            await self.submitter.run_workflow_report_steps(second, second.workflow_result_dir / "job_index.json")

        self.submitter.run_report_commands = report_commands
        first_report = asyncio.create_task(self.submitter.run_workflow_report_steps(
            first, first.workflow_result_dir / "job_index.json",
        ))
        await first_started.wait()
        pending_report = asyncio.create_task(second_report())
        await second_waiting.wait()
        try:
            self.assertEqual(events, [(first.workflow_id, "start")])
            self.submitter.prepare_and_submit_workflow = AsyncMock()
            await self.submitter.submit_queued_ci_workflows()
            await asyncio.gather(*self.submitter.background_tasks)
            self.assertEqual(self.submitter.prepare_and_submit_workflow.await_count, 2)
            self.assertEqual((first.workflow_phase, second.workflow_phase), ("EXECUTING", "EXECUTING"))
            self.assertFalse(pending_report.done())
        finally:
            release_first.set()
            await asyncio.gather(first_report, pending_report)
        self.assertEqual(events, [(first.workflow_id, "start"), (first.workflow_id, "end"),
                                  (second.workflow_id, "start"), (second.workflow_id, "end")])

    async def test_cancelled_workflow_skips_report_after_waiting_for_lock(self):
        workflow = await self.enqueue()
        self.submitter.run_report_commands = AsyncMock()
        async with self.submitter.report_command_lock:
            report = asyncio.create_task(self.submitter.run_workflow_report_steps(
                workflow, workflow.workflow_result_dir / "job_index.json",
            ))
            await asyncio.sleep(0)
            self.assertFalse(report.done())
            workflow.cancelled = True
        await report
        self.submitter.run_report_commands.assert_not_awaited()

    async def test_existing_result_directory_is_never_reused(self):
        previous, fresh = UUID(int=1), UUID(int=2)
        old_result = self.submitter.config.workflow_result_root / (self.prefix + previous.hex)
        old_result.mkdir(parents=True)
        (old_result / "summary.json").write_text("previous report")
        with patch("submitter.uuid4", side_effect=[previous, fresh]):
            workflow = await self.enqueue()
        self.assertEqual(workflow.workflow_id, self.prefix + fresh.hex)
        self.assertTrue(workflow.workflow_result_dir.is_dir())
        self.assertEqual((old_result / "summary.json").read_text(), "previous report")

    async def test_id_remains_reserved_in_memory(self):
        previous, fresh = UUID(int=3), UUID(int=4)
        with patch("submitter.uuid4", side_effect=[previous, previous, fresh]):
            first = await self.enqueue()
            first.workflow_result_dir.rmdir()
            second = await self.enqueue()
        self.assertIs(self.submitter.workflows_by_id[first.workflow_id], first)
        self.assertEqual(second.workflow_id, self.prefix + fresh.hex)


class SubmitterLifecycleTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        checkout = root / "checkout"
        checkout.mkdir()
        self.slurm = Slurm(config(root))
        self.slurm.release_slurm_job = AsyncMock()
        self.submitter = Submitter(config(root), self.slurm)
        self.ci_writer, self.executor_writer = MemoryWriter(), MemoryWriter()
        self.submitter.executor_channels_by_name["node-a"] = self.executor_writer
        ci_task = {
            "task_id": "test", "command": ["python3", "-m", "pytest"],
            "resources": {"cpus": 2, "gpus": 0, "memory": "16G", "minutes": 30},
        }
        context = {
            "repository_name": "repo", "workflow_name": "CI",
            "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(checkout),
        }
        self.workflow = await self.submitter.enqueue_ci_task_list([ci_task], context, self.ci_writer)
        self.workflow.workflow_phase = "EXECUTING"
        self.workflow.submission_complete = True
        self.workflow.slurm_job_ids.append(42)
        self.job = SlurmJob(42, self.workflow.workflow_id, ci_task, {
            "executor_name": "node-a", "cpu_ids": [0, 1], "gpu_ids": [], "memory": 16384,
        })
        self.submitter.slurm_jobs_by_id[42] = self.job
        await self.submitter.send_job_to_executor(self.workflow, self.job)

    async def test_structured_lifecycle_retains_legacy_protocol(self):
        event = self.ci_writer.messages[-1]
        self.assertEqual((event["type"], event["event"]), ("log", "job_state"))
        self.assertEqual(event["job"]["state"], "ALLOCATED")
        self.assertEqual(event["job"]["allocation"], {"cpus": 2, "gpus": 0, "memory_mib": 16384})
        progress = {"passed": 3, "failed": 1, "skipped": 0, "elapsed_seconds": 5.2}
        await self.submitter.handle_executor_message("node-a", {"type": "progress", "jobs": [
            {"job_id": 42, "progress": progress},
        ]})
        job = self.ci_writer.messages[-1]["jobs"][0]
        self.assertEqual((job["executor_name"], job["state"], job["progress"]), ("node-a", "RUNNING", progress))
        await self.submitter.handle_executor_message("node-a", {"type": "done", "job_id": 42, "exit_code": 1})
        final = self.submitter.job_index(self.workflow)[0]
        self.assertEqual((final["state"], final["exit_code"], final["elapsed_seconds"]), ("FAILED", 1, 5.2))
        self.assertEqual(self.workflow.issues[0]["kind"], "task")

    async def test_infrastructure_failure_and_heartbeat(self):
        self.workflow.last_heartbeat = time.monotonic() - 61
        await self.submitter.report_workflow_status()
        self.assertEqual((self.ci_writer.messages[-1]["type"], self.ci_writer.messages[-1]["event"]),
                         ("log", "workflow_status"))
        await self.submitter.handle_executor_message("node-a", {"type": "done", "job_id": 42,
                                                            "exit_code": 1, "failure_kind": "infrastructure"})
        self.assertEqual(self.submitter.job_index(self.workflow)[0]["state"], "INFRA_ERROR")

    async def test_done_during_queue_query_is_not_slurm_failure(self):
        queried, finish_query = asyncio.Event(), asyncio.Event()

        async def query(_ids):
            queried.set()
            await finish_query.wait()
            return {}

        self.slurm.query_slurm_jobs = query
        poll = asyncio.create_task(self.submitter.poll_slurm_allocations())
        await queried.wait()
        await self.submitter.record_executor_job_done(self.job, 0)
        finish_query.set()
        await poll
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertFalse(self.workflow.cancelled)
        self.assertEqual(self.workflow.workflow_phase, "COLLECTING_REPORTS")
        self.assertEqual(self.executor_writer.messages[-1]["type"], "finish")

    async def test_slurm_timeout_stops_executor_and_waits_for_done(self):
        self.slurm.query_slurm_jobs = AsyncMock(return_value={42: "TIMEOUT"})
        await self.submitter.poll_slurm_allocations()
        self.assertTrue(self.workflow.cancelled)
        self.assertFalse(self.job.finished)
        self.assertEqual(self.workflow.workflow_phase, "EXECUTING")
        self.assertEqual(self.executor_writer.messages[-1]["type"], "cancel")
        await self.submitter.record_executor_job_done(self.job, 143)
        self.slurm.release_slurm_job.assert_not_awaited()
        self.assertEqual(self.executor_writer.messages[-1]["type"], "finish")

    async def wait_for_background(self):
        while self.submitter.background_tasks:
            await asyncio.gather(*self.submitter.background_tasks)

    async def test_source_requested_then_report_pulled_by_submitter(self):
        source = self.workflow.repository_source_dir
        source.mkdir(parents=True)
        (source / "sample.py").write_text("sample")
        self.workflow.source_prepared = True
        workflow_id = self.workflow.workflow_id

        async def transfer(node, action, *arguments, **streams):
            self.assertEqual(node, "node-a")
            if action == "receive-source":
                self.assertEqual(arguments, ("repo", workflow_id))
                with tarfile.open(fileobj=streams["stdin"], mode="r:*") as archive:
                    self.assertEqual(archive.getnames(), ["sample.py"])
                    self.assertEqual(archive.extractfile("sample.py").read(), b"sample")
            else:
                self.assertEqual((action, arguments), ("send-report", (workflow_id,)))
                with tarfile.open(fileobj=streams["stdout"], mode="w") as archive:
                    fixture = tarfile.TarInfo("42/report.txt")
                    fixture.size = len(b"result")
                    archive.addfile(fixture, io.BytesIO(b"result"))

        self.submitter.transfer_ssh = transfer
        await self.submitter.handle_executor_message("node-a", {
            "type": "source_request", "workflow_id": workflow_id, "repository": "repo",
        })
        await self.wait_for_background()
        self.assertEqual(self.executor_writer.messages[-1], {
            "type": "source_ready", "workflow_id": workflow_id, "repository": "repo", "error": None,
        })
        await self.submitter.record_executor_job_done(self.job, 0)
        await self.submitter.handle_executor_message("node-a", {"type": "report_ready", "workflow_id": workflow_id})
        await self.wait_for_background()
        self.assertEqual(self.executor_writer.messages[-1], {
            "type": "report_received", "workflow_id": workflow_id, "error": None,
        })
        self.assertEqual((self.workflow.workflow_result_dir / "node-a/42/report.txt").read_text(), "result")
        self.assertTrue(self.ci_writer.messages[-1]["success"])
        self.assertEqual(self.ci_writer.messages[-1]["report_states"], {"node-a": "COLLECTED"})
        self.assertFalse(source.exists())

    async def test_duplicate_pending_source_request_uses_one_transfer(self):
        source = self.workflow.repository_source_dir
        source.mkdir(parents=True)
        (source / "file").touch()
        started, release = asyncio.Event(), asyncio.Event()

        async def transfer(*_args, **_kwargs):
            started.set()
            await release.wait()

        self.submitter.transfer_ssh = AsyncMock(side_effect=transfer)
        message = {"type": "source_request", "workflow_id": self.workflow.workflow_id, "repository": "repo"}
        await self.submitter.handle_executor_message("node-a", message)
        await started.wait()
        try:
            await self.submitter.handle_executor_message("node-a", message)
            self.assertEqual(self.workflow.source_transfers_in_flight, {"node-a"})
        finally:
            release.set()
            await self.wait_for_background()
        self.assertEqual(self.submitter.transfer_ssh.await_count, 1)
        self.assertEqual(self.workflow.source_transfers_in_flight, set())

    async def test_finalization_retains_snapshot_with_outstanding_transfer(self):
        source = self.workflow.repository_source_dir
        source.mkdir(parents=True)
        self.workflow.source_prepared = True
        self.workflow.source_transfers_in_flight.add("node-a")
        self.workflow.cancelled = True
        self.job.finished = True
        self.job.execution_exit_code = 1
        await self.submitter.finalize_workflow(self.workflow)
        self.assertTrue(source.is_dir())
        self.assertFalse(self.ci_writer.messages[-1]["success"])

    async def test_report_collection_error_does_not_pull_incomplete_report(self):
        await self.submitter.record_executor_job_done(self.job, 0)
        self.submitter.transfer_ssh = AsyncMock()
        await self.submitter.handle_executor_message("node-a", {
            "type": "report_ready", "workflow_id": self.workflow.workflow_id, "error": "cannot collect report",
        })
        await self.wait_for_background()
        self.submitter.transfer_ssh.assert_not_awaited()
        self.assertEqual(self.executor_writer.messages[-1], {
            "type": "report_received", "workflow_id": self.workflow.workflow_id, "error": "cannot collect report",
        })
        self.assertEqual(self.workflow.workflow_phase, "FINISHED")
        self.assertFalse(self.ci_writer.messages[-1]["success"])
        self.assertEqual(self.ci_writer.messages[-1]["report_states"], {"node-a": "FAILED"})

    async def test_report_ssh_error_returns_failure(self):
        await self.submitter.record_executor_job_done(self.job, 0)
        self.submitter.transfer_ssh = AsyncMock(side_effect=RuntimeError("SSH failed"))
        await self.submitter.handle_executor_message("node-a", {
            "type": "report_ready", "workflow_id": self.workflow.workflow_id,
        })
        await self.wait_for_background()
        self.assertEqual(self.executor_writer.messages[-1]["error"], "SSH failed")
        self.assertEqual(self.workflow.workflow_phase, "FINISHED")
        self.assertFalse(self.ci_writer.messages[-1]["success"])
        self.assertEqual(self.ci_writer.messages[-1]["report_states"], {"node-a": "FAILED"})


if __name__ == "__main__":
    unittest.main()
