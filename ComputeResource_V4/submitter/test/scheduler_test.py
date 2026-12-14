"""CI admission and scheduling through the real CLI, with local Slurm and SSH fixtures."""
import asyncio
import io
import json
import os
import sys
import tarfile
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

from client_paths import CI_CLIENT_DIR
from scheduler import Scheduler, Slurm, WorkflowAdapter, WorkflowContext
from ci.server import CIServer
from ci_server_test import MemoryWriter, config


class WorkflowRegistrationTest(unittest.IsolatedAsyncioTestCase):
    async def test_ready_notification_is_idempotent_before_and_after_dispatch(self):
        with tempfile.TemporaryDirectory() as directory:
            scheduler = Scheduler(config(Path(directory)))
            adapter = AsyncMock(spec=WorkflowAdapter)
            adapter.prepare_source.side_effect = OSError("snapshot unavailable")
            adapter.infrastructure_failure.side_effect = scheduler.cancel_workflow
            for source, phase in (("ci", "REGISTERED"), ("compute", "UPLOADING")):
                with self.subTest(source=source):
                    workflow = scheduler.register_workflow(
                        source=source, submitter=source, context=WorkflowContext("batch", ""),
                        tasks=[{"task_id": "one", "resources": {}}], adapter=adapter,
                    )
                    self.assertEqual(workflow.workflow_phase, phase)
                    self.assertFalse(scheduler.pending_workflow_queue)
                    self.assertTrue(scheduler.enqueue_workflow(workflow))
                    self.assertFalse(scheduler.enqueue_workflow(workflow))
                    self.assertEqual(list(scheduler.pending_workflow_queue), [workflow.workflow_id])
                    await scheduler.submit_queued_workflows()
                    self.assertEqual(workflow.workflow_phase, "EXECUTING")
                    self.assertFalse(scheduler.enqueue_workflow(workflow))
                    while scheduler.background_tasks:
                        await asyncio.gather(*tuple(scheduler.background_tasks))
                    adapter.prepare_source.assert_awaited_once_with(workflow)
                    adapter.prepare_source.reset_mock()
                    self.assertEqual(workflow.workflow_phase, "FINISHED")
                    self.assertFalse(scheduler.enqueue_workflow(workflow))
                    self.assertFalse(scheduler.pending_workflow_queue)

    async def test_registration_and_events_use_the_submitting_adapter(self):
        with tempfile.TemporaryDirectory() as directory:
            scheduler = Scheduler(config(Path(directory)))
            adapter = AsyncMock(spec=WorkflowAdapter)
            workflow = scheduler.register_workflow(
                source="fixture", submitter="owner", context=WorkflowContext("batch", "project"),
                tasks=[{"task_id": "one", "resources": {}}], adapter=adapter,
            )
            await scheduler.cancel_workflow(workflow, "withdrawn before snapshot", kind="cancelled")
            await asyncio.gather(*scheduler.background_tasks)
            registration, final = [json.loads(line) for line in
                                   (workflow.workflow_result_dir / "scheduler.jsonl").read_text().splitlines()]
            self.assertEqual((registration["source"], registration["submitter"], registration["task_ids"]),
                             ("fixture", "owner", ["one"]))
            self.assertEqual(final["unsubmitted_task_ids"], ["one"])
            adapter.prepare_source.assert_not_awaited()
            adapter.finalize_reports.assert_awaited_once_with(workflow, [])
            self.assertEqual(adapter.send_event.await_args.args[1]["type"], "result")


class ComputeQuotaAndReportsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.settings = replace(config(Path(temporary.name)), report_retry_interval=0)
        self.slurm = AsyncMock(spec=Slurm)
        self.slurm.query_slurm_jobs.return_value = {}
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.adapter = AsyncMock(spec=WorkflowAdapter)

    def register(self, count=1, limit=4):
        return self.scheduler.register_workflow(
            source="compute", submitter="alice", context=WorkflowContext("test-compute", ""),
            tasks=[{"resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 1}}
                   for _ in range(count)], adapter=self.adapter, task_limit=limit,
        )

    async def drain(self):
        while self.scheduler.background_tasks:
            await asyncio.gather(*tuple(self.scheduler.background_tasks))

    async def test_batch_limit_release_and_restart(self):
        wf = self.register(2, limit=2)
        self.assertEqual(self.scheduler.user_task_count("alice"), 2)
        self.assertEqual(await self.scheduler.Compute_Pending("alice"), [])
        self.scheduler.finish_unsubmitted_task(wf, "task-0", "CANCELLED")
        self.assertEqual(self.scheduler.user_task_count("alice"), 1)
        recovered = Scheduler(self.settings, self.slurm)
        self.assertEqual(recovered.user_task_count("alice"), 1)
        self.assertEqual(recovered.user_task_count("bob"), 0)
        self.assertEqual(list(recovered.pending_workflow_queue), [])
        old = recovered.recovered_workflows[wf.workflow_id]
        self.assertEqual([row["state"] for row in old["task_list"]], ["CANCELLED", "UNKNOWN"])
        await self.scheduler.fail_upload(wf, "incomplete archive")
        await self.drain()
        self.assertEqual(self.scheduler.user_task_count("alice"), 0)
        reopened = Scheduler(self.settings, self.slurm)
        history = reopened.load_compute_record(wf.workflow_id, user="alice")
        self.assertTrue(history["finished"])
        self.assertFalse(history["success"])
        self.assertIsNotNone(history["finished_at"])
        self.assertEqual([row["state"] for row in history["task_list"]], ["CANCELLED", "FAILED"])
        self.assertIsNone(reopened.load_compute_record(wf.workflow_id, user="bob"))
        self.assertEqual(reopened.user_task_count("alice"), 0)

    async def test_terminal_worker_waits_for_allocation_release(self):
        wf = self.register(limit=1)
        await self.scheduler.bind_submitted_job(wf, wf.tasks[0], 101)
        job = self.scheduler.slurm_jobs_by_id[101]
        self.slurm.query_slurm_jobs.return_value = {101: "COMPLETING"}
        wf.submission_complete = True
        await self.scheduler.record_executor_job_done(job, 0)
        self.assertEqual(job.conclusion, "PASSED")
        self.assertEqual(self.scheduler.user_task_count("alice"), 1)
        self.assertNotEqual(wf.workflow_phase, "FINISHED")
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual(self.scheduler.user_task_count("alice"), 1)
        self.assertFalse(job.allocation_released)
        self.assertEqual(self.slurm.release_slurm_job.await_count, 1)
        self.slurm.query_slurm_jobs.return_value = {}
        await self.scheduler.poll_slurm_allocations()
        await self.drain()
        self.assertEqual(self.scheduler.user_task_count("alice"), 0)
        self.assertEqual(wf.workflow_phase, "FINISHED")

    async def test_unknown_and_actual_slurm_timeout(self):
        wf = self.register(limit=1)
        await self.scheduler.bind_submitted_job(wf, wf.tasks[0], 101)
        job = self.scheduler.slurm_jobs_by_id[101]
        wf.submission_complete = True
        self.slurm.query_slurm_jobs.side_effect = OSError("Slurm unavailable")
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual(job.snapshot()["state"], "UNKNOWN")
        self.assertEqual(self.scheduler.user_task_count("alice"), 1)
        self.slurm.query_slurm_jobs.side_effect = None
        self.slurm.query_slurm_jobs.return_value = {101: "TIMEOUT"}
        await self.scheduler.poll_slurm_allocations()
        await self.drain()
        self.assertEqual(job.snapshot()["state"], "TIMEOUT")
        self.assertIn("TIMEOUT", job.error)
        self.assertEqual(self.scheduler.user_task_count("alice"), 0)

    async def test_legacy_finished_history_does_not_free_live_allocation(self):
        wf = self.register()
        await self.scheduler.bind_submitted_job(wf, wf.tasks[0], 101)
        wf.submission_complete = True
        await self.scheduler.record_executor_job_done(self.scheduler.slurm_jobs_by_id[101], 0)
        await self.drain()
        path = wf.registration_dir / "scheduler.jsonl"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        rows[-1].pop("finished_at")
        path.write_text("".join(json.dumps(row) + "\n" for row in rows if row["event"] != "task_released"))
        recovered = Scheduler(self.settings, self.slurm)
        self.assertTrue(recovered.load_compute_record(wf.workflow_id)["finished"])
        self.assertIsNone(recovered.load_compute_record(wf.workflow_id)["finished_at"])
        self.slurm.query_slurm_jobs.return_value = {101: "COMPLETING"}
        await recovered.verify_legacy_allocations()
        self.assertEqual(recovered.user_task_count("alice"), 1)
        self.slurm.query_slurm_jobs.return_value = {}
        await recovered.verify_legacy_allocations()
        self.assertEqual(recovered.user_task_count("alice"), 0)

    async def report_case(self, fail_always):
        wf = self.register()
        await self.scheduler.bind_submitted_job(wf, wf.tasks[0], 101)
        job = self.scheduler.slurm_jobs_by_id[101]
        job.dispatched_to_executor = True
        job.slurm_allocation = {"executor_name": "node-a", "cpu_ids": [0], "gpu_ids": [], "memory": 1024}
        wf.participating_executor_names.add("node-a")
        wf.submission_complete = True
        writer = MemoryWriter()
        self.scheduler.executor_channels_by_name["node-a"] = writer
        await self.scheduler.record_executor_job_done(job, 0)
        calls = []

        async def transfer(node, *args, stdout=None, **kwargs):
            calls.append((node, args))
            if fail_always or len(calls) == 1:
                raise OSError("temporary report transfer failure")
            with tarfile.open(fileobj=stdout, mode="w") as archive:
                data = b"done\n"
                entry = tarfile.TarInfo("101/console.log")
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))

        self.scheduler.transfer_ssh = transfer
        await self.scheduler.handle_executor_message("node-a", {"type": "report_ready", "workflow_id": wf.workflow_id})
        await self.drain()
        messages = [call.args[1] for call in self.adapter.send_event.await_args_list]
        self.assertIn("RETRYING", [message["state"] for message in messages if message.get("event") == "report_state"])
        self.assertEqual(messages[-1]["type"], "result")
        self.assertEqual(messages[-1]["success"], not fail_always)
        self.assertEqual(messages[-1]["job_results"][0]["state"], "PASSED")
        self.assertEqual(len(calls), 3 if fail_always else 2)
        self.assertEqual(self.slurm.submit_slurm_external_job.await_count, 0)
        self.assertEqual(wf.report_states["node-a"], "FAILED" if fail_always else "COLLECTED")
        if not fail_always:
            self.assertEqual((wf.workflow_result_dir / "node-a/101/console.log").read_text(), "done\n")
        else:
            self.assertIsNone(messages[-1]["job_results"][0]["result_dir"])

    async def test_report_retry_recovers_without_reexecution(self):
        await self.report_case(False)

    async def test_report_retry_exhaustion_preserves_passed_task(self):
        await self.report_case(True)


class SchedulerIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.settings = config(self.root)
        self.checkout = self.root / "checkout"
        self.checkout.mkdir()
        (self.checkout / "input").write_text("CI checkout")
        self.context = {"repository_name": "repo", "workflow_name": "CI", "workflow_started_at": "20261127-120000",
                        "ci_checkout_dir": str(self.checkout)}
        self.config_path = self.root / "client.toml"
        self.config_path.write_text("\n".join([
            f"core_root = {json.dumps(str(self.root))}",
            'slurm_bin_dir = "/unused"', 'slurm_conf_path = "/unused"',
            'executor_names = ["node-a"]', 'cpu_partitions = "cpu"',
        ]))
        slurm = Slurm(self.settings)
        slurm.run = self.slurm_command
        self.core = Scheduler(self.settings, slurm)
        self.ci = CIServer(self.core)
        self.node = MemoryWriter()
        self.core.executor_channels_by_name["node-a"] = self.node
        self.core.transfer_ssh = self.transfer_report
        self.submissions = []
        self.states = {}
        self.releases = []
        self.clients = []
        self.settings.ci_socket_path.parent.mkdir(parents=True)
        self.server = await asyncio.start_unix_server(self.ci.handle_connection,
                                                     path=self.settings.ci_socket_path)

    async def asyncTearDown(self):
        for process in self.clients:
            if process.returncode is None:
                process.terminate()
                await asyncio.wait_for(process.communicate(), 5)
        self.server.close()
        await self.server.wait_closed()
        await self.drain_scheduler()

    def task(self, name):
        return {"task_id": name, "command": ["python", "run.py"], "group": "tests",
                "reports": {"artifacts": {"console": "console.log"}},
                "resources": {"cpus": 1, "memory": "1G", "minutes": 5, "gpus": 0}}

    async def slurm_command(self, command, *args):
        if command == "sbatch":
            self.assertIn("--external", args)
            self.assertIn("--parsable", args)
            comment = next(arg for arg in args if arg.startswith("--comment="))
            workflow, task = comment.removeprefix("--comment=workflow=").split(" task=")
            snapshot = self.settings.repository_source_root / workflow / "input"
            self.assertEqual(snapshot.read_text(), "CI checkout")
            job_id = len(self.submissions) + 101
            self.submissions.append((workflow, task, job_id))
            self.states[job_id] = "PENDING"
            return str(job_id)
        if command == "squeue":
            return "\n".join(f"{job_id}|{state}" for job_id, state in self.states.items())
        if command == "scontrol":
            self.assertEqual(args[:3], ("show", "job", "-dd"))
            return "Nodes=node-a CPU_IDs=0 Mem=1024 GRES="
        if command == "scancel":
            job_id = int(args[0])
            self.releases.append(job_id)
            self.states.pop(job_id)
            return ""
        self.fail(f"unexpected Slurm command {command!r}")

    async def transfer_report(self, node, command, workflow_id, *, stdout):
        self.assertEqual((node, command), ("node-a", "send-report"))
        with tarfile.open(fileobj=stdout, mode="w") as archive:
            for wf, task, job_id in self.submissions:
                if wf == workflow_id and self.core.slurm_jobs_by_id[job_id].dispatched_to_executor:
                    content = (task + "\n").encode()
                    entry = tarfile.TarInfo(f"{job_id}/console.log")
                    entry.size = len(content)
                    archive.addfile(entry, io.BytesIO(content))

    async def start_cli(self, tasks, context, *options, env=None):
        process = await asyncio.create_subprocess_exec(
            sys.executable, str(CI_CLIENT_DIR / "ci_client.py"), "--config", str(self.config_path), "submit",
            *options, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        self.clients.append(process)
        process.stdin.write(json.dumps({"ci_task_list": tasks, "ci_workflow_context": self.context | context}).encode())
        process.stdin.close()
        return process

    async def cli(self, tasks, **context):
        process = await self.start_cli(tasks, context)
        first = await asyncio.wait_for(process.stdout.readline(), 5)
        self.assertTrue(first, "CI CLI returned no response")
        return process, json.loads(first)

    async def submit(self, *names, **context):
        process, ack = await self.cli([self.task(name) for name in names], **context)
        self.assertEqual(ack["type"], "submitted", ack)
        workflow = self.core.workflows_by_id[ack["workflow_id"]]
        self.assertEqual(ack["report_dir"], str(workflow.workflow_result_dir))
        return process, workflow

    async def result(self, process, code):
        stdout, stderr = await asyncio.wait_for(process.communicate(), 5)
        self.assertEqual(process.returncode, code, stderr.decode())
        event = json.loads(stdout.splitlines()[-1])
        self.assertEqual(event["type"], "result")
        return event

    async def drain_scheduler(self):
        async with asyncio.timeout(5):
            while self.core.background_tasks:
                await asyncio.gather(*tuple(self.core.background_tasks))

    async def prepare(self):
        await self.core.submit_queued_workflows()
        await self.drain_scheduler()

    def journal(self, workflow):
        return [json.loads(line) for line in (workflow.workflow_result_dir / "scheduler.jsonl").read_text().splitlines()]

    async def done(self, job_id, code):
        await self.core.handle_executor_message("node-a", {"type": "done", "job_id": job_id, "exit_code": code})

    async def report(self, workflow):
        self.assertIn({"type": "finish", "workflow_id": workflow.workflow_id}, self.node.messages)
        await self.core.handle_executor_message("node-a", {"type": "report_ready", "workflow_id": workflow.workflow_id})
        await self.drain_scheduler()

    async def test_batch_is_durable_at_ack_and_only_submitted_after_snapshot(self):
        shards = [f"shard-{number}" for number in range(128)]
        client, workflow = await self.submit(*shards, source="caller", submitter="caller")
        self.assertEqual(self.journal(workflow), [{
            "event": "registered", "source": "ci", "submitter": "ci", "workflow_id": workflow.workflow_id,
            "task_ids": shards,
        }])
        prepare = workflow.adapter.prepare_source
        entered, resume = asyncio.Event(), asyncio.Event()

        async def delayed_snapshot(wf):
            entered.set()
            await resume.wait()
            await prepare(wf)

        with patch.object(workflow.adapter, "prepare_source", delayed_snapshot):
            await self.core.submit_queued_workflows()
            await asyncio.wait_for(entered.wait(), 2)
            try:
                self.assertFalse(self.submissions)
                await self.core.submit_queued_workflows()
            finally:
                resume.set()
            await self.drain_scheduler()
        self.assertEqual([task for _, task, _ in self.submissions], shards)
        self.assertEqual([(r["task_id"], r["job_id"]) for r in self.journal(workflow)[1:]],
                         [(task, job) for _, task, job in self.submissions])
        # All jobs are still pending. Closing the CLI must release the entire batch.
        client.terminate()
        await asyncio.wait_for(client.communicate(), 5)
        async with asyncio.timeout(5):
            while workflow.workflow_phase != "FINISHED":
                await asyncio.sleep(.005)
        self.assertCountEqual(self.releases, workflow.slurm_job_ids)
        self.assertTrue(self.journal(workflow)[-1]["cancelled"])

    async def test_invalid_ci_requests_have_no_registration_or_job(self):
        valid = self.task("test")
        for tasks, context, error in [
            ([valid, valid], {}, "distinct"),
            ([valid], {"ci_checkout_dir": str(self.checkout / "missing")}, "missing"),
            ([valid | {"command": []}], {}, "command"),
            ([valid | {"command": ["python", 42]}], {}, "string arguments"),
            ([valid | {"resources": valid["resources"] | {"cpus": 0}}], {}, "CPU"),
            ([valid], {"reporting": {"version": 0}}, "reporting"),
            ([valid], {"workflow_report_steps": [{"command": "true"}]}, "command"),
            ([valid], {"workflow_report_steps": [{"command": ["true"], "env": []}]}, "env"),
        ]:
            with self.subTest(error=error):
                process, event = await self.cli(tasks, **context)
                self.assertEqual((event["type"], event["success"], event["workflow_id"]), ("result", False, ""))
                self.assertIn(error, event["errors"][0])
                self.assertEqual(await process.wait(), 1)
        self.assertFalse(self.core.workflows_by_id)
        self.assertFalse(list(self.settings.workflow_result_root.glob("*")))
        self.assertFalse(self.submissions)

    async def test_initial_persistence_failure_rejects_whole_batch(self):
        with patch.object(self.core, "sync_directory", side_effect=OSError("registration fsync failed")):
            client, event = await self.cli([self.task("one"), self.task("two")])
        self.assertEqual((event["type"], event["success"], event["workflow_id"]), ("result", False, ""))
        self.assertIn("fsync failed", event["errors"][0])
        self.assertEqual(await client.wait(), 1)
        await self.prepare()
        self.assertFalse(list(self.settings.workflow_result_root.iterdir()))
        self.assertFalse(self.core.workflows_by_id)
        self.assertFalse(self.submissions)

    async def test_journal_failure_after_sbatch_releases_known_job_and_stops_batch(self):
        client, workflow = await self.submit("one", "two")
        # Simulate loss of the journal after admission and a transient scancel error.
        (workflow.workflow_result_dir / "scheduler.jsonl").unlink()
        with patch.object(self.core.slurm, "release_slurm_job", side_effect=OSError("retry scancel")) as attempt:
            await self.prepare()
        job_id, = workflow.slurm_job_ids
        attempt.assert_awaited_once_with(job_id)
        self.assertEqual(self.core.slurm_jobs_by_id[job_id].task["task_id"], "one")
        self.assertEqual(len(self.submissions), 1)
        self.assertFalse(self.node.messages)
        result = await self.result(client, 1)
        self.assertTrue(result["cancelled"])
        self.assertIn(f"could not record Job {job_id}", result["errors"][0])
        self.assertEqual(result["job_results"][0]["job_id"], job_id)
        await self.core.poll_slurm_allocations()
        await self.core.poll_slurm_allocations()
        self.assertEqual(self.releases, [job_id])
        self.assertFalse(self.states)

    async def test_late_binding_failure_releases_active_sibling_only_after_exit(self):
        survivor_client, survivor = await self.submit("other")
        await self.prepare()
        other, = survivor.slurm_job_ids
        self.states[other] = "RUNNING"
        await self.core.poll_slurm_allocations()

        client, workflow = await self.submit("active", "binding", "unsent")
        entered, resume = asyncio.Event(), asyncio.Event()
        submit_job = self.core.slurm.submit_slurm_external_job
        append_event = self.core.append_event

        async def submit_job_with_delay(resources, workflow_id, task_id):
            if task_id == "binding":
                entered.set()
                await resume.wait()
            return await submit_job(resources, workflow_id, task_id)

        def fail_binding(wf, event, **fields):
            if fields.get("task_id") == "binding" and fields.get("state") == "SUBMITTED":
                raise OSError("journal unavailable")
            append_event(wf, event, **fields)

        with patch.object(self.core.slurm, "submit_slurm_external_job", submit_job_with_delay), \
                patch.object(self.core, "append_event", fail_binding):
            await self.core.submit_queued_workflows()
            try:
                await asyncio.wait_for(entered.wait(), 2)
                active, = workflow.slurm_job_ids
                self.states[active] = "RUNNING"
                await self.core.poll_slurm_allocations()
            finally:
                resume.set()
            await self.drain_scheduler()
        _, binding = workflow.slurm_job_ids
        self.assertEqual([m for m in self.node.messages if m["type"] == "cancel"],
                         [{"type": "cancel", "workflow_id": workflow.workflow_id}])
        self.assertEqual(self.releases, [binding])
        self.assertEqual(self.states, {active: "RUNNING", other: "RUNNING"})
        await self.done(active, 143)
        await self.report(workflow)
        self.assertTrue((await self.result(client, 1))["cancelled"])
        await self.done(other, 0)
        await self.report(survivor)
        self.assertTrue((await self.result(survivor_client, 0))["success"])
        self.assertEqual(self.releases, [binding, active, other])

    async def test_shard_failure_preserves_sibling_dispatch_and_complete_reports(self):
        client, workflow = await self.submit("first", "second", reporting={"version": 1})
        await self.prepare()
        first, second = workflow.slurm_job_ids
        self.states[first] = "RUNNING"
        await self.core.poll_slurm_allocations()
        await self.core.handle_executor_message("node-a", {"type": "progress", "jobs": [
            {"job_id": first, "progress": {"elapsed_seconds": 1}},
        ]})
        await self.done(first, 7)
        self.assertFalse(workflow.cancelled)
        self.assertEqual(self.states, {second: "PENDING"})
        self.states[second] = "RUNNING"
        await self.core.poll_slurm_allocations()
        await self.done(second, 0)
        await self.report(workflow)
        event = await self.result(client, 1)
        self.assertFalse(event["success"])
        self.assertFalse(event["cancelled"])
        self.assertEqual([(j["task_id"], j["state"], j["exit_code"]) for j in event["job_results"]],
                         [("first", "FAILED", 7), ("second", "PASSED", 0)])
        report = workflow.workflow_result_dir
        self.assertEqual(json.loads((report / "job_index.json").read_text()), event["job_results"])
        self.assertEqual(json.loads((report / "artifacts.json").read_text())["second"]["console"],
                         f"node-a/{second}/console.log")
        self.assertTrue((report / "summary.json").is_file())
        self.assertEqual((report / "node-a" / str(first) / "console.log").read_text(), "first\n")
        records = self.journal(workflow)
        self.assertEqual([(r["state"], r["executor_name"], r["exit_code"]) for r in records if r.get("job_id") == first],
                         [("SUBMITTED", None, None), ("ALLOCATED", "node-a", None),
                          ("RUNNING", "node-a", None), ("FAILED", "node-a", 7)])
        self.assertEqual(records[-1], {"event": "finished", "workflow_id": workflow.workflow_id, "success": False,
                                       "cancelled": False, "unsubmitted_task_ids": []})
        self.assertFalse(self.states)

    async def test_actions_cli_writes_summary_and_paths_from_returned_report(self):
        summary, outputs = self.root / "actions-summary", self.root / "outputs"
        client = await self.start_cli([self.task("shard")], {"reporting": {"version": 1}},
                                      "--output-format", "actions", env={
                                          **os.environ, "GITHUB_STEP_SUMMARY": str(summary), "GITHUB_OUTPUT": str(outputs),
                                      })
        async with asyncio.timeout(5):
            while not self.core.workflows_by_id:
                await asyncio.sleep(.005)
        workflow, = self.core.workflows_by_id.values()
        await self.prepare()
        job, = workflow.slurm_job_ids
        self.states[job] = "RUNNING"
        await self.core.poll_slurm_allocations()
        await self.done(job, 0)
        await self.report(workflow)
        stdout, stderr = await asyncio.wait_for(client.communicate(), 5)
        self.assertEqual(client.returncode, 0, stderr.decode())
        self.assertIn("Slurm CI: Passed", stdout.decode())
        self.assertIn("## Slurm CI · Passed", summary.read_text())
        self.assertIn("shard", summary.read_text())
        paths = dict(line.split("=", 1) for line in outputs.read_text().splitlines())
        report = workflow.workflow_result_dir
        self.assertEqual(Path(paths["report_dir"]), report)
        for key, filename in (("summary_report", "summary.json"), ("artifacts_manifest", "artifacts.json"),
                              ("item_durations", "item_durations.json")):
            self.assertEqual(Path(paths[key]), report / filename)
            self.assertTrue((report / filename).is_file())

    async def check_workflow_cancel(self, *, disconnect):
        client, victim = await self.submit("active", "queued")
        survivor_client, survivor = await self.submit("other")
        await self.prepare()
        active, queued = victim.slurm_job_ids
        other, = survivor.slurm_job_ids
        self.states[active] = self.states[other] = "RUNNING"
        await self.core.poll_slurm_allocations()
        if disconnect:
            client.terminate()
            await asyncio.wait_for(client.communicate(), 5)
            async with asyncio.timeout(5):
                while not any(m["type"] == "cancel" for m in self.node.messages):
                    await asyncio.sleep(.005)
        else:
            del self.states[active]
            await self.core.poll_slurm_allocations()
        self.assertEqual([m for m in self.node.messages if m["type"] == "cancel"],
                         [{"type": "cancel", "workflow_id": victim.workflow_id}])
        self.assertEqual(self.releases, [queued])
        self.assertFalse(survivor.cancelled)
        if not disconnect:
            # Progress already in transit cannot turn a lost allocation back into a running task.
            await self.core.handle_executor_message("node-a", {"type": "progress", "jobs": [
                {"job_id": active, "progress": {"elapsed_seconds": 3}},
            ]})
            self.assertEqual([r["state"] for r in self.journal(victim) if r.get("job_id") == active],
                             ["SUBMITTED", "ALLOCATED", "INFRA_ERROR"])
        await self.done(active, 143)
        await self.report(victim)
        await self.done(other, 0)
        await self.report(survivor)
        if not disconnect:
            self.assertTrue((await self.result(client, 1))["cancelled"])
        self.assertTrue((await self.result(survivor_client, 0))["success"])
        self.assertTrue(self.journal(victim)[-1]["cancelled"])
        self.assertFalse(self.states)

    async def test_cli_eof_cancels_only_its_workflow(self):
        await self.check_workflow_cancel(disconnect=True)

    async def test_missing_active_allocation_cancels_only_its_workflow(self):
        await self.check_workflow_cancel(disconnect=False)


class Stage3CommitmentAndUsageTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.settings = replace(config(Path(temporary.name)), poll_interval=0.01)
        self.slurm = AsyncMock(spec=Slurm)
        self.slurm.query_slurm_jobs.return_value = {}
        self.slurm.read_terminal_end_time.return_value = None
        self.slurm.run.return_value = ""
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.adapter = AsyncMock(spec=WorkflowAdapter)

    async def asyncTearDown(self):
        while self.scheduler.background_tasks:
            await asyncio.gather(*tuple(self.scheduler.background_tasks))

    def register(self, tasks, user="alice", *, total=2, limits=None):
        return self.scheduler.register_workflow(
            source="compute", submitter=user, context=WorkflowContext("stage3", "", python_path="/fixture/python"),
            tasks=[{"resources": resources, "command": ["true"]} for resources in tasks],
            task_limit=20, adapter=self.adapter, gpu_limit=total,
            gpu_model_limits={"gpu-a": 2} if limits is None else limits)

    def gpu(self):
        return {"cpus": 1, "gpus": 2, "gpu_type": "gpu-a", "memory": "1G", "minutes": 1,
                "_allowed_gpu_models_by_node": {"node-a": {"gpu-a": 2}}}

    async def test_missing_authorized_gpu_models_fails_without_sbatch(self):
        resources = self.gpu()
        del resources["_allowed_gpu_models_by_node"]
        workflow = self.register([resources])
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.submit_slurm_external_job.assert_not_awaited()
        self.assertEqual(workflow.compute_tasks["task-0"].state, "FAILED")
        self.assertIn("authorized GPU", workflow.compute_tasks["task-0"].error)

    async def test_gpu_tasks_and_cpu_sibling_all_submit_to_slurm(self):
        from scheduler import slurm_resource_args
        cpu = {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 1}
        workflow = self.register([self.gpu(), self.gpu(), cpu])
        self.slurm.submit_slurm_external_job.side_effect = [101, 102, 103]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.assertEqual(workflow.slurm_job_ids, [101, 102, 103])
        self.assertTrue(workflow.submission_complete)
        args = [slurm_resource_args(self.settings, call.args[0])
                for call in self.slurm.submit_slurm_external_job.await_args_list]
        self.assertEqual(["--hold" in flags for flags in args], [False, True, False])
        self.assertFalse(any(flag.startswith("--account") for flags in args for flag in flags))
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        self.assertEqual(self.scheduler.compute_task_status(workflow, "task-1")["gpu_committed"], {})
        self.slurm.query_slurm_jobs.return_value = {101: "PENDING", 102: "PENDING", 103: "PENDING"}
        self.slurm.run.return_value = f"102|workflow={workflow.workflow_id} task=task-1|JobHeldUser"
        await self.scheduler.poll_slurm_allocations()
        self.slurm.run.assert_awaited_once_with("squeue", "--noheader", "--states=PENDING", "--format=%i|%k|%r")
        self.slurm.run.reset_mock()
        self.slurm.query_slurm_jobs.return_value.pop(101)
        await self.scheduler.record_executor_job_done(self.scheduler.slurm_jobs_by_id[101], 0)
        await self.scheduler.poll_slurm_allocations()
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual([call.args for call in self.slurm.run.await_args_list if call.args[0] != "squeue"],
                         [("scontrol", "release", "102")])
        self.assertEqual(self.scheduler.compute_task_status(workflow, "task-0")["gpu_committed"], {})
        self.assertEqual(self.scheduler.compute_task_status(workflow, "task-1")["gpu_committed"], {"gpu-a": 2})

    async def test_concurrent_workflows_share_only_the_same_users_quota(self):
        workflows = [self.register([self.gpu()], user) for user in ("alice", "alice", "bob")]
        self.slurm.submit_slurm_external_job.side_effect = [101, 102, 103]
        await asyncio.gather(*(self.scheduler.prepare_and_submit_workflow(w) for w in workflows))
        self.assertEqual([w.tasks[0]["resources"].get("_gpu_hold", False) for w in workflows],
                         [False, True, False])
        for user in ("alice", "bob"):
            self.assertEqual(self.scheduler.gpu_quota_status(user)["gpu_dispatch_remaining"], 0)

    async def test_total_limit_includes_other_models_and_legacy_local_jobs_only(self):
        ledger = self.scheduler.allocation_ledger
        for source, pool in (("compute", "local"), ("ci", "local"), ("compute", "institution")):
            ledger.note_allocation(source, pool, source=source, pool=pool, user="alice",
                                   gpu_ids=[0], gpu_models={"0": "GPU-B"}, release_confirmed=False)
        workflow = self.register([self.gpu()], limits={"gpu-a": 2, "gpu-b": 1})
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.assertTrue(workflow.tasks[0]["resources"]["_gpu_hold"])
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_model_committed"], {"gpu-b": 1})
        ledger.note_allocation("compute", "local", release_confirmed=True)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)

    async def test_model_limit_holds_one_model_and_cancellation_keeps_other_reservations(self):
        other = {**self.gpu(), "gpu_type": "gpu-b", "_allowed_gpu_models_by_node": {"node-b": {"GPU-B": 2}}}
        workflow = self.register([self.gpu(), self.gpu(), other], total=4, limits={"GPU-A": 2, "gpu-b": 2})
        self.slurm.submit_slurm_external_job.side_effect = [101, 102, 103]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_model_committed"], {"gpu-a": 2, "gpu-b": 2})
        self.slurm.query_slurm_jobs.return_value = {101: "PENDING", 103: "PENDING"}
        await self.scheduler.cancel_compute_task(workflow, "task-1")
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 4)
        self.slurm.run.assert_not_awaited()

    async def test_exclusive_reserves_largest_node_then_counts_actual_assignment(self):
        import time
        resources = {**self.gpu(), "exclusive": True, "gpus": 0,
                     "_allowed_gpu_models_by_node": {"node-a": {"gpu-a": 2}, "node-b": {"gpu-b": 1}}}
        del resources["gpu_type"]
        workflow = self.register([resources], limits={"gpu-a": 2, "gpu-b": 1})
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        status = self.scheduler.gpu_quota_status("alice")
        self.assertEqual(status["gpu_committed"], 2)
        self.assertEqual(status["gpu_model_dispatch_remaining"], {"gpu-a": 0, "gpu-b": 0})
        job = self.scheduler.slurm_jobs_by_id[101]
        job.slurm_allocation = {"executor_name": "node-b", "gpu_ids": [0], "gpu_models": {0: "gpu-b"},
                                "cpu_ids": [0], "memory": 1024,
                                "deadline_epoch": time.time() + 60, "hard_deadline_epoch": time.time() + 180}
        self.scheduler.record_allocation_observed(workflow, job)
        status = self.scheduler.gpu_quota_status("alice")
        self.assertEqual(status["gpu_committed"], 1)
        self.assertEqual(status["gpu_model_committed"], {"gpu-b": 1})

    async def test_lost_release_ack_retries_without_charging_another_job(self):
        workflow = self.register([self.gpu(), self.gpu(), self.gpu()])
        self.slurm.submit_slurm_external_job.side_effect = [101, 102, 103]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.query_slurm_jobs.return_value = {102: "PENDING", 103: "PENDING"}
        await self.scheduler.cancel_compute_task(workflow, "task-0")
        pending = (f"102|workflow={workflow.workflow_id} task=task-1|JobHeldUser\n"
                   f"103|workflow={workflow.workflow_id} task=task-2|JobHeldUser")
        self.slurm.run.side_effect = [pending, TimeoutError("lost reply"), pending, ""]
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual([call.args for call in self.slurm.run.await_args_list if call.args[0] == "scontrol"],
                         [("scontrol", "release", "102")] * 2)
        self.assertEqual(self.scheduler.compute_task_status(workflow, "task-2")["gpu_committed"], {})

    async def test_release_checks_identity_reason_and_current_policy(self):
        workflow = self.register([self.gpu(), self.gpu()])
        self.slurm.submit_slurm_external_job.side_effect = [101, 102]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.query_slurm_jobs.return_value = {102: "PENDING"}
        await self.scheduler.cancel_compute_task(workflow, "task-0")
        prefix = f"102|workflow={workflow.workflow_id} task=task-1|"
        held = prefix + "JobHeldUser"
        self.slurm.run.side_effect = [held.replace("task-1", "task-9"), prefix + "JobHeldAdmin",
                                      held, TimeoutError("lost reply"), held]
        for _ in range(2):
            await self.scheduler.poll_slurm_allocations()
            self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)
        await self.scheduler.poll_slurm_allocations()
        self.scheduler.update_gpu_policy("alice", 0, {})
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)
        self.assertEqual([call.args for call in self.slurm.run.await_args_list if call.args[0] == "scontrol"],
                         [("scontrol", "release", "102")])

    async def test_lost_reply_after_success_does_not_release_again(self):
        workflow = self.register([self.gpu(), self.gpu()])
        self.slurm.submit_slurm_external_job.side_effect = [101, 102]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.query_slurm_jobs.return_value = {102: "PENDING"}
        await self.scheduler.cancel_compute_task(workflow, "task-0")
        prefix = f"102|workflow={workflow.workflow_id} task=task-1|"
        self.slurm.run.side_effect = [prefix + "JobHeldUser", TimeoutError("lost reply"), prefix + "Resources"]
        await self.scheduler.poll_slurm_allocations()
        await self.scheduler.poll_slurm_allocations()
        self.assertNotIn("_gpu_hold", workflow.tasks[1]["resources"])
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)

    async def test_recover_interrupted_gpu_release_from_task_journal(self):
        workflow = self.register([self.gpu()])
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        with patch.object(self.scheduler.allocation_ledger, "release", side_effect=OSError("disk full")):
            await self.scheduler.cancel_compute_task(workflow, "task-0")
        self.assertTrue(workflow.journal_failed)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        reopened = Scheduler(self.settings, self.slurm)
        self.assertEqual(reopened.gpu_quota_status("alice")["gpu_committed"], 0)
        self.assertEqual(reopened.load_compute_record(workflow.workflow_id)["task_list"][0]["gpu_committed"], {})

    async def test_terminal_job_retries_durable_release_before_returning_quota(self):
        workflow = self.register([self.gpu()])
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.query_slurm_jobs.return_value = {101: "TIMEOUT"}
        with patch.object(self.scheduler.allocation_ledger, "note_allocation", side_effect=OSError("disk full")):
            await self.scheduler.poll_slurm_allocations()
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        await self.scheduler.poll_slurm_allocations()
        self.assertEqual(self.scheduler.compute_task_status(workflow, "task-0")["state"], "TIMEOUT")
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)

    async def test_unexpected_slurm_start_without_reservation_never_reaches_worker(self):
        workflow = self.register([self.gpu(), self.gpu()])
        self.slurm.submit_slurm_external_job.side_effect = [101, 102]
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.query_slurm_jobs.return_value = {101: "PENDING", 102: "RUNNING"}
        await self.scheduler.poll_slurm_allocations()
        self.slurm.read_slurm_job_allocation.assert_not_awaited()
        self.adapter.infrastructure_failure.assert_awaited_once()
        self.assertIn("reservation", self.adapter.infrastructure_failure.await_args.args[1])

    async def test_slurm_timeout_does_not_free_quota_before_worker_exit(self):
        workflow = self.register([self.gpu()])
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        job = self.scheduler.slurm_jobs_by_id[101]
        job.dispatched_to_executor = True
        job.slurm_allocation = {"executor_name": "node-a", "cpu_ids": [0], "memory": 1024, "gpu_ids": [0, 1]}
        self.slurm.query_slurm_jobs.return_value = {101: "TIMEOUT"}
        with patch.object(self.scheduler, "schedule_outcome_probe"):
            await self.scheduler.poll_slurm_allocations()
        self.assertTrue(job.allocation_released)
        self.assertEqual(job.snapshot()["gpu_committed"], {"gpu-a": 2})
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        await self.scheduler.record_executor_job_done(job, 1, cancelled=True)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)

    async def test_usage_honors_real_allocation_and_release_confirmation(self):
        from scheduler import parse_slurm_job_allocation
        from datetime import datetime, timezone
        import time
        workflow = self.register([self.gpu()])
        self.slurm.submit_slurm_external_job.return_value = 101
        await self.scheduler.prepare_and_submit_workflow(workflow)
        job = self.scheduler.slurm_jobs_by_id[101]
        start = datetime.fromtimestamp(time.time(), timezone.utc).isoformat()
        end = datetime.fromtimestamp(time.time() + 180, timezone.utc).isoformat()
        job.slurm_allocation = parse_slurm_job_allocation(
            f"StartTime={start} EndTime={end}\n  Nodes=node-a CPU_IDs=0-1 Mem=2048 GRES=gpu:gpu-a:2(IDX:0,1)\n",
            workflow.tasks[0]["resources"])
        self.scheduler.record_allocation_observed(workflow, job)
        self.assertEqual(len(self.scheduler.usage_records()[0]["cpu_ids"]), 2)
        self.assertTrue(self.scheduler.usage_records()[0]["start_confirmed"])
        self.slurm.query_slurm_jobs.return_value = {101: "COMPLETING"}
        await self.scheduler.record_executor_job_done(job, 0)
        self.assertFalse(job.allocation_released)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        self.slurm.query_slurm_jobs.return_value = {}
        await self.scheduler.poll_slurm_allocations()
        self.assertTrue(job.allocation_released)
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)
        row = self.scheduler.usage_records()[0]
        self.assertTrue(row["release_confirmed"])
        self.assertFalse(row["end_confirmed"])
        self.assertIsNotNone(row["end_observed_at"])
        reopened = Scheduler(self.settings, self.slurm)
        self.assertEqual(reopened.usage_records(), self.scheduler.usage_records())

    async def test_absent_reconciled_job_has_no_allocation_usage(self):
        from scheduler import SubmissionUnknown
        workflow = self.register([self.gpu()])
        self.slurm.submit_slurm_external_job.side_effect = SubmissionUnknown("uncertain response")
        self.slurm.find_external_job.return_value = None
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.assertEqual(workflow.compute_tasks["task-0"].state, "RECONCILING")
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 2)
        reopened = Scheduler(self.settings, self.slurm)
        self.assertEqual(reopened.gpu_quota_status("alice")["gpu_model_committed"], {"gpu-a": 2})
        await self.scheduler.reconcile_submissions()
        self.assertEqual(workflow.compute_tasks["task-0"].state, "FAILED")
        self.assertEqual(self.scheduler.gpu_quota_status("alice")["gpu_committed"], 0)
        row = self.scheduler.usage_records()[0]
        self.assertIsNone(row["started_at"])
        self.assertFalse(row.get("never_allocated", False))
        self.assertTrue(row["release_confirmed"])


if __name__ == "__main__":
    unittest.main()
