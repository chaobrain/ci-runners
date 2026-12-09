"""CI admission and scheduling through the real CLI, with local Slurm and SSH fixtures."""
import asyncio
import io
import json
import os
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from scheduler import Scheduler, Slurm, WorkflowAdapter, WorkflowContext
from submitter import Submitter
from submitter_test import MemoryWriter, config


class WorkflowRegistrationTest(unittest.IsolatedAsyncioTestCase):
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
        self.ci = Submitter(self.core)
        self.node = MemoryWriter()
        self.core.executor_channels_by_name["node-a"] = self.node
        self.core.transfer_ssh = self.transfer_report
        self.submissions = []
        self.states = {}
        self.releases = []
        self.clients = []
        self.settings.submitter_socket_path.parent.mkdir(parents=True)
        self.server = await asyncio.start_unix_server(self.ci.handle_submitter_connection,
                                                     path=self.settings.submitter_socket_path)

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
            sys.executable, str(Path(__file__).with_name("submitter.py")), "--config", str(self.config_path), "submit",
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
        prepare = self.ci.prepare_source
        entered, resume = asyncio.Event(), asyncio.Event()

        async def delayed_snapshot(wf):
            entered.set()
            await resume.wait()
            await prepare(wf)

        with patch.object(self.ci, "prepare_source", delayed_snapshot):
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


if __name__ == "__main__":
    unittest.main()
