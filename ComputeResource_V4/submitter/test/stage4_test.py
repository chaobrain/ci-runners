"""Local acceptance tests for per-task control and live console subscriptions."""
import asyncio
import base64
import io
import json
import os
from pathlib import Path
import sys
import time
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from client_paths import COMPUTE_CLIENT_DIR, add_client_paths

add_client_paths()
from ci_slurm_output import SlurmOutput
from permission_test_support import Fixture_ComputeServer
from compute_server_test import LocalComputeCase, wait_for
from scheduler import Scheduler, SubmissionUnknown
from controller import serve_submission_sockets
from ci.server import CIServer


class TaskControlTest(LocalComputeCase):
    node_names = ("node-a", "node-b")
    real_scopes = os.environ.get("RUNNER_TEST_REAL_SCOPES") == "1"

    async def test_ordinary_deadline_stops_worker_and_confirms_release(self):
        # A short remaining budget derived from the actual allocation start,
        # not a shortened client wait or the time of controller dispatch.
        marker = self.root / "deadline-worker-pid"
        self.slurm.auto_allocate = True
        self.slurm.starts[101] = datetime.now(timezone.utc) - timedelta(seconds=58)
        program = ("import pathlib,time,os,sys; "
                   "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)")
        workflow, reader, _, _ = await self.batch(commands=[["python", "-c", program, str(marker)]])
        result = await self.read_result(reader)
        self.assertEqual(result["job_results"][0]["state"], "TIMEOUT")
        self.assertTrue(marker.exists(), "worker must actually have started")
        pid = int(marker.read_text())
        proc_stat = Path(f"/proc/{pid}/stat")
        if proc_stat.exists():
            self.assertEqual(proc_stat.read_text().split(") ", 1)[1].split()[0], "Z")
        self.assertEqual(self.slurm.releases, [101])
        self.assertEqual(self.core.user_task_count("alice"), 0)
        self.assertTrue(self.core.slurm_jobs_by_id[workflow.slurm_job_ids[0]].allocation_released)

    async def batch(self, count=3, commands=None, *, upload=True):
        plan = self.plan(count)
        if commands:
            plan["task_list"] = [self.task(command) for command in commands]
        request, package = self.wire(plan)
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        if upload:
            writer.write(package)
            await writer.drain()
        return self.core.workflows_by_id[ack["workflow_id"]], reader, writer, package

    async def task_control(self, wf, action, task="task-1", name="alice"):
        response, _, _ = await self.open_request({"type": action, "login": name, "password": self.passwords[name],
                                                  "workflow_id": wf.workflow_id, "task_id": task})
        return response

    async def cli(self, *args):
        cli = COMPUTE_CLIENT_DIR / "compute_client.py"
        proc = await asyncio.create_subprocess_exec(
            sys.executable, str(cli), "--config", str(self.client_config), *args,
            env={**os.environ, "HOME": str(self.root)},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        self.clients.append(proc)
        return proc

    async def test_owner_pre_submit_cancel_and_completed_query(self):
        wf, reader, writer, package = await self.batch(upload=False)
        for action in ("query_task", "cancel_task"):
            self.assertIs((await self.task_control(wf, action, name="bob")).get("accepted"), False)
        denied, _, _ = await self.open_request({"type": "attach", "workflow_id": wf.workflow_id, "login": "bob", "password": self.passwords["bob"]})
        self.assertFalse(denied["accepted"])
        query = await self.cli("query", wf.workflow_id, "task-1")
        out, err = await query.communicate()
        self.assertEqual(query.returncode, 0, err)
        preparing = json.loads(out)
        self.assertEqual(preparing["state"], "PREPARING")
        self.assertFalse(preparing["queued"])
        proc = await self.cli("cancel", wf.workflow_id, "task-1")
        out, err = await proc.communicate()
        self.assertEqual(proc.returncode, 0, err)
        cancelled = json.loads(out)
        self.assertEqual((cancelled["state"], cancelled["job_id"], cancelled["user_pending_count"]), ("CANCELLED", None, 0))
        self.assertEqual((await self.task_control(wf, "cancel_task"))["user_pending_count"], 0)
        self.slurm.auto_allocate = True
        writer.write(package)
        await writer.drain()
        result = await self.read_result(reader)
        self.assertFalse(result["cancelled"])
        self.assertEqual([row["state"] for row in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])
        self.assertEqual(len(self.slurm.submissions), 2)
        self.assertIsNone(result["job_results"][1]["result_dir"])
        self.server.cancel()
        await asyncio.gather(self.server, return_exceptions=True)
        self.core = Scheduler(self.settings, self.slurm)
        self.compute = Fixture_ComputeServer(self.core, self.config)
        self.server = asyncio.create_task(serve_submission_sockets(CIServer(self.core), self.compute))
        await wait_for(lambda: self.server.done() or len(self.core.executor_channels_by_name) == 2)
        if self.server.done():
            await self.server
        self.assertEqual((await self.task_control(wf, "cancel_task"))["state"], "CANCELLED")
        self.assertFalse((await self.task_control(wf, "query_task", name="bob"))["accepted"])
        terminal = await self.cli("attach", wf.workflow_id)
        self.assertEqual(await terminal.communicate(), (b"", b""))

    async def test_sbatch_in_flight_and_native_release_confirmation(self):
        submitting, receipt = asyncio.Event(), asyncio.Event()
        submit = self.slurm.submit_slurm_external_job
        release = self.slurm.release_slurm_job

        async def pause(resources, workflow, task):
            job = await submit(resources, workflow, task)
            if task == "task-1":
                submitting.set()
                await receipt.wait()
            return job

        async def delayed_release(job):
            if job == 102:
                self.slurm.releases.append(job)
                self.slurm.states[job] = "COMPLETING"
            else:
                await release(job)

        with patch.object(self.slurm, "submit_slurm_external_job", pause), patch.object(self.slurm, "release_slurm_job", delayed_release):
            wf, reader, _, _ = await self.batch()
            await asyncio.wait_for(submitting.wait(), 3)
            state = await self.task_control(wf, "cancel_task")
            self.assertEqual((state["state"], state["job_id"], state["queued"]), ("CANCELLING", 102, True))
            receipt.set()
            await wait_for(lambda: wf.submission_complete and 102 in self.slurm.releases)
            again = await self.task_control(wf, "cancel_task")
            self.assertEqual((again["state"], again["job_id"], again["queued"]), ("CANCELLING", 102, False))
            self.slurm.states[101] = self.slurm.states[103] = "RUNNING"
            await wait_for(lambda: self.core.slurm_jobs_by_id[103].finished)
            self.assertEqual((await self.task_control(wf, "query_task"))["state"], "CANCELLING")
            del self.slurm.states[102]
            result = await self.read_result(reader)
        self.assertEqual(self.slurm.releases.count(102), 1)
        self.assertFalse(self.core.slurm_jobs_by_id[102].dispatched_to_executor)
        self.assertEqual([row["state"] for row in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])
        self.assertFalse((await self.task_control(wf, "query_task"))["waiting"])

    async def test_unknown_sbatch_receipt_reconciles_only_the_tagged_job(self):
        submit = self.slurm.submit_slurm_external_job
        lookup = self.slurm.find_external_job
        allow_lookup = asyncio.Event()

        async def lose_receipt(resources, workflow, task):
            job = await submit(resources, workflow, task)
            if task == "task-1":
                raise SubmissionUnknown("receipt lost")
            return job

        async def uncertain(workflow, task):
            if not allow_lookup.is_set():
                raise TimeoutError("controller not available")
            return await lookup(workflow, task)

        with patch.object(self.slurm, "submit_slurm_external_job", lose_receipt), patch.object(self.slurm, "find_external_job", uncertain):
            wf, reader, _, _ = await self.batch()
            await wait_for(lambda: wf.submission_complete)
            self.assertEqual((await self.task_control(wf, "cancel_task"))["state"], "CANCELLING")
            self.assertTrue((await self.task_control(wf, "query_task"))["waiting"])
            allow_lookup.set()
            await wait_for(lambda: 102 in self.slurm.releases)
            self.slurm.states[101] = self.slurm.states[103] = "RUNNING"
            result = await self.read_result(reader)
        self.assertEqual([(r["job_id"], r["state"]) for r in result["job_results"]],
                         [(101, "PASSED"), (102, "CANCELLED"), (103, "PASSED")])
        self.assertEqual(len(self.slurm.submissions), 3)

    async def test_cancel_during_allocation_read_prevents_dispatch(self):
        started, proceed = asyncio.Event(), asyncio.Event()
        allocation = self.slurm.read_slurm_job_allocation
        async def blocked(job, resources):
            if job == 102:
                started.set()
                await proceed.wait()
                if job not in self.slurm.states:
                    raise RuntimeError("allocation disappeared during scontrol")
            return await allocation(job, resources)
        with patch.object(self.slurm, "read_slurm_job_allocation", blocked):
            wf, reader, _, _ = await self.batch()
            await wait_for(lambda: wf.submission_complete)
            self.slurm.states[102] = "RUNNING"
            await asyncio.wait_for(started.wait(), 3)
            try:
                self.assertEqual((await self.task_control(wf, "cancel_task"))["state"], "CANCELLED")
            finally:
                proceed.set()
            self.slurm.states[101] = self.slurm.states[103] = "RUNNING"
            result = await self.read_result(reader)
        self.assertFalse(self.core.slurm_jobs_by_id[102].dispatched_to_executor)
        self.assertEqual([r["state"] for r in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])

    async def test_pending_cancel_releases_only_the_confirmed_reservation(self):
        wf, reader, _, _ = await self.batch()
        await wait_for(lambda: wf.submission_complete)
        before = await self.task_control(wf, "query_task")
        self.assertEqual((before["state"], before["job_id"], before["submitter_waiting"]), ("QUEUED", 102, 3))
        state = await self.task_control(wf, "cancel_task")
        self.assertEqual((state["state"], state["submitter_waiting"]), ("CANCELLED", 2))
        self.assertEqual(self.slurm.releases, [102])
        self.assertEqual(set(self.slurm.states), {101, 103})
        self.slurm.states[101] = self.slurm.states[103] = "RUNNING"
        result = await self.read_result(reader)
        self.assertFalse(result["cancelled"])
        self.assertEqual([r["state"] for r in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])

    async def test_node_preparation_cancel_prevents_process_start(self):
        requested, proceed = asyncio.Event(), asyncio.Event()
        source = self.core.send_repository_source
        marker = self.root / "b-was-started"
        async def delayed(workflow, node):
            if node == "node-a":
                requested.set()
                await proceed.wait()
            await source(workflow, node)
        self.slurm.nodes_by_job.update({101: "node-b", 103: "node-b"})
        with patch.object(self.core, "send_repository_source", delayed):
            wf, reader, _, _ = await self.batch(commands=[
                ["python", "run.py"], ["python", "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).touch()", str(marker)],
                ["python", "run.py"],
            ])
            await wait_for(lambda: wf.submission_complete)
            self.slurm.states.update(dict.fromkeys(wf.slurm_job_ids, "RUNNING"))
            await asyncio.wait_for(requested.wait(), 4)
            try:
                self.assertEqual((await self.task_control(wf, "cancel_task"))["state"], "CANCELLING")
            finally:
                proceed.set()
            result = await self.read_result(reader)
        self.assertTrue(self.core.slurm_jobs_by_id[102].dispatched_to_executor)
        self.assertFalse(self.core.slurm_jobs_by_id[102].started or marker.exists())
        self.assertFalse(result["cancelled"])
        self.assertEqual([r["state"] for r in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])
        self.assertEqual(result["job_results"][1]["exit_code"], 143)

    async def test_lost_done_waits_for_matching_receipt_and_recovers_node_logs(self):
        self.slurm.nodes_by_job[103] = "node-b"
        wrong_receipt, allow_receipt = asyncio.Event(), asyncio.Event()
        receive = self.core.handle_executor_message
        transfer = self.core.transfer_ssh

        async def drop_done(node, message):
            if message.get("job_id") == 102 and message["type"] == "done":
                self.core.executor_channels_by_name[node].close()
                return
            await receive(node, message)

        async def read_receipt(node, command, *args, **streams):
            if command == "task-outcome" and args[1] == "task-1" and not allow_receipt.is_set():
                streams["stdout"].write(json.dumps({"workflow_id": args[0], "task_id": "task-0",
                                                    "job_id": 101, "exit_code": 0}).encode())
                wrong_receipt.set()
                return
            await transfer(node, command, *args, **streams)

        with patch.object(self.core, "handle_executor_message", drop_done), patch.object(self.core, "transfer_ssh", read_receipt):
            wf, reader, _, _ = await self.batch(commands=[
                ["python", "-c", 'print("A")'],
                ["python", "-c", 'import time; print("B", flush=True); time.sleep(30)'],
                ["python", "-c", 'print("C")'],
            ])
            await wait_for(lambda: wf.submission_complete)
            self.slurm.states[101] = self.slurm.states[102] = "RUNNING"
            await wait_for(lambda: self.core.slurm_jobs_by_id[101].finished and self.core.slurm_jobs_by_id[102].started)
            await self.task_control(wf, "cancel_task")
            await asyncio.wait_for(wrong_receipt.wait(), 5)
            self.assertEqual((await self.task_control(wf, "query_task"))["state"], "CANCELLING")
            self.assertNotIn(102, self.slurm.releases)
            self.slurm.states[103] = "RUNNING"
            await wait_for(lambda: self.core.slurm_jobs_by_id[103].finished)
            allow_receipt.set()
            self.core.slurm_jobs_by_id[102].next_outcome_probe = 0
            result = await self.read_result(reader)
        self.assertFalse(result["cancelled"])
        self.assertEqual([r["state"] for r in result["job_results"]], ["PASSED", "CANCELLED", "PASSED"])
        self.assertEqual(result["report_states"], {"node-a": "COLLECTED", "node-b": "COLLECTED"})
        self.assertEqual(self.slurm.releases.count(102), 1)
        self.assertEqual((wf.workflow_result_dir / "console.log").read_text(), "[task-0]\nA\n\n[task-1]\nB\n\n[task-2]\nC\n\n")

    async def test_exclusive_cancel_waits_for_cleanup_and_slurm_release(self):
        plan = self.plan()
        plan["task_list"][0]["resources"]["exclusive"] = True
        plan["task_list"][0]["command"] = ["python", "-c", "import time; time.sleep(30)"]
        request, package = self.wire(plan)
        allocation = self.slurm.read_slurm_job_allocation

        async def exclusive_allocation(job, resources):
            result = await allocation(job, {**resources, "exclusive": False})
            return {**result, "deadline_epoch": time.time() + 60}

        async def pending_release(job):
            self.slurm.releases.append(job)
            self.slurm.states[job] = "COMPLETING"

        with patch.object(self.slurm, "read_slurm_job_allocation", exclusive_allocation), \
                patch.object(self.slurm, "release_slurm_job", pending_release):
            self.slurm.auto_allocate = True
            ack, reader, writer = await self.open_request(request)
            self.assertTrue(ack["accepted"], ack)
            wf = self.core.workflows_by_id[ack["workflow_id"]]
            writer.write(package)
            await writer.drain()
            await wait_for(lambda: 101 in self.core.slurm_jobs_by_id and self.core.slurm_jobs_by_id[101].started)
            await self.task_control(wf, "cancel_task", "task-0")
            await wait_for(lambda: wf.exclusive_cleanup_confirmed and self.slurm.releases)
            self.assertEqual((await self.task_control(wf, "query_task", "task-0"))["state"], "CANCELLING")
            self.assertEqual(self.core.exclusive_node_owners, {"node-a": 101})
            del self.slurm.states[101]
            result = await self.read_result(reader)
        self.assertFalse(result["cancelled"])
        self.assertEqual(result["job_results"][0]["state"], "CANCELLED")
        self.assertEqual(self.slurm.releases, [101])
        self.assertFalse(self.core.exclusive_node_owners)

    async def test_running_cancel_stops_only_b_and_its_child(self):
        gate = self.root / "finish-a"
        pids = self.root / "b.pids"
        wait_a = 'import pathlib,sys,time\np=pathlib.Path(sys.argv[1])\nwhile not p.exists(): time.sleep(.02)\nprint("A finished")'
        run_b = ('import os,pathlib,subprocess,sys,time\n'
                 'p=subprocess.Popen([sys.executable,"-c","import time;time.sleep(30)"])\n'
                 'pathlib.Path(sys.argv[1]).write_text(f"{os.getpid()} {p.pid}")\n'
                 'print("B started", flush=True)\ntime.sleep(30)')
        wf, reader, _, _ = await self.batch(commands=[["python", "-c", wait_a, str(gate)],
            ["python", "-c", run_b, str(pids)], ["python", "-c", 'print("C finished")']])
        await wait_for(lambda: wf.submission_complete)
        self.slurm.states[101] = self.slurm.states[102] = "RUNNING"
        try:
            await wait_for(lambda: pids.exists() and self.core.slurm_jobs_by_id[101].started)
            parent, child = pids.read_text().split()
            if self.real_scopes:
                self.assertIn("ci-job-102-", Path(f"/proc/{child}/cgroup").read_text())
            response = await self.task_control(wf, "cancel_task")
            self.assertEqual(response["state"], "CANCELLING")
            await self.task_control(wf, "cancel_task")
            await wait_for(lambda: self.core.slurm_jobs_by_id[102].finished)
            for pid in (parent, child):
                procstat = Path(f"/proc/{pid}/stat")
                self.assertTrue(not procstat.exists() or procstat.read_text().split(") ")[1].startswith("Z"))
            self.assertEqual((await self.task_control(wf, "query_task", "task-0"))["state"], "RUNNING")
            self.slurm.nodes_by_job[103] = "node-b"
            self.slurm.states[103] = "RUNNING"
            await wait_for(lambda: self.core.slurm_jobs_by_id[103].finished)
        finally:
            gate.touch()
        result = await self.read_result(reader)
        self.assertEqual([(r["state"], r["executor_name"]) for r in result["job_results"]],
                         [("PASSED", "node-a"), ("CANCELLED", "node-a"), ("PASSED", "node-b")])
        self.assertFalse(result["cancelled"])
        self.assertEqual(self.slurm.releases.count(102), 1)
        self.assertEqual((wf.workflow_result_dir / "console.log").read_text(),
                         "[task-0]\nA finished\n\n[task-1]\nB started\n\n[task-2]\nC finished\n\n")

    async def test_natural_143_before_cancel_remains_failed(self):
        done, deliver = asyncio.Event(), asyncio.Event()
        handler = self.core.record_executor_job_done
        async def delayed(job, code, failure_kind=None, **reason):
            done.set()
            await deliver.wait()
            await handler(job, code, failure_kind, **reason)
        self.slurm.auto_allocate = True
        with patch.object(self.core, "record_executor_job_done", delayed):
            wf, reader, _, _ = await self.batch(commands=[["python", "-c", "raise SystemExit(143)"]])
            await asyncio.wait_for(done.wait(), 5)
            try:
                self.assertEqual((await self.task_control(wf, "cancel_task", "task-0"))["state"], "CANCELLING")
            finally:
                deliver.set()
            result = await self.read_result(reader)
        self.assertEqual(result["job_results"][0]["state"], "FAILED")
        self.assertEqual((await self.task_control(wf, "cancel_task", "task-0"))["exit_code"], 143)
        self.assertFalse(result["cancelled"])

    async def test_attach_slices_one_batch_and_final_report_replaces_live_bytes(self):
        one, two = self.root / "one", self.root / "two"
        old_terminal, attached = self.root / "first-closed", self.root / "attached"
        program = ('import os,pathlib,sys,time\n'
                   'def write(n): os.write(1, n+b"\\n")\n'
                   'def wait(p):\n while not pathlib.Path(p).exists(): time.sleep(.01)\n'
                   'write(b"before"); pathlib.Path(sys.argv[1]).touch(); wait(sys.argv[2])\n'
                   'write(b"while-away"); pathlib.Path(sys.argv[3]).touch(); wait(sys.argv[4])\n'
                   'os.write(2,"接回后\\n".encode())\n')
        self.slurm.auto_allocate = True
        wf, _, initial, _ = await self.batch(commands=[["python", "-c", program, str(one), str(old_terminal),
                                                        str(two), str(attached)]])
        await wait_for(one.exists)
        # Simulate the original terminal losing its network connection while
        # output is still in flight. Do not wait for a TLS close-notify handshake.
        initial.transport.abort()
        try:
            await initial.wait_closed()
        except OSError:
            pass
        old_terminal.touch()
        await wait_for(two.exists)
        request = {"type": "attach", "workflow_id": wf.workflow_id, "login": "alice", "password": self.passwords["alice"]}
        ack, stream, _ = await self.open_request(request)
        self.assertEqual(ack["type"], "attached")
        terminal = await self.cli("attach", wf.workflow_id)
        await wait_for(lambda: len(wf.adapter.listeners) == 2 and not self.core.console_barriers)
        self.assertEqual(self.core.slurm_jobs_by_id[101].console_offset, 0)
        receive_report = self.core.receive_executor_report
        async def truncate_live_copy(workflow, node, collection_error=None):
            live = workflow.workflow_result_dir / node / "101/console.log"
            self.assertEqual(live.read_bytes(), "before\nwhile-away\n接回后\n".encode())
            live.write_bytes(b"incomplete controller copy\n")
            await receive_report(workflow, node, collection_error)
        self.enterContext(patch.object(self.core, "receive_executor_report", truncate_live_copy))
        attached.touch()
        output = bytearray()
        async with asyncio.timeout(8):
            while True:
                event = json.loads(await stream.readline())
                if event["type"] == "result":
                    break
                output.extend(base64.b64decode(event["data"]))
        stdout, stderr = await terminal.communicate()
        self.assertEqual((bytes(output), stdout, stderr, terminal.returncode), ("接回后\n".encode(), "接回后\n".encode(), b"", 0))
        full = (wf.workflow_result_dir / "node-a/101/console.log").read_bytes()
        self.assertEqual(full, "before\nwhile-away\n接回后\n".encode())
        self.assertEqual((wf.workflow_result_dir / "console.log").read_bytes(), b"[task-0]\n" + full + b"\n")

    async def test_periodic_output_arrives_while_command_is_still_running(self):
        gate = self.root / "finish"
        command = ('import pathlib,sys,time\nprint("live", flush=True)\n'
                   'while not pathlib.Path(sys.argv[1]).exists(): time.sleep(.02)\nprint("last")')
        self.slurm.auto_allocate = True
        wf, reader, _, _ = await self.batch(commands=[["python", "-c", command, str(gate)]])
        try:
            async with asyncio.timeout(8):
                while (event := json.loads(await reader.readline()))["type"] != "console":
                    pass
            self.assertEqual(base64.b64decode(event["data"]), b"live\n")
            self.assertFalse(self.core.slurm_jobs_by_id[101].finished)
            self.assertEqual((wf.workflow_result_dir / "node-a/101/console.log").read_bytes(), b"live\n")
        finally:
            gate.touch()
        final = await self.read_result(reader)
        self.assertTrue(final["success"])
        self.assertEqual((wf.workflow_result_dir / "node-a/101/console.log").read_bytes(), b"live\nlast\n")

    def test_actions_groups_interleaved_console_and_prints_each_line_once(self):
        tasks = [self.task() | {"task_id": name} for name in ("shard", "other")]
        display = SlurmOutput(tasks, {"repository_name": "repo", "workflow_name": "ci"})
        report = self.root / "report"
        log = "first line\n完整行\nlast fragment".encode()
        other_log = b"  other output\n::warning::literal\n"
        jobs = []
        for task, job_id, content in zip(tasks, (42, 43), (log, other_log)):
            folder = report / "node-a" / str(job_id)
            folder.mkdir(parents=True)
            (folder / "console.log").write_bytes(content)
            jobs.append({"task_id": task["task_id"], "job_id": job_id, "executor_name": "node-a",
                         "state": "PASSED", "result_dir": str(folder)})
        chunks = [("shard", 42, 0, log[:13], ["first line"]),
                  ("other", 43, 0, other_log, ["  other output", "::warning::literal"]),
                  ("shard", 42, 13, log[13:], ["完整行"])]
        stdout = io.StringIO()
        with redirect_stdout(stdout), patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "summary")}):
            for name, job_id, offset, data, lines in chunks:
                start = len(stdout.getvalue())
                display.handle({"type": "console", "job_id": job_id, "task_id": name,
                                "offset": offset, "data": base64.b64encode(data).decode()})
                title, stop, *body, resume, end = stdout.getvalue()[start:].splitlines()
                self.assertEqual(title, f"::group::Program output · {name} #{job_id}")
                self.assertTrue(stop.startswith("::stop-commands::"))
                self.assertEqual(body, lines)
                self.assertEqual(resume, f"::{stop.removeprefix('::stop-commands::')}::")
                self.assertEqual(end, "::endgroup::")
            display.finish({"success": True, "report_dir": str(report), "job_results": jobs})
        rendered = stdout.getvalue()
        for line in (log + b"\n" + other_log).decode().splitlines():
            self.assertEqual(rendered.count(line), 1)
        self.assertRegex(rendered, r"::group::Program output · shard #42[^\n]*\n::stop-commands::[^\n]+\nlast fragment\n")

    def test_actions_ignores_native_report_links_and_missing_results(self):
        tasks = [self.task() | {"task_id": name} for name in ("linked", "missing")]
        display = SlurmOutput(tasks, {"repository_name": "repo", "workflow_name": "ci"})
        report = self.root / "report"
        folder = report / "institution/42"
        folder.mkdir(parents=True)
        outside = self.root / "outside-console"
        outside.write_text("not a task console")
        (folder / "console.log").symlink_to(outside)
        stdout = io.StringIO()
        with redirect_stdout(stdout), patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.root / "summary")}):
            display.finish({"success": False, "report_dir": str(report), "job_results": [
                {"task_id": "linked", "job_id": 42, "executor_name": "institution", "state": "FAILED",
                 "result_dir": str(folder)},
                {"task_id": "missing", "job_id": 43, "executor_name": "institution", "state": "FAILED",
                 "result_dir": None},
            ]})
        self.assertNotIn(outside.read_text(), stdout.getvalue())
        self.assertEqual(stdout.getvalue().count("Console log unavailable."), 2)


if __name__ == "__main__":
    unittest.main()
