"""Exercise the user compute controls against an isolated TLS controller."""

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
import sys
from unittest.mock import patch

from client_paths import CI_CLIENT_DIR
from compute_server_test import LocalComputeCase, wait_for
import compute_control
from submission_protocol import send_message


class Compute_ControlTest(LocalComputeCase):
    node_names = ("node-a", "node-b")

    async def _control_submit(self, plan=None, *, user="alice"):
        request, package = self.wire(plan, name=user)
        accepted, reader, writer = await self.open_request(request)
        self.assertTrue(accepted["accepted"], accepted)
        writer.write(package)
        await writer.drain()
        workflow = self.core.workflows_by_id[accepted["workflow_id"]]
        await wait_for(lambda: workflow.submission_complete)
        self.assertEqual(len(workflow.slurm_job_ids), len(request["task_list"]))
        return workflow, reader

    async def _control_sdk(self, function, *args, **kwargs):
        with patch.dict(os.environ, {"HOME": str(self.root)}):
            return await asyncio.wait_for(
                asyncio.to_thread(function, *args, config=self.client_config, **kwargs), 5
            )

    async def _control_cli(self, *args, expected=0):
        process = await asyncio.create_subprocess_exec(
            sys.executable, str(CI_CLIENT_DIR / "compute_control.py"),
            "--config", str(self.client_config), *args,
            cwd=self.project, env={**os.environ, "HOME": str(self.root)},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        self.clients.append(process)
        output, error = await asyncio.wait_for(process.communicate(), 5)
        self.assertEqual(process.returncode, expected, error.decode())
        return output.decode()

    async def test_own_queue_device_status_and_cancellation_over_tls(self):
        self.permission.policies[self.passwords["alice"]]["allowed_nodes"] = ["node-a"]
        plan = self.plan(4)
        gate = self.root / "finish-running-task"
        plan["task_list"][1] = self.task([
            "python", "-c",
            "import pathlib,sys,time\nwhile not pathlib.Path(sys.argv[1]).exists(): time.sleep(.02)",
            str(gate),
        ])
        owned, reader = await self._control_submit(plan)
        other, _ = await self._control_submit(user="bob")
        passed_job, running_job, single_job, pending_job = owned.slurm_job_ids
        self.slurm.states[passed_job] = "RUNNING"
        await wait_for(lambda: self.core.slurm_jobs_by_id[passed_job].finished)
        self.slurm.states[running_job] = "RUNNING"
        try:
            await wait_for(lambda: self.core.slurm_jobs_by_id[running_job].started)
            queue = await self._control_sdk(compute_control.user_queue)
            self.assertEqual(queue["user_pending_count"], 2)
            self.assertEqual(queue["task_remaining"], queue["task_limit"] - 2)
            self.assertEqual(
                [(task["workflow_id"], task["task_id"], task["job_id"], task["queue_reason"])
                 for task in queue["task_list"]],
                [(owned.workflow_id, "task-2", single_job, "Resources"),
                 (owned.workflow_id, "task-3", pending_job, "Resources")],
            )
            listing = await self._control_cli("queue")
            self.assertIn(owned.workflow_id, listing)
            self.assertIn("Resources", listing)
            self.assertNotIn(other.workflow_id, listing)
            device = await self._control_sdk(compute_control.user_device_status, pool="local")
            self.assertEqual(device["user"], "alice")
            self.assertEqual([row["node"] for row in device["nodes"]], ["node-a"])
            device_output = await self._control_cli("device-status")
            self.assertIn("node-a", device_output)
            self.assertNotIn("node-b", device_output)

            self._client_select("bob")
            with self.assertRaises(ValueError):
                await self._control_sdk(compute_control.cancel_workflow, owned.workflow_id)
            self.assertEqual(self.slurm.states[single_job], "PENDING")
            self._client_select("alice")
            cancellation = await self._control_cli("cancel-task", owned.workflow_id, "task-2")
            self.assertIn("CANCELLED", cancellation)
            single = await self._control_sdk(compute_control.cancel_task, owned.workflow_id, "task-2")
            self.assertEqual((single["task_id"], single["state"]), ("task-2", "CANCELLED"))
            self.assertNotIn(single_job, self.slurm.states)
            self.assertEqual(self.slurm.states[running_job], "RUNNING")
            self.assertEqual(self.slurm.states[pending_job], "PENDING")

            cancelled = await self._control_sdk(compute_control.cancel_workflow, owned.workflow_id)
            self.assertTrue(cancelled["accepted"])
            rows = {row["task_id"]: row["state"] for row in cancelled["task_results"]}
            self.assertEqual(rows["task-0"], "PASSED")
            self.assertIn(rows["task-1"], {"CANCELLED", "CANCELLING"})
            self.assertEqual(rows["task-2"], "CANCELLED")
            self.assertEqual(rows["task-3"], "CANCELLED")
            self.assertTrue(all("result_dir" not in row for row in cancelled["task_results"]))
            result = await self.read_result(reader)
            self.assertEqual([task["state"] for task in result["job_results"]],
                             ["PASSED", "CANCELLED", "CANCELLED", "CANCELLED"])
            closed = await self._control_cli("cancel-workflow", owned.workflow_id)
            self.assertIn("PASSED", closed)
            self.assertIn("CANCELLED", closed)
            self.assertEqual(self.slurm.states[other.slurm_job_ids[0]], "PENDING")
        finally:
            gate.touch()

    async def test_workflow_cancel_reports_failures_and_continues(self):
        workflow, _ = await self._control_submit(self.plan(2))
        refused_job, cancelled_job = workflow.slurm_job_ids
        cancel = self.core.cancel_compute_task

        async def cancel_one(target, task_id):
            if task_id == "task-0":
                raise ValueError("fixture cancellation refused at '/fixture/ci_runner_core/result/job'")
            await cancel(target, task_id)

        with patch.object(self.core, "cancel_compute_task", side_effect=cancel_one):
            result = await self._control_sdk(compute_control.cancel_workflow, workflow.workflow_id)
            output = await self._control_cli("cancel-workflow", workflow.workflow_id, expected=1)
        self.assertFalse(result["accepted"])
        refused, cancelled = result["task_results"]
        self.assertEqual(refused["task_id"], "task-0")
        self.assertIn("fixture cancellation refused", refused["error"])
        self.assertNotIn("ci_runner_core/result", json.dumps(result))
        self.assertIn("fixture cancellation refused", output)
        self.assertEqual((cancelled["task_id"], cancelled["state"]), ("task-1", "CANCELLED"))
        self.assertEqual(self.slurm.states[refused_job], "PENDING")
        self.assertNotIn(cancelled_job, self.slurm.states)

    async def test_legacy_queue_requires_a_slurm_job_id(self):
        async def legacy_queue(request, writer):
            self.assertEqual(request["type"], "query_workflow")
            await send_message(writer, {
                "type": "workflows",
                "workflows": [{
                    "workflow_id": "legacy",
                    "task_list": [
                        {"task_id": "pending", "state": "QUEUED", "job_id": 101},
                        {"task_id": "not-yet-submitted", "state": "QUEUED", "job_id": None},
                        {"task_id": "waiting", "state": "WAITING", "job_id": None},
                        {"task_id": "executing", "state": "RUNNING", "job_id": 102},
                    ],
                }],
            })

        with patch.object(self.compute, "handle_control", side_effect=legacy_queue):
            queue = await self._control_sdk(compute_control.user_queue)
        self.assertEqual(queue["user_pending_count"], 1)
        self.assertEqual([(task["task_id"], task["job_id"]) for task in queue["task_list"]], [("pending", 101)])

    async def test_history_filters_and_sorts_finished_workflows_over_tls(self):
        now = datetime.now(timezone.utc)
        job = {"task_id": "task-0", "job_id": 101, "state": "PASSED",
               "result_dir": "/fixture/ci_runner_core/result/job"}

        def _history_workflow(workflow_id, finished_at):
            return {"workflow_id": workflow_id, "finished_at": finished_at, "success": True,
                    "report_dir": "/fixture/ci_runner_core/result", "task_list": [job]}

        workflows = [
            _history_workflow("earlier", (now - timedelta(hours=2)).astimezone(
                timezone(timedelta(hours=8))).isoformat()),
            _history_workflow("expired", (now - timedelta(days=8)).isoformat()),
            _history_workflow("newest", (now - timedelta(hours=1)).astimezone(
                timezone(timedelta(hours=-8))).isoformat()),
            _history_workflow("unknown-time", None),
            _history_workflow("within-week", (now - timedelta(days=6)).isoformat()),
        ]

        async def _history_response(request, writer):
            self.assertEqual(request, {"type": "query_history", "login": "alice", "password": self.passwords["alice"]})
            await send_message(writer, {"type": "history", "workflows": workflows})

        with patch.object(self.compute, "handle_control", side_effect=_history_response):
            history = await self._control_sdk(compute_control.history)
            recent = await self._control_sdk(compute_control.history, days=1)
        self.assertIsInstance(history, list)
        self.assertEqual([row["workflow_id"] for row in history], ["newest", "earlier", "within-week"])
        self.assertEqual([row["workflow_id"] for row in recent], ["newest", "earlier"])
        self.assertEqual(history[0]["task_list"], [{"task_id": "task-0", "job_id": 101, "state": "PASSED"}])
        self.assertTrue(all("report_dir" not in row for row in history))
        self.assertEqual(json.loads(json.dumps(history)), history)
