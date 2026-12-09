"""Stage 2 query contract tests using actual controller auth and scheduler records."""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock

from compute_submitter import ComputeSubmitter
from permission_test_support import PermissionFixture, compute_policy
from scheduler import Scheduler, SlurmJob, WorkflowContext
from submitter_test import MemoryWriter, StatusSlurm, config, status_node


class QuerySlurm(StatusSlurm):
    def __init__(self, settings):
        super().__init__(settings)
        self.replies.update({
            ("squeue", "--noheader", "--states=all", "--format=%i|%P|%T|%N|%Q|%r"):
                "101|gpu|PENDING||50|Resources\n102|gpu|RUNNING|node-a|80|None\n"
                "120|gpu|PENDING||99|Resources\n121|gpu|PENDING||10|Resources\n",
            ("scontrol", "show", "nodes", "node-a", "-d", "-o"):
                status_node("node-a", state="MIXED+EXTERNAL", gres="gpu:rtx_3090:4",
                            partitions="gpu", used="2(IDX:0,1)"),
            ("scontrol", "show", "nodes", "node-b", "-d", "-o"): "",
            ("scontrol", "show", "drainedtres", "TresName=gres/gpu", "NodeName=node-a,node-b"):
                "NodeName=node-a TresName=gres/gpu Index=2 Reason=maintenance\n",
            ("scontrol", "show", "drainedtres", "TresName=gres/gpu", "NodeName=node-a"):
                "NodeName=node-a TresName=gres/gpu Index=2 Reason=maintenance\n",
            ("scontrol", "show", "nodes", "-d", "-o"):
                status_node("node-a", state="MIXED+EXTERNAL", gres="gpu:rtx_3090:4",
                            partitions="gpu", used="2(IDX:0,1)") +
                status_node("node-b") + status_node("node-c"),
        })

    async def read_drained_gpus(self):
        return {("node-a", 2): "maintenance"}


class ComputeQueryTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.settings = replace(config(self.root), executor_names=frozenset({"node-a", "node-b", "node-c"}))
        self.slurm = QuerySlurm(self.settings)
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.permission = PermissionFixture({
            "alice-token": compute_policy("alice", ["node-a", "node-b"], task_limit=8,
                                          allowed_gpu_models=["RTX_3090"], gpu_limit=5),
            "bob-token": compute_policy("bob", ["node-c"]),
            "disabled-token": compute_policy("alice", [], compute_enabled=False),
            "admin-token": compute_policy("admin", [], role="admin", compute_enabled=False),
        })
        self.addCleanup(self.permission.close)
        self.config_path = self.root / "compute_submitter.toml"
        self.config_path.write_text(f'default_waiting_limit=10\npermission_server_url="{self.permission.url}"\n')
        self.submitter = ComputeSubmitter(self.scheduler, self.config_path)

    def register(self, user="alice", count=1, *, source="compute"):
        tasks = [{"command": ["true"], "resources": {"cpus": 1, "gpus": 1, "memory": "1G", "minutes": 30}}
                 for _ in range(count)]
        if source == "ci":
            tasks = [dict(task, task_id="ci-0") for task in tasks]
        return self.scheduler.register_workflow(source=source, submitter=user,
                                                context=WorkflowContext(f"{source}-{user}", ""),
                                                tasks=tasks, adapter=Mock(), waiting_limit=20, task_limit=20)

    def add_job(self, workflow, task_index, job_id, *, running=False):
        task = workflow.tasks[task_index]
        job = SlurmJob(job_id, workflow.workflow_id, task)
        if running:
            job.slurm_allocation = {"executor_name": "node-a", "gpu_ids": [0], "cpu_ids": [0], "memory": 1024}
            job.started = True
            job.dispatched_to_executor = True
            job.allocated_at = time.monotonic()
        workflow.compute_tasks[task["task_id"]].job_id = job_id
        workflow.slurm_job_ids.append(job_id)
        self.scheduler.slurm_jobs_by_id[job_id] = job
        return job

    async def request(self, type_, token="alice-token", **fields):
        writer = MemoryWriter()
        await self.submitter.control({"type": type_, "token": token, **fields}, writer)
        self.assertEqual(len(writer.messages), 1)
        return writer.messages[0]

    async def test_queue_positions_ownership_and_all_registered_tasks(self):
        workflow = self.register(count=3)
        self.add_job(workflow, 0, 101)
        self.add_job(workflow, 1, 102, running=True)
        other = self.register("bob")
        self.add_job(other, 0, 120)
        ident = workflow.workflow_id

        result = await self.request("query_queue", workflow_id=ident)
        self.assertEqual((result["job_count"], result["pending_count"], result["running_count"]), (4, 3, 1))
        self.assertEqual((result["task_count"], result["user_task_count"], result["task_limit"]), (3, 3, 8))
        self.assertEqual([row["queue_position"] for row in result["task_list"]], [2, None, None])
        self.assertEqual([row["state"] for row in result["task_list"]], ["QUEUED", "RUNNING", "WAITING"])
        self.assertNotIn("reason", json.dumps(result))
        self.assertNotIn(other.workflow_id, json.dumps(result))
        task = await self.request("query_task", workflow_id=ident, task_id="task-0")
        self.assertEqual(task["queue_position"], 2)
        self.assertIsNone(task["error"])
        result = await self.request("query_workflow")
        self.assertEqual([row["workflow_id"] for row in result["workflows"]], [ident])
        self.assertEqual([row["queue_position"] for row in result["workflows"][0]["task_list"]], [2, None, None])
        calls = len(self.slurm.calls)
        for action, args in (("query_task", {"task_id": "task-0"}), ("query_queue", {}), ("query_workflow", {})):
            for token in ("alice-token", "admin-token"):
                with self.assertRaisesRegex(ValueError, "unknown compute workflow"):
                    await self.request(action, token, workflow_id=other.workflow_id, **args)
        self.assertEqual(len(self.slurm.calls), calls)
        with self.assertRaisesRegex(ValueError, "invalid_token"):
            await self.request("query_task", "invalid", workflow_id=ident, task_id="task-0")
        disabled = await self.request("query_workflow", "disabled-token")
        self.assertEqual(len(disabled["workflows"]), 1)

    async def test_unknown_priority_is_null_not_fake_position(self):
        workflow = self.register()
        job = self.add_job(workflow, 0, 101)
        key = ("squeue", "--noheader", "--states=all", "--format=%i|%P|%T|%N|%Q|%r")
        self.slurm.replies[key] = "101|gpu|PENDING||N/A|Resources\n120|gpu|PENDING||99|Resources\n"
        result = await self.request("query_task", workflow_id=workflow.workflow_id, task_id="task-0")
        self.assertIsNone(result["queue_position"])
        job.state_unknown = True
        result = await self.request("query_task", workflow_id=workflow.workflow_id, task_id="task-0")
        self.assertEqual(result["state"], "UNKNOWN")
        self.assertIsNone(result["queue_position"])

    async def test_user_status_scoped_device_and_quota(self):
        workflow = self.register(count=2)
        running_job = self.add_job(workflow, 0, 102, running=True)
        self.scheduler.executor_channels_by_name["node-a"] = Mock()
        self.scheduler.gpu_status["node-a"] = (time.monotonic(), {0: "busy", 1: "busy", 2: "free", 3: "free"})
        result = await self.request("query_user_status")
        self.assertEqual((result["task_limit"], result["user_task_count"], result["task_remaining"]), (8, 2, 6))
        self.assertEqual((result["running_task_count"], result["running_workflow_count"]), (1, 1))
        self.assertEqual(result["running_workflows"], [{"workflow_id": workflow.workflow_id, "task_count": 1,
                                                       "task_ids": ["task-0"]}])
        self.assertEqual((result["gpu_used"], result["gpu_remaining"]), (1, 4))
        a, b = result["nodes"]
        self.assertEqual((a["node"], b["node"]), ("node-a", "node-b"))
        self.assertEqual(a["users"], ["alice"])
        self.assertEqual([row["state"] for row in a["gpu"]["devices"]], ["busy", "busy", "drained", "free"])
        self.assertEqual([row["user"] for row in a["gpu"]["devices"]], ["alice", None, None, None])
        self.assertEqual(b["state"], "UNKNOWN")
        self.assertIsNone(b["gpu"]["total"])
        self.assertTrue(all("node-c" not in " ".join(call) for call in self.slurm.calls))
        self.assertTrue(all(call[:3] == ("scontrol", "show", "nodes") and len(call) == 6
                            or call[:3] == ("scontrol", "show", "drainedtres") and "NodeName=node-a,node-b" in call
                            for call in self.slurm.calls))
        # The Slurm allocation may vanish before the external JobWorker
        # stops. Do not free the user's GPU count during this interval.
        running_job.allocation_released = True
        self.assertEqual((await self.request("query_user_status"))["gpu_used"], 1)
        self.scheduler.gpu_status["node-a"] = (time.monotonic() - 1000, {3: "free"})
        again = (await self.request("query_user_status"))["nodes"][0]["gpu"]["devices"]
        self.assertEqual(again[3]["state"], "unknown")
        calls = len(self.slurm.calls)
        disabled = await self.request("query_user_status", "disabled-token")
        self.assertFalse(disabled["compute_enabled"])
        self.assertEqual(disabled["nodes"], [])
        self.assertEqual(disabled["user_task_count"], 2)
        self.assertEqual(len(self.slurm.calls), calls)

    def completed(self, user, *, timestamp=True):
        workflow = self.register(user)
        self.scheduler.append_event(workflow, "task_state", task_id="task-0", state="PASSED",
                                    job_id=200, exit_code=0, executor_name="node-a", error=None)
        self.scheduler.append_event(workflow, "task_released", task_id="task-0")
        fields = {"finished_at": "2026-12-09T07:00:00+00:00"} if timestamp else {}
        self.scheduler.append_event(workflow, "finished", success=True, **fields)
        (workflow.workflow_result_dir / "node-a" / "200").mkdir(parents=True)
        return workflow

    async def test_history_after_restart_and_pending_unknown(self):
        mine = self.completed("alice")
        old = self.completed("alice", timestamp=False)
        other = self.completed("bob")
        unfinished = self.register()
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.submitter = ComputeSubmitter(self.scheduler, self.config_path)
        response = await self.request("query_history")
        results = {row["workflow_id"]: row for row in response["workflows"]}
        self.assertEqual(set(results), {mine.workflow_id, old.workflow_id})
        self.assertEqual(results[mine.workflow_id]["finished_at"], "2026-12-09T07:00:00+00:00")
        self.assertIsNone(results[old.workflow_id]["finished_at"])
        self.assertEqual(results[mine.workflow_id]["task_list"][0]["state"], "PASSED")
        self.assertEqual(results[mine.workflow_id]["task_list"][0]["result_dir"],
                         str(mine.workflow_result_dir / "node-a" / "200"))
        self.assertNotIn("finished_at", results[mine.workflow_id]["task_list"][0])
        exact = await self.request("query_history", workflow_id=mine.workflow_id)
        self.assertEqual(exact["workflows"], [results[mine.workflow_id]])
        for id_ in (other.workflow_id, unfinished.workflow_id):
            with self.assertRaisesRegex(ValueError, "unknown compute workflow"):
                await self.request("query_history", workflow_id=id_)
        active = await self.request("query_workflow")
        row, = active["workflows"]
        self.assertEqual(row["workflow_id"], unfinished.workflow_id)
        self.assertEqual(row["task_list"][0]["state"], "UNKNOWN")
        self.assertEqual(self.scheduler.user_task_count("alice"), 1)
        self.assertEqual((await self.request("query_task", workflow_id=mine.workflow_id, task_id="task-0"))["state"], "PASSED")
        self.assertEqual(self.slurm.calls, [])

    async def test_management_status_includes_ci_and_unknown_job_id(self):
        compute = self.register()
        ci = self.register("ci", source="ci")
        denied = await self.request("status")
        self.assertFalse(denied["success"])
        self.assertEqual(self.slurm.calls, [])
        allowed = await self.request("status", "admin-token")
        self.assertTrue(allowed["success"])
        mapping = {row["workflow_id"]: row for row in allowed["snapshot"]["workflows"]}
        self.assertEqual(mapping[compute.workflow_id]["source"], "compute")
        self.assertEqual(mapping[compute.workflow_id]["task_list"], [{"task_id": "task-0", "job_id": None,
                                                                    "state": "WAITING"}])
        self.assertEqual(mapping[ci.workflow_id]["source"], "ci")
        self.assertEqual(mapping[ci.workflow_id]["user"], "ci")
        self.assertEqual(self.permission.requests[0]["type"], "query_status_permission")


if __name__ == "__main__":
    unittest.main()
