"""Stage 2 query contract tests using actual controller auth and scheduler records."""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, Mock

from permission_test_support import Fixture_ComputeServer, TLSFixture, PermissionFixture, compute_policy
from scheduler import Scheduler, SlurmJob, WorkflowContext
from slurm_config import Pool_Load
from slurm_config_test import POOL_FIXTURE
from ci_server_test import MemoryWriter, StatusSlurm, config, status_node


class QuerySlurm(StatusSlurm):
    PENDING = ("squeue", "--noheader", "--states=PENDING", "--format=%i|%k|%r")

    def __init__(self, settings):
        super().__init__(settings)
        self.replies.update({
            self.PENDING: "",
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
        self.tls = TLSFixture(self.root)
        self.config_path = self.root / "controller.toml"
        self.config_path.write_text(self.tls.server_config() +
                                    f'permission_server_url="{self.permission.url}"\n')
        self.submitter = Fixture_ComputeServer(self.scheduler, self.config_path)

    def register(self, user="alice", count=1, *, source="compute"):
        tasks = [{"command": ["true"], "resources": {"cpus": 1, "gpus": 1, "memory": "1G", "minutes": 30}}
                 for _ in range(count)]
        if source == "ci":
            tasks = [dict(task, task_id="ci-0") for task in tasks]
        return self.scheduler.register_workflow(source=source, submitter=user,
                                                context=WorkflowContext(f"{source}-{user}", ""),
                                                tasks=tasks, adapter=Mock(), task_limit=20)

    def add_job(self, workflow, task_index, job_id, *, running=False, reason="Resources"):
        task = workflow.tasks[task_index]
        job = SlurmJob(job_id, workflow.workflow_id, task)
        if running:
            job.slurm_allocation = {"executor_name": "node-a", "gpu_ids": [0], "cpu_ids": [0], "memory": 1024}
            job.started = True
            job.dispatched_to_executor = True
            job.allocated_at = time.monotonic()
        else:
            self.slurm.replies[self.slurm.PENDING] += (
                f"{job_id}|workflow={workflow.workflow_id} task={task['task_id']}|{reason}\n")
        workflow.compute_tasks[task["task_id"]].job_id = job_id
        workflow.slurm_job_ids.append(job_id)
        self.scheduler.slurm_jobs_by_id[job_id] = job
        return job

    async def request(self, type_, token="alice-token", **fields):
        writer = MemoryWriter()
        await self.submitter.handle_control({"type": type_, "login": self.permission.policies.get(token, {}).get("user", "unknown"), "password": token, **fields}, writer)
        self.assertEqual(len(writer.messages), 1)
        return writer.messages[0]

    async def test_queue_positions_ownership_and_all_registered_tasks(self):
        workflow = self.register(count=3)
        self.add_job(workflow, 0, 101, reason="AssocGrpGRES")
        self.add_job(workflow, 1, 102, running=True)
        other = self.register("bob")
        self.add_job(other, 0, 120)
        ident = workflow.workflow_id

        result = await self.request("query_queue", workflow_id=ident)
        self.assertEqual((result["job_count"], result["pending_count"], result["running_count"]), (4, 3, 1))
        self.assertEqual((result["task_count"], result["user_task_count"], result["task_limit"]), (3, 3, 8))
        self.assertEqual([row["queue_position"] for row in result["task_list"]], [2, None, None])
        self.assertEqual([row["state"] for row in result["task_list"]], ["QUEUED", "RUNNING", "PREPARING"])
        self.assertEqual([row["queued"] for row in result["task_list"]], [True, False, False])
        self.assertEqual([row["queue_reason"] for row in result["task_list"]], ["AssocGrpGRES", None, None])
        self.assertEqual((result["user_pending_count"], result["task_remaining"]), (1, 7))
        self.assertNotIn(other.workflow_id, json.dumps(result))
        task = await self.request("query_task", workflow_id=ident, task_id="task-0")
        self.assertEqual(task["queue_position"], 2)
        self.assertEqual(task["queue_reason"], "AssocGrpGRES")
        self.assertIsNone(task["error"])
        result = await self.request("query_workflow")
        self.assertEqual(result["user_pending_count"], 1)
        self.assertEqual([row["workflow_id"] for row in result["workflows"]], [ident])
        self.assertEqual([row["queue_position"] for row in result["workflows"][0]["task_list"]], [2, None, None])
        calls = len(self.slurm.calls)
        for action, args in (("query_task", {"task_id": "task-0"}), ("query_queue", {}), ("query_workflow", {})):
            for token in ("alice-token", "admin-token"):
                with self.assertRaisesRegex(ValueError, "unknown compute workflow" if token == "alice-token" else "permission_denied"):
                    await self.request(action, token, workflow_id=other.workflow_id, **args)
        self.assertEqual(len(self.slurm.calls), calls)
        with self.assertRaisesRegex(ValueError, "invalid_credentials"):
            await self.request("query_task", "invalid", workflow_id=ident, task_id="task-0")
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("query_workflow", "disabled-token")

    async def test_unknown_priority_is_null_not_fake_position(self):
        workflow = self.register()
        job = self.add_job(workflow, 0, 101)
        key = ("squeue", "--noheader", "--states=all", "--format=%i|%P|%T|%N|%Q|%r")
        self.slurm.replies[key] = "101|gpu|PENDING||N/A|Resources\n120|gpu|PENDING||99|Resources\n"
        result = await self.request("query_task", workflow_id=workflow.workflow_id, task_id="task-0")
        self.assertIsNone(result["queue_position"])
        self.assertTrue(result["queued"])
        self.slurm.replies[self.slurm.PENDING] = ""
        job.state_unknown = True
        result = await self.request("query_task", workflow_id=workflow.workflow_id, task_id="task-0")
        self.assertEqual(result["state"], "UNKNOWN")
        self.assertFalse(result["queued"])
        self.assertIsNone(result["queue_position"])

    async def test_read_failure_does_not_project_cached_queued_jobs_as_pending(self):
        workflow = self.register()
        self.add_job(workflow, 0, 101)
        self.scheduler.Compute_Pending = AsyncMock(side_effect=RuntimeError)
        result = await self.request("query_workflow")
        task, = result["workflows"][0]["task_list"]
        self.assertEqual(task["state"], "UNKNOWN")
        self.assertIsNone(task["queued"])
        self.assertIsNone(task["queue_reason"])
        self.assertIsNone(result["user_pending_count"])
        self.assertIsNone(result["task_remaining"])

    async def test_user_status_scoped_device_and_quota(self):
        workflow = self.register(count=2)
        running_job = self.add_job(workflow, 0, 102, running=True)
        self.scheduler.executor_channels_by_name["node-a"] = Mock()
        self.scheduler.gpu_status["node-a"] = (time.monotonic(), {0: "busy", 1: "busy", 2: "free", 3: "free"})
        result = await self.request("query_user_status")
        self.assertEqual((result["task_limit"], result["user_task_count"], result["task_remaining"]), (8, 2, 8))
        self.assertEqual(result["user_pending_count"], 0)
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
                            or call == self.slurm.PENDING
                            for call in self.slurm.calls))
        # GPU usage is the physical allocation Slurm controls, independent
        # of later external JobWorker cleanup.
        running_job.allocation_released = True
        self.assertEqual((await self.request("query_user_status"))["gpu_used"], 0)
        self.scheduler.gpu_status["node-a"] = (time.monotonic() - 1000, {3: "free"})
        again = (await self.request("query_user_status"))["nodes"][0]["gpu"]["devices"]
        self.assertEqual(again[3]["state"], "unknown")
        calls = len(self.slurm.calls)
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("query_user_status", "disabled-token")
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
        legacy_report = old.workflow_result_dir.parent.parent / "old-external"
        legacy_report.mkdir()
        (old.workflow_result_dir / "node-a").rename(legacy_report / "node-a")
        journal = old.registration_dir / "scheduler.jsonl"
        lines = journal.read_text().splitlines()
        registration = json.loads(lines[0])
        registration.pop("delivery")
        registration["result_dir"] = str(legacy_report)
        lines[0] = json.dumps(registration)
        journal.write_text("\n".join(lines) + "\n")
        other = self.completed("bob")
        unfinished = self.register()
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.submitter = Fixture_ComputeServer(self.scheduler, self.config_path)
        response = await self.request("query_history")
        results = {row["workflow_id"]: row for row in response["workflows"]}
        self.assertEqual(set(results), {mine.workflow_id, old.workflow_id})
        self.assertEqual(results[mine.workflow_id]["finished_at"], "2026-12-09T07:00:00+00:00")
        self.assertIsNone(results[old.workflow_id]["finished_at"])
        self.assertEqual(results[old.workflow_id]["report_dir"], str(legacy_report))
        self.assertEqual(results[old.workflow_id]["task_list"][0]["result_dir"], str(legacy_report / "node-a/200"))
        self.assertNotIn("delivery", results[old.workflow_id])
        self.assertEqual(results[mine.workflow_id]["delivery"], {"status": "skipped"})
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
        self.assertEqual(self.slurm.calls, [self.slurm.PENDING])

    async def test_admin_target_info_reverse_lookup_and_paginated_history(self):
        active = self.register()
        expected = sorted([self.completed("alice").workflow_id, self.completed("alice").workflow_id])
        other = self.completed("bob")
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("query_user_info", user_id="alice")
        with self.assertRaisesRegex(ValueError, "user_not_found"):
            await self.request("query_user_info", "admin-token", user_id="absent")
        result = await self.request("query_user_info", "admin-token", user_id="alice", limit=1)
        self.assertEqual(result["requester"], "admin")
        self.assertEqual(result["permission"]["user"], "alice")
        self.assertEqual(result["permission"]["max_task_minutes"], 1440)
        self.assertEqual(self.permission.requests[-1], {"type": "query_user_permission",
                                                        "login": "admin", "password": "admin-token", "user_id": "alice"})
        self.assertEqual(result["status"]["user"], "alice")
        self.assertIn(active.workflow_id, [row["workflow_id"] for row in result["active_workflows"]])
        self.assertEqual([row["workflow_id"] for row in result["history"]["workflows"]], expected[:1])
        page = await self.request("query_user_info", "admin-token", user_id="alice", limit=1,
                                  cursor=result["history"]["next_cursor"])
        self.assertEqual([row["workflow_id"] for row in page["history"]["workflows"]], expected[1:])
        self.assertIsNone(page["history"]["next_cursor"])
        self.assertNotIn(other.workflow_id, json.dumps(result))
        with self.assertRaisesRegex(ValueError, "invalid compute control"):
            await self.request("query_user_status", "admin-token", user_id="alice")

    async def test_usage_clipping_scope_source_and_uncertainty(self):
        fields = {"workflow_id": "allocation-test", "task_id": "task-0", "job_id": 900,
                  "source": "compute", "user": "alice", "node": "node-a",
                  "cpu_ids": [0, 1, 2, 3], "gpu_ids": [0, 1],
                  "gpu_models": {"0": "rtx_3090", "1": "other"},
                  "started_at": "2026-01-01T00:00:00Z", "ended_at": "2026-01-01T01:30:00Z",
                  "start_confirmed": True, "end_confirmed": True}
        records = [fields,
                   {**fields, "workflow_id": "ci-test", "source": "ci", "user": "alice"},
                   {**fields, "workflow_id": "estimate", "ended_at": None, "end_confirmed": False,
                    "end_observed_at": "2026-01-01T00:45:00Z"},
                   {**fields, "workflow_id": "unknown", "cpu_ids": None}]
        self.scheduler.usage_records = Mock(return_value=records)
        window = {"start_time": "2026-01-01T08:30:00+08:00", "end_time": "2026-01-01T01:00:00Z"}
        result = await self.request("query_usage", **window)
        self.assertEqual(set(result["sources"]), {"compute"})
        confirmed = result["sources"]["compute"]["confirmed"]
        self.assertEqual((confirmed["cpu_hours"], confirmed["gpu_hours"]), (2, 1))
        self.assertEqual([row["gpu_hours"] for row in confirmed["by_gpu_device"]], [0.5, 0.5])
        self.assertEqual(result["sources"]["compute"]["estimated"]["gpu_hours"], 0.5)
        self.assertEqual(result["unknown_record_count"], 1)
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("query_usage", scope="all", **window)
        global_usage = await self.request("query_usage", "admin-token", scope="all", **window)
        self.assertEqual(global_usage["sources"]["ci"]["confirmed"]["cpu_hours"], 2)
        target = await self.request("query_usage", "admin-token", scope="user", user_id="alice", **window)
        self.assertEqual(target["sources"]["compute"]["confirmed"], confirmed)
        for scope, params in (("user", {}), ("self", {"user_id": "alice"}), ("all", {"user_id": "alice"})):
            with self.assertRaises(ValueError):
                await self.request("query_usage", scope=scope, **params, **window)
        with self.assertRaises(ValueError):
            await self.request("query_usage", **dict(window, start_time="2026-01-01T00:00:00"))
        with self.assertRaises(ValueError):
            await self.request("query_usage", **dict(window, start_time=window["end_time"]))

    async def test_batch_cancel_snapshot_and_administrator_checks(self):
        mine = self.register(count=2)
        other = self.register("bob")
        ci = self.register("alice", source="ci")
        self.scheduler.enqueue_workflow(ci)
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("cancel_user_tasks", user_id="alice")
        result = await self.request("cancel_user_tasks", "admin-token", user_id="alice")
        self.assertEqual(result["counts"], {"requested": 2, "skipped": 0, "failed": 0})
        self.assertTrue(all(row["state"] == "CANCELLED" and row["cancel_requested"] for row in result["tasks"]))
        self.assertEqual({row["workflow_id"] for row in result["tasks"]}, {mine.workflow_id})
        self.assertEqual(other.compute_tasks["task-0"].state, "PREPARING")
        self.assertEqual(ci.workflow_phase, "QUEUED")
        again = await self.request("cancel_user_tasks", "admin-token", user_id="alice")
        self.assertEqual(again["counts"]["skipped"], 2)

    async def test_batch_cancel_recovered_unknown_never_reuses_job_id(self):
        workflow = self.register()
        self.scheduler.append_event(workflow, "task_state", task_id="task-0", state="RUNNING", job_id=101)
        self.scheduler = Scheduler(self.settings, self.slurm)
        self.submitter = Fixture_ComputeServer(self.scheduler, self.config_path)
        self.scheduler.cancel_compute_task = AsyncMock()
        result = await self.request("cancel_user_tasks", "admin-token", user_id="alice")
        self.assertEqual(result["counts"], {"requested": 0, "skipped": 0, "failed": 1})
        self.assertEqual(result["tasks"][0]["state"], "UNKNOWN")
        self.scheduler.cancel_compute_task.assert_not_called()

    async def test_management_actions_dispatch_only_after_admin_auth(self):
        admin = self.scheduler.node_admin = Mock()
        admin.handle = AsyncMock(return_value={"accepted": True, "type": "drain_node"})
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("drain_node", node="node-a", reason="fixture")
        admin.handle.assert_not_called()
        reply = await self.request("drain_node", "admin-token", node="node-a", reason="fixture")
        self.assertTrue(reply["accepted"])
        admin.handle.assert_awaited_once_with("drain_node", {"type": "drain_node", "node": "node-a", "reason": "fixture"}, "admin")
        logs = self.scheduler.service_logs = Mock()
        logs.query.return_value = {"logs": [], "next_cursor": None}
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("query_service_logs")
        logs.query.assert_not_called()
        result = await self.request("query_service_logs", "admin-token", limit=2)
        self.assertEqual(result["logs"], [])
        logs.query.assert_called_once_with(limit=2)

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
        task, = mapping[compute.workflow_id]["task_list"]
        self.assertEqual({key: task[key] for key in ("task_id", "job_id", "state")},
                         {"task_id": "task-0", "job_id": None, "state": "PREPARING"})
        self.assertIsNone(task["queue_reason"])
        self.assertEqual(task["gpu_committed"], {})
        self.assertIn("devices", allowed["snapshot"]["nodes"][0]["gpu"])
        self.assertEqual(mapping[ci.workflow_id]["source"], "ci")
        self.assertEqual(mapping[ci.workflow_id]["user"], "ci")
        self.assertEqual(self.permission.requests[0]["type"], "query_status_permission")

    def _pool_enable(self):
        path = self.root / "slurm.toml"
        path.write_text(POOL_FIXTURE)
        settings = replace(self.settings, native_pools=Pool_Load(path), native_config_path=path)
        self.scheduler = Scheduler(settings, self.slurm)
        reporter_token = self.root / "reporter"
        reporter_token.write_text("fixture-reporter-token\n")
        with self.config_path.open("a") as stream:
            stream.write(f'permission_report_token_file={json.dumps(str(reporter_token))}\n')
        self.submitter = Fixture_ComputeServer(self.scheduler, self.config_path)
        self.permission.policies["alice-token"]["allowed_pools"] = ["local", "example"]
        self.permission.policies["alice-token"]["pool_policies"] = {
            "example": {"balance": 1.5, "max_task_minutes": 60}}
        self.native_pending = []

        async def pool_rpc(pool, request):
            if request["type"] == "pending_queue":
                return {"type": "pending_queue", "jobs": self.native_pending}
            return {"type": "resources", "nodes": [{"node": "institution-node", "partition": "gpu_a", "state": "MIXED",
                                                   "cpus": 48, "memory_mib": 131072, "gres": "gpu:tesla:6"}]}

        self.scheduler.native.Scheduler_RPC = AsyncMock(side_effect=pool_rpc)

    def _pool_register(self, user):
        tasks = [{"command": ["true"], "resources": {"cpus": 2, "gpus": 1, "memory": "2G", "minutes": 20,
                                                    "partition": "gpu_a", "gpu_type": "H100"}}]
        workflow = self.scheduler.register_workflow(source="compute", submitter=user,
                                                      context=WorkflowContext(f"native-{user}", "", pool="example"),
                                                      tasks=tasks, adapter=Mock(), task_limit=10)
        task = workflow.tasks[0]
        record = self.scheduler.native._new_record(workflow, task)
        return workflow, record

    async def test_native_pool_query_routes_by_workflow_and_hides_other_jobs(self):
        self._pool_enable()
        local = self.register()
        self.add_job(local, 0, 101)
        native, first = self._pool_register("alice")
        other, second = self._pool_register("bob")
        self.scheduler.native._update(first, job_id=101, state="QUEUED")
        self.scheduler.native._update(second, job_id=102, state="RUNNING")
        native.slurm_job_ids.append(101)
        other.slurm_job_ids.append(102)
        self.native_pending.append({"workflow_id": native.workflow_id, "task_id": "task-0",
                                    "job_id": 101, "reason": "QOSGrpGRES"})
        self.slurm.calls.clear()
        task = await self.request("query_task", workflow_id=native.workflow_id, task_id="task-0")
        self.assertEqual((task["pool"], task["job_id"], task["state"]), ("example", 101, "QUEUED"))
        self.assertEqual(task["queue_reason"], "QOSGrpGRES")
        self.assertIsNone(task["queue_position"])  # actual institution priorities are not available
        queue = await self.request("query_queue", workflow_id=native.workflow_id)
        self.assertEqual((queue["pool"], queue["pending_count"], queue["running_count"]), ("example", 1, 1))
        self.assertEqual((queue["user_pending_count"], queue["task_remaining"]), (2, 6))
        self.assertNotIn(other.workflow_id, json.dumps(queue))
        status = await self.request("query_user_status", pool="example")
        self.assertEqual(status["balance"], 1.5)
        self.assertEqual(status["max_task_minutes"], 60)
        self.assertEqual(status["partitions"]["gpu_a"]["remaining"]["gpus"], 3)
        self.assertEqual(status["gpu_used"], 0)
        self.assertNotIn(other.workflow_id, json.dumps(status))
        self.assertTrue(all(call == self.slurm.PENDING for call in self.slurm.calls))
        public = await self.request("status", "admin-token", pool="example")
        self.assertTrue(public["success"])
        self.assertEqual(public["snapshot"]["version"], 1)
        self.assertEqual({row["workflow_id"] for row in public["snapshot"]["workflows"]},
                         {native.workflow_id, other.workflow_id})
        private = await self.request("status", "admin-token")
        self.assertEqual({row["workflow_id"] for row in private["snapshot"]["workflows"]}, {local.workflow_id})
        self.assertEqual((await self.request("query_task", workflow_id=local.workflow_id, task_id="task-0"))["queue_position"], 2)
        rows = await self.request("query_workflow", pool="example")
        self.assertEqual([row["workflow_id"] for row in rows["workflows"]], [native.workflow_id])
        self.native_pending.clear()
        self.scheduler.native._update(first, state="RUNNING", usage={"cpus": 2, "memory_mib": 2048,
                                      "gpus": {"H100": 1}, "started_at": "2026-12-10T08:00:00+00:00"})
        status = await self.request("query_user_status", pool="example")
        self.assertEqual((status["user_pending_count"], status["task_remaining"], status["gpu_used"]), (1, 7, 1))

    async def test_native_capacity_is_admin_only_and_not_node_administration(self):
        self._pool_enable()
        fields = dict(pool="example", partition="gpu_a", cpu_limit=10, memory_limit_mib=20480, gpu_limit=2)
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.request("set_pool_capacity", **fields)
        self.assertEqual(self.scheduler.config.native_pools["example"].partitions["gpu_a"].gpus, 3)
        response = await self.request("set_pool_capacity", "admin-token", **fields)
        self.assertEqual(response["gpu_limit"], 2)
        self.assertEqual(Pool_Load(self.root / "slurm.toml")["example"].partitions["gpu_a"].gpus, 2)
        with self.assertRaisesRegex(ValueError, "private node administration"):
            await self.request("drain_node", "admin-token", pool="example", node="institution-node", reason="fixture")
        self.assertEqual(self.slurm.calls, [])

    async def test_native_usage_uses_real_counts_without_private_indices(self):
        self._pool_enable()
        fields = {"workflow_id": "fixture", "task_id": "task-0", "job_id": 200, "source": "compute",
                  "user": "alice", "node": "institution-node", "started_at": "2026-01-01T00:00:00Z",
                  "ended_at": "2026-01-01T01:00:00Z", "start_confirmed": True, "end_confirmed": True}
        native = dict(fields, pool="example", cpus=4, gpu_model_counts={"H100": 2}, elapsed_seconds=3600)
        local = dict(fields, workflow_id="private", cpu_ids=[0, 1], gpu_ids=[], gpu_models={})
        self.scheduler.usage_records = Mock(return_value=[native, local])
        window = {"start_time": "2026-01-01T00:00:00Z", "end_time": "2026-01-01T01:00:00Z"}
        result = await self.request("query_usage", pool="example", **window)
        actual = result["sources"]["compute"]["confirmed"]
        self.assertEqual((actual["cpu_hours"], actual["gpu_hours"]), (4, 2))
        self.assertEqual(actual["by_gpu_device"], [])
        self.assertEqual(actual["by_gpu_model"][0]["model"], "H100")
        self.assertEqual((await self.request("query_usage", **window))["sources"]["compute"]["confirmed"]["cpu_hours"], 2)


if __name__ == "__main__":
    unittest.main()
