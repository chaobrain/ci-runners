import asyncio
import io
import json
import os
import shlex
import sys
import tarfile
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID

from client_paths import CI_CLIENT_DIR, add_client_paths

add_client_paths()
from ci_client import query_ci_resource_status, submit_ci_task_list
from controller import serve_submission_sockets
from ci.server import CIServer
from ci.submitter import CISubmitter, prepare_ci_checkout
from permission_client import PermissionClient
from permission_test_support import PermissionFixture, compute_policy
from scheduler import (
    EXCLUSIVE_CLEANUP_GRACE_MINUTES,
    GENERAL_FEATURE,
    GPU_DRAIN_REASON,
    GPU_STATUS_TTL,
    NodeFeatures,
    Scheduler,
    Slurm,
    SlurmJob,
    ControllerConfig,
    collect_resource_status,
    executor_ssh_command,
    gpu_resources,
    parse_slurm_drained_gpus,
    parse_slurm_gpu_indices,
    parse_slurm_job_allocation,
    parse_slurm_node_features,
    slurm_resource_args,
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
    return ControllerConfig(root, root / "slurm/bin", root / "slurm/etc/slurm.conf", frozenset({"node-a"}),
                           cpu_partitions="cpu", gpu_partitions="gpu")


def status_node(name, *, state="IDLE+EXTERNAL", cpu=0, mem=0, used="0(IDX:N/A)",
         features="rtx_3090,ci_general", partitions="cpu,pool3090", gres="gpu:rtx_3090:2(S:0,1)"):
    return (f"NodeName={name} CPUAlloc={cpu} CPUEfctv=16 CPUTot=28 RealMemory=96000 "
            f"MemSpecLimit=1000 AllocMem={mem} FreeMem=N/A Gres={gres} "
            f"GresUsed=gpu:rtx_3090:{used} State={state} Partitions={partitions} "
            f"ActiveFeatures={features} NodeAddr=private.example.invalid\n")


class StatusSlurm:
    def __init__(self, settings):
        self.config = settings
        self.calls = []
        self.replies = {
            ("scontrol", "show", "nodes", "-d", "-o"):
                status_node("idle") + status_node("working", state="MIXED+DEGRADED+EXTERNAL", cpu=8, mem=12000,
                                    used="1(IDX:0)", features="rtx_3090") +
                status_node("drained", state="IDLE+DRAIN+EXTERNAL") + status_node("owner") +
                status_node("outside", features="ci_general", partitions="cpu", gres="(null)") +
                status_node("not-registered"),
            ("scontrol", "show", "partitions", "-o"):
                "PartitionName=cpu State=UP PriorityTier=1\n"
                "PartitionName=pool3090 State=UP PriorityTier=2 Exclusive=NODE\n",
            ("squeue", "--noheader", "--states=all", "--format=%i|%P|%T|%N|%Q|%r"):
                "11|pool3090|PENDING||100|Resources\n12|cpu|RUNNING|working|60|None\n"
                "13|cpu|PENDING||30|private /path/reason\n14|cpu|PENDING||50|ReqNodeNotAvail, UnavailableNodes:idle\n",
        }

    async def run(self, *command):
        self.calls.append(command)
        return self.replies[command]

    async def read_drained_gpus(self):
        self.calls.append(("scontrol", "show", "drainedtres", "TresName=gres/gpu"))
        # A previously allocated card can be drained while the job is running.
        return {("working", 0): "ci_gpu_occupancy"}


class ResourceStatusTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.settings = replace(config(self.root),
                                executor_names=frozenset(("idle", "working", "drained", "owner", "outside")))
        self.settings.exclusive_owner_root.mkdir(parents=True)
        (self.settings.exclusive_owner_root / "owner.json").write_text("")
        self.slurm = StatusSlurm(self.settings)
        self.permission = PermissionFixture({"admin-fixture": compute_policy("admin", [], role="admin"),
                                             "user-fixture": compute_policy("alice", [])})
        self.addCleanup(self.permission.close)
        self.permission_client = PermissionClient(self.permission.url)
        self.compute_config = self.root / ".config/compute/compute_client.toml"
        self.compute_config.parent.mkdir(parents=True)
        self.compute_config.touch(mode=0o600)
        self.compute_config.write_text('controller_host = "compute.example.invalid"\n')
        credentials = self.root / ".netrc"
        credentials.touch(mode=0o600)
        credentials.write_text("machine compute.example.invalid login admin password admin-fixture\n")

    async def test_only_known_node_transaction_can_project_missing_capacity(self):
        command = ("scontrol", "show", "nodes", "-d", "-o")
        self.slurm.replies[command] = "\n".join(
            row for row in self.slurm.replies[command].splitlines() if "NodeName=idle " not in row)
        with self.assertRaises(ValueError):
            await collect_resource_status(self.slurm)
        with self.assertRaises(ValueError):
            await collect_resource_status(self.slurm, admission=True, allow_missing={"idle"})
        snapshot = await collect_resource_status(self.slurm, allow_missing={"idle"})
        node = next(node for node in snapshot["nodes"] if node["node"] == "idle")
        self.assertEqual(node["state"], "UNKNOWN")
        self.assertIsNone(node["cpu"]["total"])
        self.assertIsNone(node["gpu"]["total"])
        self.assertEqual(node["gpu"]["free_indices"], [])

    async def test_resource_snapshot_projects_only_scheduler_fields(self):
        result = await collect_resource_status(self.slurm)
        nodes = {row["node"]: row for row in result["nodes"]}
        self.assertEqual(set(nodes), set(self.settings.executor_names))
        self.assertEqual(nodes["working"]["cpu"], dict(total=16, allocated=8, unallocated=8))
        self.assertEqual(nodes["working"]["memory_mib"], dict(total=95000, allocated=12000, unallocated=83000))
        self.assertEqual(nodes["working"]["gpu"], dict(models={"rtx_3090": 2}, total=2,
                         allocated_indices=[0], drained_indices=[0], free_indices=[1], automatic_drained_indices=[0]))
        self.assertFalse(nodes["working"]["ci_general"])
        self.assertTrue(nodes["owner"]["exclusive_owner"])
        self.assertEqual(nodes["outside"]["gpu"]["total"], 0)
        self.assertEqual(result["partitions"]["pool3090"], dict(state="UP", priority_tier="2", exclusive="NODE"))
        self.assertEqual(result["jobs"][0], dict(job_id="11", partitions=["pool3090"], state="PENDING",
                                                nodes=None, reason="Resources"))
        self.assertEqual(result["jobs"][2]["reason"], "Other")
        self.assertEqual(result["jobs"][3]["reason"], "ReqNodeNotAvail")
        self.assertCountEqual(self.slurm.calls, [*self.slurm.replies,
                                               ("scontrol", "show", "drainedtres", "TresName=gres/gpu")])
        self.assertTrue((self.settings.exclusive_owner_root / "owner.json").is_file())
        self.assertNotIn("private.example.invalid", json.dumps(result))
        self.assertNotIn("/path/reason", json.dumps(result))

    async def test_status_cli_uses_service_without_slurm_authentication(self):
        settings = self.settings
        settings.ci_socket_path.parent.mkdir(parents=True)
        config_path = self.root / "controller.toml"
        config_path.write_text("\n".join([
            f"core_root = {json.dumps(str(settings.core_root))}",
            f"slurm_bin_dir = {json.dumps(str(settings.slurm_bin_dir))}",
            f"slurm_conf_path = {json.dumps(str(settings.slurm_conf_path))}",
            *(f"[executors.{name}]" for name in sorted(settings.executor_names)),
        ]))
        service = CIServer(Scheduler(settings, self.slurm), self.permission_client)
        server = await asyncio.start_unix_server(service.handle_connection,
                                                path=settings.ci_socket_path)
        async with server:
            env = {**os.environ, "HOME": str(self.root)}
            for key in ("SLURM_CONF", "SLURM_SACK_SOCKET", "COMPUTE_CLIENT_CONFIG"):
                env.pop(key, None)
            process = await asyncio.create_subprocess_exec(sys.executable, str(CI_CLIENT_DIR / "ci_client.py"),
                "--config", str(config_path), "status", env=env,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            stdout, stderr = await asyncio.wait_for(process.communicate(), 10)
            self.assertEqual(process.returncode, 0, stderr.decode())
            self.assertEqual(json.loads(stdout)["version"], 1)
            self.assertEqual(len(self.slurm.calls), 4)
            self.assertFalse(service.scheduler.workflows_by_id)
            self.assertFalse(service.scheduler.slurm_jobs_by_id)
            self.assertEqual(self.permission.requests, [{"type": "query_status_permission", "login": "admin", "password": "admin-fixture"}])
            # Extra request parameters are rejected before any scheduler query.
            reader, writer = await asyncio.open_unix_connection(settings.ci_socket_path)
            writer.write(b'{"type":"status","command":"unexpected"}\n')
            await writer.drain()
            reply = json.loads(await reader.readline())
            writer.close()
            await writer.wait_closed()
            self.assertFalse(reply["success"])
            self.assertEqual(len(self.slurm.calls), 4)

    async def test_status_error_does_not_return_private_details(self):
        service = CIServer(Scheduler(self.settings, self.slurm), self.permission_client)
        self.slurm.run = AsyncMock(side_effect=RuntimeError("private /path/details"))
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"type":"status","login":"admin","password":"admin-fixture"}\n')
        reader.feed_eof()
        writer = Mock()
        writer.drain = AsyncMock()
        writer.wait_closed = AsyncMock()
        with redirect_stderr(io.StringIO()):
            await service.handle_connection(reader, writer)
        reply = json.loads(writer.write.call_args.args[0])
        self.assertEqual(reply, {"type": "status", "success": False, "error": "Slurm resource status unavailable"})

    async def test_status_auth_failure_precedes_every_slurm_query(self):
        service = CIServer(Scheduler(self.settings, self.slurm), self.permission_client)
        cases = ({"type": "status"}, {"type": "status", "token": "invalid"},
                 {"type": "status", "login": "alice", "password": "user-fixture"})
        for request in cases:
            with self.subTest(request=request):
                reader = asyncio.StreamReader()
                reader.feed_data((json.dumps(request) + "\n").encode())
                reader.feed_eof()
                writer = Mock()
                writer.drain = AsyncMock()
                writer.wait_closed = AsyncMock()
                await service.handle_connection(reader, writer)
                reply = json.loads(writer.write.call_args.args[0])
                self.assertFalse(reply["success"])
                self.assertNotIn("snapshot", reply)
                self.assertEqual(self.slurm.calls, [])
        self.permission.unavailable = True
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"type":"status","login":"admin","password":"admin-fixture"}\n')
        reader.feed_eof()
        writer = Mock()
        writer.drain = AsyncMock()
        writer.wait_closed = AsyncMock()
        await service.handle_connection(reader, writer)
        self.assertFalse(json.loads(writer.write.call_args.args[0])["success"])
        self.assertEqual(self.slurm.calls, [])

    def test_gpu_usage_parses_typed_devices_ranges_and_overlap(self):
        data = dict(Gres="gpu:first:3(S:0,1),gpu:second:2(S:1)",
                    GresUsed="gpu:first:2(IDX:0-1),gpu:second:1(IDX:4)")
        self.assertEqual(gpu_resources(data, {1, 3}),
                         dict(models={"first": 3, "second": 2}, total=5,
                              allocated_indices=[0, 1, 4], drained_indices=[1, 3], free_indices=[2]))
        for used in ("gpu:first:1(IDX:N/A)", "gpu:first:2(IDX:0,0)", "gpu:first:1(IDX:5)",
                     "gpu:first:1(IDX:2-1,0)"):
            with self.subTest(used=used), self.assertRaises(ValueError):
                gpu_resources(dict(data, GresUsed=used), set())

    def test_older_service_is_not_silently_accepted(self):
        personal_env = {"HOME": str(self.root), "COMPUTE_CLIENT_CONFIG": str(self.compute_config)}
        with patch("ci_client.connect_ci_server") as connect, patch.dict(os.environ, personal_env):
            connection = connect.return_value.__enter__.return_value
            connection.makefile.return_value = io.BytesIO(b'{"type":"result","success":false}\n')
            with self.assertRaisesRegex(RuntimeError, "does not support resource status"):
                query_ci_resource_status(self.settings)


class SlurmAllocationTest(unittest.IsolatedAsyncioTestCase):
    def test_exclusive_resources_allow_all_memory_and_add_cleanup_time(self):
        settings = config(Path("/tmp"))
        resources = {"cpus": 16, "gpus": 2, "memory": "0", "minutes": 1, "partition": "pool"}
        with self.assertRaisesRegex(ValueError, "memory"):
            slurm_resource_args(settings, resources)
        args = slurm_resource_args(settings, {**resources, "exclusive": True})
        for arg in ("--exclusive", "--mem=0", "--gres=gpu:2", "--partition=pool",
                    f"--time={1 + EXCLUSIVE_CLEANUP_GRACE_MINUTES}"):
            self.assertIn(arg, args)
        ordinary = slurm_resource_args(settings, {**resources, "memory": "4G"})
        self.assertNotIn("--exclusive", ordinary)
        self.assertIn("--time=1", ordinary)
        for bad in (1, "true", None):
            with self.assertRaisesRegex(ValueError, "exclusive must be a boolean"):
                slurm_resource_args(settings, {**resources, "exclusive": bad})

    def test_exclusive_allocation_keeps_actual_resources_and_execution_deadline(self):
        output = ("   StartTime=2026-12-02T12:00:00 EndTime=2026-12-02T12:03:00\n"
                  "   Nodes=node-a CPU_IDs=0-15 Mem=65536 GRES=gpu:example:2(IDX:0-1)\n")
        request = {"cpus": 16, "gpus": 2, "memory": "0", "minutes": 1, "exclusive": True}
        allocation = parse_slurm_job_allocation(output, request)
        self.assertEqual(allocation, {"executor_name": "node-a", "cpu_ids": list(range(16)),
                                     "gpu_ids": [0, 1], "memory": 65536,
                                     "deadline_epoch": datetime(2026, 12, 2, 12, 1).timestamp(),
                                     "allocation_started_at": datetime.fromtimestamp(datetime(2026, 12, 2, 12, 0).timestamp(), timezone.utc).isoformat(timespec="microseconds"),
                                     "hard_deadline_epoch": datetime(2026, 12, 2, 12, 3).timestamp(),
                                     "gpu_models": {0: "example", 1: "example"}})
        self.assertEqual(parse_slurm_job_allocation(output, {**request, "gpus": 0})["gpu_ids"], [0, 1])
        with self.assertRaisesRegex(ValueError, "unexpected GPU allocation"):
            parse_slurm_job_allocation(output, {**request, "gpus": 0, "exclusive": False})
        with self.assertRaisesRegex(ValueError, "insufficient execution/cleanup time"):
            parse_slurm_job_allocation(output.replace("12:03:00", "12:02:00"), request)

    def test_partition_comes_from_configuration_or_explicit_request(self):
        settings = replace(config(Path("/tmp")), cpu_partitions="", gpu_partitions="")
        resources = {"cpus": 2, "gpus": 0, "memory": "1G", "minutes": 5}
        with self.assertRaisesRegex(ValueError, "no Slurm partition"):
            slurm_resource_args(settings, resources)
        self.assertIn("--partition=chosen", slurm_resource_args(settings, {**resources, "partition": "chosen"}))

    def test_admission_constraints_are_applied_to_every_task(self):
        settings = config(Path("/tmp"))
        resources = {"cpus": 16, "gpus": 0, "memory": "54G", "minutes": 720, "partition": "whole-cpu"}
        self.assertIn("--constraint=ci_general", slurm_resource_args(settings, resources))
        self.assertIn("--constraint=fast|large&ci_general", slurm_resource_args(
            settings, {**resources, "constraint": "fast|large"}))
        args = slurm_resource_args(settings, {**resources, "constraint": "fast&(large|remote)", "device": "example-gpu"})
        self.assertEqual([arg for arg in args if arg.startswith("--constraint=")],
                         ["--constraint=fast&(large|remote)&example-gpu"])
        self.assertIn("--cpus-per-task=16", args)
        self.assertIn("--partition=whole-cpu", args)
        self.assertNotIn("--exclusive", args)
        self.assertFalse(any(arg.startswith("--gres=") for arg in args))
        for label in ("", None, "fast|remote", "ci_general"):
            with self.subTest(label=label), self.assertRaises(ValueError):
                slurm_resource_args(settings, {**resources, "device": label})

    def test_parse_concrete_cpu_gpu_and_memory_allocations(self):
        resources = {"cpus": 4, "gpus": 2}
        self.assertEqual(parse_slurm_job_allocation(
            "JobId=42 JobState=RUNNING\n    Nodes=node-a CPU_IDs=2-3,10-11 Mem=16384 GRES=gpu:example-gpu:2(IDX:1,3)\n",
            resources,
        ), {"executor_name": "node-a", "cpu_ids": [2, 3, 10, 11], "gpu_ids": [1, 3], "memory": 16384,
            "gpu_models": {1: "example-gpu", 3: "example-gpu"}})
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
                    "--gres=gpu:2", "--nodelist=node-a", "--partition=gpu", "--constraint=ci_general"):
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


class SlurmFeatureTest(unittest.IsolatedAsyncioTestCase):
    def test_parse_features_keeps_active_and_available_distinct(self):
        self.assertEqual(parse_slurm_node_features(
            "NodeName=node-a CPUTot=16 AvailableFeatures=cpu,example-gpu ActiveFeatures=cpu State=IDLE\n"
            "NodeName=node-b AvailableFeatures=(null) ActiveFeatures=(null) State=IDLE\n"
        ), {"node-a": NodeFeatures(frozenset({"cpu", "example-gpu"}), frozenset({"cpu"})),
            "node-b": NodeFeatures(frozenset(), frozenset())})

    async def test_feature_updates_preserve_hardware_and_use_required_order(self):
        slurm = Slurm(config(Path("/tmp")))
        slurm.run = AsyncMock(return_value="")
        current = NodeFeatures(frozenset({"cpu", "example-gpu", GENERAL_FEATURE}),
                               frozenset({"cpu", GENERAL_FEATURE}))
        await slurm.set_node_general("node-a", False, current)
        self.assertEqual([call.args for call in slurm.run.await_args_list], [
            ("scontrol", "update", "NodeName=node-a", "ActiveFeatures=cpu"),
            ("scontrol", "update", "NodeName=node-a", "AvailableFeatures=cpu,example-gpu"),
        ])
        slurm.run.reset_mock()
        closed = NodeFeatures(current.available - {GENERAL_FEATURE}, current.active - {GENERAL_FEATURE})
        await slurm.set_node_general("node-a", True, closed)
        self.assertEqual([call.args for call in slurm.run.await_args_list], [
            ("scontrol", "update", "NodeName=node-a", "AvailableFeatures=ci_general,cpu,example-gpu"),
            ("scontrol", "update", "NodeName=node-a", "ActiveFeatures=ci_general,cpu"),
        ])
        slurm.run.reset_mock()
        await slurm.set_node_general("node-a", True, current)
        self.assertEqual(slurm.run.await_count, 0)

    async def test_node_features_require_a_report_for_each_managed_node(self):
        slurm = Slurm(config(Path("/tmp")))
        slurm.run = AsyncMock(return_value="NodeName=node-a AvailableFeatures=cpu\n")
        with self.assertRaisesRegex(RuntimeError, "invalid Slurm node feature report"):
            await slurm.read_node_features()
        slurm.run.return_value = ""
        with self.assertRaisesRegex(RuntimeError, "not registered CI nodes"):
            await slurm.read_node_features()

    async def test_restore_reads_only_the_target_node(self):
        slurm = Slurm(replace(config(Path("/tmp")), executor_names=frozenset({"node-a", "node-b"})))
        slurm.run = AsyncMock(side_effect=[
            "NodeName=node-a AvailableFeatures=cpu ActiveFeatures=cpu\n", "", "",
        ])
        # An unrelated missing node should not prevent release of this node.
        await slurm.set_node_general("node-a", True)
        self.assertEqual(slurm.run.await_args_list[0].args, ("scontrol", "show", "nodes", "node-a", "-o"))


class SlurmGpuOccupancyTest(unittest.IsolatedAsyncioTestCase):
    def test_configured_gpus_include_all_types_and_ignore_socket_commas(self):
        self.assertEqual(parse_slurm_gpu_indices(
            "NodeName=node-a State=MIXED Gres=gpu:large:2(S:0,2),gpu:small:3(S:1-3),shard:20 "
            "GresUsed=gpu:small:1(IDX:3)\n"
            "NodeName=node-b Gres=gpu:1\n"
            "NodeName=node-c Gres=(null)\n"
        ), {"node-a": frozenset(range(5)), "node-b": frozenset({0}), "node-c": frozenset()})
        with self.assertRaises(ValueError):
            parse_slurm_gpu_indices("NodeName=node-a Gres=gpu:bad(S:2)\n")
        with self.assertRaises(ValueError):
            parse_slurm_gpu_indices("NodeName=node-a State=IDLE\n")

    def test_native_drains_keep_ranges_typed_indices_and_exact_reasons(self):
        self.assertEqual(parse_slurm_drained_gpus(
            'NodeName=node-a TresName=gres/gpu:large Index=0,2-3 Reason=ci_gpu_occupancy\n'
            'NodeName=node-a TresName=gres/gpu:small Index=1 Uuid=GPU-fake Reason="ci_gpu_occupancy manual"\n'
            "NodeName=node-b TresName=gres/gpu Index=0 Reason=hardware\n"
            "NodeName=node-c TresName=gres/gpu Index=2\n"
            "NodeName=node-a TresName=cpu Index=0-3 Reason=testing\n"
        ), {("node-a", 0): GPU_DRAIN_REASON, ("node-a", 2): GPU_DRAIN_REASON,
            ("node-a", 3): GPU_DRAIN_REASON, ("node-a", 1): '"ci_gpu_occupancy manual"',
            ("node-b", 0): "hardware", ("node-c", 2): ""})
        self.assertEqual(parse_slurm_drained_gpus("No drained TRES in the system\n"), {})
        with self.assertRaises(ValueError):
            parse_slurm_drained_gpus("NodeName=node-a TresName=gres/gpu Index=bad Reason=hardware\n")
        with self.assertRaises(ValueError):
            parse_slurm_drained_gpus(
                "NodeName=node-a TresName=gres/gpu Index=3 Reason=hardware\n"
                "NodeName=node-a TresName=gres/gpu:small Index=3 Reason=ci_gpu_occupancy\n")

    async def test_read_and_update_use_native_device_scoped_commands(self):
        slurm = Slurm(config(Path("/tmp")))
        slurm.run = AsyncMock(side_effect=[
            "NodeName=node-a Gres=gpu:large:2\nNodeName=node-b Gres=gpu:8\n",
            "NodeName=node-a TresName=gres/gpu:large Index=1 Reason=ci_gpu_occupancy\n", "", "",
        ])
        self.assertEqual(await slurm.read_gpu_indices(), {"node-a": frozenset({0, 1})})
        self.assertEqual(await slurm.read_drained_gpus(), {("node-a", 1): GPU_DRAIN_REASON})
        await slurm.set_gpu_drained("node-a", 0, True)
        await slurm.set_gpu_drained("node-a", 1, False)
        self.assertEqual([call.args for call in slurm.run.await_args_list], [
            ("scontrol", "show", "nodes", "-o"),
            ("scontrol", "show", "drainedtres", "TresName=gres/gpu"),
            ("scontrol", "update", "TresName=gres/gpu", "NodeName=node-a",
             "Index=0", "Action=Drain", "Reason=ci_gpu_occupancy"),
            ("scontrol", "update", "TresName=gres/gpu", "NodeName=node-a", "Index=1", "Action=Resume"),
        ])
        for node, index in (("node-b", 0), ("node-a", -1), ("node-a", "ALL")):
            with self.subTest(node=node, index=index), self.assertRaises(ValueError):
                await slurm.set_gpu_drained(node, index, True)
        self.assertEqual(slurm.run.await_count, 4)

    async def test_missing_inventory_and_malformed_drains_fail_closed(self):
        slurm = Slurm(config(Path("/tmp")))
        slurm.run = AsyncMock(return_value="NodeName=node-b Gres=gpu:2\n")
        with self.assertRaisesRegex(RuntimeError, "not registered CI nodes"):
            await slurm.read_gpu_indices()
        slurm.run.return_value = "NodeName=node-a Gres=gpu:bad\n"
        with self.assertRaisesRegex(RuntimeError, "invalid Slurm GPU inventory"):
            await slurm.read_gpu_indices()
        slurm.run.return_value = "NodeName=node-a TresName=gres/gpu Count=2 Reason=hardware"
        with self.assertRaisesRegex(RuntimeError, "invalid Slurm GPU drain report"):
            await slurm.read_drained_gpus()


class GpuOccupancySlurm:
    """Only native drain state is modeled; no workload API is needed."""
    def __init__(self):
        self.inventory = {"node-a": frozenset(range(4))}
        self.drained = {("node-a", 1): "manual", ("node-a", 3): GPU_DRAIN_REASON}
        self.updates = []
        self.fail_before_update = None
        self.fail_after_update = None
        self.fail_read = False

    async def read_gpu_indices(self):
        return self.inventory.copy()

    async def read_drained_gpus(self):
        if self.fail_read:
            raise RuntimeError("read unavailable")
        return self.drained.copy()

    async def set_gpu_drained(self, node, index, drained):
        key = (node, index)
        self.updates.append((node, index, drained))
        if self.fail_before_update == key:
            self.fail_before_update = None
            raise RuntimeError("command unavailable")
        if drained:
            self.drained[key] = GPU_DRAIN_REASON
        else:
            del self.drained[key]
        if self.fail_after_update == key:
            self.fail_after_update = None
            raise RuntimeError("reply interrupted")


class SubmitterGpuOccupancyTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.slurm = GpuOccupancySlurm()
        self.scheduler = Scheduler(config(Path(temporary.name)), self.slurm)

    async def report(self, states):
        # Simulate the authenticated connection; no GPU management call
        # happens synchronously in the message handler.
        self.scheduler.executor_channels_by_name["node-a"] = MemoryWriter()
        await self.scheduler.handle_executor_message("node-a", {
            "type": "gpu_status", "gpus": states, "executor_name": "untrusted",
        })

    async def test_startup_unknown_drains_before_opening_submission_socket(self):
        self.scheduler.initialize_device_admission = AsyncMock()

        async def listen(*args, **kwargs):
            self.assertEqual(self.slurm.drained, {
                ("node-a", 0): GPU_DRAIN_REASON, ("node-a", 1): "manual",
                ("node-a", 2): GPU_DRAIN_REASON, ("node-a", 3): GPU_DRAIN_REASON,
            })
            raise RuntimeError("stop before listening")

        with patch("controller.asyncio.start_unix_server", side_effect=listen):
            with self.assertRaisesRegex(RuntimeError, "stop before listening"):
                await serve_submission_sockets(CIServer(self.scheduler))
        self.assertEqual(self.slurm.updates, [("node-a", 0, True), ("node-a", 2, True)])

    async def test_startup_drain_failure_does_not_open_submission_socket(self):
        self.slurm.fail_before_update = ("node-a", 0)
        with patch("controller.asyncio.start_unix_server", new_callable=AsyncMock) as listen:
            with self.assertRaisesRegex(RuntimeError, "command unavailable"):
                await serve_submission_sockets(CIServer(self.scheduler))
        listen.assert_not_awaited()

    async def test_busy_free_unknown_and_manual_drain_are_reconciled_without_duplicate_writes(self):
        await self.scheduler.initialize_gpu_occupancy()
        self.slurm.updates.clear()
        await self.report({"0": "busy", "1": "free", "2": "unknown", "3": "free"})
        self.assertFalse(self.slurm.updates)
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 3, False)])
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 3, False)])
        self.slurm.updates.clear()
        # An administrator changed a reason after the previous scan.
        self.slurm.drained[("node-a", 2)] = "ci_gpu_occupancy manual repair"
        await self.report({"0": "free", "1": "free", "2": "free", "3": "busy"})
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 0, False), ("node-a", 3, True)])
        self.assertEqual(self.slurm.drained[("node-a", 2)], "ci_gpu_occupancy manual repair")
        self.assertEqual(self.slurm.drained[("node-a", 1)], "manual")

    async def test_invalid_or_unreported_gpu_is_unknown_and_no_foreign_selectors_are_used(self):
        await self.scheduler.initialize_gpu_occupancy()
        await self.report({"0": "free", "1": [], "2": "incorrect"})
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertNotIn(("node-a", 0), self.slurm.drained)
        self.assertIn(("node-a", 3), self.slurm.drained)
        self.slurm.updates.clear()
        await self.report({"0": "free", "99": "free"})
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 0, True)])
        self.assertEqual(self.scheduler.gpu_status["node-a"][1], dict.fromkeys(range(4), "unknown"))

    async def test_disabled_report_releases_only_owned_drains_and_does_not_fake_free(self):
        self.slurm.drained[("node-a", 2)] = "hardware"
        await self.scheduler.initialize_gpu_occupancy()
        self.slurm.updates.clear()
        disabled = dict.fromkeys(map(str, range(4)), "disabled")
        await self.report(disabled)
        self.assertEqual(self.scheduler.gpu_status["node-a"][1], dict.fromkeys(range(4), "disabled"))
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 0, False), ("node-a", 3, False)])
        self.assertEqual(self.slurm.drained, {("node-a", 1): "manual", ("node-a", 2): "hardware"})
        self.slurm.updates.clear()
        await self.report(disabled)
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [])
        # An opt-out must be explicit for each index; omitted resources still
        # fail closed and a later enabled monitor can drain busy GPUs again.
        await self.report({"0": "disabled"})
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 3, True)])
        self.slurm.updates.clear()
        await self.report({"0": "busy", "1": "free", "2": "free", "3": "free"})
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [("node-a", 0, True), ("node-a", 3, False)])
        self.assertEqual(self.slurm.drained[("node-a", 1)], "manual")
        self.assertEqual(self.slurm.drained[("node-a", 2)], "hardware")

    async def test_stale_report_and_disconnection_drain_again_until_fresh_state(self):
        self.assertEqual(GPU_STATUS_TTL, 9.0)
        await self.scheduler.initialize_gpu_occupancy()
        for state in ("free", "disabled"):
            with self.subTest(state=state):
                report = dict.fromkeys(map(str, range(4)), state)
                await self.report(report)
                await self.scheduler.reconcile_gpu_occupancy()
                self.slurm.updates.clear()
                timestamp, states = self.scheduler.gpu_status["node-a"]
                self.scheduler.gpu_status["node-a"] = (timestamp - GPU_STATUS_TTL, states)
                await self.scheduler.reconcile_gpu_occupancy()
                self.assertEqual(self.slurm.updates, [
                    ("node-a", 0, True), ("node-a", 2, True), ("node-a", 3, True),
                ])
                await self.report(report)
                await self.scheduler.reconcile_gpu_occupancy()
                self.slurm.updates.clear()
                reader = asyncio.StreamReader()
                reader.feed_eof()
                self.scheduler.executor_channels_by_name.clear()
                await self.scheduler.accept_executor_channel("node-a", reader, MemoryWriter())
                self.assertNotIn("node-a", self.scheduler.gpu_status)
                await self.scheduler.reconcile_gpu_occupancy()
                self.assertEqual(self.slurm.updates, [
                    ("node-a", 0, True), ("node-a", 2, True), ("node-a", 3, True),
                ])

    async def test_failed_updates_are_retried_from_actual_native_state(self):
        await self.scheduler.initialize_gpu_occupancy()
        self.slurm.updates.clear()
        await self.report(dict.fromkeys(map(str, range(4)), "free"))
        self.slurm.fail_after_update = ("node-a", 0)
        with redirect_stderr(io.StringIO()):
            await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [
            ("node-a", 0, False), ("node-a", 2, False), ("node-a", 3, False),
        ])
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(len(self.slurm.updates), 3)  # the interrupted command did apply
        # A stale read is never used to issue further commands.
        self.slurm.fail_read = True
        await self.report(dict.fromkeys(map(str, range(4)), "busy"))
        with self.assertRaises(RuntimeError):
            await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(len(self.slurm.updates), 3)
        self.slurm.fail_read = False
        self.slurm.fail_before_update = ("node-a", 0)
        with redirect_stderr(io.StringIO()):
            await self.scheduler.reconcile_gpu_occupancy()
        self.assertNotIn(("node-a", 0), self.slurm.drained)
        await self.scheduler.reconcile_gpu_occupancy()
        self.assertEqual(self.slurm.updates[-4:], [
            ("node-a", 0, True), ("node-a", 2, True), ("node-a", 3, True), ("node-a", 0, True),
        ])

    async def test_monitor_wakes_on_changed_report_and_has_its_own_interval(self):
        await self.scheduler.initialize_gpu_occupancy()
        with patch("scheduler.time", SimpleNamespace(monotonic=lambda: 100.0)), \
                patch.object(self.scheduler, "reconcile_gpu_occupancy", new_callable=AsyncMock), \
                patch("scheduler.asyncio.wait_for", new_callable=AsyncMock) as wait:
            async def stop(waitable, timeout):
                waitable.close()
                self.assertEqual(timeout, 3.0)
                raise asyncio.CancelledError
            wait.side_effect = stop
            with self.assertRaises(asyncio.CancelledError):
                await self.scheduler.monitor_gpu_occupancy()
        self.assertFalse(self.scheduler.gpu_status_changed.is_set())
        await self.report({"0": "free", "1": "unknown", "2": "unknown", "3": "unknown"})
        self.assertTrue(self.scheduler.gpu_status_changed.is_set())
        self.scheduler.gpu_status_changed.clear()
        await self.report({"0": "free", "1": "unknown", "2": "unknown", "3": "unknown"})
        self.assertFalse(self.scheduler.gpu_status_changed.is_set())

    async def test_shutdown_does_not_resume_monitored_or_manual_resources(self):
        await self.scheduler.initialize_gpu_occupancy()
        await self.report(dict.fromkeys(map(str, range(4)), "free"))
        await self.scheduler.reconcile_gpu_occupancy()
        self.slurm.updates.clear()
        await self.scheduler.cleanup_gpu_occupancy()
        self.assertEqual(self.slurm.updates, [
            ("node-a", 0, True), ("node-a", 2, True), ("node-a", 3, True),
        ])
        self.assertEqual(self.slurm.drained[("node-a", 1)], "manual")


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
            with patch("ci_client.connect_ci_server") as connect, \
                    patch("ci_client.sys.stdout", SimpleNamespace(buffer=output)):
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
            with patch("ci_client.connect_ci_server") as connect, redirect_stdout(output), \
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
            with patch("ci_client.connect_ci_server") as connect, redirect_stdout(io.StringIO()), \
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
            prepare_ci_checkout(checkout, destination)
            self.assertFalse((destination / ".venv").exists())
            (checkout / "version").write_text("second")
            with self.assertRaises(FileExistsError):
                prepare_ci_checkout(checkout, destination)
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
            prepare_ci_checkout(checkout, destination)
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

            with patch("ci.submitter.shutil.copytree", side_effect=interrupted_copy):
                with self.assertRaisesRegex(OSError, "copy interrupted"):
                    prepare_ci_checkout(checkout, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(destination.parent.iterdir()), [])


class DeviceFilterSlurm:
    """Fake static node features, recording admission and sbatch transitions."""
    def __init__(self):
        self.nodes = {
            "node-a": NodeFeatures(frozenset({"example-gpu", "alpha", GENERAL_FEATURE}),
                                   frozenset({"example-gpu", "alpha", GENERAL_FEATURE})),
            "node-b": NodeFeatures(frozenset({"example-gpu", "beta", GENERAL_FEATURE}),
                                   frozenset({"example-gpu", "beta", GENERAL_FEATURE})),
            "node-c": NodeFeatures(frozenset({"other-gpu", GENERAL_FEATURE}),
                                   frozenset({"other-gpu", GENERAL_FEATURE})),
        }
        self.reads = 0
        self.events = []
        self.fail_remove = None
        self.fail_restore = None
        self.submit_failure = False
        self.next_job_id = 1

    async def read_node_features(self):
        self.reads += 1
        return self.nodes.copy()

    async def read_gpu_indices(self):
        return {name: frozenset() for name in self.nodes}

    async def set_node_general(self, node, enabled, current=None):
        self.events.append((node, enabled))
        # Yield to expose concurrent first/last-token races in the tests.
        await asyncio.sleep(0)
        existing = self.nodes[node]
        if enabled and self.fail_restore == node:
            raise RuntimeError("feature restore failure")
        if not enabled and self.fail_remove == node:
            self.nodes[node] = NodeFeatures(existing.available, existing.active - {GENERAL_FEATURE})
            raise RuntimeError("feature removal failure after active update")
        self.nodes[node] = NodeFeatures(existing.available | {GENERAL_FEATURE} if enabled else existing.available - {GENERAL_FEATURE},
                                        existing.active | {GENERAL_FEATURE} if enabled else existing.active - {GENERAL_FEATURE})

    async def submit_slurm_external_job(self, resources, workflow_id, task_id):
        self.events.append(("sbatch", workflow_id, task_id))
        if self.submit_failure:
            raise RuntimeError("submission interrupted")
        job_id = self.next_job_id
        self.next_job_id += 1
        return job_id

    async def release_slurm_job(self, job_id):
        self.events.append(("scancel", job_id))

    async def query_slurm_jobs(self, job_ids):
        released = {event[1] for event in self.events if event[0] == "scancel"}
        return {job_id: "RUNNING" for job_id in job_ids if job_id not in released}


class WorkflowDeviceFilterTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        checkout = root / "checkout"
        checkout.mkdir()
        (checkout / "file").touch()
        self.writers = {}
        self.slurm = DeviceFilterSlurm()
        self.scheduler = Scheduler(replace(config(root), executor_names=frozenset(self.slurm.nodes)), self.slurm)
        self.submitter = CISubmitter(self.scheduler)
        self.tasks = [{"task_id": "test", "command": ["true"],
                       "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}}]
        self.context = {"repository_name": "repo", "workflow_name": "CI",
                        "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(checkout)}

    async def enqueue(self, labels=None):
        context = dict(self.context)
        if labels is not None:
            context["device_filter"] = labels
        writer = MemoryWriter()
        workflow = await self.submitter.submit(self.tasks, context, writer)
        self.writers[workflow.workflow_id] = writer
        return workflow

    async def wait_background(self):
        while self.scheduler.background_tasks:
            await asyncio.gather(*self.scheduler.background_tasks)

    def is_general(self, node):
        features = self.slurm.nodes[node]
        return GENERAL_FEATURE in features.available and GENERAL_FEATURE in features.active

    async def test_overlapping_filters_release_only_the_last_concrete_node_token(self):
        first = await self.enqueue(["example-gpu"])
        second = await self.enqueue(["beta", "beta"])
        third = await self.enqueue(["other-gpu"])
        ordinary = await self.enqueue()
        await self.scheduler.acquire_device_filter(first)
        await self.scheduler.acquire_device_filter(second)
        await self.scheduler.acquire_device_filter(third)
        reads = self.slurm.reads
        await self.scheduler.acquire_device_filter(ordinary)
        await self.scheduler.release_device_filter(ordinary)
        self.assertEqual(self.slurm.reads, reads)
        self.assertEqual(self.slurm.events, [("node-a", False), ("node-b", False), ("node-c", False)])
        self.assertEqual(self.scheduler.device_filter_tokens, {
            "node-a": {first.workflow_id}, "node-b": {first.workflow_id, second.workflow_id},
            "node-c": {third.workflow_id},
        })
        await self.scheduler.release_device_filter(first)
        self.assertTrue(self.is_general("node-a"))
        self.assertFalse(self.is_general("node-b"))
        self.assertFalse(self.is_general("node-c"))
        await self.scheduler.release_device_filter(second)
        self.assertTrue(self.is_general("node-b"))
        self.assertFalse(self.is_general("node-c"))
        await self.scheduler.release_device_filter(third)
        self.assertTrue(all(self.is_general(node) for node in self.slurm.nodes))
        self.assertEqual(self.scheduler.device_filter_tokens, {})
        self.assertEqual(self.slurm.events[-3:], [("node-a", True), ("node-b", True), ("node-c", True)])

    async def test_concurrent_workflows_toggle_each_feature_once(self):
        first, second = await self.enqueue(["alpha"]), await self.enqueue(["alpha"])
        await asyncio.gather(self.scheduler.acquire_device_filter(first), self.scheduler.acquire_device_filter(second))
        self.assertEqual(self.slurm.events, [("node-a", False)])
        self.assertEqual(self.scheduler.device_filter_tokens["node-a"], {first.workflow_id, second.workflow_id})
        await asyncio.gather(self.scheduler.release_device_filter(first), self.scheduler.release_device_filter(second))
        self.assertEqual(self.slurm.events[-1], ("node-a", True))
        self.assertEqual(len(self.slurm.events), 2)

    async def test_filter_does_not_require_matching_task_labels(self):
        # The ordinary task list deliberately contains no device selectors.
        workflow = await self.enqueue(["alpha"])
        self.assertNotIn("device", workflow.tasks[0]["resources"])
        await self.scheduler.acquire_device_filter(workflow)
        self.assertFalse(self.is_general("node-a"))
        await self.scheduler.release_device_filter(workflow)
        self.assertTrue(self.is_general("node-a"))
        unmatched = await self.enqueue(["unconfigured-feature"])
        self.slurm.events.clear()
        await self.scheduler.acquire_device_filter(unmatched)
        await self.scheduler.release_device_filter(unmatched)
        self.assertFalse(self.slurm.events)
        for invalid in ("alpha", [1], ["alpha|beta"], ["ci_general"]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                await self.enqueue(invalid)

    async def test_partial_acquire_rolls_back_without_releasing_another_workflow(self):
        holder = await self.enqueue(["alpha"])
        await self.scheduler.acquire_device_filter(holder)
        self.slurm.fail_remove = "node-c"
        failing = await self.enqueue(["example-gpu", "other-gpu"])
        with self.assertRaisesRegex(RuntimeError, "feature removal failure"):
            await self.scheduler.acquire_device_filter(failing)
        self.assertFalse(self.is_general("node-a"))
        self.assertTrue(self.is_general("node-b"))
        self.assertTrue(self.is_general("node-c"))
        self.assertEqual(self.scheduler.device_filter_tokens, {"node-a": {holder.workflow_id}})
        self.assertFalse(failing.device_filter_nodes)
        self.assertFalse(self.scheduler.device_filter_restore_pending)

    async def test_acquire_precedes_sbatch_and_finalize_restores_before_result(self):
        workflow = await self.enqueue(["alpha"])
        workflow.workflow_phase = "EXECUTING"
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.assertEqual(self.slurm.events[:2], [("node-a", False), ("sbatch", workflow.workflow_id, "test")])
        self.assertFalse(self.is_general("node-a"))
        job = self.scheduler.slurm_jobs_by_id[workflow.slurm_job_ids[0]]
        await self.scheduler.record_executor_job_done(job, 0)
        await self.wait_background()
        self.assertEqual(self.slurm.events[-1], ("node-a", True))
        self.assertTrue(self.is_general("node-a"))
        self.assertEqual(self.writers[workflow.workflow_id].messages[-1]["type"], "result")
        self.assertTrue(self.writers[workflow.workflow_id].messages[-1]["success"])

    async def test_cancellation_and_submission_failure_release_tokens(self):
        queued = await self.enqueue(["alpha"])
        await self.scheduler.cancel_workflow(queued, "cancel before execution", kind="cancelled")
        await self.wait_background()
        self.assertFalse(self.slurm.events)

        workflow = await self.enqueue(["alpha"])
        workflow.workflow_phase = "EXECUTING"
        await self.scheduler.prepare_and_submit_workflow(workflow)
        await self.scheduler.cancel_workflow(workflow, "cancel after submission", kind="cancelled")
        await self.wait_background()
        self.assertTrue(self.is_general("node-a"))
        self.assertFalse(self.writers[workflow.workflow_id].messages[-1]["success"])
        self.assertEqual(self.scheduler.device_filter_tokens, {})

        failed = await self.enqueue(["alpha"])
        failed.workflow_phase = "EXECUTING"
        self.slurm.submit_failure = True
        await self.scheduler.prepare_and_submit_workflow(failed)
        await self.wait_background()
        self.assertTrue(self.is_general("node-a"))
        self.assertFalse(self.writers[failed.workflow_id].messages[-1]["success"])
        self.assertEqual(self.scheduler.device_filter_tokens, {})

    async def test_restoration_failure_marks_result_failed_and_is_retried(self):
        workflow = await self.enqueue(["alpha"])
        workflow.workflow_phase = "EXECUTING"
        await self.scheduler.prepare_and_submit_workflow(workflow)
        self.slurm.fail_restore = "node-a"
        job = self.scheduler.slurm_jobs_by_id[workflow.slurm_job_ids[0]]
        await self.scheduler.record_executor_job_done(job, 0)
        await self.wait_background()
        result = self.writers[workflow.workflow_id].messages[-1]
        self.assertFalse(result["success"])
        self.assertIn("could not restore device admission", result["errors"][0])
        self.assertEqual(self.slurm.events[-2:], [("node-a", True), ("node-a", True)])
        self.assertEqual(self.scheduler.device_filter_restore_pending, {"node-a"})
        self.slurm.fail_restore = None
        other = await self.enqueue(["beta"])
        await self.scheduler.acquire_device_filter(other)
        await self.scheduler.retry_device_admission_restorations()
        self.assertTrue(self.is_general("node-a"))
        self.assertFalse(self.is_general("node-b"))
        self.assertFalse(self.scheduler.device_filter_restore_pending)
        # Shutdown restores active tokens even when the originating workflow
        # cannot finish, and cleans up interrupted transitions.
        await self.slurm.set_node_general("node-c", False)
        self.scheduler.device_filter_restore_pending.add("node-c")
        await self.scheduler.cleanup_device_admission()
        self.assertTrue(all(self.is_general(node) for node in self.slurm.nodes))
        self.assertFalse(self.scheduler.device_filter_restore_pending)
        self.assertFalse(self.scheduler.device_filter_tokens)
        self.assertFalse(other.device_filter_nodes)

    async def test_startup_restores_features_before_opening_the_socket(self):
        await self.slurm.set_node_general("node-a", False)

        async def listen(*args, **kwargs):
            self.assertTrue(all(self.is_general(node) for node in self.slurm.nodes))
            raise RuntimeError("stop before listening")

        with patch("controller.asyncio.start_unix_server", side_effect=listen):
            with self.assertRaisesRegex(RuntimeError, "stop before listening"):
                await serve_submission_sockets(CIServer(self.scheduler))
        self.assertEqual(self.scheduler.device_filter_tokens, {})


class WorkflowIdentifierTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        checkout = root / "checkout"
        checkout.mkdir()
        self.scheduler = Scheduler(config(root))
        self.submitter = CISubmitter(self.scheduler)
        self.tasks = [{"task_id": "test", "command": ["python3", "-m", "pytest"],
                       "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}}]
        self.context = {"repository_name": "repo", "workflow_name": "Main CI",
                        "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(checkout)}
        self.prefix = "20261127-120000-repo-Main-CI-"

    async def enqueue(self, writer=None):
        return await self.submitter.submit(self.tasks, self.context, writer or MemoryWriter())

    async def test_generic_reports_participate_in_the_final_verdict(self):
        task = {**self.tasks[0], "group": "reference", "reports": {"artifacts": {"database": "temp/db"}}}
        for present in (True, False):
            writer = MemoryWriter()
            workflow = await self.submitter.submit(
                [task], {**self.context, "reporting": {"version": 1}}, writer,
            )
            job_id = 101 + int(present)
            workflow.slurm_job_ids.append(job_id)
            job = SlurmJob(job_id, workflow.workflow_id, task,
                           {"executor_name": "node-a", "cpu_ids": [0], "gpu_ids": [], "memory": 1024})
            job.dispatched_to_executor = job.finished = True
            job.execution_exit_code = 0
            job.conclusion = "PASSED"
            self.scheduler.slurm_jobs_by_id[job_id] = job
            directory = workflow.workflow_result_dir / "node-a" / str(job_id) / "temp"
            directory.mkdir(parents=True)
            if present:
                (directory / "db").write_bytes(b"opaque")
            await self.scheduler.finalize_workflow(workflow)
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
            self.assertIs(self.scheduler.workflows_by_id[workflow.workflow_id], workflow)
            self.assertEqual(writer.messages[0]["workflow_id"], workflow.workflow_id)
            self.assertEqual(writer.messages[0]["report_dir"], str(workflow.workflow_result_dir))
        self.assertNotEqual(first.workflow_result_dir, second.workflow_result_dir)
        self.assertNotEqual(first.repository_source_dir, second.repository_source_dir)
        for workflow in (first, second):
            self.assertEqual(workflow.repository_source_dir,
                             self.scheduler.config.repository_source_root / workflow.workflow_id)
        self.assertEqual(list(self.scheduler.pending_workflow_queue), [first.workflow_id, second.workflow_id])

    async def test_same_repository_workflows_prepare_and_submit_independently(self):
        checkout = Path(self.context["ci_checkout_dir"])
        (checkout / "version").write_text("first")
        other_checkout = checkout.with_name("other-checkout")
        other_checkout.mkdir()
        (other_checkout / "version").write_text("second")
        first = await self.enqueue()
        second = await self.submitter.submit(
            self.tasks, {**self.context, "ci_checkout_dir": str(other_checkout)}, MemoryWriter(),
        )
        self.scheduler.slurm.submit_slurm_external_job = AsyncMock(side_effect=[101, 102])
        await self.scheduler.submit_queued_workflows()
        await asyncio.gather(*self.scheduler.background_tasks)
        self.assertEqual(list(self.scheduler.pending_workflow_queue), [])
        for workflow, version in ((first, "first"), (second, "second")):
            self.assertEqual(workflow.workflow_phase, "EXECUTING")
            self.assertTrue(workflow.source_prepared)
            self.assertEqual((workflow.repository_source_dir / "version").read_text(), version)
            self.assertEqual(len(workflow.slurm_job_ids), 1)
            self.assertEqual(self.scheduler.slurm_jobs_by_id[workflow.slurm_job_ids[0]].workflow_id,
                             workflow.workflow_id)
        job = self.scheduler.slurm_jobs_by_id[first.slurm_job_ids[0]]
        job.finished = True
        job.execution_exit_code = 0
        first.workflow_phase = "COLLECTING_REPORTS"
        await self.scheduler.finalize_workflow(first)
        self.assertFalse(first.repository_source_dir.exists())
        self.assertEqual((second.repository_source_dir / "version").read_text(), "second")
        self.assertEqual(second.workflow_phase, "EXECUTING")

    async def test_cancellation_releases_only_the_selected_workflow(self):
        first, second = await self.enqueue(), await self.enqueue()
        self.scheduler.slurm.submit_slurm_external_job = AsyncMock(side_effect=[101, 102])
        self.scheduler.slurm.release_slurm_job = AsyncMock()
        await self.scheduler.submit_queued_workflows()
        await asyncio.gather(*self.scheduler.background_tasks)
        await self.scheduler.cancel_workflow(first, "cancelled by client", kind="cancelled")
        await asyncio.gather(*self.scheduler.background_tasks)
        self.scheduler.slurm.release_slurm_job.assert_awaited_once_with(first.slurm_job_ids[0])
        self.assertTrue(first.cancelled)
        self.assertEqual(first.workflow_phase, "FINISHED")
        self.assertFalse(second.cancelled)
        self.assertEqual(second.workflow_phase, "EXECUTING")
        self.assertFalse(self.scheduler.slurm_jobs_by_id[second.slurm_job_ids[0]].finished)
        self.assertTrue(second.repository_source_dir.is_dir())

    async def test_report_commands_serialize_without_blocking_workflow_submission(self):
        self.context["workflow_report_steps"] = [{"command": ["true"]}]
        first, second = await self.enqueue(), await self.enqueue()
        first_started, release_first, second_waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
        events = []

        async def report_commands(workflow, _index, _plan):
            events.append((workflow.workflow_id, "start"))
            if workflow is first:
                first_started.set()
                await release_first.wait()
            events.append((workflow.workflow_id, "end"))

        async def second_report():
            second_waiting.set()
            await second.adapter.finalize_reports(second, [])

        self.submitter.reports.run_commands = report_commands
        first_report = asyncio.create_task(first.adapter.finalize_reports(first, []))
        await first_started.wait()
        pending_report = asyncio.create_task(second_report())
        await second_waiting.wait()
        try:
            self.assertEqual(events, [(first.workflow_id, "start")])
            self.scheduler.prepare_and_submit_workflow = AsyncMock()
            await self.scheduler.submit_queued_workflows()
            await asyncio.gather(*self.scheduler.background_tasks)
            self.assertEqual(self.scheduler.prepare_and_submit_workflow.await_count, 2)
            self.assertEqual((first.workflow_phase, second.workflow_phase), ("EXECUTING", "EXECUTING"))
            self.assertFalse(pending_report.done())
        finally:
            release_first.set()
            await asyncio.gather(first_report, pending_report)
        self.assertEqual(events, [(first.workflow_id, "start"), (first.workflow_id, "end"),
                                  (second.workflow_id, "start"), (second.workflow_id, "end")])

    async def test_cancelled_workflow_skips_report_after_waiting_for_lock(self):
        self.context["workflow_report_steps"] = [{"command": ["true"]}]
        workflow = await self.enqueue()
        self.submitter.reports.run_commands = AsyncMock()
        async with self.submitter.reports.command_lock:
            report = asyncio.create_task(workflow.adapter.finalize_reports(workflow, []))
            await asyncio.sleep(0)
            self.assertFalse(report.done())
            workflow.cancelled = True
        await report
        self.submitter.reports.run_commands.assert_not_awaited()

    async def test_existing_result_directory_is_never_reused(self):
        previous, fresh = UUID(int=1), UUID(int=2)
        old_result = self.scheduler.config.workflow_result_root / (self.prefix + previous.hex)
        old_result.mkdir(parents=True)
        (old_result / "summary.json").write_text("previous report")
        with patch("scheduler.uuid4", side_effect=[previous, fresh]):
            workflow = await self.enqueue()
        self.assertEqual(workflow.workflow_id, self.prefix + fresh.hex)
        self.assertTrue(workflow.workflow_result_dir.is_dir())
        self.assertEqual((old_result / "summary.json").read_text(), "previous report")

    async def test_id_remains_reserved_in_memory(self):
        previous, fresh = UUID(int=3), UUID(int=4)
        with patch("scheduler.uuid4", side_effect=[previous, previous, fresh]):
            first = await self.enqueue()
            (first.workflow_result_dir / "scheduler.jsonl").unlink()
            first.workflow_result_dir.rmdir()
            second = await self.enqueue()
        self.assertIs(self.scheduler.workflows_by_id[first.workflow_id], first)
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
        self.slurm.query_slurm_jobs = AsyncMock(return_value={})
        self.slurm.read_terminal_end_time = AsyncMock(return_value=None)
        self.scheduler = Scheduler(config(root), self.slurm)
        self.submitter = CISubmitter(self.scheduler)
        self.ci_writer, self.executor_writer = MemoryWriter(), MemoryWriter()
        self.scheduler.executor_channels_by_name["node-a"] = self.executor_writer
        ci_task = {
            "task_id": "test", "command": ["python3", "-m", "pytest"],
            "resources": {"cpus": 2, "gpus": 0, "memory": "16G", "minutes": 30},
        }
        context = {
            "repository_name": "repo", "workflow_name": "CI",
            "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(checkout),
        }
        self.workflow = await self.submitter.submit([ci_task], context, self.ci_writer)
        self.workflow.workflow_phase = "EXECUTING"
        self.workflow.submission_complete = True
        self.workflow.slurm_job_ids.append(42)
        self.job = SlurmJob(42, self.workflow.workflow_id, ci_task, {
            "executor_name": "node-a", "cpu_ids": [0, 1], "gpu_ids": [], "memory": 16384,
        })
        self.scheduler.slurm_jobs_by_id[42] = self.job
        await self.scheduler.send_job_to_executor(self.workflow, self.job)

    async def test_structured_lifecycle_retains_legacy_protocol(self):
        event = self.ci_writer.messages[-1]
        self.assertEqual((event["type"], event["event"]), ("log", "job_state"))
        self.assertEqual(event["job"]["state"], "ALLOCATED")
        self.assertEqual(event["job"]["allocation"], {"cpus": 2, "gpus": 0, "memory_mib": 16384})
        progress = {"passed": 3, "failed": 1, "skipped": 0, "elapsed_seconds": 5.2}
        await self.scheduler.handle_executor_message("node-a", {"type": "progress", "jobs": [
            {"job_id": 42, "progress": progress},
        ]})
        job = self.ci_writer.messages[-1]["jobs"][0]
        self.assertEqual((job["executor_name"], job["state"], job["progress"]), ("node-a", "RUNNING", progress))
        await self.scheduler.handle_executor_message("node-a", {"type": "done", "job_id": 42, "exit_code": 1})
        final = self.scheduler.job_index(self.workflow)[0]
        self.assertEqual((final["state"], final["exit_code"], final["elapsed_seconds"]), ("FAILED", 1, 5.2))
        self.assertEqual(self.workflow.issues[0]["kind"], "task")

    async def test_infrastructure_failure_and_heartbeat(self):
        self.workflow.last_heartbeat = time.monotonic() - 61
        await self.scheduler.report_workflow_status()
        self.assertEqual((self.ci_writer.messages[-1]["type"], self.ci_writer.messages[-1]["event"]),
                         ("log", "workflow_status"))
        await self.scheduler.handle_executor_message("node-a", {"type": "done", "job_id": 42,
                                                            "exit_code": 1, "failure_kind": "infrastructure"})
        self.assertEqual(self.scheduler.job_index(self.workflow)[0]["state"], "INFRA_ERROR")

    async def test_done_during_queue_query_is_not_slurm_failure(self):
        queried, finish_query = asyncio.Event(), asyncio.Event()

        async def query(_ids):
            queried.set()
            await finish_query.wait()
            return {}

        self.slurm.query_slurm_jobs = query
        poll = asyncio.create_task(self.scheduler.poll_slurm_allocations())
        await queried.wait()
        done = asyncio.create_task(self.scheduler.record_executor_job_done(self.job, 0))
        # Worker completion now independently confirms allocation release.
        # Unblock both readbacks instead of deadlocking the fixture.
        await asyncio.sleep(0)
        finish_query.set()
        await done
        await poll
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertFalse(self.workflow.cancelled)
        self.assertEqual(self.workflow.workflow_phase, "COLLECTING_REPORTS")
        self.assertEqual(self.executor_writer.messages[-1]["type"], "finish")

    async def test_slurm_timeout_stops_executor_and_waits_for_done(self):
        self.slurm.query_slurm_jobs = AsyncMock(return_value={42: "TIMEOUT"})
        await self.scheduler.poll_slurm_allocations()
        self.assertTrue(self.workflow.cancelled)
        self.assertFalse(self.job.finished)
        self.assertEqual(self.workflow.workflow_phase, "EXECUTING")
        self.assertEqual(self.executor_writer.messages[-1]["type"], "cancel")
        await self.scheduler.record_executor_job_done(self.job, 143)
        self.slurm.release_slurm_job.assert_not_awaited()
        self.assertEqual(self.executor_writer.messages[-1]["type"], "finish")

    async def wait_for_background(self):
        while self.scheduler.background_tasks:
            await asyncio.gather(*self.scheduler.background_tasks)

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

        self.scheduler.transfer_ssh = transfer
        await self.scheduler.handle_executor_message("node-a", {
            "type": "source_request", "workflow_id": workflow_id, "repository": "repo",
        })
        await self.wait_for_background()
        self.assertEqual(self.executor_writer.messages[-1], {
            "type": "source_ready", "workflow_id": workflow_id, "repository": "repo", "error": None,
        })
        await self.scheduler.record_executor_job_done(self.job, 0)
        await self.scheduler.handle_executor_message("node-a", {"type": "report_ready", "workflow_id": workflow_id})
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

        self.scheduler.transfer_ssh = AsyncMock(side_effect=transfer)
        message = {"type": "source_request", "workflow_id": self.workflow.workflow_id, "repository": "repo"}
        await self.scheduler.handle_executor_message("node-a", message)
        await started.wait()
        try:
            await self.scheduler.handle_executor_message("node-a", message)
            self.assertEqual(self.workflow.source_transfers_in_flight, {"node-a"})
        finally:
            release.set()
            await self.wait_for_background()
        self.assertEqual(self.scheduler.transfer_ssh.await_count, 1)
        self.assertEqual(self.workflow.source_transfers_in_flight, set())

    async def test_finalization_retains_snapshot_with_outstanding_transfer(self):
        source = self.workflow.repository_source_dir
        source.mkdir(parents=True)
        self.workflow.source_prepared = True
        self.workflow.source_transfers_in_flight.add("node-a")
        self.workflow.cancelled = True
        self.job.finished = True
        self.job.execution_exit_code = 1
        await self.scheduler.finalize_workflow(self.workflow)
        self.assertTrue(source.is_dir())
        self.assertFalse(self.ci_writer.messages[-1]["success"])

    async def test_report_collection_error_does_not_pull_incomplete_report(self):
        await self.scheduler.record_executor_job_done(self.job, 0)
        self.scheduler.transfer_ssh = AsyncMock()
        await self.scheduler.handle_executor_message("node-a", {
            "type": "report_ready", "workflow_id": self.workflow.workflow_id, "error": "cannot collect report",
        })
        await self.wait_for_background()
        self.scheduler.transfer_ssh.assert_not_awaited()
        self.assertEqual(self.executor_writer.messages[-1], {
            "type": "report_received", "workflow_id": self.workflow.workflow_id, "error": "cannot collect report",
        })
        self.assertEqual(self.workflow.workflow_phase, "FINISHED")
        self.assertFalse(self.ci_writer.messages[-1]["success"])
        self.assertEqual(self.ci_writer.messages[-1]["report_states"], {"node-a": "FAILED"})

    async def test_report_ssh_error_returns_failure(self):
        await self.scheduler.record_executor_job_done(self.job, 0)
        self.scheduler.transfer_ssh = AsyncMock(side_effect=RuntimeError("SSH failed"))
        await self.scheduler.handle_executor_message("node-a", {
            "type": "report_ready", "workflow_id": self.workflow.workflow_id,
        })
        await self.wait_for_background()
        self.assertEqual(self.executor_writer.messages[-1]["error"], "SSH failed")
        self.assertEqual(self.workflow.workflow_phase, "FINISHED")
        self.assertFalse(self.ci_writer.messages[-1]["success"])
        self.assertEqual(self.ci_writer.messages[-1]["report_states"], {"node-a": "FAILED"})


class ExclusiveWorkflowTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.checkout = self.root / "checkout"
        self.checkout.mkdir()
        self.slurm = Slurm(config(self.root))
        self.slurm.release_slurm_job = AsyncMock()
        self.slurm.query_slurm_jobs = AsyncMock(return_value={})
        self.scheduler = Scheduler(config(self.root), self.slurm)
        self.submitter = CISubmitter(self.scheduler)
        self.executor_writer = MemoryWriter()
        self.scheduler.executor_channels_by_name["node-a"] = self.executor_writer
        self.context = {"repository_name": "repo", "workflow_name": "Pool",
                        "workflow_started_at": "20261202-120000", "ci_checkout_dir": str(self.checkout)}

    def task(self, exclusive=True):
        resources = {"cpus": 16 if exclusive else 2, "gpus": 2 if exclusive else 0,
                     "memory": "0" if exclusive else "16G", "minutes": 30}
        if exclusive:
            resources.update(exclusive=True, partition="pool")
        return {"task_id": "task", "command": ["python", "script.py"], "resources": resources}

    async def new_workflow(self, job_id, exclusive=True):
        task = self.task(exclusive)
        writer = MemoryWriter()
        workflow = await self.submitter.submit([task], self.context, writer)
        workflow.workflow_phase = "EXECUTING"
        workflow.submission_complete = True
        workflow.slurm_job_ids.append(job_id)
        allocation = {"executor_name": "node-a", "cpu_ids": list(range(16 if exclusive else 2)),
                      "gpu_ids": [0, 1] if exclusive else [], "memory": 65536}
        if exclusive:
            allocation["deadline_epoch"] = time.time() + 1800
        job = SlurmJob(job_id, workflow.workflow_id, task, allocation)
        self.scheduler.slurm_jobs_by_id[job_id] = job
        return workflow, job, writer

    async def wait_for_background(self):
        while self.scheduler.background_tasks:
            await asyncio.gather(*self.scheduler.background_tasks)

    async def report(self, workflow, job, error=None):
        await self.scheduler.record_executor_job_done(job, 0)
        async def transfer(_node, action, *_args, **streams):
            self.assertEqual(action, "send-report")
            with tarfile.open(fileobj=streams["stdout"], mode="w") as archive:
                member = tarfile.TarInfo(f"{job.slurm_job_id}/console.log")
                data = b"completed"
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
        self.scheduler.transfer_ssh = transfer
        message = {"type": "report_ready", "workflow_id": workflow.workflow_id}
        if error:
            message["error"] = error
        await self.scheduler.handle_executor_message("node-a", message)
        await self.wait_for_background()

    async def cleanup(self, workflow, error=None):
        message = {"type": "workflow_cleanup_done", "workflow_id": workflow.workflow_id}
        if error:
            message["error"] = error
        await self.scheduler.handle_executor_message("node-a", message)
        await self.wait_for_background()

    async def wait_finished(self, workflow):
        async def wait():
            while workflow.workflow_phase != "FINISHED":
                await asyncio.sleep(0.001)
        await asyncio.wait_for(wait(), timeout=2)

    async def test_hard_deadline_fails_without_waiting_for_source_transfer_or_eof(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        workflow.repository_source_dir.mkdir(parents=True)
        workflow.source_prepared = True
        started, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def hanging_transfer(*_args, **_kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
                # Simulate an SSH teardown still in progress. The Pool's
                # failure result must not wait for it or for an EOF.
                await release.wait()

        self.scheduler.transfer_ssh = hanging_transfer
        self.executor_writer.close = Mock()
        await self.scheduler.handle_executor_message("node-a", {
            "type": "source_request", "workflow_id": workflow.workflow_id, "repository": "repo",
        })
        await asyncio.wait_for(started.wait(), timeout=2)
        try:
            self.scheduler.arm_exclusive_deadline(job, 0)
            await asyncio.wait_for(cancelled.wait(), timeout=2)
            await self.wait_finished(workflow)
            self.assertFalse(result.messages[-1]["success"])
            self.assertIn("cleanup deadline exceeded", " ".join(result.messages[-1]["errors"]))
            self.assertNotIn("node-a", self.scheduler.executor_channels_by_name)
            self.executor_writer.close.assert_called_once()
            self.assertTrue(self.scheduler.exclusive_owner_path("node-a").exists())
            self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
            self.slurm.release_slurm_job.assert_not_awaited()
        finally:
            release.set()
            await asyncio.gather(*self.scheduler.background_tasks, return_exceptions=True)

    async def test_pool_deadline_aborts_preceding_hung_report_on_same_node_only(self):
        old, old_job, old_result = await self.new_workflow(41, exclusive=False)
        await self.scheduler.send_job_to_executor(old, old_job)
        await self.scheduler.record_executor_job_done(old_job, 0)
        started, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def hanging_report(*_args, **_kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
                await release.wait()

        self.scheduler.transfer_ssh = hanging_report
        await self.scheduler.handle_executor_message("node-a", {"type": "report_ready", "workflow_id": old.workflow_id})
        await asyncio.wait_for(started.wait(), timeout=2)
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        self.scheduler.executor_channels_by_name["node-b"] = MemoryWriter()
        try:
            self.scheduler.arm_exclusive_deadline(job, 0)
            await asyncio.wait_for(cancelled.wait(), timeout=2)
            await self.wait_finished(workflow)
            await self.wait_finished(old)
            self.assertFalse(result.messages[-1]["success"])
            self.assertFalse(old_result.messages[-1]["success"])
            self.assertIn("node-b", self.scheduler.executor_channels_by_name)
            self.assertTrue(self.scheduler.exclusive_owner_path("node-a").exists())
            self.slurm.release_slurm_job.assert_awaited_once_with(41)
        finally:
            release.set()
            await asyncio.gather(*self.scheduler.background_tasks, return_exceptions=True)

    async def test_earlier_slurm_termination_bounds_cleanup_wait(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        self.slurm.query_slurm_jobs.return_value = {42: "TIMEOUT"}
        with patch("scheduler.EXCLUSIVE_CLEANUP_GRACE_MINUTES", 0.001):
            await self.scheduler.poll_slurm_allocations()
        self.assertTrue(workflow.cancelled)
        await self.wait_finished(workflow)
        self.assertFalse(result.messages[-1]["success"])
        self.assertIn("cleanup deadline exceeded", " ".join(result.messages[-1]["errors"]))
        self.assertTrue(self.scheduler.exclusive_owner_path("node-a").exists())
        self.slurm.release_slurm_job.assert_not_awaited()

    async def test_cancelling_transfer_stops_ssh_child(self):
        started = asyncio.Event()

        async def communicate():
            started.set()
            await asyncio.Event().wait()

        process = SimpleNamespace(returncode=None, communicate=communicate,
                                  terminate=Mock(), wait=AsyncMock(return_value=-15))
        with patch("scheduler.executor_ssh_command", return_value=["ssh"]), patch(
            "scheduler.asyncio.create_subprocess_exec", new=AsyncMock(return_value=process),
        ):
            transfer = asyncio.create_task(self.scheduler.transfer_ssh("node-a", "send-report", "old"))
            await asyncio.wait_for(started.wait(), timeout=2)
            transfer.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await transfer
        process.terminate.assert_called_once()
        process.wait.assert_awaited_once()

    async def test_exclusive_workflow_cannot_be_split(self):
        first, second = self.task(), self.task(False)
        second["task_id"] = "another"
        with self.assertRaisesRegex(ValueError, "exactly one task"):
            await self.submitter.submit([first, second], self.context, MemoryWriter())

    async def test_exclusive_gate_holds_for_report_and_cleanup(self):
        workflow, job, result = await self.new_workflow(42)
        other, other_job, _ = await self.new_workflow(43, exclusive=False)
        await self.scheduler.send_job_to_executor(workflow, job)
        self.assertEqual(self.executor_writer.messages[-1]["exclusive"], True)
        self.assertEqual(self.executor_writer.messages[-1]["deadline_epoch"], job.slurm_allocation["deadline_epoch"])
        marker = self.scheduler.exclusive_owner_path("node-a")
        self.assertEqual(json.loads(marker.read_text())["job_id"], 42)
        await self.scheduler.send_job_to_executor(other, other_job)
        self.assertFalse(other_job.dispatched_to_executor)
        with self.assertRaisesRegex(ValueError, "cleanup acknowledgement"):
            # Even a collecting workflow cannot be released without a report.
            await self.scheduler.record_executor_job_done(job, 0)
            await self.cleanup(workflow)
        await self.report(workflow, job)
        self.assertEqual(self.executor_writer.messages[-1]["type"], "report_received")
        self.assertTrue(job.finished)
        self.assertFalse(job.allocation_released)
        self.slurm.release_slurm_job.assert_not_awaited()
        self.assertEqual(workflow.workflow_phase, "COLLECTING_REPORTS")
        self.assertTrue(marker.is_file())
        await self.scheduler.send_job_to_executor(other, other_job)
        self.assertFalse(other_job.dispatched_to_executor)
        await self.cleanup(workflow)
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertEqual(self.executor_writer.messages[-1], {"type": "exclusive_released", "workflow_id": workflow.workflow_id})
        self.assertFalse(marker.exists())
        self.assertEqual(self.scheduler.exclusive_node_owners, {})
        self.assertTrue(result.messages[-1]["success"])
        await self.scheduler.send_job_to_executor(other, other_job)
        self.assertTrue(other_job.dispatched_to_executor)
        self.assertNotIn("exclusive", self.executor_writer.messages[-1])

    async def test_timeout_during_report_still_blocks_other_jobs(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        await self.report(workflow, job)
        self.slurm.query_slurm_jobs.return_value = {42: "TIMEOUT"}
        await self.scheduler.poll_slurm_allocations()
        self.assertTrue(workflow.cancelled)
        self.assertTrue(job.allocation_released)
        self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
        other, other_job, _ = await self.new_workflow(43, exclusive=False)
        await self.scheduler.send_job_to_executor(other, other_job)
        self.assertFalse(other_job.dispatched_to_executor)
        await self.cleanup(workflow)
        self.slurm.release_slurm_job.assert_not_awaited()
        self.assertFalse(result.messages[-1]["success"])
        self.assertEqual(self.scheduler.exclusive_node_owners, {})

    async def test_failed_release_is_retried_without_opening_gate(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        await self.report(workflow, job, error="report collection failed")
        self.slurm.release_slurm_job.side_effect = [RuntimeError("cancel failed"), None]
        self.slurm.query_slurm_jobs.return_value = {42: "RUNNING"}
        await self.cleanup(workflow, error="cleanup failed")
        self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
        self.assertTrue(self.scheduler.exclusive_owner_path("node-a").exists())
        self.assertFalse(job.allocation_released)
        self.slurm.query_slurm_jobs.return_value = {}
        await self.scheduler.poll_slurm_allocations()
        await self.wait_for_background()
        self.assertEqual(self.scheduler.exclusive_node_owners, {})
        self.assertFalse(result.messages[-1]["success"])
        self.assertEqual(result.messages[-1]["report_states"], {"node-a": "FAILED"})
        self.assertIn("cleanup failed", " ".join(result.messages[-1]["errors"]))

    async def test_accepted_cancel_must_be_confirmed_before_reopening_gate(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        await self.report(workflow, job)
        self.slurm.query_slurm_jobs.return_value = {42: "COMPLETING"}
        await self.cleanup(workflow)
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertFalse(job.allocation_released)
        self.assertTrue(self.scheduler.exclusive_owner_path("node-a").exists())
        self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
        self.slurm.query_slurm_jobs.return_value = {}
        await self.scheduler.poll_slurm_allocations()
        await self.wait_for_background()
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertTrue(result.messages[-1]["success"])
        self.assertEqual(self.scheduler.exclusive_node_owners, {})

    async def disconnect(self):
        self.scheduler.executor_channels_by_name.pop("node-a")
        reader = asyncio.StreamReader()
        reader.feed_eof()
        await self.scheduler.accept_executor_channel("node-a", reader, self.executor_writer)
        await self.wait_for_background()

    async def test_disconnect_without_cleanup_proof_survives_restart(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        await self.report(workflow, job)
        await self.disconnect()
        self.assertFalse(result.messages[-1]["success"])
        self.slurm.release_slurm_job.assert_not_awaited()
        self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
        marker = self.scheduler.exclusive_owner_path("node-a")
        self.assertTrue(marker.is_file())
        restarted = Scheduler(config(self.root), self.slurm)
        with redirect_stderr(io.StringIO()) as stderr:
            restarted.initialize_exclusive_owners()
        self.assertIn(str(marker), stderr.getvalue())
        self.assertEqual(restarted.stale_exclusive_nodes, {"node-a"})
        other, other_job, _ = await self.new_workflow(43, exclusive=False)
        with self.assertRaisesRegex(RuntimeError, "unconfirmed exclusive owner"):
            await restarted.send_job_to_executor(other, other_job)
        self.assertFalse(other_job.dispatched_to_executor)

    async def test_disconnect_after_cleanup_proof_allows_safe_release_retry(self):
        workflow, job, result = await self.new_workflow(42)
        await self.scheduler.send_job_to_executor(workflow, job)
        await self.report(workflow, job)
        self.slurm.release_slurm_job.side_effect = [RuntimeError("cancel failed"), None]
        self.slurm.query_slurm_jobs.return_value = {42: "RUNNING"}
        await self.cleanup(workflow)
        await self.disconnect()
        self.assertFalse(result.messages[-1]["success"])
        self.assertTrue(job.exclusive_channel_lost)
        self.slurm.query_slurm_jobs.return_value = {}
        await self.scheduler.poll_slurm_allocations()
        self.assertTrue(job.allocation_released)
        self.assertEqual(self.scheduler.exclusive_node_owners, {})
        self.assertFalse(self.scheduler.exclusive_owner_path("node-a").exists())

    async def test_undispatched_exclusive_cancellation_releases_owner(self):
        workflow, job, result = await self.new_workflow(42)
        self.scheduler.executor_channels_by_name.pop("node-a")
        self.scheduler.connecting_executor_names.add("node-a")
        await self.scheduler.send_job_to_executor(workflow, job)
        self.assertEqual(self.scheduler.exclusive_node_owners, {"node-a": 42})
        self.assertFalse(job.dispatched_to_executor)
        await self.scheduler.cancel_workflow(workflow, "cancelled", kind="cancelled")
        await self.wait_for_background()
        self.slurm.release_slurm_job.assert_awaited_once_with(42)
        self.assertEqual(self.scheduler.exclusive_node_owners, {})
        self.assertFalse(self.scheduler.exclusive_owner_path("node-a").exists())
        self.assertFalse(result.messages[-1]["success"])


if __name__ == "__main__":
    unittest.main()
