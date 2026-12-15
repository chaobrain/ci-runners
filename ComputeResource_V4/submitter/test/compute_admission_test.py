"""Resource admission constrains actual scheduling, not only request syntax."""
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from compute.admission import ComputeAdmission, constrain_tasks
from permission_client import ComputePermission
from scheduler import parse_slurm_job_allocation, slurm_resource_args


def node(name, models, state="IDLE", features=("gpu-device",)):
    return {"node": name, "state": state, "partitions": ["gpu", "cpu"], "features": list(features),
            "cpu": {"total": 16, "allocated": 16, "unallocated": 0},
            "memory_mib": {"total": 32768, "allocated": 32768, "unallocated": 0},
            "gpu": {"models": models, "total": sum(models.values()), "free_indices": []}}


class ComputeAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.config = SimpleNamespace(executor_names=frozenset({"node-a", "node-b", "node-c"}),
                                      cpu_partitions="cpu", gpu_partitions="gpu")
        self.permission = ComputePermission("fixture", "user", True, ("local",),
                                            ("RTX_3090",), ("node-a", "node-b"), 2, {"RTX_3090": 2}, 8, 1440)
        self.snapshot = {
            "_all_node_names": ["node-a", "node-b", "node-c", "not-configured-node"],
            "_partition_records": {name: {"State": "UP", "MaxTime": "1-00:00:00", "MaxCPUsPerNode": "16"}
                                   for name in ("cpu", "gpu")},
            "nodes": [
                node("node-a", {"rtx_3090": 2, "model-b": 1}, "MIXED+EXTERNAL"),
                node("node-b", {"rtx_3090": 2}, "ALLOCATED"),
                node("node-c", {"rtx_3090": 2}),
            ],
        }

    def task(self, **settings):
        return {"command": ["fixture"], "resources": {"cpus": 4, "memory": "8G", "gpus": 1, "minutes": 30, **settings}}

    def constrain(self, permission=None, **settings):
        return constrain_tasks([self.task(**settings)], self.config, permission or self.permission, self.snapshot)[0]["resources"]

    def test_authorized_nodes_are_kept_for_slurm_and_gpu_is_typed(self):
        resources = self.constrain()
        self.assertEqual(resources["_allowed_nodes"], ["node-a", "node-b"])
        self.assertEqual(resources["gpu_type"], "rtx_3090")
        args = slurm_resource_args(self.config, resources)
        self.assertIn("--exclude=node-c,not-configured-node", args)
        self.assertIn("--gres=gpu:rtx_3090:1", args)
        self.assertFalse(any(arg.startswith("--nodelist") for arg in args))

    def test_strict_minutes_and_partition_cleanup_grace(self):
        policy = replace(self.permission, max_task_minutes=60)
        for minutes in (0, -1, 60, 61, True):
            with self.assertRaises(ValueError):
                self.constrain(policy, minutes=minutes)
        self.assertEqual(self.constrain(policy, minutes=59)["minutes"], 59)
        self.snapshot["_partition_records"]["gpu"]["MaxTime"] = "00:30:00"
        with self.assertRaises(ValueError):
            self.constrain(policy, minutes=30)

    def test_explicit_node_model_and_feature_filter(self):
        args = slurm_resource_args(self.config, self.constrain(node="node-b", gpu_group="RTX_3090",
                                                                gpu_type="rtx_3090", device="gpu-device"))
        self.assertIn("--nodelist=node-b", args)
        self.assertIn("--exclude=node-a,node-c,not-configured-node", args)
        self.assertIn("--constraint=gpu-device", args)
        self.snapshot["nodes"][1]["features"] = ["other"]
        self.assertEqual(self.constrain(constraint="gpu-device")["_allowed_nodes"], ["node-a"])

    def test_spec_or_policy_failures(self):
        for settings in ({"node": "node-c"}, {"gpu_type": "model-b"}, {"gpu_type": "absent"}, {"gpus": 3},
                         {"memory": "33G"}, {"cpus": 17}, {"minutes": 1441}, {"partition": "missing"},
                         {"device": "missing"}, {"constraint": "missing"}, {"gpu_type": "rtx_3090", "gpu_group": "model-b"}):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                self.constrain(**settings)
        for permission in (replace(self.permission, allowed_nodes=()), replace(self.permission, allowed_pools=()),
                           replace(self.permission, compute_enabled=False), replace(self.permission, gpu_model_limits={}),
                           replace(self.permission, allowed_gpu_models=())):
            with self.assertRaises(ValueError):
                self.constrain(permission)

    def test_cpu_only_has_no_gpu_authorization_requirement_nonexclusive(self):
        permission = replace(self.permission, allowed_gpu_models=(), gpu_model_limits={}, gpu_limit=0)
        args = slurm_resource_args(self.config, self.constrain(permission, gpus=0))
        self.assertFalse(any(arg.startswith("--gres") for arg in args))
        with self.assertRaises(ValueError):
            self.constrain(permission, gpus=0, exclusive=True)

    def test_explicit_whole_node_requires_all_gpus_to_be_authorized(self):
        resources = self.constrain(exclusive=True)
        self.assertEqual(resources["_allowed_nodes"], ["node-b"])
        self.assertEqual(resources["_allowed_gpu_models_by_node"], {"node-b": {"rtx_3090": 2}})

    def test_singleTaskGpuCaps(self):
        # Both GPUs physically exist, so only policy should exclude the request.
        for permission in (replace(self.permission, gpu_limit=1),
                           replace(self.permission, gpu_model_limits={"RTX_3090": 1}),
                           replace(self.permission, allowed_gpu_models=("model-b",))):
            for request in ({"gpus": 2}, {"gpus": 0, "exclusive": True}):
                with self.subTest(permission=permission, request=request), self.assertRaises(ValueError):
                    self.constrain(permission, node="node-b", **request)

    def test_slurm_controls_temporarily_unavailable_nodes_and_partitions(self):
        for state in ("IDLE+DRAIN", "IDLE+DYNAMIC_NORM+EXTERNAL+DRAIN",
                      "MIXED+FAIL", "DOWN", "UNKNOWN", "IDLE+NO_RESPOND"):
            self.snapshot["nodes"][0]["state"] = state
            self.assertEqual(self.constrain()["_allowed_nodes"], ["node-a", "node-b"])
        self.snapshot["nodes"][1]["state"] = "DOWN"
        self.snapshot["_partition_records"]["gpu"]["State"] = "DOWN"
        self.assertEqual(self.constrain()["_allowed_nodes"], ["node-a", "node-b"])

    def test_dynamic_normal_external_node_is_eligible(self):
        self.snapshot["nodes"][0]["state"] = "IDLE+DYNAMIC_NORM+EXTERNAL"
        self.assertEqual(self.constrain(node="node-a", gpus=0)["_allowed_nodes"], ["node-a"])

    def test_individual_drained_gpu_does_not_drain_healthy_node(self):
        self.snapshot["nodes"][0]["state"] = "MIXED+DEGRADED+EXTERNAL"
        self.snapshot["nodes"][0]["gpu"]["drained_indices"] = [0]
        self.assertEqual(self.constrain()["_allowed_nodes"], ["node-a", "node-b"])

    def test_partition_implicit_exclusive_is_never_silently_used(self):
        self.snapshot["_partition_records"]["gpu"]["Exclusive"] = "NODE"
        with self.assertRaises(ValueError):
            self.constrain()
        self.assertEqual(self.constrain(exclusive=True)["_allowed_nodes"], ["node-b"])

    def test_actual_allocation_checked_before_worker_dispatch(self):
        resources = self.constrain()
        good = ("    Nodes=node-a CPU_IDs=0-3 Mem=8192 GRES=gpu:rtx_3090:1(IDX:0)\n"
                "    StartTime=2026-01-01T00:00:00+00:00 EndTime=2026-01-01T00:32:00+00:00\n")
        allocation = parse_slurm_job_allocation(good, resources)
        self.assertTrue(allocation["_compute_authorized"])
        self.assertEqual(allocation["gpu_models"], {0: "rtx_3090"})
        for bad in (good.replace("node-a", "node-c"), good.replace("node-a", "new-node"),
                    good.replace("rtx_3090", "model-b"), good.replace("rtx_3090:", "")):
            with self.assertRaises(ValueError):
                parse_slurm_job_allocation(bad, resources)


class AdmissionDiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def test_localGpuUsesCorePolicy(self):
        config = SimpleNamespace(cpu_partitions="cpu", gpu_partitions="gpu", core_root=Path("/fixture"),
                                 executor_names={"node-a"})
        identity = {"linux_user": "fixture", "uid": 1234, "gid": 1234}
        policy = ComputePermission("fixture", "user", True, ("local",), ("MODEL-A",), ("node-a",),
                                   2, {"MODEL-A": 2}, 8, 60, identity=identity)
        snapshot = {"_all_node_names": ["node-a"], "_partition_records": {"gpu": {}},
                    "nodes": [node("node-a", {"model-a": 2})]}
        request = {"type": "submit_compute", "login": "fixture", "password": "fixture-token", "workflow_context": {
            "environment": {"python_path": "/fixture/python"}, "package": {"size": 10, "sha256": "a" * 64}
        }, "task_list": [{"command": ["fixture"], "resources": {
            "cpus": 1, "gpus": 2, "memory": "1G", "minutes": 5
        }}]}
        for account in (None, "research"):
            scheduler = Mock(config=config)
            permissions = Mock(query_compute=AsyncMock(return_value=policy))
            settings = {"users": {"fixture": {"account": account}}} if account else {}
            with self.subTest(account=account), patch("compute.admission.collect_resource_status", return_value=snapshot):
                plan = await ComputeAdmission(scheduler, settings).check(request, permissions)
                permissions.query_compute.assert_awaited_once_with("fixture", "fixture-token", execution=True)
                scheduler.update_gpu_policy.assert_called_once_with("fixture", 2, {"MODEL-A": 2})
                self.assertEqual((plan.identity, plan.task_limit), (identity, 8))
                resources = plan.tasks[0]["resources"]
                self.assertNotIn("_gpu_quota", resources)
                self.assertEqual(resources["_allowed_gpu_models_by_node"], {"node-a": {"model-a": 2}})
                args = slurm_resource_args(config, resources)
                self.assertEqual([arg for arg in args if arg.startswith("--account=")],
                                 [f"--account={account}"] if account else [])

    async def test_resource_snapshot_failure_is_private(self):
        scheduler = Mock(config=SimpleNamespace(cpu_partitions="cpu", gpu_partitions="gpu", core_root=Path("/fixture")))
        admission = ComputeAdmission(scheduler, {})
        permissions = Mock()
        permissions.query_compute = AsyncMock(return_value=ComputePermission(
            "fixture", "user", True, ("local",), (), ("node-a",), 0, {}, 2, 60
        ))
        request = {"type": "submit_compute", "login": "fixture", "password": "fixture-token", "workflow_context": {
            "environment": {"python_path": "/fixture/python"}, "package": {"size": 10, "sha256": "a" * 64}
        }, "task_list": [{"command": ["fixture"], "resources": {
            "cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5
        }}]}
        with patch("compute.admission.collect_resource_status",
                   side_effect=RuntimeError("private operator diagnostic")):
            with self.assertRaisesRegex(ValueError, "^Slurm resource status unavailable$"):
                await admission.check(request, permissions)
        scheduler.register_workflow.assert_not_called()


if __name__ == "__main__":
    unittest.main()
