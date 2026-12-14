"""Native pool configuration and admission, without running Slurm."""
from dataclasses import replace
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from ci.admission import admit_ci_tasks
from compute.admission import ComputeAdmission
from permission_client import ComputePermission
from slurm_config import Pool_ConstrainTasks, Pool_Load, Pool_MemoryMiB, Pool_SetCapacity


POOL_FIXTURE = """
[pools.example]
ssh_target = "user@slurm.example.invalid"
executor_root = "/example/slurm"
base_python_path = "/example/python"
gpu_request = "gres"
gpu_type = "tesla"
[pools.example.partitions.cpu]
cpus = 36
memory_mib = 409600
gpus = 0
ci = true
[pools.example.partitions.gpu_a]
cpus = 12
memory_mib = 24576
gpus = 3
gpu_model = "H100"
[pools.example.partitions.gpu_b]
cpus = 12
memory_mib = 24576
gpus = 3
gpu_model = "L40"
"""


def _pool_task(**resources):
    return {"command": ["true"], "resources": {"cpus": 4, "memory": "8G", "gpus": 1,
                                               "minutes": 10, **resources}}


class Pool_ConfigTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.config_path = self.root / "slurm.toml"
        self.config_path.write_text(POOL_FIXTURE)
        self.pools = Pool_Load(self.config_path)
        self.pool = self.pools["example"]

    def test_pool_load_defaults_and_memory_units(self):
        self.assertEqual(Pool_Load(self.root / "missing.toml"), {})
        self.assertEqual(self.pool.executor_root, Path("/example/slurm"))
        self.assertEqual(self.pool.gpu_request, "gres")
        self.assertEqual(Pool_MemoryMiB("1025K"), 2)
        self.assertEqual(Pool_MemoryMiB("24G"), 24576)
        self.assertEqual(Pool_MemoryMiB("400G"), 409600)

    def test_pool_selects_first_compatible_model_and_keeps_original(self):
        task = _pool_task()
        selected, = Pool_ConstrainTasks(self.pool, [task], "compute")
        self.assertEqual(selected["resources"]["partition"], "gpu_a")
        self.assertEqual(selected["resources"]["gpu_type"], "H100")
        self.assertNotIn("partition", task["resources"])
        selected, = Pool_ConstrainTasks(self.pool, [_pool_task(gpu_type="l40")], "compute")
        self.assertEqual(selected["resources"]["partition"], "gpu_b")
        selected, = Pool_ConstrainTasks(self.pool, [_pool_task(gpus=0)], "compute")
        self.assertEqual(selected["resources"]["partition"], "cpu")
        self.assertNotIn("gpu_type", selected["resources"])
        selected, = Pool_ConstrainTasks(self.pool, [task], "compute", gpu_models={"l40": 1})
        self.assertEqual(selected["resources"]["partition"], "gpu_b")

    def test_pool_rejects_invalid_limits_and_private_features(self):
        for settings in ({"cpus": 13}, {"memory": "25G"}, {"gpus": 4},
                         {"node": "example-node"}, {"exclusive": True}, {"device": "private"},
                         {"constraint": "private"}, {"partition": "unknown"},
                         {"gpus": 0, "gpu_type": "L40"}, {"minutes": 0},
                         {"gpu_type": "H100", "partition": "gpu_b"}):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                Pool_ConstrainTasks(self.pool, [_pool_task(**settings)], "compute")

    def test_pool_capacity_update_persists_and_publishes_without_reordering(self):
        previous = self.pool.partitions["gpu_a"]
        updated = Pool_SetCapacity(self.config_path, self.pools, "example", "gpu_a", 5, 4096, 0)
        self.assertEqual((updated.cpus, updated.memory_mib, updated.gpus), (5, 4096, 0))
        self.assertEqual(previous.gpus, 3)
        self.assertIs(self.pool.partitions["gpu_a"], updated)
        loaded = Pool_Load(self.config_path)["example"]
        self.assertEqual(loaded.partitions["gpu_a"], updated)
        self.assertEqual(list(loaded.partitions), ["cpu", "gpu_a", "gpu_b"])
        selected, = Pool_ConstrainTasks(self.pool, [_pool_task()], "compute")
        self.assertEqual(selected["resources"]["partition"], "gpu_b")
        unchanged = self.config_path.read_bytes()
        with self.assertRaises(ValueError):
            Pool_SetCapacity(self.config_path, self.pools, "example", "cpu", 6, 4096, 1)
        self.assertEqual(self.config_path.read_bytes(), unchanged)
        self.assertEqual(self.pool.partitions["cpu"].gpus, 0)

    def test_pool_requires_distinct_compute_accounts(self):
        self.config_path.write_text(POOL_FIXTURE + '\n[pools.example.compute_accounts]\nalice="fixture"\nbob="FIXTURE"\n')
        with self.assertRaisesRegex(ValueError, "dedicated"):
            Pool_Load(self.config_path)

    def test_ci_pool_rejects_entire_gpu_workflow(self):
        context = {"pool": "example", "ci_checkout_dir": str(self.root), "repository_name": "repo",
                   "workflow_name": "cpu", "workflow_started_at": "20260101-000000"}
        config = SimpleNamespace(native_pools=self.pools)
        cpu_task = {**_pool_task(gpus=0), "task_id": "cpu"}
        gpu_task = {**_pool_task(), "task_id": "gpu"}
        with self.assertRaisesRegex(ValueError, "CPU-only"):
            admit_ci_tasks(config, [cpu_task, gpu_task], context)
        plan = admit_ci_tasks(config, [cpu_task], context)
        self.assertEqual(plan.context.pool, "example")
        self.assertEqual(plan.tasks[0]["resources"]["partition"], "cpu")


class Pool_ComputeAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_balance_checked_once_without_private_inventory(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "slurm.toml"
            path.write_text(POOL_FIXTURE)
            scheduler = Mock(config=SimpleNamespace(native_pools=Pool_Load(path), core_root=path.parent))
            endpoint = {"ssh_target": "fixture", "ssh_result_root": str(path.parent)}
            admission = ComputeAdmission(scheduler, {"users": {"fixture": endpoint}})
            policy = ComputePermission("fixture", "user", True, ("example",), ("H100",), (), 2, {"h100": 1}, 8, 20,
                                       balance=0.001)
            permission = Mock(query_compute=AsyncMock(return_value=policy))
            request = {"type": "submit_compute", "token": "fixture-token", "workflow_context": {
                "pool": "example", "environment": {"python_path": "/example/python"},
                "package": {"size": 10, "sha256": "a" * 64}
            }, "task_list": [_pool_task(), _pool_task()]}
            with self.assertRaisesRegex(ValueError, "SSH result"):
                await admission.check(request, permission)
            key = path.parent / "ssh/delivery/fixture/id_ed25519"
            key.parent.mkdir(parents=True)
            key.touch()
            permission.query_compute.reset_mock()
            with patch("compute.admission.collect_resource_status") as inventory:
                plan = await admission.check(request, permission)
                inventory.assert_not_called()
            permission.query_compute.assert_awaited_once_with("fixture-token", "example", execution=True)
            self.assertEqual(plan.delivery, {"mode": "ssh", "root": str(path.parent), "path": None})
            self.assertEqual(plan.context.pool, "example")
            self.assertEqual(plan.task_limit, 8)
            self.assertEqual(len(plan.tasks), 2)
            scheduler.update_gpu_policy.assert_not_called()
            for balance in (0, -1, None):
                permission.query_compute.return_value = replace(policy, balance=balance)
                with self.assertRaisesRegex(ValueError, "balance"):
                    await admission.check(request, permission)
            permission.query_compute.return_value = replace(policy, max_task_minutes=10)
            with self.assertRaisesRegex(ValueError, "max_task_minutes"):
                await admission.check(request, permission)


if __name__ == "__main__":
    unittest.main()
