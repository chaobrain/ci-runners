import tempfile
import unittest
from pathlib import Path
import sys
import tomllib

controller_dir = Path(__file__).resolve().parents[1]
if not (controller_dir / "node_inventory.py").is_file():
    sys.path.insert(0, str(controller_dir.parent / "protocol"))
from node_inventory import capacity_config, install_inventory, node_arguments, set_capacity


BASE = '''cluster_name = "test"
# retain this comment
[nodes.a]
sockets = 1
cores_per_socket = 4
threads_per_core = 2
memory_mb = 8192
cpu_spec_list = "0"
mem_spec_limit_mb = 1024
[[nodes.a.gpu_groups]]
gres_type = "fixture"
gpu_indices = [0]
device_minors = [0]
[nodes.b]
sockets = 1
cores_per_socket = 2
threads_per_core = 1
memory_mb = 4096
[partitions.test]
nodes = ["a", "b"]
'''


class NodeInventoryTest(unittest.TestCase):
    def test_node_aggregates_same_model_across_groups(self):
        node = tomllib.loads(BASE)["nodes"]["a"]
        node["gpu_groups"].extend([
            {"gres_type": "other", "device_minors": [1]},
            {"gres_type": "fixture", "device_minors": [2, 3, 4]},
        ])
        self.assertIn("Gres=gpu:fixture:4,gpu:other:1", node_arguments("a", node))

    def test_caps_respect_base_cpu_core_and_memory(self):
        raw = tomllib.loads(BASE)["nodes"]["a"]
        self.assertEqual(capacity_config(raw)["cpu_limit"], 6)
        self.assertEqual(capacity_config(raw)["memory_limit_mib"], 7168)
        conf = dict(raw, cpu_limit=4, memory_limit_mib=4096)
        self.assertEqual(capacity_config(conf)["cpu_spec_list"], "0,6,7")
        self.assertIn("CpuSpecList=0,6,7", node_arguments("a", conf))
        for cpu, mem in [(7, 4096), (5, 4096), (True, 4096), (4, 8192), (4, 0)]:
            with self.subTest(cpu=cpu, mem=mem), self.assertRaises(ValueError):
                capacity_config(dict(raw, cpu_limit=cpu, memory_limit_mib=mem))

    def test_atomic_update_only_target_and_redeploy_preserves_caps(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source.toml"
            runtime = Path(directory) / "runtime.toml"
            source.write_text(BASE)
            install_inventory(source, runtime)
            set_capacity(runtime, "a", 4, 4096)
            parsed = tomllib.loads(runtime.read_text())
            self.assertEqual(parsed["nodes"]["a"]["cpu_limit"], 4)
            self.assertEqual(parsed["nodes"]["a"]["gpu_groups"], tomllib.loads(BASE)["nodes"]["a"]["gpu_groups"])
            self.assertEqual(parsed["nodes"]["b"], tomllib.loads(BASE)["nodes"]["b"])
            self.assertIn("# retain this comment", runtime.read_text())
            before = runtime.read_bytes()
            with self.assertRaises(ValueError):
                set_capacity(runtime, "a", 7, 4096)
            self.assertEqual(runtime.read_bytes(), before)
            install_inventory(source, runtime)
            self.assertEqual(tomllib.loads(runtime.read_text()), parsed)
