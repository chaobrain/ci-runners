"""Check standalone installers' configuration preflight without starting services."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

import core


REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "ComputeResource_V4/submitter/test"))
from permission_test_support import TLSFixture
from SLURM.gpu_topology import resolve_groups


class Deployment_ConfigValidationTest(unittest.TestCase):
    def test_topology_preserves_devices_sharing_one_model(self):
        groups = [
            {"gpu_indices": [i], "numa_node": i, "slurm_cores": cores,
             "gres_type": "fixture", "interconnect": "pcie"}
            for i, cores in enumerate(("0-3", "4-7"))
        ]
        topology = {i: {"numa_node": i} for i in range(2)}
        devices = resolve_groups(groups, {0: 1, 1: 0}, topology)["devices"]
        self.assertEqual([(d["gpu_index"], d["minor"], d["slurm_cores"]) for d in devices],
                         [(1, 0, "4-7"), (0, 1, "0-3")])
        with self.assertRaisesRegex(ValueError, "被重复分组"):
            resolve_groups(groups + groups[:1], {0: 1, 1: 0}, topology)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.bundle = self.directory / "bundle"
        (self.bundle / "SLURM").mkdir(parents=True)
        shutil.copy2(REPO / "templates/controller/controller.toml.example", self.bundle / "controller.toml")
        shutil.copy2(REPO / "templates/controller/inventory.toml.example", self.bundle / "SLURM/inventory.toml")
        self.runtime = self.directory / "runtime"

    def _assert_core_rejected(self, message):
        with patch.object(core, "BUNDLE", self.bundle), patch.object(core.os, "getuid", return_value=1000), \
                patch.object(core, "copy_bundle", side_effect=AssertionError("preflight must precede installation")):
            with self.assertRaisesRegex(ValueError, message):
                core.deploy(self.runtime, sys.executable, 16817, 1, None, True)

    def test_invalid_submitter_precedes_installation(self):
        config = self.bundle / "controller.toml"
        config.write_text("poll_interval = -1\n" + config.read_text())
        self._assert_core_rejected(r"controller.toml.*poll_interval")
        self.assertFalse(self.runtime.exists())

    def test_controller_rejects_unknown_compute_mode(self):
        config = self.bundle / "controller.toml"
        config.write_text(config.read_text().replace('"user_uid"', '"auto"'))
        self._assert_core_rejected(r"controller.toml.*compute_mode")

    def test_invalid_inventory_precedes_installation(self):
        config = self.bundle / "SLURM/inventory.toml"
        original = config.read_text()
        for contents, message in (
            (original.replace('nodes = ["node-a"]', 'nodes = ["missing"]', 1), "unknown node in partition"),
            (original.replace('cluster_name = "ci-example"\n', ''), "missing inventory field: cluster_name"),
            (original.replace("device_minors = [0]", "device_minors = []"), "invalid GPU mapping"),
        ):
            with self.subTest(message=message):
                config.write_text(contents)
                self._assert_core_rejected(f"inventory.toml.*{message}")
                self.assertFalse(self.runtime.exists())

    def test_controller_infers_names_and_generates_paths(self):
        source = self.bundle / "controller.toml"
        original = tomllib.loads(source.read_text())
        self.assertNotIn("executor_names", original)
        self.assertNotIn("core_root", original)
        original_text = '[executors.node-a]\n'
        source.write_text(original_text)
        with patch.object(core, "BUNDLE", self.bundle):
            settings, _, _ = core._core_prepare_configs(self.runtime)
        self.assertEqual(set(settings["executors"]), {"node-a"})
        self.assertNotIn("ssh_target", settings["executors"]["node-a"])
        self.assertEqual(settings["core_root"], str(self.runtime))
        self.assertNotIn("compute", settings)
        source.write_text(original_text + "\n[executors.unknown]\n")
        self._assert_core_rejected("configured executors must be present")

    def test_invalid_runtime_compute_precedes_reinstallation(self):
        tls = TLSFixture(self.directory)
        source = self.bundle / "controller.toml"
        source.write_text(source.read_text() + tls.server_config())
        runtime = self.runtime / "runner/submitter/controller.toml"
        runtime.parent.mkdir(parents=True)
        runtime.write_text(source.read_text() + "permission_server_timeout = 0\n")
        before = runtime.read_bytes()
        self._assert_core_rejected(r"controller.toml.*timeout")
        self.assertEqual(runtime.read_bytes(), before)
        self.assertFalse((self.runtime / "source").exists())

    def test_invalid_compute_network_precedes_installation(self):
        tls = TLSFixture(self.directory)
        config = self.bundle / "controller.toml"
        base = config.read_text()
        valid = tls.server_config()
        for text, message in (
            ('[compute]\nsocket_path="/old.sock"', "obsolete compute socket"),
            ("[compute]\n", "listen_host"),
            ("[compute]\ndefault_waiting_limit=1", "configuration"),
            (valid.replace('listen_host = "127.0.0.1"', 'listen_host = "0.0.0.0"'), "listen_host"),
            (valid.replace(f"listen_port = {tls.port}", "listen_port = 0"), "listen_port"),
            (valid.replace(str(tls.key_file), str(self.directory / "missing.pem")), "TLS"),
        ):
            with self.subTest(message=message):
                config.write_text(base + "\n" + text)
                self._assert_core_rejected(f"controller.toml.*{message}")
                self.assertFalse(self.runtime.exists())

    def test_controller_tls_private_key_must_not_be_in_a_bundle_or_source_snapshot(self):
        tls = TLSFixture(self.directory)
        config = self.bundle / "controller.toml"
        base = config.read_text()
        for directory in (self.bundle, self.runtime / "source"):
            with self.subTest(directory=directory.name):
                directory.mkdir(parents=True, exist_ok=True)
                key = directory / "local-private-key.pem"
                shutil.copy2(tls.key_file, key)
                config.write_text(base + tls.server_config().replace(str(tls.key_file), str(key)))
                self._assert_core_rejected(r"controller.toml.*tls_key_file.*outside")
                self.assertEqual(key.read_bytes(), tls.key_file.read_bytes())
                self.assertFalse((self.runtime / "runner").exists())
                key.unlink()

    def test_effective_existing_settings_are_retained(self):
        source = self.bundle / "controller.toml"
        runtime = self.runtime / "runner/submitter/controller.toml"
        runtime.parent.mkdir(parents=True)
        runtime.write_text('poll_interval = 7\n')
        source.write_text("poll_interval = -1\n" + source.read_text())
        with patch.object(core, "BUNDLE", self.bundle):
            settings, rendered, _ = core._core_prepare_configs(self.runtime)
        self.assertEqual(settings["poll_interval"], 7)
        self.assertEqual(tomllib.loads(rendered)["poll_interval"], 7)
        self.assertEqual(runtime.read_text(), "poll_interval = 7\n")

    def test_existing_runner_configs_are_checked_before_standalone_installation(self):
        scripts = self.bundle / "runner"
        scripts.mkdir()
        shutil.copy2(REPO / "runner/runner_config.py", scripts)
        target = self.runtime / "gitrunner"
        target.mkdir(parents=True)
        path = target / "runner.toml"
        for content, message in (
            ('runner_url = "http://example.invalid"\n', "runner_url"),
            ('runner_url = "https://example.invalid"\n[proxy]\n', "invalid proxy setting"),
        ):
            with self.subTest(message=message):
                path.write_text(content)
                self._assert_core_rejected("runner.toml.*" + message)
                self.assertEqual(path.read_text(), content)
                self.assertFalse((self.runtime / "source").exists())

    def _run_executor(self, config_text):
        nodes = self.bundle / "nodes"
        nodes.mkdir(exist_ok=True)
        (nodes / "node-a.toml").write_text(config_text)
        shutil.copy2(REPO / "deployment/executor.py", self.bundle / "deploy.py")
        for path in (REPO / "ComputeResource_V4/executor/local").glob("*.py"):
            shutil.copy2(path, self.bundle / path.name)
        env = {key: value for key, value in os.environ.items() if key != "CI_GPU_OCCUPANCY_MONITOR"}
        return subprocess.run([sys.executable, "-B", str(self.bundle / "deploy.py"), "--node", "node-a",
                               "--root", str(self.runtime), "--python", sys.executable],
                              env=env, capture_output=True, text=True)

    def test_invalid_node_precedes_installation(self):
        original = (REPO / "templates/executor/executor.toml.example").read_text()
        for contents, message in (
            (original.replace('"user_uid"', '"shared_slurm"'), "compute_mode"),
            ("gpu_isolation = 1\n" + original, "gpu_isolation"),
            ("gpu_isolation = true\n" + original.replace('"user_uid"', '"shared_direct"'), "gpu_isolation"),
            ("gpu_isolation = true\ngpu_occupancy_monitor = false\n" + original, "gpu_isolation"),
            (original.replace("0 = 0", "0 = -1", 1), "nonnegative resource indexes"),
            (original.replace("[slurm_cpu_to_os_cpu]", "[other_cpu]"), "slurm_cpu_to_os_cpu"),
            ("service_log_retention_days = 0\n" + original, "invalid service log retention"),
            ('executor_name = "other-node"\n' + original, "remove executor_name"),
            (original + "\n[local_resource_groups.old]\n", "local_resource_groups"),
        ):
            with self.subTest(message=message):
                result = self._run_executor(contents)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(message, result.stderr)
                self.assertFalse(self.runtime.exists())

    def test_executorGpuIsolation(self):
        template = (REPO / "templates/executor/executor.toml.example").read_text()
        runtime = self.runtime / "executor/executor.toml"
        for setting, expected in (("", False), ("gpu_isolation = true", True),
                                  ("", True), ("gpu_isolation = false", False)):
            with self.subTest(setting=setting, expected=expected):
                result = self._run_executor(f"{setting}\n{template}")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIs(tomllib.loads(runtime.read_text())["gpu_isolation"], expected)

    def test_node_template_settings_and_legacy_mappings(self):
        config = '\n'.join([
            f'executor_root_dir = {json.dumps(str(self.runtime))}',
            f'base_python_path = {json.dumps(sys.executable)}',
            'service_log_retention_days = 15',
            'gpu_occupancy_monitor = false',
            '[slurm_cpu_to_os_cpu] # explicit local mapping',
            '0 = [0, 1]',
            '[slurm_gpu_to_cuda_device]',
        ])
        result = self._run_executor(config)
        self.assertEqual(result.returncode, 0, result.stderr)
        runtime = self.runtime / "executor/executor.toml"
        settings = tomllib.loads(runtime.read_text())
        self.assertEqual(settings["compute_mode"], "user_uid")
        self.assertEqual(settings["service_log_retention_days"], 15)
        self.assertIs(settings["gpu_occupancy_monitor"], False)
        self.assertEqual(settings["slurm_cpu_to_os_cpu"], {"0": [0, 1]})
        self.assertEqual(settings["slurm_gpu_to_cuda_device"], {})
        result = self._run_executor(config.replace("service_log_retention_days = 15", "service_log_retention_days = 9"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(tomllib.loads(runtime.read_text())["service_log_retention_days"], 15)


if __name__ == "__main__":
    unittest.main()
