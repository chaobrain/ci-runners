"""Exercise the unified deployment entry without connecting to a cluster."""
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
import unittest
from unittest.mock import Mock, patch

from deploy import REPO, prepare_core, prepare_executor

sys.path.insert(0, str(REPO / "ComputeResource_V4/submitter/test"))
from permission_test_support import PermissionFixture, TLSFixture, compute_policy


class DeploymentTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.config = self.root / "config"
        (self.config / "nodes").mkdir(parents=True)
        for name in ("controller", "inventory", "runner"):
            shutil.copy2(REPO / f"templates/controller/{name}.toml.example", self.config / f"{name}.toml")
        shutil.copy2(REPO / "templates/executor/executor.toml.example", self.config / "nodes/node-a.toml")

    def run_deploy(self, *args, env=None, check=True):
        return subprocess.run([sys.executable, str(REPO / "deployment/deploy.py"), *map(str, args)],
                              check=check, capture_output=True, text=True, env=env)

    def test_legacy_credentials_are_not_exported_or_overwritten(self):
        config = self.config / "controller.toml"
        original = config.read_text()
        for old in ('[compute.users.example]\ntoken_sha256 = "fixture"\n', 'token = "fixture"\n'):
            with self.subTest(setting=old):
                config.write_text(old + original)
                bundle = self.root / "bundle"
                with self.assertRaises(ValueError):
                    prepare_core(bundle, self.config, self.root / "vendor", False)
                self.assertFalse((bundle / "controller.toml").exists())
                self.assertEqual(config.read_text(), old + original)

    def _config_fixture_vendor(self):
        vendor = self.root / "vendor"
        runner = vendor / "runner-template-2.338.2"
        (runner / "bin").mkdir(parents=True, exist_ok=True)
        for name in ("config.sh", "run.sh", "bin/Runner.Listener"):
            (runner / name).touch()
        (vendor / "slurm-26.11.0.tar.bz2").touch()
        return vendor

    def test_runner_combined_config_is_preserved_and_never_executed(self):
        vendor = self._config_fixture_vendor()
        controller = self.root / "controller"
        config = self.config / "runner.toml"
        marker = self.root / "config-executed"
        config.write_text(f'runner_root = "$(touch {marker})"\n' + config.read_text().replace("# ", ""))
        args = ("core", "--root", controller, "--layout-only", "--config-dir", self.config,
                "--vendor-dir", vendor)
        self.run_deploy(*args)
        installed = controller / "gitrunner/runner.toml"
        original = config.read_bytes()
        self.assertEqual(installed.read_bytes(), original)
        self.assertEqual(installed.stat().st_mode & 0o777, 0o600)
        self.assertFalse((controller / "source/runner/runner.toml").exists())
        script = 'source "$1"; printf "%s\\n" "$runner_count" "$RUNNER_ROOT"'
        result = subprocess.run(["bash", "-ec", script, "bash", str(controller / "source/runner/common.sh")],
                                env={**os.environ, "CORE_ROOT": str(controller)}, text=True, capture_output=True, check=True)
        self.assertEqual(result.stdout.splitlines(), ["20", f"$(touch {marker})"])
        self.assertFalse(marker.exists())
        config.write_text("runner_count = 0\n")
        self.run_deploy(*args)
        self.assertEqual(installed.read_bytes(), original)

    def test_runner_and_proxy_config_errors_precede_installation(self):
        vendor = self._config_fixture_vendor()
        config = self.config / "runner.toml"
        valid = config.read_text()
        for content, error in (("if\n", "runner.toml"),
                               ("runner_count = 3\n", "runner_url"),
                               (valid + '\nrunner_name_prefix = "-invalid"\n', "runner_name_prefix"),
                               (valid.replace("runner_count = 20", "runner_count = 0"), "runner_count"),
                               (valid + "\n[proxy]\n", "invalid proxy setting"),
                               (valid + "\n[proxy]\nrunner_count = 2\n", "top level")):
            with self.subTest(error=error):
                config.write_text(content)
                controller = self.root / "controller"
                result = self.run_deploy("core", "--root", controller, "--layout-only",
                                         "--config-dir", self.config, "--vendor-dir", vendor, check=False)
                self.assertEqual(result.returncode, 1)
                self.assertIn(config.name, result.stderr)
                self.assertIn(error, result.stderr)
                self.assertFalse(controller.exists())

    def test_config_examples_do_not_activate_optional_services(self):
        vendor = self._config_fixture_vendor()
        for template in (REPO / "templates").glob("*/*.example"):
            shutil.copy2(template, self.config / template.name)
        # These actual files are owned by their own services, not the core installer.
        (self.config / "users.json").write_text("{}\n")
        (self.config / ".netrc").write_text("private-fixture\n")
        (self.config / "permissions.json").write_text("{}\n")
        (self.config / "compute_client.toml").write_text('token = "private-fixture"\n')
        (self.config / "compute_submitter.toml").write_text('token = "legacy-fixture"\n')
        (self.config / "runner.toml").unlink()
        (self.config / "runner.conf").write_text("RUNNER_COUNT=3\n")
        (self.config / "compute_server.toml").write_text("obsolete = true\n")
        controller = self.root / "controller"
        self.run_deploy("core", "--root", controller, "--layout-only",
                        "--config-dir", self.config, "--vendor-dir", vendor)
        installed = controller / "runner/submitter/controller.toml"
        self.assertNotIn("compute", tomllib.loads(installed.read_text()))
        for path in ("runner/submitter/compute_server.toml", "runner/submitter/compute_submitter.toml",
                     "source/compute_submitter.toml", "runner/submitter/slurm.toml",
                     "gitrunner/runner.toml", "gitrunner/runner.conf", "gitrunner/proxy.toml", "source/permissions.json",
                     "source/compute_client.toml", "source/users.json", "source/.netrc", "runner/submitter/users.json",
                     "runner/submitter/.netrc", "runner/submitter/permissions.json", "runner/submitter/compute_client.toml"):
            self.assertFalse((controller / path).exists())

    def test_installed_pool_config_takes_precedence_over_unused_source(self):
        vendor = self._config_fixture_vendor()
        source = self.config / "slurm.toml"
        shutil.copy2(REPO / "templates/controller/slurm.toml.example", source)
        controller = self.root / "controller"
        args = ("core", "--root", controller, "--layout-only", "--config-dir", self.config,
                "--vendor-dir", vendor)
        self.run_deploy(*args)
        installed = controller / "runner/submitter/slurm.toml"
        original = installed.read_bytes()
        source.write_text("[invalid\n")
        self.run_deploy(*args)
        self.assertEqual(installed.read_bytes(), original)

    def test_executor_accepts_new_node_name_and_preserves_runtime_state(self):
        node = "new-device"
        settings = (self.config / "nodes/node-a.toml").read_text().replace('"node-a"', f'"{node}"')
        (self.config / f"nodes/{node}.toml").write_text(settings.replace('"user_uid"', '"shared_direct"'))
        root = self.root / "executor with spaces"
        self.run_deploy("executor", "--node", node, "--root", root, "--python", sys.executable,
                        "--config-dir", self.config)
        target = root / "executor"
        config = tomllib.loads((target / "executor.toml").read_text())
        self.assertEqual(config["executor_name"], node)
        self.assertEqual(config["compute_mode"], "shared_direct")
        self.assertEqual(config["executor_root_dir"], str(root))
        self.assertEqual(config["slurm_cpu_to_os_cpu"], {"0": 0, "1": 1})
        for name in ("executor.py", "job_worker.py", "compute_launcher.py", "shared_direct.py",
                     "ci_pytest_progress.py", "gpu_occupancy.py"):
            self.assertEqual((target / name).read_bytes(), (REPO / "ComputeResource_V4/executor/local" / name).read_bytes())
        controller_lock = root / "pip.lock"
        controller_lock_inode = controller_lock.stat().st_ino
        controller_lock.write_text("preserve control lock\n")
        self.assertFalse((root / "ci_task/envs").exists())
        (target / "pip.env").write_text("# local settings\n")
        (root / "ci_task/state").touch()
        environments = [root / "ci_task/envs/braincell", root / "ci_task/envs/workflow-one"]
        for environment in environments:
            (environment / ".venv").mkdir(parents=True)
            (environment / "pip.lock").touch()
            (environment / ".venv-ready").touch()
        self.run_deploy("executor", "--node", node, "--root", root, "--python", sys.executable,
                        "--config-dir", self.config)
        self.assertEqual((target / "pip.env").read_text(), "# local settings\n")
        self.assertEqual(tomllib.loads((target / "executor.toml").read_text())["compute_mode"], "shared_direct")
        self.assertTrue((root / "ci_task/state").is_file())
        self.assertEqual(controller_lock.stat().st_ino, controller_lock_inode)
        self.assertEqual(controller_lock.read_text(), "preserve control lock\n")
        for environment in environments:
            self.assertTrue((environment / ".venv").is_dir())
            self.assertTrue((environment / "pip.lock").is_file())
            self.assertTrue((environment / ".venv-ready").is_file())

    def test_executor_deploys_gpu_exemption_rules_and_preserves_local_copy(self):
        root = self.root / "executor"
        source = self.config / "gpu-occupancy-exemptions.json"
        target = root / "executor" / source.name
        args = ("executor", "--node", "node-a", "--root", root, "--python", sys.executable,
                "--config-dir", self.config)
        source.write_text('{"ignored_process_types":["C"]}\n')
        result = self.run_deploy(*args, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn(source.name, result.stderr)
        self.assertFalse(root.exists())

        shutil.copy2(REPO / "templates/executor/gpu-occupancy-exemptions.json.example", source)
        rules = json.loads(source.read_text())
        self.run_deploy(*args)
        self.assertEqual(json.loads(target.read_text()), rules)
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        source.unlink()
        self.run_deploy(*args)
        self.assertEqual(json.loads(target.read_text()), rules)
        rules["process_exemptions"].clear()
        source.write_text(json.dumps(rules))
        self.run_deploy(*args)
        self.assertEqual(json.loads(target.read_text()), rules)

    def test_native_executor_installs_separately_without_controller_credentials(self):
        root = self.root / "slurm executor"
        (self.config / "slurm.toml").write_text(
            '[pools.example]\nssh_target="user@slurm.example.invalid"\n'
            f'executor_root={json.dumps(str(root))}\nbase_python_path={json.dumps(sys.executable)}\n'
            '[pools.example.compute_accounts]\nfixture_user="fixture-account"\n'
            '[pools.example.partitions.cpu]\ncpus=36\nmemory_mib=409600\ngpus=0\nci=true\n'
        )
        self.run_deploy("slurm-executor", "--pool", "example", "--config-dir", self.config)
        target = root / "executor"
        runtime = tomllib.loads((target / "executor.toml").read_text())
        self.assertEqual(runtime["pool"], "example")
        self.assertEqual(runtime["executor_root"], str(root))
        self.assertEqual(runtime["partitions"]["cpu"]["cpus"], 36)
        self.assertEqual(runtime["compute_accounts"], {"fixture_user": "fixture-account"})
        self.assertNotIn("ssh_target", runtime)
        self.assertFalse((target / "executor.py").exists())
        for name in ("slurm_executor.py", "batch_job.sh", "archive_transfer.py", "ci_pytest_progress.py",
                     "slurm_gpu_quota.py"):
            self.assertTrue((target / name).is_file())
        result = subprocess.run([str(target / "run.sh"), "--help"],
                                check=True, capture_output=True, text=True)
        self.assertIn("rpc", result.stdout)
        state = root / "saved-result"
        state.write_text("preserve\n")
        self.run_deploy("slurm-executor", "--pool", "example", "--config-dir", self.config)
        self.assertEqual(state.read_text(), "preserve\n")

    def test_gpu_occupancy_monitor_deployment_overrides_and_persists_per_node(self):
        root = self.root / "executor"
        args = ("executor", "--node", "node-a", "--root", root, "--python", sys.executable,
                "--config-dir", self.config)
        config_path = root / "executor/executor.toml"
        env = {key: value for key, value in os.environ.items() if key != "CI_GPU_OCCUPANCY_MONITOR"}

        def assert_monitor_setting(enabled):
            with config_path.open("rb") as stream:
                self.assertIs(tomllib.load(stream)["gpu_occupancy_monitor"], enabled)

        self.run_deploy(*args, env=env)
        assert_monitor_setting(True)
        self.run_deploy(*args, env={**env, "CI_GPU_OCCUPANCY_MONITOR": "0"})
        assert_monitor_setting(False)
        self.run_deploy(*args, env=env)
        assert_monitor_setting(False)

        # An opt-out on one node must not become the default on a new node.
        other_root = self.root / "other-executor"
        node_template = (self.config / "nodes/node-a.toml").read_text()
        (self.config / "nodes/node-b.toml").write_text(node_template.replace('"node-a"', '"node-b"'))
        self.run_deploy("executor", "--node", "node-b", "--root", other_root, "--python", sys.executable,
                        "--config-dir", self.config, env=env)
        with (other_root / "executor/executor.toml").open("rb") as stream:
            self.assertIs(tomllib.load(stream)["gpu_occupancy_monitor"], True)
        assert_monitor_setting(False)
        self.run_deploy(*args, env={**env, "CI_GPU_OCCUPANCY_MONITOR": "1"})
        assert_monitor_setting(True)

    def test_gpu_occupancy_monitor_invalid_override_is_rejected_before_installation(self):
        root = self.root / "executor"
        args = ("executor", "--node", "node-a", "--root", root, "--python", sys.executable,
                "--config-dir", self.config)
        for value in ("", "false", "true", "2", " 0"):
            with self.subTest(value=value):
                result = self.run_deploy(*args, env={**os.environ, "CI_GPU_OCCUPANCY_MONITOR": value}, check=False)
                self.assertEqual(result.returncode, 1)
                self.assertIn("CI_GPU_OCCUPANCY_MONITOR must be 0 or 1", result.stderr)
                self.assertFalse(root.exists())

    def test_gpu_occupancy_monitor_invalid_saved_setting_is_rejected_before_installation(self):
        root = self.root / "executor"
        config_path = root / "executor/executor.toml"
        config_path.parent.mkdir(parents=True)
        config_path.write_text('executor_name = "node-a"\ngpu_occupancy_monitor = 0\n')
        original_config = config_path.read_bytes()
        env = {key: value for key, value in os.environ.items() if key != "CI_GPU_OCCUPANCY_MONITOR"}
        result = self.run_deploy("executor", "--node", "node-a", "--root", root, "--python", sys.executable,
                                 "--config-dir", self.config, env=env, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn("gpu_occupancy_monitor must be a boolean", result.stderr)
        self.assertEqual(config_path.read_bytes(), original_config)
        self.assertFalse((root / "source").exists())
        self.assertFalse((root / "ci_task").exists())

    def test_executor_rejects_missing_gpu_monitor_before_installation(self):
        bundle = self.root / "bundle"
        prepare_executor(bundle, self.config, "node-a")
        (bundle / "gpu_occupancy.py").unlink()
        root = self.root / "executor"
        result = subprocess.run([sys.executable, str(bundle / "deploy.py"), "--node", "node-a",
                                 "--root", str(root), "--python", sys.executable],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("Missing executor bundle file: gpu_occupancy.py", result.stderr)
        self.assertFalse(root.exists())

    def assert_installed_entries(self, target):
        source = REPO / "ComputeResource_V4/submitter"
        for name in ("scheduler.py", "controller.py", "permission_client.py"):
            self.assertEqual((target / name).read_bytes(), (source / name).read_bytes())
        for role in ("ci", "compute"):
            for module in ("__init__", "server", "admission", "submitter", "report"):
                name = Path(role) / f"{module}.py"
                self.assertEqual((target / name).read_bytes(), (source / name).read_bytes())
        for old in ("submitter.py", "compute_submitter.py", "ci_server.py", "compute_server.py",
                    "workflow_report.py", "ci_workflow_report.py", "compute_admission.py"):
            self.assertFalse((target / old).exists(), old)
        self.assertEqual((target / "allocation_ledger.py").read_bytes(),
                         (REPO / "ComputeResource_V4/persistent_logs/allocation_ledger.py").read_bytes())
        self.assertEqual((target / "service_logs.py").read_bytes(), (REPO / "ComputeResource_V4/executor/local/service_logs.py").read_bytes())
        for name in ("submission_protocol.py", "compute_queries.py", "node_admin.py", "node_inventory.py"):
            self.assertEqual((target / name).read_bytes(), (REPO / "ComputeResource_V4/protocol" / name).read_bytes())
        self.assertEqual((target / "compute_client.py").read_bytes(),
                         (REPO / "ComputeResource_V4/compute_client/compute_client.py").read_bytes())
        result = subprocess.run([sys.executable, "-E", str(target / "ci_client.py"), "--help"],
                                cwd=self.root, check=True, capture_output=True, text=True)
        self.assertIn("{status,submit}", result.stdout)
        result = subprocess.run([sys.executable, "-E", str(target / "compute_client.py"), "submit", "--help"],
                                cwd=self.root, check=True, capture_output=True, text=True)
        self.assertIn("--output-format {jsonl}", result.stdout)

    def test_role_layout_installs_independently_and_preserves_user_workspace(self):
        layout = self.root / "layout"
        self.run_deploy("layout", "--root", layout)
        self.assertEqual(sorted(p.name for p in layout.iterdir() if p.is_dir()), ["server", "user"])
        self.assertEqual(sorted(p.name for p in (layout / "server").iterdir()),
                         ["controller", "executor", "permission_server"])
        self.assertEqual(sorted(p.name for p in (layout / "user").iterdir()), ["local_server", "workspace"])
        controller = layout / "server/controller"
        node = layout / "server/executor"
        local = layout / "user/local_server"
        workspace = layout / "user/workspace"
        self.assertEqual({p.name for p in local.glob("*.py")}, {"compute_submitter.py", "submission_protocol.py"})
        for role, folder in (("controller", controller), ("executor", node), ("client", local),
                             ("permission_server", layout / "server/permission_server")):
            with self.subTest(role=role):
                templates = REPO / "templates" / role
                self.assertEqual({path.name for path in folder.rglob("*.example")},
                                 {path.name for path in templates.glob("*.example")})
                for path in folder.rglob("*.example"):
                    self.assertEqual(path.read_bytes(), (templates / path.name).read_bytes())
                    self.assertFalse(path.with_suffix("").exists())
        self.assertEqual((controller / "SLURM/node_inventory.py").read_bytes(),
                         (REPO / "ComputeResource_V4/protocol/node_inventory.py").read_bytes())
        self.assertEqual((local / "submission_protocol.py").read_bytes(),
                         (controller / "submission_protocol.py").read_bytes())
        self.assertEqual((local / "compute_submitter.py").read_bytes(),
                         (REPO / "ComputeResource_V4/compute_client/compute_client.py").read_bytes())
        scripts = {"submit_gpu_task_a.sh", "query_info_queue.sh", "cancel_task.sh"}
        self.assertEqual({p.relative_to(workspace).as_posix() for p in workspace.rglob("*") if p.is_file()}, {
            "README.md", "submit.py", "submit_slurm.py", "query_queue.py", "cancel_task.py",
            "workspace_submit.py", "generate_inputs.py", "task_support.py", "tests/test_demo.py",
            "GPU_task_A/run.py", "GPU_task_B/run.py", "CPU_task_C/run.py", "GPU_task_D/run.py",
            "CPU_task_E_Slurm/run.py", *scripts,
        })
        for script in scripts:
            self.assertTrue((workspace / script).stat().st_mode & 0o100, script)
        (workspace / "submit.py").write_text("# customized\n")
        (workspace / "CPU_task_E_Slurm/run.py").unlink()
        (local / "compute_client.toml").write_text('socket_path = "/example/user.sock"\n')
        (local / "local_server.py").write_text("# obsolete relay\n")
        shutil.copy2(self.config / "controller.toml", controller)
        shutil.copy2(self.config / "inventory.toml", controller / "SLURM")
        (controller / "compute_submitter.py").touch()
        shutil.copy2(self.config / "nodes/node-a.toml", node / "nodes")
        self.run_deploy("layout", "--root", layout)
        self.assertFalse((controller / "compute_submitter.py").exists())
        self.assertFalse((local / "local_server.py").exists())
        self.assertEqual((workspace / "submit.py").read_text(), "# customized\n")
        self.assertFalse((workspace / "CPU_task_E_Slurm/run.py").exists())
        self.assertEqual((local / "compute_client.toml").read_text(), 'socket_path = "/example/user.sock"\n')
        for source, args in [(controller, ["--root", str(self.root / "core"), "--layout-only"]),
                             (node, ["--root", str(self.root / "node"), "--node", "node-a"])]:
            subprocess.run([sys.executable, "-E", str(source / "deploy.py"), *args, "--python", sys.executable],
                           cwd=self.root, check=True, capture_output=True, text=True)
        target = self.root / "core/runner/submitter"
        self.assert_installed_entries(target)
        self.assertIn(str(target / "controller.py"), (target / "run-submitter.sh").read_text())
        self.assertTrue((self.root / "node/executor/run.sh").is_file())
        guide = (REPO / "docs/ci-consumer-migration.md").read_bytes()
        for docs in (controller / "docs", self.root / "core/source/docs"):
            self.assertEqual((docs / "ci-consumer-migration.md").read_bytes(), guide)
        check_coverage_import = (
            "import os, sys\n"
            "from pathlib import Path\n"
            "client = Path(os.environ['CI_SUBMITTER_PATH']).resolve(strict=True)\n"
            "sys.path.insert(0, str(client.parent))\n"
            "from ci.report import combine_coverage\n"
            "assert combine_coverage.__module__ == 'ci.report'\n"
            "assert 'scheduler' not in sys.modules"
        )
        subprocess.run([sys.executable, "-I", "-c", check_coverage_import], cwd=workspace,
                       env={**os.environ, "CI_SUBMITTER_PATH": str(target / "ci_client.py")}, check=True)

    def test_map_only_requires_no_vendor_and_preserves_existing_configuration(self):
        root = self.root / "core"
        target = root / "runner/submitter"
        target.mkdir(parents=True)
        tls = TLSFixture(self.root)
        compute = (self.config / "controller.toml").read_text() + tls.server_config()
        (target / "controller.toml").write_text(compute)
        (target / "submitter.py").touch()
        (target / "workflow_report.py").touch()
        self.run_deploy("core", "--root", root, "--map-store-only",
                        "--config-dir", self.root / "missing-config", "--vendor-dir", self.root / "missing-vendor")
        self.assertEqual((target / "controller.toml").read_text(), compute)
        self.assertTrue((root / "persistent/test_maps").is_dir())
        self.assertFalse((root / "slurm").exists())
        self.assert_installed_entries(target)
        for name in ("ci_client.py", "test_map_store.py", "ci_slurm_output.py"):
            self.assertEqual((target / name).read_bytes(), (REPO / "ComputeResource_V4/ci_client" / name).read_bytes())
        self.assertEqual((target / "ci_pytest_progress.py").read_bytes(),
                         (REPO / "ComputeResource_V4/executor/local/ci_pytest_progress.py").read_bytes())
        self.assertFalse((target / "gpu_occupancy.py").exists())

    def test_map_only_rejects_unmigrated_compute_config_before_replacing_programs(self):
        root = self.root / "core"
        target = root / "runner/submitter"
        target.mkdir(parents=True)
        compute = '[compute]\nsocket_path = "/example/compute.sock"\n'
        (target / "controller.toml").write_text(compute)
        program = target / "controller.py"
        program.write_text("# current controller\n")
        result = self.run_deploy("core", "--root", root, "--map-store-only",
                                 "--config-dir", self.root / "missing-config",
                                 "--vendor-dir", self.root / "missing-vendor", check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn("obsolete compute socket", result.stderr)
        self.assertEqual(program.read_text(), "# current controller\n")
        self.assertEqual((target / "controller.toml").read_text(), compute)
        self.assertFalse((root / "persistent").exists())

    def test_core_assembly_contains_only_selected_configuration_and_fresh_vendor(self):
        vendor = self.root / "vendor"
        runner = vendor / "runner-template-2.338.2"
        (runner / "bin").mkdir(parents=True)
        for name in ("config.sh", "run.sh", "bin/Runner.Listener"):
            (runner / name).touch()
        (runner / "link").symlink_to("run.sh")
        (vendor / "slurm-26.11.0.tar.bz2").touch()
        (self.config / "token.txt").write_text("not for installation")
        tls = TLSFixture(self.config)
        compute = self.config / "controller.toml"
        compute.write_text(compute.read_text() + tls.server_config() + '[compute.users.example]\naccount = "fixture"\n')
        bundle = self.root / "bundle"
        prepare_core(bundle, self.config, vendor, False)
        controller = self.root / "controller"
        subprocess.run([sys.executable, str(bundle / "deploy.py"), "--root", str(controller), "--layout-only"],
                       cwd=self.root, check=True, capture_output=True, text=True)
        target = controller / "runner/submitter"
        self.assert_installed_entries(target)
        self.assertEqual((target / "controller.toml.example").read_bytes(),
                         (REPO / "templates/controller/controller.toml.example").read_bytes())
        installed = target / "controller.toml"
        effective = tomllib.loads(installed.read_text())
        self.assertEqual(effective["compute"], tomllib.loads(compute.read_text())["compute"])
        self.assertEqual(installed.stat().st_mode & 0o777, 0o600)
        self.assertFalse((target / "compute_server.toml").exists())
        existing = installed.read_text().split("\n[compute.users.example]")[0] + "\n"
        installed.write_text(existing)
        subprocess.run([sys.executable, str(bundle / "deploy.py"), "--root", str(controller), "--layout-only"],
                       cwd=self.root, check=True, capture_output=True, text=True)
        self.assertEqual(installed.read_text(), existing)
        self.assertEqual((bundle / "controller.toml").read_bytes(), compute.read_bytes())
        self.assertEqual((bundle / "SLURM/inventory.toml").read_bytes(), (self.config / "inventory.toml").read_bytes())
        self.assertFalse((bundle / "token.txt").exists())
        self.assertFalse((bundle / tls.key_file.parent.name).exists())
        self.assertFalse((controller / "source" / tls.key_file.parent.name).exists())
        self.assertFalse((bundle / "gpu_occupancy.py").exists())
        self.assertTrue((bundle / runner.name / "link").is_symlink())
        self.assertTrue((bundle / "runner/runner.toml.example").is_file())
        self.assertEqual((bundle / "runner/mask-job-paths.sh").read_bytes(),
                         (REPO / "runner/mask-job-paths.sh").read_bytes())
        (runner / ".credentials").touch()
        with self.assertRaisesRegex(ValueError, "not clean"):
            prepare_core(self.root / "dirty-bundle", self.config, vendor, False)

    def test_installed_daemon_admits_clients_through_separate_ci_socket_and_compute_tls(self):
        core = self.root / "core"
        target = core / "runner/submitter"
        layout = self.root / "distribution"
        self.run_deploy("layout", "--root", layout)
        controller = layout / "server/controller"
        settings = (self.config / "controller.toml").read_text()
        shutil.copy2(self.config / "inventory.toml", controller / "SLURM")
        token = secrets.token_hex(32)
        permissions = PermissionFixture({token: compute_policy("example", ["node-a"], task_limit=1)})
        self.addCleanup(permissions.close)
        tls = TLSFixture(self.root)
        client_config = self.root / "compute_client.toml"
        tls.client_write(client_config, login="example", password=token)
        (controller / "controller.toml").write_text(
            "poll_interval = 0.02\n" + settings + tls.server_config() + f'permission_server_url = "{permissions.url}"\n'
        )
        subprocess.run([sys.executable, "-E", str(controller / "deploy.py"), "--root", str(core),
                        "--layout-only", "--python", sys.executable], cwd=self.root, check=True, capture_output=True)
        slurm_bin = core / "slurm/bin"
        slurm_bin.mkdir(exist_ok=True)
        (slurm_bin / "scontrol").write_text(
            "#!/bin/sh\ncase \"$2\" in\n"
            "nodes) echo 'NodeName=node-a Gres=(null) AvailableFeatures=ci_general ActiveFeatures=ci_general "
            "State=IDLE+EXTERNAL Partitions=cpu,gpu CPUAlloc=0 CPUTot=16 CPUEfctv=16 RealMemory=16384 AllocMem=0 MemSpecLimit=0';;\n"
            "partitions) echo 'PartitionName=cpu State=UP Nodes=node-a PriorityTier=1 Exclusive=NO MaxTime=UNLIMITED';;\n"
            "esac\n"
        )
        (slurm_bin / "sbatch").write_text("#!/bin/sh\necho 'fixture rejected job' >&2\nexit 1\n")
        # A failed sbatch may have lost its reply. This cluster accepted no job.
        (slurm_bin / "squeue").write_text("#!/bin/sh\nexit 0\n")
        for binary in slurm_bin.iterdir():
            binary.chmod(0o755)
        project = self.root / "project"
        project.mkdir()
        task = {"command": ["true"], "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 1}}
        compute_plan = {"workflow_context": {"source": {"root": str(project)},
                                            "environment": {"python_path": sys.executable}}, "task_list": [task]}
        ci_plan = {"ci_workflow_context": {"ci_checkout_dir": str(project), "repository_name": "repo",
                                          "workflow_name": "build", "workflow_started_at": "20261127-120000"},
                   "ci_task_list": [dict(task, task_id="ci-shard")]}
        runner = self.root / "ci-client-only"
        runner.mkdir()
        for name in ("ci_client.py", "ci_slurm_output.py", "test_map_store.py", "ci_pytest_progress.py", "submission_protocol.py"):
            shutil.copy2(target / name, runner / name)
        (runner / "controller.toml").write_text(f'core_root = {json.dumps(str(core))}\n')
        with subprocess.Popen([sys.executable, "-E", str(target / "controller.py")],
                              cwd=project, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True) as daemon:
            try:
                deadline = time.monotonic() + 5
                while True:
                    if daemon.poll() is not None:
                        self.fail(daemon.stderr.read())
                    if time.monotonic() >= deadline:
                        self.fail("installed daemon did not open both entry points")
                    if (target / "submitter.sock").is_socket():
                        try:
                            with socket.create_connection(("127.0.0.1", tls.port), timeout=.2) as connection:
                                with tls.client_context().wrap_socket(connection, server_hostname="127.0.0.1"):
                                    break
                        except OSError:
                            pass
                    time.sleep(.02)
                self.assertFalse((target / "compute_submitter.sock").exists())
                for program, plan in ((target / "compute_client.py", compute_plan), (target / "ci_client.py", ci_plan),
                                      (runner / "ci_client.py", ci_plan)):
                    env = {k: v for k, v in os.environ.items() if not k.startswith(("COMPUTE_CLIENT_", "GITHUB_"))}
                    if program.name == "compute_client.py":
                        env["HOME"] = str(self.root)
                        env["COMPUTE_CLIENT_CONFIG"] = str(client_config)
                    result = subprocess.run([sys.executable, "-E", str(program), "submit"], input=json.dumps(plan),
                                            cwd=project, env=env, text=True, capture_output=True, timeout=8)
                    messages = list(map(json.loads, result.stdout.splitlines()))
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertTrue(any("fixture rejected job" in error for error in messages[-1]["errors"]))
                    journal = Path(messages[0]["report_dir"]) / "scheduler.jsonl"
                    registration = json.loads(journal.read_text().splitlines()[0])
                    if program.name == "compute_client.py":
                        self.assertTrue(messages[0]["accepted"])
                        self.assertEqual((registration["source"], registration["task_ids"]), ("compute", ["task-0"]))
                    else:
                        self.assertEqual(messages[0]["type"], "submitted")
                        self.assertEqual((registration["source"], registration["task_ids"]), ("ci", ["ci-shard"]))
                self.assertEqual(permissions.requests, [{"type": "query_execution_permission", "login": "example", "password": token}])
            finally:
                daemon.terminate()
                daemon.wait(timeout=5)

    def test_executor_name_comes_from_filename(self):
        config = self.config / "nodes/other.toml"
        config.write_text('executor_name = "node-a"\n' + (self.config / "nodes/node-a.toml").read_text())
        with self.assertRaisesRegex(ValueError, "remove executor_name"):
            prepare_executor(self.root / "bundle", self.config, "other")

    def test_proxy_uses_shared_runner_settings(self):
        config = self.config / "runner.toml"
        command = [sys.executable, str(REPO / "runner/configure-proxy.py"), "--config", str(config)]
        disabled = subprocess.run(command, capture_output=True, text=True)
        self.assertNotEqual(disabled.returncode, 0)
        self.assertIn("configure [proxy]", disabled.stderr)
        config.write_text('runner_name_prefix = "test"\n' + config.read_text().replace("# ", ""))
        spec = importlib.util.spec_from_file_location("runner_config", REPO / "runner/runner_config.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        settings = module.Runner_Load(config)
        self.assertEqual(settings["proxy"]["upstream_host"], "proxy.example.invalid")
        self.assertEqual(settings["runner_count"], 20)
        self.assertEqual(settings["runner_name_prefix"], "test")

    def test_slurm_bootstrap_initializes_only_new_nodes_with_general_feature(self):
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        node = {"sockets": 1, "cores_per_socket": 8, "threads_per_core": 2, "memory_mb": 4096}
        self.assertIn("Features=ci_general", module.node_arguments("new-device", node))
        self.assertIn("Features=alpha,ci_general", module.node_arguments(
            "new-device", {**node, "features": ["alpha", "ci_general"]}))
        inventory = {"nodes": {"node-a": node, "node-b": {**node, "features": ["alpha"]}},
                     "partitions": {}, "default_time": "04:00:00", "max_time": "1-00:00:00"}
        deployment = module.SlurmDeployment(self.root / "slurm", 16817, inventory)
        # Existing node-a has an active filter; bootstrap must not reset it
        # while the submitter still owns the workflow token.
        deployment.scontrol = Mock(side_effect=["NodeName=node-a AvailableFeatures=alpha ActiveFeatures=alpha\n",
                                               "", ""])
        deployment.bootstrap_nodes_and_partitions()
        self.assertEqual([call.args[:2] for call in deployment.scontrol.call_args_list],
                         [("show", "nodes"), ("create", "NodeName=node-b"), ("show", "partitions")])
        self.assertIn("Features=alpha,ci_general", deployment.scontrol.call_args_list[1].args)

    def test_bootstrap_does_not_enroll_interrupted_capacity_node(self):
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        node = {"sockets": 1, "cores_per_socket": 4, "threads_per_core": 1, "memory_mb": 4096}
        inventory = {"nodes": {"node-a": node, "node-b": node},
                     "partitions": {"test": {"nodes": ["node-a", "node-b"]}},
                     "default_time": "00:10:00", "max_time": "01:00:00"}
        state = self.root / "node_admin.json"
        state.write_text(json.dumps({"nodes": {"node-a": {}}, "gpus": {},
                                    "capacity": {"node-a": {"transaction": {"fixture": True}}}}))
        deployment = module.SlurmDeployment(self.root / "slurm", 16817, inventory, state)
        deployment.scontrol = Mock(side_effect=["NodeName=node-b State=IDLE+EXTERNAL\n",
                                                 "PartitionName=test Nodes=node-b\n", ""])
        deployment.bootstrap_nodes_and_partitions()
        self.assertEqual([call.args[:2] for call in deployment.scontrol.call_args_list],
                         [("show", "nodes"), ("show", "partitions"), ("update", "PartitionName=test")])
        self.assertIn("Nodes=node-b", deployment.scontrol.call_args_list[-1].args)

    def _inventory_enable_pool(self):
        path = self.config / "inventory.toml"
        base, pool = path.read_text().split("# [partitions.pool]")
        path.write_text(base + "[partitions.pool]" + pool.replace("# ", ""))

    def test_slurm_partition_priority_and_exclusivity(self):
        self._inventory_enable_pool()
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        inventory = module.load_inventory(self.config / "inventory.toml")
        pool = module.partition_arguments("pool", inventory["partitions"]["pool"], inventory)
        self.assertIn("PriorityTier=2", pool)
        self.assertIn("Exclusive=NODE", pool)
        ordinary = module.partition_arguments("cpu", inventory["partitions"]["cpu"], inventory)
        self.assertNotIn("PriorityTier=2", ordinary)
        self.assertNotIn("Exclusive=NODE", ordinary)
        path = self.config / "inventory.toml"
        original = path.read_text()
        for old, invalid, message in (("priority_tier = 2", "priority_tier = true", "priority_tier"),
                                      ('exclusive = "NODE"', 'exclusive = "anything"', "exclusive")):
            path.write_text(original.replace(old, invalid))
            with self.assertRaisesRegex(ValueError, message):
                module.load_inventory(path)

    def test_future_reservation_requires_high_priority_and_node_exclusivity(self):
        self._inventory_enable_pool()
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        inventory = module.load_inventory(self.config / "inventory.toml")
        cases = (
            ("cpu", inventory["partitions"]["cpu"], 0),
            ("gpu", inventory["partitions"]["gpu"], 0),
            ("full-cpu", {"nodes": ["node-a"], "max_cpus_per_node": 2}, 0),
            ("priority-only", {"nodes": ["node-a"], "priority_tier": 2}, 0),
            ("nonexclusive", {"nodes": ["node-a"], "priority_tier": 2, "exclusive": "NO"}, 0),
            ("exclusive-only", {"nodes": ["node-a"], "exclusive": "NODE"}, 0),
            ("ordinary-exclusive", {"nodes": ["node-a"], "priority_tier": 1, "exclusive": "NODE"}, 0),
            ("pool", inventory["partitions"]["pool"], 1),
            ("higher-tier-pool", {"nodes": ["node-a"], "priority_tier": 3, "exclusive": "NODE"}, 1),
        )
        for name, partition, expected in cases:
            with self.subTest(name=name):
                args = module.partition_arguments(name, partition, inventory)
                self.assertEqual([arg for arg in args if arg.startswith("PriorityJobFactor=")],
                                 [f"PriorityJobFactor={expected}"])

    def test_generated_slurm_conf_reserves_only_high_job_priority(self):
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        inventory = module.load_inventory(self.config / "inventory.toml")
        deployment = module.SlurmDeployment(self.root / "slurm", 16817, inventory)
        with patch.object(module.socket, "gethostname", return_value="test-controller"), \
                patch.object(module.socket, "gethostbyname", return_value="127.0.0.1"):
            deployment.configure()
        conf = dict(line.split("=", 1) for line in deployment.config_path.read_text().splitlines() if line)
        self.assertEqual(conf["PriorityType"], "priority/multifactor")
        self.assertEqual(conf["PriorityWeightAge"], "1000")
        self.assertEqual(conf["PriorityWeightPartition"], "10000")
        self.assertEqual(conf["SchedulerType"], "sched/backfill")
        self.assertEqual(conf["SchedulerParameters"].split(","), [
            "bf_continue", "bf_window=4320", "bf_resolution=300", "bf_min_prio_reserve=5000",
        ])
        self.assertEqual(conf["SelectType"], "select/cons_tres")
        self.assertEqual(conf["SelectTypeParameters"], "CR_Core_Memory")
        self.assertEqual(conf["PreemptType"], "preempt/none")
        self.assertEqual(conf["AccountingStorageType"], "accounting_storage/none")

    def test_private_slurm_config_enforces_accounting_limits_and_tracks_typed_gpus(self):
        vendor = self._config_fixture_vendor()
        controller = self.root / "controller"
        etc = controller / "slurm/etc"
        etc.mkdir(parents=True)
        settings = etc / "accounting.toml"
        settings.write_text('host = "accounting.example.invalid"\nport = 16819\n')
        args = ("core", "--root", controller, "--layout-only", "--config-dir", self.config,
                "--vendor-dir", vendor)
        self.run_deploy(*args)
        config_path = etc / "slurm.conf"
        original = config_path.read_text()
        config = dict(line.split("=", 1) for line in original.splitlines() if line)
        self.assertEqual(config["AccountingStorageType"], "accounting_storage/slurmdbd")
        self.assertEqual(config["AccountingStorageHost"], "accounting.example.invalid")
        self.assertEqual(config["AccountingStoragePort"], "16819")
        self.assertEqual(config["AccountingStorageEnforce"], "limits")
        self.assertEqual(config["AccountingStorageTRES"], "gres/gpu,gres/gpu:example-gpu")
        self.assertTrue((controller / "runner/submitter/slurm_gpu_quota.py").is_file())

        settings.unlink()
        refused = self.run_deploy(*args, check=False)
        self.assertEqual(refused.returncode, 1)
        self.assertIn("accounting.toml is required", refused.stderr)
        self.assertEqual(config_path.read_text(), original)

    def test_slurm_bootstrap_sets_reservation_factors_on_create_and_update(self):
        self._inventory_enable_pool()
        spec = importlib.util.spec_from_file_location("slurm_deploy", REPO / "SLURM/deploy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        inventory = module.load_inventory(self.config / "inventory.toml")
        deployment = module.SlurmDeployment(self.root / "slurm", 16817, inventory)
        deployment.scontrol = Mock(side_effect=[
            "NodeName=node-a AvailableFeatures=ci_general ActiveFeatures=ci_general\n",
            "PartitionName=cpu PriorityJobFactor=1\nPartitionName=pool PriorityJobFactor=0\n",
            "", "", "",
        ])
        deployment.bootstrap_nodes_and_partitions()
        calls = deployment.scontrol.call_args_list
        self.assertEqual([call.args[:2] for call in calls], [
            ("show", "nodes"), ("show", "partitions"),
            ("update", "PartitionName=cpu"), ("create", "PartitionName=gpu"),
            ("update", "PartitionName=pool"),
        ])
        self.assertIn("PriorityJobFactor=0", calls[2].args)
        self.assertIn("PriorityJobFactor=0", calls[3].args)
        self.assertIn("PriorityJobFactor=1", calls[4].args)


if __name__ == "__main__":
    unittest.main()
