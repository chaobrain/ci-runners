#!/usr/bin/env python3
"""Deploy a V3 controller or executor directly from the single source tree."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import errno
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib

REPO = Path(__file__).resolve().parents[1]
SUBMITTER = REPO / "ComputeResource_V4/submitter"
EXECUTOR = REPO / "ComputeResource_V4/executor/local"
NATIVE_EXECUTOR = REPO / "ComputeResource_V4/executor/slurm"
COMPUTE_CLIENT = REPO / "ComputeResource_V4/compute_client"
PROTOCOL = REPO / "ComputeResource_V4/protocol"
RUNNER_VERSION = "2.338.2"
SLURM_VERSION = "26.11.0"

sys.path.insert(0, str(SUBMITTER))
from permission_client import read_local_compute_config
from slurm_config import Pool_Load, Pool_RenderToml
if __package__:
    from .core import CONTROLLER_PROGRAMS, Runner_ValidateConfig, remove_retired_programs
else:
    from core import CONTROLLER_PROGRAMS, Runner_ValidateConfig, remove_retired_programs


def copy_files(source: Path, target: Path, names: tuple[str, ...]) -> None:
    for name in names:
        destination = target / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source / name, destination)


def copy_local_config(source: Path, target: Path, *, validate=None) -> None:
    """Install optional local settings without overwriting existing settings."""
    if target.exists() or not source.exists():
        return
    if not source.is_file():
        raise ValueError(f"{source}: expected a configuration file")
    with source.open("rb") as stream:
        data = stream.read()
    if validate is not None:
        try:
            validate(data)
        except ValueError as error:
            raise ValueError(f"{source}: {error}") from error
    try:
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)


def _config_prepare_runner(config: Path, target: Path, staging: Path) -> list[tuple[Path, Path]]:
    """Stage and validate new Runner settings before modifying the installation."""
    pending = []
    for name in ("runner.conf", "proxy.toml"):
        installed = target / name
        source = config / name
        # The standalone installer checks existing runtime settings itself.
        if installed.exists() or not source.exists():
            continue
        # Stage new settings outside the controller bundle. The installation
        # will use exactly the validated file, without including it in source/.
        staging.mkdir(mode=0o700, parents=True, exist_ok=True)
        checked = staging / name
        copy_local_config(source, checked)
        try:
            Runner_ValidateConfig(checked, REPO / "runner/configure-proxy.py")
        except (ValueError, OSError, KeyError) as error:
            raise ValueError(f"{source}: {error}") from error
        pending.append((checked, installed))
    return pending


def copy_controller_programs(bundle: Path) -> None:
    for role, names in CONTROLLER_PROGRAMS.items():
        copy_files(REPO / "ComputeResource_V4" / role, bundle, names)
    shutil.copy2(REPO / "deployment/core.py", bundle / "deploy.py")


def copy_controller_tools(bundle: Path) -> None:
    shutil.copy2(REPO / "deployment/core.md", bundle / "README.md")
    shutil.copy2(REPO / "templates/compute_submitter.toml.example", bundle)
    shutil.copy2(REPO / "templates/slurm.toml.example", bundle)
    copy_files(REPO / "SLURM", bundle / "SLURM", ("README.md", "SHA256SUMS", "build.sh", "deploy.py", "gpu_topology.py"))
    copy_files(PROTOCOL, bundle / "SLURM", ("node_inventory.py",))
    copy_files(REPO / "runner", bundle / "runner", (
        "README.md", "common.sh", "configure-python.sh", "configure-proxy.py", "register.sh", "run-instance.sh",
        "services.sh", "mask-job-paths.sh",
    ))
    shutil.copy2(REPO / "templates/runner.conf.example", bundle / "runner/runner.conf.example")
    shutil.copy2(REPO / "templates/proxy.toml.example", bundle / "runner/proxy.toml.example")
    copy_files(REPO / "docs", bundle / "docs", ("ci-runners_v3.md", "ci-consumer-migration.md", "design.md",
                                               "workflow-user-execution.md", "workflow-result-delivery.md"))


def prepare_core(bundle: Path, config: Path, vendor: Path, map_only: bool, *, runtime_root: Path | None = None) -> None:
    copy_controller_programs(bundle)
    copy_files(SUBMITTER / "test", bundle / "test", (
        "ci_server_test.py", "scheduler_test.py", "test_map_store_test.py", "ci_workflow_report_test.py",
        "permission_test_support.py", "permission_client_test.py", "compute_admission_test.py", "compute_queries_test.py",
        "compute_server_test.py", "local_server_test.py", "stage4_test.py", "node_inventory_test.py", "client_paths.py",
        "slurm_config_test.py",
    ))
    if map_only:
        return
    copy_controller_tools(bundle)
    shutil.copy2(config / "submitter.toml", bundle / "submitter.toml")
    copy_local_config(config / "compute_submitter.toml", bundle / "compute_submitter.toml",
                      validate=read_local_compute_config)
    pool_config = config / "slurm.toml"
    runtime_pool_config = runtime_root / "runner/submitter/slurm.toml" if runtime_root is not None else None
    if pool_config.exists() and (runtime_pool_config is None or not runtime_pool_config.is_file()):
        try:
            Pool_Load(pool_config)
        except (OSError, ValueError, TypeError, KeyError) as error:
            raise ValueError(f"{pool_config}: {error}") from error
        shutil.copy2(pool_config, bundle / "slurm.toml")
        (bundle / "slurm.toml").chmod(0o600)
    shutil.copy2(config / "inventory.toml", bundle / "SLURM/inventory.toml")
    shutil.copy2(vendor / f"slurm-{SLURM_VERSION}.tar.bz2", bundle / "SLURM")
    runner_template = vendor / f"runner-template-{RUNNER_VERSION}"
    for name in ("config.sh", "run.sh", "bin/Runner.Listener"):
        if not (runner_template / name).is_file():
            raise ValueError(f"missing official Runner template file: {runner_template / name}")
    for name in (".runner", ".credentials", ".credentials_rsaparams", ".service", ".env", ".path", "_work", "_diag"):
        if (runner_template / name).exists() or (runner_template / name).is_symlink():
            raise ValueError(f"Runner template is not clean: {name}")
    shutil.copytree(runner_template, bundle / runner_template.name, symlinks=True)


def copy_executor_programs(bundle: Path) -> None:
    copy_files(EXECUTOR, bundle, ("executor.py", "job_worker.py", "compute_launcher.py", "shared_direct.py",
                                  "ci_pytest_progress.py", "gpu_occupancy.py", "service_logs.py"))
    shutil.copy2(REPO / "deployment/executor.py", bundle / "deploy.py")
    shutil.copy2(REPO / "deployment/executor.md", bundle / "README.md")


def prepare_executor(bundle: Path, config: Path, node: str) -> None:
    if not node or node in {".", ".."} or Path(node).name != node:
        raise ValueError("invalid node name")
    node_file = config / "nodes" / f"{node}.toml"
    try:
        with node_file.open("rb") as stream:
            settings = tomllib.load(stream)
    except (OSError, ValueError) as error:
        raise ValueError(f"{node_file}: {error}") from error
    if settings.get("executor_name") != node:
        raise ValueError(f"executor_name in {node_file} must match --node")
    copy_executor_programs(bundle)
    copy_files(EXECUTOR / "test", bundle / "test", ("executor_test.py", "stage3_executor_test.py"))
    copy_files(node_file.parent, bundle / "nodes", (node_file.name,))
    exemptions = config / "gpu-occupancy-exemptions.json"
    copy_local_config(exemptions, bundle / exemptions.name)


def Executor_DeploySlurm(config_path: Path, pool_name: str, root=None, python=None) -> int:
    """Install the native executor locally on an institutional login node."""
    pools = Pool_Load(config_path)
    if pool_name not in pools:
        raise ValueError("unknown institutional pool")
    pool = pools[pool_name]
    executor_root = Path(root or pool.executor_root).expanduser().resolve()
    executable = shutil.which(str(python or pool.base_python_path))
    if executable is None:
        raise ValueError("native executor Python executable not found")
    # Do not resolve virtual-environment interpreter symlinks.
    executable = os.path.abspath(executable)
    target = executor_root / "executor"
    files = ((NATIVE_EXECUTOR, ("slurm_executor.py", "batch_job.sh", "README.md")),
             (PROTOCOL, ("archive_transfer.py", "slurm_gpu_quota.py")), (EXECUTOR, ("ci_pytest_progress.py",)))
    for source, names in files:
        for name in names:
            if not (source / name).is_file():
                raise FileNotFoundError(f"missing native executor bundle file: {name}")
    if (target / "executor.py").exists():
        raise ValueError("native executor root must not be the private executor root")
    for source, names in files:
        copy_files(source, target, names)
    settings = {key: value for key, value in asdict(pool).items()
                if value is not None and key not in ("ssh_target", "partitions")}
    settings.update(executor_root=str(executor_root), base_python_path=executable)
    if pool.slurm_bin_dir is not None:
        settings["slurm_bin_dir"] = str(pool.slurm_bin_dir)
    settings["partitions"] = {
        name: {key: value for key, value in asdict(partition).items() if value is not None}
        for name, partition in pool.partitions.items()
    }
    config = target / "executor.toml"
    config.write_text(Pool_RenderToml(settings), encoding="utf-8")
    config.chmod(0o600)
    launcher = target / "run.sh"
    launcher.write_text(
        '#!/bin/sh\nset -eu\n'
        'script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)\n'
        'if [ -f "$script_dir/pip.env" ]; then . "$script_dir/pip.env"; fi\n'
        f'exec {shlex.quote(executable)} "$script_dir/slurm_executor.py" --config "$script_dir/executor.toml" "$@"\n',
        encoding="utf-8",
    )
    launcher.chmod(0o755)
    print(f"Native Slurm executor installed: {target}", flush=True)
    return 0


def export_layout(root: Path) -> None:
    root = root.expanduser().resolve()
    if root == REPO:
        raise ValueError("choose an export directory separate from the development checkout")
    root.mkdir(parents=True, exist_ok=True)
    workspace = root / "user/workspace"
    if os.path.lexists(workspace) and not workspace.is_dir():
        raise ValueError(f"workspace must be a directory: {workspace}")
    with tempfile.TemporaryDirectory(dir=root, prefix=".export-") as temp:
        staging = Path(temp)
        roles = staging / "roles"
        controller = roles / "server/controller"
        executor = roles / "server/executor"
        local = roles / "user/local_server"
        copy_controller_programs(controller)
        copy_controller_tools(controller)
        shutil.copy2(REPO / "templates/submitter.toml.example", controller)
        shutil.copy2(REPO / "templates/inventory.toml.example", controller / "SLURM")
        copy_executor_programs(executor)
        copy_files(REPO / "templates", executor / "nodes", ("executor.toml.example",))
        copy_files(PROTOCOL, local, ("submission_protocol.py",))
        shutil.copy2(COMPUTE_CLIENT / "compute_client.py", local / "compute_submitter.py")
        shutil.copy2(REPO / "templates/local_server.toml.example", local / "compute_submitter.toml.example")
        shutil.copy2(REPO / "deployment/local-server.md", local / "README.md")
        shutil.copy2(REPO / "deployment/layout.md", roles / "README.md")
        # Publish dependencies before entry points, using the full role-relative path.
        controller_paths = (controller / name for names in CONTROLLER_PROGRAMS.values() for name in names)
        publish_order = {path: index for index, path in enumerate(controller_paths)}
        publish_order[local / "submission_protocol.py"] = 0
        for file in sorted(roles.rglob("*"), key=lambda path: publish_order.get(path, len(publish_order))):
            if file.is_file():
                target = root / file.relative_to(roles)
                target.parent.mkdir(parents=True, exist_ok=True)
                file.replace(target)
        remove_retired_programs(root / "server/controller")
        # The user role now connects directly over TLS/TCP. Remove only the
        # obsolete managed relay, retaining all personal configuration.
        (root / "user/local_server/local_server.py").unlink(missing_ok=True)
        if not workspace.exists():
            # Publish the example once. Future exports never write into user projects.
            sample = REPO / "examples/workspace"
            seed = staging / "workspace"
            # Leave locally generated data, client configuration and receipts out of the seed.
            copy_files(sample, seed, (
                "README.md", "submit.py", "submit_slurm.py", "query_queue.py", "cancel_task.py",
                "workspace_submit.py", "generate_inputs.py", "task_support.py",
                "submit_gpu_task_a.sh", "query_info_queue.sh", "cancel_task.sh",
                "GPU_task_A/run.py", "GPU_task_B/run.py", "CPU_task_C/run.py", "GPU_task_D/run.py",
                "CPU_task_E_Slurm/run.py", "tests/test_demo.py",
            ))
            try:
                seed.rename(workspace)
            except OSError as error:
                if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not workspace.is_dir():
                    raise


def deploy(args: argparse.Namespace) -> int:
    config = args.config_dir.expanduser().resolve()
    if args.component == "slurm-executor":
        return Executor_DeploySlurm(config / "slurm.toml", args.pool, args.root, args.python)
    with tempfile.TemporaryDirectory(prefix="ci-runner-v3-") as temp:
        bundle = Path(temp) / "bundle"
        runner_configs = []
        command = [sys.executable, str(bundle / "deploy.py")]
        if args.component == "core":
            if not args.map_store_only:
                target = args.root.expanduser().resolve() / "gitrunner"
                runner_configs = _config_prepare_runner(config, target, Path(temp) / "runner-config")
            prepare_core(bundle, config, args.vendor_dir.expanduser().resolve(), args.map_store_only,
                         runtime_root=args.root.expanduser().resolve())
            command += ["--root", str(args.root), "--port", str(args.port), "--jobs", str(args.jobs)]
            if args.python:
                command += ["--python", args.python]
            if args.deps_prefix:
                command += ["--deps-prefix", str(args.deps_prefix)]
            if args.layout_only:
                command.append("--layout-only")
            if args.map_store_only:
                command.append("--map-store-only")
        else:
            prepare_executor(bundle, config, args.node)
            command += ["--node", args.node]
            if args.root:
                command += ["--root", str(args.root)]
            if args.python:
                command += ["--python", args.python]
        # The existing standalone installers create the production-compatible
        # runtime layout. The temporary bundle is discarded automatically.
        completed = subprocess.run(command, check=False)
        if completed.returncode:
            return completed.returncode
        for source, destination in runner_configs:
            copy_local_config(source, destination)
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    roles = parser.add_subparsers(dest="component", required=True)
    layout = roles.add_parser("layout", help="export separate controller, executor, compute client and user workspace folders")
    layout.add_argument("--root", type=Path, required=True, help="destination of the server/ and user/ folders")
    core = roles.add_parser("core", help="deploy the controller, Slurm and Runner management")
    executor = roles.add_parser("executor", help="deploy an executor on the current device")
    native = roles.add_parser("slurm-executor", help="deploy a native Slurm executor on an institutional login node")
    for role in (core, executor, native):
        role.add_argument("--config-dir", type=Path, default=REPO / "config")
        role.add_argument("--python", help="Python interpreter on this device")
    core.add_argument("--root", type=Path, required=True)
    core.add_argument("--vendor-dir", type=Path, default=REPO / "vendor")
    core.add_argument("--port", type=int, default=16817)
    core.add_argument("--jobs", type=int, default=8)
    core.add_argument("--deps-prefix", type=Path)
    modes = core.add_mutually_exclusive_group()
    modes.add_argument("--layout-only", action="store_true", help="install files/config without building Slurm")
    modes.add_argument("--map-store-only", action="store_true", help="refresh controller programs and the map store without restarting the service")
    executor.add_argument("--node", required=True, help="name of the TOML file in config/nodes/")
    executor.add_argument("--root", type=Path, help="override the local executor root")
    native.add_argument("--pool", required=True, help="name of the pool in config/slurm.toml")
    native.add_argument("--root", type=Path, help="override the institutional executor root")
    args = parser.parse_args()
    try:
        if args.component == "layout":
            export_layout(args.root)
            return 0
        if os.getuid() == 0:
            raise ValueError("deploy with the ordinary CI user, not root")
        return deploy(args)
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(f"Deployment failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
