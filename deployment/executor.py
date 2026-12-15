#!/usr/bin/env python3
"""Install the standalone CI executor bundle into a user-owned ci_runner directory."""

import argparse
import json
import os
import shlex
import shutil
import sys
import tempfile
import tomllib
from pathlib import Path

EXECUTOR_PROGRAMS = ("executor.py", "job_worker.py", "compute_launcher.py", "shared_direct.py",
                     "ci_pytest_progress.py", "gpu_occupancy.py", "service_logs.py")


def read_node_template(bundle_path, node_name):
    template_path = bundle_path / "nodes" / f"{node_name}.toml"
    template_text = template_path.read_text(encoding="utf-8")
    return tomllib.loads(template_text), template_text


def local_path(value):
    return Path(value).expanduser().resolve()


def choose_python_path(explicit_python, runtime_settings, node_settings):
    candidates = (explicit_python,) if explicit_python else (
        runtime_settings.get("base_python_path"), node_settings.get("base_python_path"),
    )
    for configured_python in candidates:
        if not configured_python:
            continue
        executable = shutil.which(str(Path(configured_python).expanduser()))
        if executable is None:
            if explicit_python:
                raise ValueError(f"Python executable not found: {configured_python}")
            continue
        # Keep the named interpreter path; resolving a venv interpreter link
        # can change which environment Python uses.
        return Path(executable).absolute()
    if sys.version_info[:2] == (3, 13):
        return Path(sys.executable).absolute()
    python313 = shutil.which("python3.13")
    if python313:
        return Path(python313).absolute()
    raise ValueError("No Python 3.13 path is configured for this node; provide --python PATH")


def read_previous_runtime_settings(executor_config_path, node_name):
    if not executor_config_path.is_file():
        return {}
    with executor_config_path.open("rb") as stream:
        settings = tomllib.load(stream)
    return settings if settings.get("executor_name") == node_name else {}


def copy_deployment_source(bundle_path, source_path):
    if source_path.resolve() == bundle_path:
        return
    if source_path.resolve().is_relative_to(bundle_path):
        raise ValueError("Deployment root must not contain its source bundle recursively")
    shutil.copytree(bundle_path, source_path, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".git"))


def choose_gpu_occupancy_monitor(previous_settings):
    # A deployment-time override is saved in the runtime configuration, so
    # it does not rely on SSH forwarding the deployer's environment.
    override = os.environ.get("CI_GPU_OCCUPANCY_MONITOR")
    if override is not None:
        if override not in ("0", "1"):
            raise ValueError("CI_GPU_OCCUPANCY_MONITOR must be 0 or 1")
        return override == "1"
    enabled = previous_settings.get("gpu_occupancy_monitor", True)
    if type(enabled) is not bool:
        raise ValueError("gpu_occupancy_monitor must be a boolean")
    return enabled


def build_executor_settings(args, node_settings, previous_settings, executor_root):
    # The submitter initiates SSH; the executor has no remote address or
    # private SSH key configuration of its own.
    return {
        "executor_name": args.node,
        "compute_mode": node_settings.get("compute_mode", previous_settings.get("compute_mode", "user_uid")),
        "gpu_isolation": node_settings.get("gpu_isolation", previous_settings.get("gpu_isolation", False)),
        "executor_root_dir": str(executor_root),
        "base_python_path": str(choose_python_path(args.python, previous_settings, node_settings)),
        "gpu_occupancy_monitor": choose_gpu_occupancy_monitor({**node_settings, **previous_settings}),
        "service_log_retention_days": previous_settings.get(
            "service_log_retention_days", node_settings.get("service_log_retention_days", 30)),
        "service_log_max_records": previous_settings.get(
            "service_log_max_records", node_settings.get("service_log_max_records", 100000)),
    }


def _executor_render_config(runtime_settings, template_text):
    # The runtime header changes per deployment. Keep the explicitly reviewed
    # node CPU/GPU tables and their comments exactly as supplied in the bundle.
    template_lines = template_text.splitlines(keepends=True)
    table_start = next((index for index, line in enumerate(template_lines)
                        if line.split("#", 1)[0].strip() == "[slurm_cpu_to_os_cpu]"), None)
    if table_start is None:
        raise ValueError("missing node configuration table: slurm_cpu_to_os_cpu")
    while table_start and template_lines[table_start - 1].lstrip().startswith("#"):
        table_start -= 1
    header = ["# Generated runtime settings by deploy.py."]
    for key, value in runtime_settings.items():
        header.append(f"{key} = {json.dumps(value, ensure_ascii=False)}")
    return "\n".join(header) + "\n\n" + "".join(template_lines[table_start:])


def write_executor_launcher(launcher_path, python_path):
    launcher_path.write_text(
        "#!/bin/sh\n"
        "set -eu\n"
        'script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)\n'
        'if [ -f "$script_dir/pip.env" ]; then\n'
        '    . "$script_dir/pip.env"\n'
        'fi\n'
        f'exec {shlex.quote(python_path)} "$script_dir/executor.py" --config "$script_dir/executor.toml" "$@"\n',
        encoding="utf-8",
    )
    launcher_path.chmod(0o755)


def deploy_executor(args):
    if os.getuid() == 0:
        raise ValueError("Deploy as the ordinary CI executor user, not root")
    bundle_path = Path(__file__).resolve().parent
    node_settings, template_text = read_node_template(bundle_path, args.node)
    if "executor_name" in node_settings or "local_resource_groups" in node_settings:
        raise ValueError("remove executor_name and local_resource_groups; the node filename defines its name")
    root_setting = args.root or node_settings.get("executor_root_dir")
    if not root_setting:
        raise ValueError(f"--root PATH is required for {args.node}")
    executor_root = local_path(root_setting)
    source_path = executor_root / "source"
    executor_dir = executor_root / "executor"
    config_path = executor_dir / "executor.toml"
    previous_settings = read_previous_runtime_settings(config_path, args.node)
    runtime_settings = build_executor_settings(args, node_settings, previous_settings, executor_root)

    # Verify the entire standalone bundle before creating runtime directories.
    for name in EXECUTOR_PROGRAMS:
        if not (bundle_path / name).is_file():
            raise FileNotFoundError(f"Missing executor bundle file: {name}")
    from executor import Executor_ParseConfig
    from gpu_occupancy import GPU_EXEMPTIONS_FILENAME, GPU_LoadExemptions

    config_text = _executor_render_config(runtime_settings, template_text)
    Executor_ParseConfig(tomllib.loads(config_text))
    bundled_exemptions = bundle_path / GPU_EXEMPTIONS_FILENAME
    installed_exemptions = executor_dir / GPU_EXEMPTIONS_FILENAME
    install_exemptions = bundled_exemptions.exists()
    GPU_LoadExemptions(bundled_exemptions if install_exemptions else installed_exemptions, args.node)
    copy_deployment_source(bundle_path, source_path)
    executor_dir.mkdir(parents=True, exist_ok=True)
    (executor_root / "ci_task").mkdir(exist_ok=True)
    # Controller report installs retain their original lock. Each workflow's
    # test environment and lock are created on demand by executor.py.
    controller_pip_lock = executor_root / "pip.lock"
    if not controller_pip_lock.exists():
        controller_pip_lock.touch()

    for name in EXECUTOR_PROGRAMS:
        shutil.copy2(bundle_path / name, executor_dir / name)
    if install_exemptions:
        with tempfile.TemporaryDirectory(dir=executor_dir, prefix=".gpu-exemptions-") as staging:
            staged = Path(staging) / GPU_EXEMPTIONS_FILENAME
            shutil.copyfile(bundled_exemptions, staged)
            staged.chmod(0o600)
            staged.replace(installed_exemptions)
    config_path.write_text(config_text, encoding="utf-8")
    write_executor_launcher(executor_dir / "run.sh", runtime_settings["base_python_path"])
    print(f"Executor installed: {executor_dir}")
    print(f"Submitter SSH entry: {executor_dir / 'run.sh'} serve")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    nodes = sorted(path.stem for path in (Path(__file__).resolve().parent / "nodes").glob("*.toml"))
    parser.add_argument("--node", required=True, choices=nodes)
    parser.add_argument("--root", help="Runtime ci_runner root (defaults to node configuration)")
    parser.add_argument("--python", help="Local Python used for the executor, workers, and workflow venvs")
    args = parser.parse_args()
    try:
        deploy_executor(args)
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.exit(1, f"Deployment ({args.node}.toml / runtime executor.toml): {error}\n")


if __name__ == "__main__":
    main()
