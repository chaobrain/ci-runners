#!/usr/bin/env python3
"""Install the portable controller bundle into the ordinary user's core root."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import tomllib

if not Path(__file__).with_name("test_map_store.py").is_file():
    runner_source = Path(__file__).resolve().parents[1] / "ComputeResource_V4"
    sys.path[:0] = [str(runner_source / role) for role in ("ci_client", "protocol", "submitter")]
from test_map_store import atomic_write
from permission_client import read_local_compute_config
from node_inventory import Inventory_Prepare, durable_write
from slurm_config import Pool_Load

BUNDLE = Path(__file__).resolve().parent

# Source role -> relative paths in the controller bundle and its runtime directory.
CONTROLLER_PROGRAMS = {
    "protocol": ("submission_protocol.py", "node_inventory.py", "node_admin.py", "compute_queries.py",
                 "archive_transfer.py", "result_receiver.py", "slurm_gpu_quota.py"),
    "persistent_logs": ("allocation_ledger.py",),
    "executor/local": ("ci_pytest_progress.py", "service_logs.py"),
    "ci_client": ("test_map_store.py", "ci_slurm_output.py", "ci_client.py"),
    "compute_client": ("compute_client.py",),
    "submitter": (
        "permission_client.py", "scheduler.py", "slurm_config.py", "native_scheduler.py",
        *(f"{role}/{module}.py" for role in ("ci", "compute")
          for module in ("__init__", "report", "admission", "submitter", "server")),
        "compute/delivery.py", "controller.py",
    ),
}

# Remove these paths only from the controller role.
RETIRED_CONTROLLER_PROGRAMS = (
    "submitter.py", "compute_submitter.py", "ci_server.py", "compute_server.py",
    "compute_admission.py", "ci_workflow_report.py", "workflow_report.py",
)


def remove_retired_programs(directory: Path) -> None:
    for name in RETIRED_CONTROLLER_PROGRAMS:
        (directory / name).unlink(missing_ok=True)


def copy_bundle(root: Path) -> Path:
    source = root / "source"
    if source.resolve() == BUNDLE:
        return source
    if source.resolve().is_relative_to(BUNDLE):
        raise ValueError("deployment source must not be nested inside the input bundle")

    def ignore_entries(directory, names):
        ignored = set(shutil.ignore_patterns("__pycache__", "*.pyc")(directory, names))
        # The Runner template contains relative symlinks. copytree otherwise
        # fails when the same source bundle is copied over those existing links.
        current = Path(directory)
        destination = source / current.relative_to(BUNDLE)
        for name in set(names) - ignored:
            entry, installed = current / name, destination / name
            if entry.is_symlink() and installed.is_symlink():
                if os.readlink(entry) == os.readlink(installed):
                    ignored.add(name)
                else:
                    installed.unlink()
        return ignored

    shutil.copytree(BUNDLE, source, dirs_exist_ok=True, symlinks=True, ignore=ignore_entries)
    return source


def merge_settings(defaults: dict, existing: dict) -> dict:
    """Fill new settings/tables without overwriting the user's existing values."""
    merged = dict(defaults)
    for key, value in existing.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = merge_settings(merged[key], value)
        else:
            merged[key] = value
    return merged


def render_toml(settings: dict) -> str:
    """Write subjects as TOML tables, not JSON object literals."""
    lines = []

    def key_text(key: str) -> str:
        return key if re.fullmatch(r"[A-Za-z0-9_-]+", key) else json.dumps(key, ensure_ascii=False)

    def value_text(value) -> str:
        if isinstance(value, list):
            return "[" + ", ".join(value_text(item) for item in value) + "]"
        if isinstance(value, dict):
            return "{ " + ", ".join(f"{key_text(key)} = {value_text(item)}" for key, item in value.items()) + " }"
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return json.dumps(value, ensure_ascii=False)

    def table(values: dict, path: tuple[str, ...] = ()) -> None:
        if path:
            lines.extend(("", "[" + ".".join(key_text(key) for key in path) + "]"))
        for key, value in values.items():
            if not isinstance(value, dict):
                lines.append(f"{key_text(key)} = {value_text(value)}")
        for key, value in values.items():
            if isinstance(value, dict):
                table(value, (*path, key))

    table(settings)
    return "\n".join(lines) + "\n"


def runtime_submitter_config(source_config: Path, target_config: Path, root: Path) -> tuple[dict, str]:
    template_text = source_config.read_text(encoding="utf-8")
    defaults = tomllib.loads(template_text)
    if target_config.is_file():
        existing_text = target_config.read_text(encoding="utf-8")
        existing = tomllib.loads(existing_text)
        settings = merge_settings(defaults, existing)
        # On ordinary redeploys retain the user's comments and table layout.
        # A migration from an older schema needs the newly added tables.
        config_text = existing_text if settings == existing else render_toml(settings)
    else:
        settings = defaults
        config_text = template_text
    paths = {
        "core_root": str(root),
        "slurm_bin_dir": str(root / "slurm/bin"),
        "slurm_conf_path": str(root / "slurm/etc/slurm.conf"),
        "inventory_path": str(root / "persistent/inventory.toml"),
    }
    settings.update(paths)
    lines = config_text.splitlines(keepends=True)
    first_table = next((index for index, line in enumerate(lines) if line.lstrip().startswith("[")), len(lines))
    header = lines[:first_table]
    for key, value in paths.items():
        matching = next((i for i, line in enumerate(header) if re.match(r"^\s*" + key + r"\s*=", line)), None)
        line = f"{key} = {json.dumps(value, ensure_ascii=False)}\n"
        if matching is None:
            header.append(line)
        else:
            header[matching] = line
    config_text = "".join(header + lines[first_table:])
    # The standard-library parser also validates the emitted nested tables.
    try:
        matches_settings = tomllib.loads(config_text) == settings
    except tomllib.TOMLDecodeError:
        matches_settings = False
    if not matches_settings:
        config_text = render_toml(settings)
    return settings, config_text


def Runner_ValidateConfig(path: Path, proxy_program: Path) -> None:
    """Validate either Runner shell settings or the proxy's own TOML schema."""
    if not path.is_file():
        raise ValueError("expected a configuration file")
    if path.name == "runner.conf":
        environment = {key: value for key, value in os.environ.items() if key not in ("BASH_ENV", "ENV")}
        result = subprocess.run(["bash", "--noprofile", "--norc", "-n", str(path)],
                                env=environment, capture_output=True, check=False)
        if result.returncode:
            raise ValueError("invalid Shell configuration syntax")
    else:
        spec = importlib.util.spec_from_file_location("configure_proxy", proxy_program)
        proxy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(proxy)
        proxy.load_settings(path)


def _core_validate_compute(path: Path, root: Path, *, effective=True) -> None:
    """Check the actual compute configuration without opening a listener."""
    from compute.admission import load_users
    from permission_client import (
        Compute_ParseNetwork, PERMISSION_SERVER_TIMEOUT, PERMISSION_SERVER_URL, PermissionClient,
    )

    settings = read_local_compute_config(path.read_bytes())
    # The portable installer copies its input bundle. A previously installed
    # source snapshot must likewise never contain the designated private key.
    value = settings.get("tls_key_file")
    if isinstance(value, str):
        key = Path(value)
        for directory in (BUNDLE, root / "source"):
            if (key.absolute().is_relative_to(directory.absolute())
                    or key.resolve().is_relative_to(directory.resolve())):
                raise ValueError("tls_key_file must be outside the controller bundle and installed source snapshot")
    if effective:
        load_users(settings)
        PermissionClient(settings.get("permission_server_url", PERMISSION_SERVER_URL),
                         settings.get("permission_server_timeout", PERMISSION_SERVER_TIMEOUT))
        Compute_ParseNetwork(settings, path)


def _core_prepare_configs(root: Path) -> tuple[dict, str, str]:
    """Resolve and validate the configuration that will actually be installed."""
    from scheduler import Controller_ParseConfig

    source = root / "source"
    target = root / "runner/submitter"

    def _core_source_config(name: str) -> Path:
        path = BUNDLE / name
        return path if path.is_file() else source / name

    def _core_read(path, read):
        try:
            return read()
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            raise ValueError(f"{path}: {error}") from None

    source_submitter = _core_source_config("submitter.toml")
    runtime_submitter = target / "submitter.toml"
    submitter_label = f"{source_submitter} (runtime: {runtime_submitter})"
    settings, config_text = _core_read(submitter_label, lambda: runtime_submitter_config(
        source_submitter, runtime_submitter, root))
    native_config = target / "slurm.toml"
    if not native_config.is_file():
        native_config = _core_source_config("slurm.toml")
    pools = _core_read(native_config, lambda: Pool_Load(native_config))
    controller = _core_read(submitter_label, lambda: Controller_ParseConfig(
        tomllib.loads(config_text), native_config, pools))
    source_inventory = _core_source_config("SLURM/inventory.toml")
    runtime_inventory = root / "persistent/inventory.toml"

    def _core_read_inventory():
        text = Inventory_Prepare(source_inventory, runtime_inventory)
        inventory = tomllib.loads(text)
        required = ("cluster_name", "default_time", "max_time") if inventory["partitions"] else ("cluster_name",)
        for field in required:
            if field not in inventory:
                raise ValueError(f"missing inventory field: {field}")
        if not controller.executor_names <= inventory["nodes"].keys():
            raise ValueError("configured executors must be present in the inventory")
        return text

    inventory_text = _core_read(f"{source_inventory} (runtime: {runtime_inventory})", _core_read_inventory)

    # Check both snapshots and runtime compute configuration for obsolete
    # credentials, even if the installer would retain the runtime file.
    compute_config = target / "compute_submitter.toml"
    source_compute = _core_source_config("compute_submitter.toml")
    effective_compute = compute_config if compute_config.is_file() else source_compute

    for path in (source_compute, compute_config):
        if path.is_file():
            _core_read(path, lambda: _core_validate_compute(path, root, effective=path == effective_compute))
    for name in ("runner.conf", "proxy.toml"):
        path = root / "gitrunner" / name
        if path.exists():
            _core_read(path, lambda: Runner_ValidateConfig(path, _core_source_config("runner/configure-proxy.py")))
    return settings, config_text, inventory_text


def install_controller_programs(root: Path, source: Path) -> None:
    target = root / "runner" / "submitter"
    (root / "persistent" / "test_maps").mkdir(parents=True, exist_ok=True)
    for role, names in CONTROLLER_PROGRAMS.items():
        for name in names:
            origin = source / name
            if not origin.is_file():
                # A development checkout keeps shared modules in their source role.
                origin = source.parent / role / name
            atomic_write(target / name, origin.read_bytes())
    remove_retired_programs(target)


def install_submitter(root: Path, source: Path, settings: dict, config_text: str) -> None:
    target = root / "runner" / "submitter"
    for directory in (target, root / "runner/source", root / "result", root / "gitrunner", root / "slurm"):
        directory.mkdir(parents=True, exist_ok=True)
    config_path = target / "submitter.toml"
    # Only the submitter holds private keys. The remote executor accounts
    # authorize the corresponding public key; deployment does not make keys.
    ssh_root = root / "ssh"
    ssh_root.mkdir(mode=0o700, exist_ok=True)
    ssh_root.chmod(0o700)
    for name in settings["executor_names"]:
        key_dir = ssh_root / name
        key_dir.mkdir(mode=0o700, exist_ok=True)
        key_dir.chmod(0o700)
    # Install the client and report helpers with replacement, so a running CLI never
    # imports a partially copied module and the deploying user owns the copy.
    install_controller_programs(root, source)
    config_path.write_text(config_text, encoding="utf-8")
    shutil.copy2(source / "compute_submitter.toml.example", target)
    slurm_template = source / "slurm.toml.example"
    if slurm_template.is_file():
        shutil.copy2(slurm_template, target)
    # Pool capacities may be adjusted online; never overwrite the runtime
    # file during a normal controller redeployment.
    native_config = target / "slurm.toml"
    if not native_config.is_file() and (source / "slurm.toml").is_file():
        Pool_Load(source / "slurm.toml")
        atomic_write(native_config, (source / "slurm.toml").read_bytes())
        native_config.chmod(0o600)
    for name in Pool_Load(native_config):
        key_dir = ssh_root / name
        key_dir.mkdir(mode=0o700, exist_ok=True)
        key_dir.chmod(0o700)
    compute_config = source / "compute_submitter.toml"
    if compute_config.is_file():
        contents = compute_config.read_bytes()
        try:
            fd = os.open(target / "compute_submitter.toml", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            pass
        else:
            with os.fdopen(fd, "wb") as stream:
                stream.write(contents)


def create_launcher(path: Path, body: str) -> None:
    path.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + body + "\n", encoding="utf-8")
    path.chmod(0o755)


def install_launchers(root: Path, source: Path, python: str, port: int) -> list[str]:
    target = root / "runner" / "submitter"
    slurm_deploy = [python, str(source / "SLURM/deploy.py"), "--prefix", str(root / "slurm"), "--port", str(port),
                    "--inventory", str(root / "persistent/inventory.toml"),
                    "--admin-state", str(root / "persistent/node_admin.json")]
    submitter = [python, str(target / "controller.py"), "--config", str(target / "submitter.toml")]
    create_launcher(target / "run-slurm.sh", "exec " + shlex.join(slurm_deploy + ["run"]))
    create_launcher(target / "run-submitter.sh", '\n'.join([
        'slurm_env="$(' + shlex.join(slurm_deploy + ["env"]) + ')"',
        'eval "$slurm_env"',
        "exec " + shlex.join(submitter),
    ]))
    return slurm_deploy


def deploy(root: Path, python: str, port: int, jobs: int, deps_prefix: Path | None, layout_only: bool) -> None:
    if os.getuid() == 0:
        raise ValueError("deploy as the ordinary CI runner user, not root")
    root = root.expanduser().resolve()
    settings, config_text, inventory_text = _core_prepare_configs(root)
    root.mkdir(parents=True, exist_ok=True)
    source = copy_bundle(root)
    remove_retired_programs(source)
    durable_write(root / "persistent/inventory.toml", inventory_text.encode())
    install_submitter(root, source, settings, config_text)
    # Runner helpers source this default before their persistent runner.conf;
    # any explicit runner.conf setting can continue to override it.
    (root / "gitrunner/deployment.env").write_text(
        f"RUNNER_CONTROL_PYTHON={shlex.quote(python)}\n", encoding="utf-8",
    )
    slurm_deploy = install_launchers(root, source, python, port)
    if not layout_only:
        command = ["bash", str(source / "SLURM/build.sh"), "--prefix", str(root / "slurm"), "--jobs", str(jobs)]
        if deps_prefix is not None:
            command += ["--deps-prefix", str(deps_prefix.expanduser().resolve())]
        subprocess.run(command, check=True)
    subprocess.run(slurm_deploy + ["configure"], check=True)
    print(f"Controller bundle installed at {root}", flush=True)
    print(f"Slurm launcher: {root / 'runner/submitter/run-slurm.sh'}", flush=True)
    print(f"Submitter launcher: {root / 'runner/submitter/run-submitter.sh'}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--port", type=int, default=16817)
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--deps-prefix", type=Path)
    parser.add_argument("--layout-only", action="store_true", help="prepare files and configuration without building Slurm")
    parser.add_argument("--map-store-only", action="store_true",
                        help="refresh controller programs and the map store without restarting the service")
    args = parser.parse_args()
    try:
        if args.map_store_only:
            if os.getuid() == 0:
                raise ValueError("deploy as the ordinary CI runner user, not root")
            root = args.root.expanduser().resolve()
            if not (root / "runner/submitter/submitter.toml").is_file():
                raise ValueError("map-store-only requires an existing V3 controller")
            compute_config = root / "runner/submitter/compute_submitter.toml"
            if compute_config.is_file():
                try:
                    _core_validate_compute(compute_config, root)
                except (OSError, ValueError, KeyError, TypeError) as error:
                    raise ValueError(f"{compute_config}: {error}") from None
            install_controller_programs(root, BUNDLE)
            print(f"V3 test map store installed at {root / 'persistent/test_maps'}", flush=True)
            return 0
        python = shutil.which(os.path.expanduser(args.python))
        if python is None:
            raise ValueError(f"Python executable not found: {args.python}")
        deploy(args.root, os.path.abspath(python), args.port, args.jobs, args.deps_prefix, args.layout_only)
    except (OSError, ValueError, TypeError, KeyError, subprocess.CalledProcessError) as error:
        print(f"Core deployment failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
