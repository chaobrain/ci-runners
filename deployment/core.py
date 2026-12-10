#!/usr/bin/env python3
"""Install the portable controller bundle into the ordinary user's core root."""
from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import tomllib

from test_map_store import atomic_write
from permission_client import read_local_compute_config
from node_inventory import install_inventory

BUNDLE = Path(__file__).resolve().parent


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


def install_client_files(root: Path, source: Path) -> None:
    """Install the V3 map store and compatible CLI without touching the daemon."""
    target = root / "runner" / "submitter"
    (root / "persistent" / "test_maps").mkdir(parents=True, exist_ok=True)
    for name in ("test_map_store.py", "ci_pytest_progress.py", "workflow_report.py", "ci_slurm_output.py",
                 "permission_client.py", "compute_admission.py", "compute_queries.py",
                 "allocation_ledger.py", "node_admin.py", "node_inventory.py", "service_logs.py",
                 "submission_protocol.py", "compute_client.py", "scheduler.py", "compute_submitter.py", "submitter.py"):
        origin = source / name
        if name in {"ci_pytest_progress.py", "service_logs.py"} and not origin.is_file():
            # In a source checkout this module is shared with the executor;
            # deployment bundles already contain the same file next to us.
            origin = source.parent / "executor" / name
        atomic_write(target / name, origin.read_bytes())


def install_submitter(root: Path, source: Path) -> None:
    target = root / "runner" / "submitter"
    for directory in (target, root / "runner/source", root / "result", root / "gitrunner", root / "slurm"):
        directory.mkdir(parents=True, exist_ok=True)
    config_path = target / "submitter.toml"
    settings, config_text = runtime_submitter_config(source / "submitter.toml", config_path, root)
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
    install_client_files(root, source)
    config_path.write_text(config_text, encoding="utf-8")
    shutil.copy2(source / "compute_submitter.toml.example", target)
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
    submitter = [python, str(target / "submitter.py"), "--config", str(target / "submitter.toml"), "serve"]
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
    # Migration must be explicit. Never replicate an old credential table in
    # the source snapshot or initialize a controller that will reject it.
    compute_config = BUNDLE / "compute_submitter.toml"
    for config in (compute_config if compute_config.is_file() else root / "source/compute_submitter.toml",
                   root / "runner/submitter/compute_submitter.toml"):
        if config.is_file():
            read_local_compute_config(config.read_bytes())
    root.mkdir(parents=True, exist_ok=True)
    source = copy_bundle(root)
    install_inventory(source / "SLURM/inventory.toml", root / "persistent/inventory.toml")
    install_submitter(root, source)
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
                        help="install the map store and submit CLI in an existing controller without restarting it")
    args = parser.parse_args()
    try:
        if args.map_store_only:
            if os.getuid() == 0:
                raise ValueError("deploy as the ordinary CI runner user, not root")
            root = args.root.expanduser().resolve()
            if not (root / "runner/submitter/submitter.toml").is_file():
                raise ValueError("map-store-only requires an existing V3 controller")
            install_client_files(root, BUNDLE)
            print(f"V3 test map store installed at {root / 'persistent/test_maps'}", flush=True)
            return 0
        python = shutil.which(os.path.expanduser(args.python))
        if python is None:
            raise ValueError(f"Python executable not found: {args.python}")
        deploy(args.root, os.path.abspath(python), args.port, args.jobs, args.deps_prefix, args.layout_only)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"Core deployment failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
