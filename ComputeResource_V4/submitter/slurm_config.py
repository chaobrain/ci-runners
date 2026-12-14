"""Configuration and resource admission for institutional Slurm pools."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
import json
import os
from pathlib import Path
import re
import tempfile
import tomllib

if not Path(__file__).with_name("submission_protocol.py").is_file():
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
from submission_protocol import path_component


@dataclass(frozen=True)
class Partition_Config:
    cpus: int
    memory_mib: int
    gpus: int
    gpu_model: str | None = None
    ci: bool = False
    gres_type: str | None = None


@dataclass(frozen=True)
class Pool_Config:
    pool: str
    ssh_target: str
    executor_root: Path
    base_python_path: Path
    slurm_bin_dir: Path | None = None
    account: str | None = None
    qos: str | None = None
    gpu_request: str = "gpus"
    partitions: dict[str, Partition_Config] = field(default_factory=dict)
    gpu_type: str | None = None
    compute_accounts: dict[str, str] = field(default_factory=dict)


def Pool_Load(path: Path | None) -> dict[str, Pool_Config]:
    """Read the independent native-pool file; absent configuration enables no pools."""
    if path is None or not path.exists():
        return {}
    with path.open("rb") as stream:
        return _pool_parse(tomllib.load(stream))


def Pool_MemoryMiB(memory: str) -> int:
    """Convert a positive Slurm memory request into the committed quota unit."""
    if not isinstance(memory, str) or not (match := re.fullmatch(r"([1-9]\d*)([KMGTP]?)", memory, re.I)):
        raise ValueError("invalid Slurm memory request")
    count, suffix = int(match[1]), match[2].upper() or "M"
    return (count + 1023) // 1024 if suffix == "K" else count * 1024 ** "MGTP".index(suffix)


def Pool_ConstrainTasks(pool: Pool_Config, tasks: list[dict], source: str, *, gpu_models=None) -> list[dict]:
    """Select a fixed permitted partition before registration, without reserving capacity."""
    normalized = []
    for task in tasks:
        resources = dict(task["resources"])
        cpus, gpus, minutes = (resources[key] for key in ("cpus", "gpus", "minutes"))
        if any(type(value) is not int for value in (cpus, gpus, minutes)) or cpus < 1 or gpus < 0 or minutes < 1:
            raise ValueError("invalid Slurm CPU/GPU/time request")
        memory = Pool_MemoryMiB(resources["memory"])
        if source == "ci" and gpus:
            raise ValueError("institutional CI supports CPU-only tasks")
        if set(resources) - {
            "cpus", "gpus", "memory", "minutes", "partition", "gpu_type", "gpu_group",
            "node", "device", "constraint", "exclusive",
        }:
            raise ValueError("unsupported institutional resource request")
        if (type(resources.get("exclusive", False)) is not bool or resources.get("exclusive")
                or resources.get("node", "auto") != "auto"
                or resources.get("device") or resources.get("constraint")):
            raise ValueError("institutional pools do not support private node controls or exclusive execution")
        selectors = [path_component(resources[key]).casefold() for key in ("gpu_type", "gpu_group") if resources.get(key)]
        if len(set(selectors)) > 1 or selectors and not gpus:
            raise ValueError("invalid GPU model selector")
        model = selectors[0] if selectors else None
        requested = resources.get("partition")
        if requested is not None and not isinstance(requested, str):
            raise ValueError("invalid institutional Slurm partition")
        allowed = set(requested.split(",")) if requested else set(pool.partitions)
        if not allowed <= pool.partitions.keys():
            raise ValueError("unknown institutional Slurm partition")
        # Preserve TOML ordering, including when the client did not name a model.
        selected = next(((name, partition) for name, partition in pool.partitions.items()
                         if name in allowed and (source != "ci" or partition.ci)
                         and bool(gpus) == bool(partition.gpu_model)
                         and (model is None or model == partition.gpu_model.casefold())
                         and (not gpus or gpu_models is None or gpus <= gpu_models.get(partition.gpu_model.casefold(), 0))
                         and cpus <= partition.cpus and memory <= partition.memory_mib and gpus <= partition.gpus), None)
        if selected is None:
            raise ValueError("task exceeds institutional pool resource limits or no permitted partition fits")
        name, partition = selected
        for key in ("node", "device", "constraint", "exclusive", "gpu_group", "gpu_type"):
            resources.pop(key, None)
        resources["partition"] = name
        if gpus:
            resources["gpu_type"] = partition.gpu_model
        normalized.append({**task, "resources": resources})
    return normalized


def Pool_SetCapacity(path: Path, pools: dict[str, Pool_Config], pool: str, partition: str,
                     cpu_limit: int, memory_limit_mib: int, gpu_limit: int) -> Partition_Config:
    """Persist the platform's quota before publishing it to the live pool."""
    if pool not in pools or partition not in pools[pool].partitions:
        raise ValueError("unknown institutional pool or partition")
    previous = pools[pool].partitions[partition]
    updated = replace(previous, cpus=cpu_limit, memory_mib=memory_limit_mib, gpus=gpu_limit)
    with path.open("rb") as stream:
        content = tomllib.load(stream)
    table = content["pools"][pool]["partitions"][partition]
    table.update(cpus=cpu_limit, memory_mib=memory_limit_mib, gpus=gpu_limit)
    _pool_parse(content)
    # Do not overwrite the existing file on an interrupted write.
    rendered = Pool_RenderToml(content)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(rendered)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            os.replace(temporary, path)
            directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            temporary.unlink(missing_ok=True)
    pools[pool].partitions[partition] = updated
    return updated


def Pool_RenderToml(settings: dict) -> str:
    """Write the small nested pool configuration, preserving table order."""
    lines = []

    def key_text(key: str) -> str:
        return json.dumps(key)

    def emit(table: dict, names: tuple[str, ...]) -> None:
        if names:
            lines.extend(("", "[" + ".".join(map(key_text, names)) + "]"))
        for key, value in table.items():
            if not isinstance(value, dict):
                lines.append(f"{key_text(key)} = {json.dumps(value)}")
        for key, value in table.items():
            if isinstance(value, dict):
                emit(value, (*names, key))

    emit(settings, ())
    return "\n".join(lines) + "\n"


def _pool_parse(settings: dict) -> dict[str, Pool_Config]:
    if set(settings) - {"pools"} or not isinstance(settings.get("pools", {}), dict):
        raise ValueError("slurm.toml must contain a pools table")
    pools = {}
    for name, raw in settings.get("pools", {}).items():
        path_component(name)
        if name == "local":
            raise ValueError("local is reserved for the private pool")
        if not isinstance(raw, dict) or set(raw) - {
            "ssh_target", "executor_root", "base_python_path", "slurm_bin_dir", "account",
            "qos", "gpu_request", "gpu_type", "partitions", "compute_accounts",
        }:
            raise ValueError("invalid institutional pool configuration")
        target = raw["ssh_target"]
        if (not isinstance(target, str) or not target or target.startswith("-")
                or any(char.isspace() for char in target) or "\0" in target):
            raise ValueError("invalid institutional ssh_target")
        paths = {}
        for key in ("executor_root", "base_python_path", "slurm_bin_dir"):
            if key == "slurm_bin_dir" and key not in raw:
                paths[key] = None
                continue
            value = raw[key]
            if not isinstance(value, str) or "\0" in value or not Path(value).is_absolute():
                raise ValueError(f"{key} must be an absolute path")
            # These paths belong to the institution, not the controller's machine.
            paths[key] = Path(value)
        for key in ("account", "qos", "gpu_type"):
            if key in raw:
                path_component(raw[key])
        accounts = raw.get("compute_accounts", {})
        if not isinstance(accounts, dict):
            raise ValueError("invalid institutional compute accounts")
        for user, account in accounts.items():
            path_component(user)
            path_component(account)
        account_names = {account.casefold() for account in accounts.values()}
        if len(account_names) != len(accounts) or raw.get("account", "").casefold() in account_names:
            raise ValueError("institutional compute accounts must be dedicated to one user")
        gpu_request = raw.get("gpu_request", "gpus")
        if gpu_request not in ("gpus", "gres"):
            raise ValueError("gpu_request must be gpus or gres")
        partitions = {}
        if not isinstance(raw.get("partitions"), dict) or not raw["partitions"]:
            raise ValueError("institutional pool requires configured partitions")
        for partition, values in raw["partitions"].items():
            path_component(partition)
            if not isinstance(values, dict) or set(values) - {"cpus", "memory_mib", "gpus", "gpu_model", "ci", "gres_type"}:
                raise ValueError("invalid institutional partition configuration")
            limits = [values[key] for key in ("cpus", "memory_mib", "gpus")]
            if any(type(limit) is not int or limit < 0 for limit in limits):
                raise ValueError("institutional resource limits must be nonnegative integers")
            model, ci = values.get("gpu_model"), values.get("ci", False)
            gres_type = values.get("gres_type")
            if model is not None:
                path_component(model)
            if gres_type is not None:
                path_component(gres_type)
            if type(ci) is not bool or (model is None and limits[2]) or (ci and model is not None):
                raise ValueError("invalid GPU model or CI partition")
            partitions[partition] = Partition_Config(*limits, gpu_model=model, ci=ci, gres_type=gres_type)
        pools[name] = Pool_Config(name, target, **paths, account=raw.get("account"), qos=raw.get("qos"),
                                  gpu_request=gpu_request, gpu_type=raw.get("gpu_type"), partitions=partitions,
                                  compute_accounts=accounts)
    return pools
