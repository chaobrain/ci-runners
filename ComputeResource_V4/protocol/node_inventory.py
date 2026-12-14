"""Shared inventory capacity validation and atomic updates."""
from __future__ import annotations

from collections import Counter
import copy
import os
from pathlib import Path
import re
import tempfile
import tomllib


def durable_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


def cpu_indices(value: str, total: int) -> set[int]:
    result = set()
    for part in value.split(",") if value else ():
        if not re.fullmatch(r"\d+(?:-\d+)?", part):
            raise ValueError("invalid base CPU reservation")
        first, last = int(part.split("-")[0]), int(part.split("-")[-1])
        if not 0 <= first <= last < total:
            raise ValueError("base CPU reservation outside node topology")
        result.update(range(first, last + 1))
    return result


def capacity_config(node: dict) -> dict:
    """Keep hardware topology and base reservations; add whole-core CPU caps."""
    values = [node[k] for k in ("sockets", "cores_per_socket", "threads_per_core", "memory_mb")]
    if any(type(n) is not int or n < 1 for n in values):
        raise ValueError("invalid node hardware capacity")
    sockets, cores, threads, memory = values
    total = sockets * cores * threads
    baseline = cpu_indices(node.get("cpu_spec_list", ""), total)
    reserved_cores = {index // threads for index in baseline}
    base_cpu_limit = total - len(reserved_cores) * threads
    base_memory = node.get("mem_spec_limit_mb", 0)
    if type(base_memory) is not int or not 0 <= base_memory < memory:
        raise ValueError("invalid base memory reservation")
    cpu_limit = node.get("cpu_limit", base_cpu_limit)
    memory_limit = node.get("memory_limit_mib", memory - base_memory)
    if (type(cpu_limit) is not int or not 0 < cpu_limit <= base_cpu_limit or cpu_limit % threads
            or type(memory_limit) is not int or not 0 < memory_limit <= memory - base_memory):
        raise ValueError("invalid node capacity limit for base reservations or CPU topology")
    extra = (base_cpu_limit - cpu_limit) // threads
    available = [core for core in reversed(range(sockets * cores)) if core not in reserved_cores]
    extra_indices = {core * threads + offset for core in available[:extra] for offset in range(threads)}
    specialized = baseline | extra_indices
    return {"cpu_limit": cpu_limit, "memory_limit_mib": memory_limit,
            "cpu_spec_list": ",".join(str(i) for i in sorted(specialized)),
            "mem_spec_limit_mb": memory - memory_limit}


def node_arguments(name: str, node: dict, *, features=None) -> list[str]:
    """Single source of truth for native dynamic node creation."""
    cap = capacity_config(node)
    args = [f"NodeName={name}", "State=EXTERNAL", f"Sockets={node['sockets']}",
            f"CoresPerSocket={node['cores_per_socket']}", f"ThreadsPerCore={node['threads_per_core']}",
            f"RealMemory={node['memory_mb']}"]
    if node.get("address"):
        args.append(f"NodeAddr={node['address']}")
    if features is None:
        features = list(dict.fromkeys([*node.get("features", []), "ci_general"]))
    if features:
        args.append("Features=" + ",".join(features))
    if cap["cpu_spec_list"]:
        args.append(f"CpuSpecList={cap['cpu_spec_list']}")
    if cap["mem_spec_limit_mb"]:
        args.append(f"MemSpecLimit={cap['mem_spec_limit_mb']}")
    counts = Counter()
    for group in node.get("gpu_groups", []):
        counts[group["gres_type"]] += len(group["device_minors"])
    if counts:
        args.append("Gres=" + ",".join(f"gpu:{model}:{count}" for model, count in counts.items()))
    return args


def read_inventory(path: Path) -> dict:
    with path.open("rb") as stream:
        return tomllib.load(stream)


def Inventory_Validate(inventory: dict) -> dict:
    """Validate the same hardware and partition fields used by Slurm startup."""
    for name, node in inventory["nodes"].items():
        capacity_config(node)
        minors = []
        for group in node.get("gpu_groups", []):
            if "gres_type" not in group:
                raise ValueError(f"missing GPU type for {name}")
            if len(group["gpu_indices"]) != len(group["device_minors"]):
                raise ValueError(f"invalid GPU mapping for {name}")
            minors.extend(group["device_minors"])
        if len(minors) != len(set(minors)):
            raise ValueError(f"duplicate GPU file for {name}")
    for name, partition in inventory["partitions"].items():
        if not set(partition["nodes"]) <= inventory["nodes"].keys():
            raise ValueError(f"unknown node in partition {name}")
        if "priority_tier" in partition and (
            type(partition["priority_tier"]) is not int or not 0 <= partition["priority_tier"] <= 65533
        ):
            raise ValueError(f"invalid priority_tier in partition {name}")
        if "exclusive" in partition and partition["exclusive"] not in ("NO", "NODE"):
            raise ValueError(f"invalid exclusive mode in partition {name}")
    return inventory


def render_capacity(original: str, node: str, cpu: int, memory: int) -> tuple[str, dict]:
    """Edit only the target table, preserving all other fields and comments."""
    parsed = tomllib.loads(original)
    if node not in parsed.get("nodes", {}):
        raise ValueError("unknown inventory node")
    expected = copy.deepcopy(parsed)
    expected["nodes"][node].update(cpu_limit=cpu, memory_limit_mib=memory)
    capacity_config(expected["nodes"][node])
    lines = original.splitlines(keepends=True)
    start = None
    for i, line in enumerate(lines):
        if not line.lstrip().startswith("[") or line.lstrip().startswith("[["):
            continue
        try:
            header = tomllib.loads(line)
        except tomllib.TOMLDecodeError:
            continue
        if header == {"nodes": {node: {}}}:
            start = i + 1
            break
    if start is None:
        raise ValueError("node must have a dedicated inventory table")
    end = next((i for i in range(start, len(lines)) if lines[i].lstrip().startswith("[")), len(lines))
    body = [line for line in lines[start:end]
            if not re.match(r"^\s*(cpu_limit|memory_limit_mib)\s*=", line)]
    # Keep the table header and every other node/partition untouched.
    prefix = lines[:start]
    if prefix and not prefix[-1].endswith("\n"):
        prefix[-1] += "\n"
    data = "".join(prefix + [f"cpu_limit = {cpu}\n", f"memory_limit_mib = {memory}\n"] + body + lines[end:])
    if tomllib.loads(data) != expected:
        raise ValueError("cannot safely update inventory table")
    return data, capacity_config(expected["nodes"][node])


def set_capacity(path: Path, node: str, cpu: int, memory: int) -> dict:
    data, cap = render_capacity(path.read_text(encoding="utf-8"), node, cpu, memory)
    durable_write(path, data.encode())
    return cap


def Inventory_Prepare(source: Path, target: Path) -> str:
    """Validate the inventory with existing runtime caps before writing it."""
    data = source.read_text(encoding="utf-8")
    incoming = tomllib.loads(data)
    if target.is_file():
        saved = read_inventory(target)
        for node, config in saved["nodes"].items():
            if node not in incoming["nodes"]:
                continue
            if "cpu_limit" in config or "memory_limit_mib" in config:
                cap = capacity_config(config)
                data, _ = render_capacity(data, node, cap["cpu_limit"], cap["memory_limit_mib"])
    Inventory_Validate(tomllib.loads(data))
    return data


def install_inventory(source: Path, target: Path) -> None:
    """Preserve existing runtime caps across ordinary bundle re-installation."""
    durable_write(target, Inventory_Prepare(source, target).encode())
