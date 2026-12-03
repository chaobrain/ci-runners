#!/usr/bin/env python3
"""External Slurm submitter. Only the serve process owns CI/Slurm state."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shlex
import shutil
import signal
import socket
import sys
import tarfile
import tempfile
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import tomllib

from ci_slurm_output import SlurmOutput
from test_map_store import write_selection
from workflow_report import organize_report, validate_reporting

JSON_LINE_LIMIT = 64 * 1024 * 1024
ACTIVE_SLURM_STATES = {"PENDING", "CONFIGURING", "RUNNING"}
GENERAL_FEATURE = "ci_general"
GPU_MONITOR_INTERVAL = 3.0
GPU_STATUS_TTL = 9.0
GPU_DRAIN_REASON = "ci_gpu_occupancy"
EXCLUSIVE_CLEANUP_GRACE_MINUTES = 2
TERMINAL_SLURM_STATES = {
    "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL",
    "OUT_OF_MEMORY", "PREEMPTED", "REVOKED", "TIMEOUT",
}


def path_component(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value) or value in {".", ".."}:
        raise ValueError(f"invalid path component: {value!r}")
    return value


def device_feature(value: str) -> str:
    """A device selector names one stable feature, not a constraint expression."""
    feature = path_component(value)
    if feature == GENERAL_FEATURE:
        raise ValueError(f"{GENERAL_FEATURE} is reserved for ordinary CI admission")
    return feature


def device_filter_features(context: dict) -> frozenset[str]:
    labels = context.get("device_filter", [])
    if not isinstance(labels, list):
        raise ValueError("device_filter must be a list of device features")
    return frozenset(device_feature(label) for label in labels)


def workflow_identifier(context: dict) -> str:
    started_at = context["workflow_started_at"]
    if not re.fullmatch(r"[0-9]{8}-[0-9]{6}", started_at):
        raise ValueError("workflow_started_at must use YYYYMMDD-HHMMSS")
    repository = path_component(context["repository_name"])
    name = re.sub(r"[^A-Za-z0-9_.-]+", "-", context["workflow_name"]).strip("-.")
    return f"{started_at}-{repository}-{path_component(name)}-{uuid4().hex}"


@dataclass(frozen=True)
class SubmitterConfig:
    core_root: Path
    slurm_bin_dir: Path
    slurm_conf_path: Path
    executor_names: frozenset[str]
    poll_interval: float = 5.0
    cpu_partitions: str = ""
    gpu_partitions: str = ""
    executors: dict[str, dict] = field(default_factory=dict)

    @property
    def submitter_socket_path(self) -> Path:
        return self.core_root / "runner" / "submitter" / "submitter.sock"

    @property
    def repository_source_root(self) -> Path:
        return self.core_root / "runner" / "source"

    @property
    def workflow_result_root(self) -> Path:
        return self.core_root / "result"

    @property
    def ssh_root(self) -> Path:
        return self.core_root / "ssh"

    @property
    def exclusive_owner_root(self) -> Path:
        return self.core_root / "persistent" / "exclusive_owners"


def load_submitter_config(config_path: Path) -> SubmitterConfig:
    with config_path.open("rb") as stream:
        settings = tomllib.load(stream)
    poll_interval = float(settings.get("poll_interval", 5))
    if poll_interval <= 0:
        raise ValueError("poll_interval must be positive")
    names = frozenset(path_component(name) for name in settings["executor_names"])
    if not names:
        raise ValueError("executor_names is empty")
    return SubmitterConfig(
        core_root=Path(settings["core_root"]).expanduser().resolve(),
        slurm_bin_dir=Path(settings["slurm_bin_dir"]).expanduser().resolve(),
        slurm_conf_path=Path(settings["slurm_conf_path"]).expanduser().resolve(),
        executor_names=names,
        poll_interval=poll_interval,
        cpu_partitions=settings.get("cpu_partitions", ""),
        gpu_partitions=settings.get("gpu_partitions", ""),
        executors=settings.get("executors", {}),
    )


def encode_message(message: dict) -> bytes:
    return (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")


async def read_message(reader: asyncio.StreamReader) -> dict | None:
    line = await reader.readline()
    if not line:
        return None
    message = json.loads(line)
    if not isinstance(message, dict):
        raise ValueError("expected a JSON object")
    return message


async def send_message(writer: asyncio.StreamWriter, message: dict) -> None:
    writer.write(encode_message(message))
    await writer.drain()


def executor_ssh_command(config: SubmitterConfig, executor_name: str, *args: str) -> list[str]:
    settings = config.executors[executor_name]
    identity = config.ssh_root / executor_name / "id_ed25519"
    remote_program = str(Path(settings["executor_root"]) / "executor/run.sh")
    return [
        "ssh", "-T", "-i", str(identity), "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
        settings["ssh_target"], shlex.join([remote_program, *args]),
    ]


def archive_repository(source: Path, stream) -> None:
    with tarfile.open(fileobj=stream, mode="w|") as archive:
        for entry in sorted(source.iterdir()):
            archive.add(entry, arcname=entry.name)
    stream.seek(0)


def extract_executor_report(stream, destination: Path) -> None:
    stream.seek(0)
    destination.mkdir()
    with tarfile.open(fileobj=stream, mode="r|*") as archive:
        archive.extractall(path=destination, filter="data")


async def stop_ssh_process(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    try:
        process.terminate()
    except ProcessLookupError:
        return
    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except TimeoutError:
        process.kill()
        await process.wait()


def expand_slurm_ids(text: str) -> list[int]:
    values = []
    for component in text.split(","):
        if not re.fullmatch(r"\d+(?:-\d+)?", component):
            raise ValueError(f"invalid Slurm resource index list: {text!r}")
        bounds = component.split("-")
        first, last = int(bounds[0]), int(bounds[-1])
        if last < first:
            raise ValueError(f"invalid Slurm resource range: {component}")
        values.extend(range(first, last + 1))
    if len(values) != len(set(values)):
        raise ValueError(f"duplicate Slurm resource index: {text!r}")
    return values


def parse_slurm_job_allocation(output: str, requested_resources: dict) -> dict:
    """Read actual allocation, not the requested CPU/GPU counts.

    Slurm prints one detail line per node with -dd. Mem is in MiB.
    """
    lines = re.findall(
        r"^\s*Nodes=(\S+)[ \t]+CPU_IDs=(\S+)[ \t]+Mem=(\d+)[ \t]+GRES=([^\n]*)$",
        output,
        flags=re.MULTILINE,
    )
    if len(lines) != 1:
        raise ValueError("expected an allocated single-node Slurm job")
    node, cpu_ids, memory, gres = lines[0]
    executor_name = path_component(node)
    cpus = expand_slurm_ids(cpu_ids)
    gpus: list[int] = []
    # Entries have the form gpu:TYPE:COUNT(IDX:0,2-3), including their
    # internal commas. Parse each entire entry rather than splitting on comma.
    gpu_entries = re.findall(r"gpu(?::[^:(), ]+)?:(\d+)(?:\(IDX:([^)]*)\))?", gres)
    for count_text, indices in gpu_entries:
        count = int(count_text)
        if count == 0:
            continue
        if not indices:
            raise ValueError(f"assigned GPUs have no concrete GRES indices: {gres!r}")
        ids = expand_slurm_ids(indices)
        if len(ids) != count:
            raise ValueError(f"GPU allocation count does not match indices: {gres!r}")
        gpus.extend(ids)
    requested_gpus = int(requested_resources.get("gpus", 0))
    exclusive = requested_resources.get("exclusive") is True
    if len(gpus) != len(set(gpus)) or (len(gpus) < requested_gpus if exclusive else len(gpus) != requested_gpus):
        raise ValueError(f"unexpected GPU allocation: {gres!r}")
    if len(cpus) < int(requested_resources["cpus"]):
        raise ValueError("allocated CPUs are fewer than requested")
    allocation = {
        "executor_name": executor_name,
        "cpu_ids": cpus,
        "gpu_ids": gpus,
        "memory": int(memory),
    }
    if exclusive:
        if int(memory) <= 0:
            raise ValueError("exclusive allocation has no allocated memory")
        # The requested minutes are the execution budget, including setup.
        # Slurm receives additional cleanup time. Use its actual start time,
        # not the time the executor eventually receives the task.
        start_time = re.search(r"(?<!\S)StartTime=(\S+)", output)
        end_time = re.search(r"(?<!\S)EndTime=(\S+)", output)
        if start_time is None or end_time is None:
            raise ValueError("exclusive allocation has no Slurm StartTime/EndTime")
        try:
            deadline = datetime.fromisoformat(start_time[1]).timestamp() + requested_resources["minutes"] * 60
            hard_deadline = datetime.fromisoformat(end_time[1]).timestamp()
        except (ValueError, OverflowError, OSError) as exc:
            raise ValueError("invalid exclusive allocation StartTime/EndTime") from exc
        if hard_deadline < deadline + EXCLUSIVE_CLEANUP_GRACE_MINUTES * 60:
            raise ValueError("exclusive allocation has insufficient execution/cleanup time")
        allocation["deadline_epoch"] = deadline
    return allocation


def slurm_resource_args(config: SubmitterConfig, resources: dict) -> list[str]:
    cpus, gpus, minutes = (resources[key] for key in ("cpus", "gpus", "minutes"))
    if any(type(value) is not int for value in (cpus, gpus, minutes)) or cpus < 1 or gpus < 0 or minutes < 1:
        raise ValueError("invalid Slurm CPU/GPU/time request")
    memory = resources["memory"]
    exclusive = resources.get("exclusive", False)
    if type(exclusive) is not bool:
        raise ValueError("exclusive must be a boolean")
    if not isinstance(memory, str) or not (
        exclusive and memory == "0" or re.fullmatch(r"[1-9]\d*[KMGTP]?", memory, re.I)
    ):
        raise ValueError("invalid Slurm memory request")
    partition = resources.get("partition") or (config.gpu_partitions if gpus else config.cpu_partitions)
    if not partition:
        raise ValueError("no Slurm partition specified or configured for this resource request")
    args = [
        "--nodes=1", "--ntasks=1", f"--cpus-per-task={cpus}", f"--mem={memory}",
        f"--time={minutes + EXCLUSIVE_CLEANUP_GRACE_MINUTES if exclusive else minutes}", f"--partition={partition}",
    ]
    if exclusive:
        args.append("--exclusive")
    node = resources.get("node")
    if node and node != "auto":
        args.append(f"--nodelist={node}")
    feature = device_feature(resources["device"]) if "device" in resources else GENERAL_FEATURE
    # Our static Slurm node features are parsed left-to-right. Appending an
    # AND applies admission to the entire existing expression, including ORs,
    # without introducing unsupported nested parentheses.
    constraint = resources.get("constraint")
    args.append(f"--constraint={constraint}&{feature}" if constraint else f"--constraint={feature}")
    for key in ("account", "qos"):
        if resources.get(key):
            args.append(f"--{key}={resources[key]}")
    if gpus:
        gres_type = resources.get("gpu_group") or resources.get("gpu_type")
        args.append(f"--gres=gpu:{gres_type}:{gpus}" if gres_type else f"--gres=gpu:{gpus}")
    return args


@dataclass(frozen=True)
class NodeFeatures:
    available: frozenset[str]
    active: frozenset[str]


def parse_slurm_node_features(output: str) -> dict[str, NodeFeatures]:
    """Preserve available and active hardware features independently."""
    def labels(value: str) -> frozenset[str]:
        return frozenset() if value in ("", "(null)") else frozenset(value.split(","))

    result = {}
    for line in output.splitlines():
        fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
        if "NodeName" not in fields:
            continue
        node = path_component(fields["NodeName"])
        result[node] = NodeFeatures(labels(fields["AvailableFeatures"]), labels(fields["ActiveFeatures"]))
    return result


def parse_slurm_gpu_indices(output: str) -> dict[str, frozenset[int]]:
    """Enumerate the configured device indices (not just allocated GPUs).

    The private controller configures each GPU with a device File. Its GRES
    indices are node-local indices over all GPU types, not CUDA ordinals.
    """
    result = {}
    for line in output.splitlines():
        node_field = re.match(r"\s*NodeName=(\S+)", line)
        if node_field is None:
            continue
        node = path_component(node_field[1])
        gres_field = re.search(r"(?:^|\s)Gres=(\S+)", line)
        if gres_field is None or node in result:
            raise ValueError(f"invalid GPU inventory for {node}")
        count = 0
        # Socket affinity such as (S:0,2-3) can contain commas itself.
        for entry in re.split(r",(?![^()]*\))", gres_field[1]):
            if entry == "gpu" or entry.startswith("gpu:"):
                match = re.fullmatch(r"gpu(?::[^:(),]+)?:(\d+)(?:\([^()]*\))*", entry)
                if match is None:
                    raise ValueError(f"invalid configured GPU GRES for {node}: {entry!r}")
                count += int(match[1])
        result[node] = frozenset(range(count))
    return result


def parse_slurm_drained_gpus(output: str) -> dict[tuple[str, int], str]:
    """Read native 26.11 device drains, including typed GRES and index ranges."""
    result = {}
    if output.strip() == "No drained TRES in the system":
        return result
    for line in output.splitlines():
        if not line.strip():
            continue
        # The Reason field is last, and may contain spaces and quotes. Keep it
        # verbatim: only our exact (unquoted, single-word) marker is ours.
        fields_text, _, reason = line.strip().partition(" Reason=")
        fields = dict(part.split("=", 1) for part in fields_text.split())
        node = path_component(fields["NodeName"])
        tres = fields["TresName"]
        if tres != "gres/gpu" and not tres.startswith("gres/gpu:"):
            continue
        for index in expand_slurm_ids(fields["Index"]):
            key = (node, index)
            if key in result:
                raise ValueError(f"duplicate drained GPU: {key}")
            result[key] = reason
    return result


class Slurm:
    """Run client commands in the configured Slurm environment, without executing jobs."""

    def __init__(self, config: SubmitterConfig):
        self.config = config

    async def run(self, command: str, *args: str) -> str:
        env = {**os.environ, "SLURM_CONF": str(self.config.slurm_conf_path), "LC_ALL": "C",
               "SLURM_TIME_FORMAT": "standard"}
        # Do not allow inherited sbatch/squeue options to replace CI options.
        env = {key: value for key, value in env.items() if not key.startswith(("SBATCH_", "SQUEUE_"))}
        process = await asyncio.create_subprocess_exec(
            str(self.config.slurm_bin_dir / command), *args,
            env=env, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
        except (TimeoutError, asyncio.CancelledError):
            if process.returncode is None:
                process.kill()
                await process.wait()
            raise
        if process.returncode:
            message = (stderr or stdout).decode(errors="replace").strip()
            raise RuntimeError(f"{command}: {message or process.returncode}")
        return stdout.decode(errors="replace")

    async def submit_slurm_external_job(self, requested_resources: dict, workflow_id: str, ci_task_id: str) -> int:
        output = await self.run(
            "sbatch", "--external", "--parsable", *slurm_resource_args(self.config, requested_resources),
            f"--job-name={workflow_id}-{ci_task_id}", f"--comment=workflow={workflow_id} task={ci_task_id}",
        )
        job_id = output.strip().split(";", 1)[0]
        if not re.fullmatch(r"[1-9]\d*", job_id):
            raise RuntimeError(f"sbatch returned no valid job ID: {output.strip()}")
        return int(job_id)

    async def query_slurm_jobs(self, job_ids: set[int]) -> dict[int, str]:
        if not job_ids:
            return {}
        output = await self.run("squeue", "--noheader", "--states=all", "--format=%i|%T")
        states = {}
        for line in output.splitlines():
            job_id, separator, state = line.strip().partition("|")
            if separator and job_id.isdecimal() and int(job_id) in job_ids:
                states[int(job_id)] = state.strip()
        return states

    async def read_slurm_job_allocation(self, slurm_job_id: int, requested_resources: dict) -> dict:
        output = await self.run("scontrol", "show", "job", "-dd", str(slurm_job_id))
        return parse_slurm_job_allocation(output, requested_resources)

    async def release_slurm_job(self, slurm_job_id: int) -> None:
        await self.run("scancel", str(slurm_job_id))

    async def read_node_features(self, node: str | None = None) -> dict[str, NodeFeatures]:
        names = self.config.executor_names if node is None else frozenset({node})
        args = () if node is None else (node,)
        output = await self.run("scontrol", "show", "nodes", *args, "-o")
        try:
            nodes = parse_slurm_node_features(output)
        except (KeyError, ValueError) as exc:
            raise RuntimeError(f"invalid Slurm node feature report: {exc}") from exc
        missing = names - nodes.keys()
        if missing:
            raise RuntimeError("Slurm has not registered CI nodes: " + ", ".join(sorted(missing)))
        return {name: nodes[name] for name in sorted(names)}

    async def set_node_general(self, node: str, enabled: bool, current: NodeFeatures | None = None) -> None:
        """Toggle admission without changing any hardware features."""
        if current is None:
            current = (await self.read_node_features(node))[node]
        # Slurm requires ActiveFeatures to be a subset of AvailableFeatures.
        # Remove in active/available order and restore in the reverse order.
        fields = [("AvailableFeatures", current.available), ("ActiveFeatures", current.active)]
        for key, old in fields if enabled else reversed(fields):
            wanted = old | {GENERAL_FEATURE} if enabled else old - {GENERAL_FEATURE}
            if wanted != old:
                await self.run("scontrol", "update", f"NodeName={node}", f"{key}={','.join(sorted(wanted))}")

    async def read_gpu_indices(self) -> dict[str, frozenset[int]]:
        output = await self.run("scontrol", "show", "nodes", "-o")
        try:
            nodes = parse_slurm_gpu_indices(output)
        except (KeyError, ValueError) as exc:
            raise RuntimeError(f"invalid Slurm GPU inventory: {exc}") from exc
        missing = self.config.executor_names - nodes.keys()
        if missing:
            raise RuntimeError("Slurm has not registered CI nodes: " + ", ".join(sorted(missing)))
        return {name: nodes[name] for name in sorted(self.config.executor_names)}

    async def read_drained_gpus(self) -> dict[tuple[str, int], str]:
        output = await self.run("scontrol", "show", "drainedtres", "TresName=gres/gpu")
        try:
            return parse_slurm_drained_gpus(output)
        except (KeyError, ValueError) as exc:
            raise RuntimeError(f"invalid Slurm GPU drain report: {exc}") from exc

    async def set_gpu_drained(self, node: str, index: int, drained: bool) -> None:
        if node not in self.config.executor_names or type(index) is not int or index < 0:
            raise ValueError("invalid CI GPU selector")
        args = ("Action=Drain", f"Reason={GPU_DRAIN_REASON}") if drained else ("Action=Resume",)
        await self.run("scontrol", "update", "TresName=gres/gpu",
                       f"NodeName={node}", f"Index={index}", *args)


STATUS_NULL = {"", "(null)", "N/A", "None"}


def status_records(output: str, key: str) -> dict:
    """Select fields from scontrol's one-line-per-record output."""
    result = {}
    for line in output.splitlines():
        if not line.strip():
            continue
        fields = {}
        for field, value in re.findall(r"(?<!\S)([A-Za-z][A-Za-z0-9_]*)=(\S*)", line):
            # An operator's free-form drain reason can contain key=value text.
            fields.setdefault(field, value)
        name = fields.get(key)
        if not name or name in result:
            raise ValueError(f"Invalid Slurm {key} report")
        result[name] = fields
    return result


def status_labels(value: str) -> list[str]:
    return [] if value in STATUS_NULL else sorted(set(value.split(",")))


def gpu_entries(value: str):
    if value in STATUS_NULL:
        return
    # GRES affinity and allocated index lists can themselves contain commas.
    for entry in re.split(r",(?![^()]*\))", value):
        if entry != "gpu" and not entry.startswith("gpu:"):
            continue
        match = re.fullmatch(r"gpu(?::([^:(),]+))?:(\d+)((?:\([^()]*\))*)", entry)
        if match is None:
            raise ValueError("Invalid Slurm GPU report")
        yield match[1] or "untyped", int(match[2]), match[3]


def gpu_resources(node: dict, drained: set[int]) -> dict:
    models = Counter()
    for model, count, _ in gpu_entries(node.get("Gres", "")):
        models[model] += count
    total = sum(models.values())
    if total and "GresUsed" not in node:
        raise ValueError("Slurm did not report detailed GPU allocations")
    allocated = set()
    for _, count, details in gpu_entries(node.get("GresUsed", "")):
        if not count:
            continue
        match = re.search(r"\(IDX:([0-9,-]+)\)", details)
        if match is None:
            raise ValueError("Slurm GPU allocations lack concrete indices")
        ids = expand_slurm_ids(match[1])
        if len(ids) != count or allocated.intersection(ids):
            raise ValueError("Invalid Slurm GPU allocation count")
        allocated.update(ids)
    indices = set(range(total))
    if not (allocated | drained) <= indices:
        raise ValueError("Allocated or drained GPU is outside the configured indices")
    return {"models": dict(sorted(models.items())), "total": total,
            "allocated_indices": sorted(allocated), "drained_indices": sorted(drained),
            "free_indices": sorted(indices - allocated - drained)}


def capacity(total: int, allocated: int) -> dict:
    if min(total, allocated) < 0:
        raise ValueError("Invalid Slurm resource capacity")
    return {"total": total, "allocated": allocated, "unallocated": max(0, total - allocated)}


def owner_exists(path: Path) -> bool:
    # An unconfirmed owner can still block dispatch after Slurm frees a node.
    # Even a truncated marker is significant; never read, modify or remove it.
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def parse_queue(output: str) -> list[dict]:
    jobs = []
    for line in output.splitlines():
        if not line.strip():
            continue
        parts = line.strip().split("|", 4)
        if len(parts) != 5 or not parts[0] or not parts[2]:
            raise ValueError("Invalid Slurm queue report")
        job_id, partitions, state, nodes, reason = parts
        # Keep the scheduler reason code, but not free-form operator details.
        reason_code = reason.split(",", 1)[0]
        jobs.append({"job_id": job_id, "partitions": status_labels(partitions), "state": state,
                     "nodes": None if nodes in STATUS_NULL else nodes,
                     "reason": None if reason in STATUS_NULL else (
                         reason_code if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", reason_code) else "Other")})
    return jobs


async def collect_resource_status(slurm: Slurm) -> dict:
    """Read a fixed, projected snapshot in the authenticated serve process."""
    node_output, partition_output, queue_output, drains = await asyncio.gather(
        slurm.run("scontrol", "show", "nodes", "-d", "-o"),
        slurm.run("scontrol", "show", "partitions", "-o"),
        slurm.run("squeue", "--noheader", "--states=all", "--format=%i|%P|%T|%N|%r"),
        slurm.read_drained_gpus(),
    )
    nodes = status_records(node_output, "NodeName")
    partitions = status_records(partition_output, "PartitionName")
    names = slurm.config.executor_names
    if not names <= nodes.keys():
        raise ValueError("Slurm has not reported every registered CI node")
    result = []
    for name in sorted(names):
        node = nodes[name]
        cpu = capacity(int(node.get("CPUEfctv", node["CPUTot"])), int(node["CPUAlloc"]))
        memory = capacity(int(node["RealMemory"]) - int(node.get("MemSpecLimit", "0")), int(node["AllocMem"]))
        gpus = gpu_resources(node, {index for (key, index) in drains if key == name})
        features = status_labels(node.get("ActiveFeatures", ""))
        result.append({"node": name, "state": node["State"],
                       "partitions": status_labels(node.get("Partitions", "")),
                       "features": features, "cpu": cpu, "memory_mib": memory, "gpu": gpus,
                       "exclusive_owner": owner_exists(slurm.config.exclusive_owner_root / f"{name}.json"),
                       "ci_general": GENERAL_FEATURE in features})
    return {"version": 1, "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "partitions": {name: {"state": part["State"], "priority_tier": part.get("PriorityTier"),
                                  "exclusive": part.get("Exclusive")} for name, part in partitions.items()},
            "nodes": result, "jobs": parse_queue(queue_output)}


@dataclass
class SlurmJob:
    slurm_job_id: int
    workflow_id: str
    ci_task: dict
    slurm_allocation: dict | None = None
    dispatched_to_executor: bool = False
    execution_exit_code: int | None = None
    finished: bool = False
    allocation_released: bool = False
    submitted_at: float = field(default_factory=time.monotonic)
    allocated_at: float | None = None
    latest_progress: dict = field(default_factory=dict)
    conclusion: str = ""
    exclusive_release_in_flight: bool = False
    exclusive_release_requested: bool = False
    exclusive_release_error_recorded: bool = False
    exclusive_owner_error_recorded: bool = False
    exclusive_channel_lost: bool = False
    exclusive_deadline_expired: bool = False

    @property
    def exclusive(self) -> bool:
        return self.ci_task["resources"].get("exclusive") is True

    def snapshot(self) -> dict:
        allocation = self.slurm_allocation or {}
        requested = self.ci_task["resources"]
        state = self.conclusion or (
            "RUNNING" if self.latest_progress else "ALLOCATED" if self.dispatched_to_executor else "QUEUED"
        )
        return {
            "task_id": self.ci_task["task_id"], "job_id": self.slurm_job_id,
            "executor_name": allocation.get("executor_name", ""), "state": state,
            "requested_resources": {key: requested[key] for key in ("cpus", "memory", "gpus", "minutes", "exclusive") if key in requested},
            "allocation": {
                "cpus": len(allocation["cpu_ids"]), "gpus": len(allocation["gpu_ids"]),
                "memory_mib": allocation["memory"],
            } if allocation else {},
            "queue_seconds": round(self.allocated_at - self.submitted_at, 1) if self.allocated_at is not None else None,
            "elapsed_seconds": self.latest_progress.get("elapsed_seconds"),
            "progress": self.latest_progress, "exit_code": self.execution_exit_code,
        }


@dataclass
class Workflow:
    workflow_id: str
    repository_name: str
    ci_checkout_dir: Path
    repository_source_dir: Path
    ci_task_list: list[dict]
    workflow_report_steps: list[dict]
    workflow_result_dir: Path
    ci_return_stream: asyncio.StreamWriter
    reporting: dict | None = None
    device_filter: frozenset[str] = field(default_factory=frozenset)
    device_filter_nodes: set[str] = field(default_factory=set)
    slurm_job_ids: list[int] = field(default_factory=list)
    participating_executor_names: set[str] = field(default_factory=set)
    received_report_executor_names: set[str] = field(default_factory=set)
    source_transfers_in_flight: set[str] = field(default_factory=set)
    workflow_phase: str = "QUEUED"
    submission_complete: bool = False
    source_prepared: bool = False
    cancelled: bool = False
    errors: list[str] = field(default_factory=list)
    finalizing: bool = False
    issues: list[dict] = field(default_factory=list)
    report_states: dict[str, str] = field(default_factory=dict)
    started_at: float = field(default_factory=time.monotonic)
    last_heartbeat: float = field(default_factory=time.monotonic)
    exclusive: bool = False
    exclusive_report_started: bool = False
    exclusive_report_received: bool = False
    exclusive_report_error: str | None = None
    exclusive_cleanup_confirmed: bool = False
    exclusive_cleanup_error: str | None = None
    exclusive_completion_in_flight: bool = False

    def add_error(self, kind: str, message: str, **details) -> None:
        # Keep the original error list and success predicate for old clients.
        self.errors.append(message)
        self.issues.append({"kind": kind, "message": message, **details})


class Submitter:
    """All state transitions happen on the serve process's asyncio event loop."""

    def __init__(self, config: SubmitterConfig, slurm: Slurm | None = None):
        self.config = config
        self.slurm = slurm if slurm is not None else Slurm(config)
        self.pending_workflow_queue: deque[str] = deque()
        self.workflows_by_id: dict[str, Workflow] = {}
        self.slurm_jobs_by_id: dict[int, SlurmJob] = {}
        self.executor_channels_by_name: dict[str, asyncio.StreamWriter] = {}
        self.connecting_executor_names: set[str] = set()
        self.background_tasks: set[asyncio.Task] = set()
        self.report_command_lock = asyncio.Lock()
        self.device_filter_lock = asyncio.Lock()
        self.device_filter_tokens: dict[str, set[str]] = {}
        # A failed restoration is kept for a subsequent cleanup attempt.
        self.device_filter_restore_pending: set[str] = set()
        self.gpu_indices: dict[str, frozenset[int]] = {}
        self.gpu_status: dict[str, tuple[float, dict[int, str]]] = {}
        self.gpu_status_changed = asyncio.Event()
        # Once an exclusive allocation is assigned, keep this device closed
        # to other dispatches until that executor proves its cleanup is done
        # and the allocation is released, even if Slurm times it out earlier.
        self.exclusive_node_owners: dict[str, int] = {}
        self.stale_exclusive_nodes: set[str] = set()
        self.exclusive_deadline_handles: dict[int, asyncio.TimerHandle] = {}
        self.executor_connection_tasks: dict[str, asyncio.Task] = {}
        self.executor_transfer_tasks: dict[str, set[asyncio.Task]] = {}

    def exclusive_owner_path(self, node: str) -> Path:
        return self.config.exclusive_owner_root / f"{path_component(node)}.json"

    def initialize_exclusive_owners(self) -> None:
        # A previous submitter may have lost its executor before it received
        # cleanup confirmation. Old workflows are not recovered on restart;
        # the durable markers instead keep these nodes closed to dispatch.
        for node in self.config.executor_names:
            marker = self.exclusive_owner_path(node)
            try:
                marker.lstat()
            except FileNotFoundError:
                continue
            self.stale_exclusive_nodes.add(node)
            print(f"exclusive owner for {node} needs recovery: {marker}; "
                  "verify the old allocation and scope have stopped before clearing it", file=sys.stderr)

    @staticmethod
    def sync_directory(path: Path) -> None:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def reserve_exclusive_owner(self, job: SlurmJob, node: str) -> None:
        if self.exclusive_node_owners.get(node) == job.slurm_job_id:
            return
        marker = self.exclusive_owner_path(node)
        marker.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            with marker.open("x", encoding="utf-8") as stream:
                # Even a truncated marker is fail-closed after a crash.
                self.exclusive_node_owners[node] = job.slurm_job_id
                json.dump({"workflow_id": job.workflow_id, "job_id": job.slurm_job_id}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            self.sync_directory(marker.parent)
            self.sync_directory(marker.parent.parent)
            self.sync_directory(self.config.core_root)
        except FileExistsError as exc:
            self.stale_exclusive_nodes.add(node)
            raise RuntimeError(f"unconfirmed exclusive owner for {node}: {marker}") from exc

    def remove_exclusive_owner_marker(self, workflow: Workflow, job: SlurmJob, node: str) -> bool:
        try:
            marker = self.exclusive_owner_path(node)
            marker.unlink(missing_ok=True)
            self.sync_directory(marker.parent)
        except OSError as exc:
            if not job.exclusive_owner_error_recorded:
                job.exclusive_owner_error_recorded = True
                workflow.add_error("infrastructure", f"could not clear exclusive owner for {node}: {exc}")
            return False
        return True

    def start_background(self, coroutine) -> asyncio.Task:
        task = asyncio.create_task(coroutine)
        self.background_tasks.add(task)
        task.add_done_callback(self.background_tasks.discard)
        return task

    def start_executor_transfer(self, executor_name: str, coroutine) -> None:
        # Ordinary transfers still have their original lifetime. Track them
        # so an exclusive deadline can abort any transfer obstructing the
        # exclusive executor, including a previous workflow's report.
        task = self.start_background(coroutine)
        transfers = self.executor_transfer_tasks.setdefault(executor_name, set())
        transfers.add(task)
        task.add_done_callback(transfers.discard)

    def cancel_exclusive_deadline(self, job: SlurmJob) -> None:
        handle = self.exclusive_deadline_handles.pop(job.slurm_job_id, None)
        if handle is not None:
            handle.cancel()

    def arm_exclusive_deadline(self, job: SlurmJob, delay: float) -> None:
        if job.exclusive_channel_lost or job.exclusive_deadline_expired:
            return
        if self.workflows_by_id[job.workflow_id].exclusive_cleanup_confirmed:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, delay)
        existing = self.exclusive_deadline_handles.get(job.slurm_job_id)
        if existing is not None and existing.when() <= deadline:
            return
        self.cancel_exclusive_deadline(job)
        self.exclusive_deadline_handles[job.slurm_job_id] = loop.call_at(
            deadline, self.exclusive_deadline_reached, job.slurm_job_id,
        )

    def exclusive_deadline_reached(self, job_id: int) -> None:
        self.exclusive_deadline_handles.pop(job_id, None)
        self.start_background(self.expire_exclusive_workflow(self.slurm_jobs_by_id[job_id]))

    async def expire_exclusive_workflow(self, job: SlurmJob) -> None:
        workflow = self.workflows_by_id[job.workflow_id]
        if workflow.exclusive_cleanup_confirmed or job.exclusive_deadline_expired or job.exclusive_channel_lost:
            return
        node = job.slurm_allocation["executor_name"]
        if self.exclusive_node_owners.get(node) != job.slurm_job_id:
            return
        job.exclusive_deadline_expired = True
        reason = f"exclusive Job {job.slurm_job_id} cleanup deadline exceeded on {node}; node remains isolated"
        if workflow.cancelled:
            # Preserve the cleanup failure even if the soft timeout or an
            # earlier Slurm termination had already cancelled the workflow.
            workflow.add_error("infrastructure", reason)
        job.conclusion = "INFRA_ERROR"
        # Do not wait for a remote process's EOF or any stalled SSH transfer.
        # Mark the workflow failed ourselves; the durable node owner remains
        # until a human verifies the lost scope has stopped.
        writer = self.executor_channels_by_name.get(node)
        if writer is not None:
            try:
                writer.close()
            except (OSError, RuntimeError):
                pass
        connection = self.executor_connection_tasks.get(node)
        if connection is not None and not connection.done():
            connection.cancel()
        for transfer in tuple(self.executor_transfer_tasks.get(node, ())):
            transfer.cancel()
        await self.disconnect_executor_channel(node, writer, reason)

    async def send_ci_message(self, workflow: Workflow, message: dict) -> None:
        try:
            await send_message(workflow.ci_return_stream, message)
        except (OSError, RuntimeError):
            # The connection handler treats EOF as CI cancellation. The
            # executor/report processing can still finish after that EOF.
            pass

    async def log(self, workflow: Workflow, message: str, **details) -> None:
        await self.send_ci_message(workflow, {"type": "log", "message": message, **details})

    async def log_job(self, workflow: Workflow, job: SlurmJob, message: str) -> None:
        await self.log(workflow, message, event="job_state", job=job.snapshot())

    async def log_report(self, workflow: Workflow, node: str, state: str) -> None:
        workflow.report_states[node] = state
        await self.log(workflow, f"{node}: report {state.lower()}", event="report_state", node=node, state=state)

    async def handle_submitter_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request = await read_message(reader)
            if request is None:
                return
            kind = request["type"]
            if kind == "submit":
                workflow = await self.enqueue_ci_task_list(
                    request["ci_task_list"], request["ci_workflow_context"], writer,
                )
                # The connection, not the one-shot stdin JSON, is held for
                # the whole workflow. Disconnecting it cancels that workflow.
                try:
                    while workflow.workflow_phase != "FINISHED":
                        message = await read_message(reader)
                        if message is None or message.get("type") == "cancel":
                            break
                finally:
                    if workflow.workflow_phase != "FINISHED":
                        await self.cancel_ci_workflow(workflow, "CI connection closed", kind="cancelled")
            elif kind == "status":
                # A fixed one-shot read operation, never a caller-supplied
                # Slurm command, task submission or state transition.
                if request != {"type": "status"}:
                    raise ValueError("status does not accept parameters")
                try:
                    snapshot = await collect_resource_status(self.slurm)
                except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                    print(f"resource status query failed: {exc}", file=sys.stderr)
                    await send_message(writer, {"type": "status", "success": False,
                                                "error": "Slurm resource status unavailable"})
                else:
                    await send_message(writer, {"type": "status", "success": True, "snapshot": snapshot})
            else:
                raise ValueError(f"unknown submitter connection: {kind!r}")
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            try:
                await send_message(writer, {
                    "type": "result", "workflow_id": "", "success": False,
                    "report_dir": "", "job_count": 0, "errors": [str(exc)],
                })
            except OSError:
                pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def enqueue_ci_task_list(
        self, ci_task_list: list[dict], ci_workflow_context: dict, ci_return_stream: asyncio.StreamWriter,
    ) -> Workflow:
        if not isinstance(ci_task_list, list) or not ci_task_list:
            raise ValueError("CI task list is empty")
        task_ids = []
        for task in ci_task_list:
            task_ids.append(path_component(task["task_id"]))
            if not isinstance(task["command"], list) or not task["command"]:
                raise ValueError("CI task command is empty")
            slurm_resource_args(self.config, task["resources"])
        exclusive = any(task["resources"].get("exclusive") is True for task in ci_task_list)
        if exclusive and len(ci_task_list) != 1:
            raise ValueError("exclusive workflow must contain exactly one task")
        if len(set(task_ids)) != len(task_ids):
            raise ValueError("CI task IDs must be distinct")
        device_filter = device_filter_features(ci_workflow_context)
        checkout = Path(ci_workflow_context["ci_checkout_dir"]).resolve(strict=True)
        if not checkout.is_dir():
            raise ValueError("CI checkout is not a directory")
        repository_name = path_component(ci_workflow_context["repository_name"])
        reporting = validate_reporting(ci_task_list, ci_workflow_context, checkout)
        result_root = self.config.workflow_result_root
        result_root.mkdir(parents=True, exist_ok=True)
        # Keep both completed reports and in-memory workflow IDs reserved.
        # mkdir is exclusive, including when a report from an earlier daemon exists.
        for _ in range(10):
            workflow_id = workflow_identifier(ci_workflow_context)
            if workflow_id in self.workflows_by_id:
                continue
            result_dir = result_root / workflow_id
            try:
                result_dir.mkdir()
            except FileExistsError:
                continue
            break
        else:
            raise RuntimeError("could not reserve a unique workflow result directory")
        workflow = Workflow(
            workflow_id=workflow_id,
            repository_name=repository_name,
            ci_checkout_dir=checkout,
            repository_source_dir=self.config.repository_source_root / workflow_id,
            ci_task_list=ci_task_list,
            workflow_report_steps=ci_workflow_context.get("workflow_report_steps", []),
            workflow_result_dir=result_dir,
            ci_return_stream=ci_return_stream,
            reporting=reporting,
            device_filter=device_filter,
            exclusive=exclusive,
        )
        self.workflows_by_id[workflow_id] = workflow
        self.pending_workflow_queue.append(workflow_id)
        await self.send_ci_message(workflow, {
            "type": "submitted", "workflow_id": workflow_id, "report_dir": str(result_dir),
        })
        return workflow

    async def submit_queued_ci_workflows(self) -> None:
        # Every workflow owns its source and execution environments. Slurm,
        # not the repository name, determines when its tasks can run.
        while self.pending_workflow_queue:
            workflow = self.workflows_by_id[self.pending_workflow_queue.popleft()]
            if workflow.workflow_phase != "QUEUED":
                continue
            workflow.workflow_phase = "EXECUTING"
            self.start_background(self.prepare_and_submit_workflow(workflow))

    async def prepare_and_submit_workflow(self, workflow: Workflow) -> None:
        try:
            await asyncio.to_thread(
                prepare_repository_source, workflow.ci_checkout_dir, workflow.repository_source_dir,
            )
            workflow.source_prepared = True
            if not workflow.cancelled:
                await self.acquire_device_filter(workflow)
            for task in workflow.ci_task_list:
                if workflow.cancelled:
                    break
                job_id = await self.slurm.submit_slurm_external_job(
                    task["resources"], workflow.workflow_id, task["task_id"],
                )
                job = SlurmJob(job_id, workflow.workflow_id, task)
                self.slurm_jobs_by_id[job_id] = job
                workflow.slurm_job_ids.append(job_id)
                if workflow.cancelled:
                    await self.finish_undispatched_job(workflow, job)
                else:
                    await self.log_job(workflow, job, f"{task['task_id']}: submitted External Job {job_id}")
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            await self.cancel_ci_workflow(workflow, f"cannot submit workflow: {exc}")
        finally:
            workflow.submission_complete = True
            await self.request_workflow_reports(workflow)

    async def initialize_device_admission(self) -> None:
        # There are no recovered workflow tokens at submitter startup. A
        # drained restart also repairs features left by an interrupted serve.
        nodes = await self.slurm.read_node_features()
        for node, current in nodes.items():
            await self.slurm.set_node_general(node, True, current)

    async def restore_device_admission(self, node: str) -> None:
        self.device_filter_restore_pending.add(node)
        # Retry from actual state: the first scontrol may have only updated
        # one of the two feature fields before returning an error.
        for attempt in range(2):
            try:
                await self.slurm.set_node_general(node, True)
            except (OSError, RuntimeError, TimeoutError):
                if attempt:
                    raise
            else:
                self.device_filter_restore_pending.discard(node)
                return

    async def acquire_device_filter(self, workflow: Workflow) -> None:
        if not workflow.device_filter:
            return
        async with self.device_filter_lock:
            if workflow.cancelled:
                return
            nodes = await self.slurm.read_node_features()
            try:
                for node, current in nodes.items():
                    if not workflow.device_filter & current.available:
                        continue
                    if not self.device_filter_tokens.get(node):
                        # Track the transition until it succeeds so a failure
                        # halfway through the feature updates is rolled back.
                        self.device_filter_restore_pending.add(node)
                        try:
                            await self.slurm.set_node_general(node, False, current)
                        except (OSError, RuntimeError, TimeoutError):
                            try:
                                await self.restore_device_admission(node)
                            except (OSError, RuntimeError, TimeoutError) as exc:
                                workflow.add_error("infrastructure", f"could not restore device admission for {node}: {exc}")
                            raise
                        self.device_filter_restore_pending.discard(node)
                    self.device_filter_tokens.setdefault(node, set()).add(workflow.workflow_id)
                    workflow.device_filter_nodes.add(node)
            except (OSError, RuntimeError, TimeoutError):
                # Roll back this workflow's already-acquired nodes before any
                # other workflow can use the token state.
                await self._release_device_filter(workflow)
                raise
        await self.log(workflow, "Device filter acquired: " + ", ".join(sorted(workflow.device_filter_nodes)))

    async def _release_device_filter(self, workflow: Workflow) -> None:
        """Release while holding device_filter_lock, including on partial acquisition failure."""
        for node in sorted(workflow.device_filter_nodes):
            workflow.device_filter_nodes.remove(node)
            holders = self.device_filter_tokens[node]
            holders.discard(workflow.workflow_id)
            if not holders:
                del self.device_filter_tokens[node]
                try:
                    await self.restore_device_admission(node)
                except (OSError, RuntimeError, TimeoutError) as exc:
                    workflow.add_error("infrastructure", f"could not restore device admission for {node}: {exc}")

    async def release_device_filter(self, workflow: Workflow) -> None:
        if not workflow.device_filter_nodes:
            return
        async with self.device_filter_lock:
            nodes = sorted(workflow.device_filter_nodes)
            await self._release_device_filter(workflow)
        await self.log(workflow, "Device filter released: " + ", ".join(nodes))

    async def cleanup_device_admission(self) -> None:
        # Called after the server stops accepting requests and its background
        # tasks have been cancelled. An interrupted transition may not have
        # reached token registration; its pending restoration still exists.
        async with self.device_filter_lock:
            for node in sorted(set(self.device_filter_tokens) | self.device_filter_restore_pending):
                try:
                    await self.restore_device_admission(node)
                except (OSError, RuntimeError, TimeoutError) as exc:
                    print(f"Could not restore device admission for {node} during shutdown: {exc}", file=sys.stderr)
            self.device_filter_tokens.clear()
            for workflow in self.workflows_by_id.values():
                workflow.device_filter_nodes.clear()

    async def retry_device_admission_restorations(self) -> None:
        # Infrastructure failures may outlive the originating workflow. Only
        # retry these specific failed updates, never scan ordinary workflows or
        # reapply features on nodes with live tokens.
        async with self.device_filter_lock:
            for node in sorted(self.device_filter_restore_pending - self.device_filter_tokens.keys()):
                try:
                    await self.restore_device_admission(node)
                except (OSError, RuntimeError, TimeoutError) as exc:
                    print(f"Could not retry device admission for {node}: {exc}", file=sys.stderr)

    def record_gpu_status(self, node: str, raw: object) -> None:
        indices = self.gpu_indices.get(node, frozenset())
        if not indices:
            return
        # Trust the authenticated channel identity and known controller
        # inventory, never resource selectors supplied by a client.
        if not isinstance(raw, dict) or raw.keys() - {str(index) for index in indices}:
            raw = {}
        states = {}
        for index in indices:
            state = raw.get(str(index))
            states[index] = state if isinstance(state, str) and state in (
                "free", "busy", "unknown", "disabled",
            ) else "unknown"
        now = time.monotonic()
        previous = self.gpu_status.get(node)
        self.gpu_status[node] = (now, states)
        if previous is None or now - previous[0] >= GPU_STATUS_TTL or previous[1] != states:
            self.gpu_status_changed.set()

    def forget_gpu_status(self, node: str) -> None:
        self.gpu_status.pop(node, None)
        if self.gpu_indices.get(node):
            self.gpu_status_changed.set()

    def gpu_is_unblocked(self, node: str, index: int) -> bool:
        # An opted-out executor still needs to report a fresh heartbeat. Its
        # disabled state releases only our occupancy drain, not native drains.
        record = self.gpu_status.get(node)
        return bool(
            node in self.executor_channels_by_name and record is not None
            and time.monotonic() - record[0] < GPU_STATUS_TTL
            and record[1].get(index) in ("free", "disabled")
        )

    async def reconcile_gpu_occupancy(self, *, strict: bool = False) -> None:
        if not any(self.gpu_indices.values()):
            return
        # Query native state on every pass, including after failed writes.
        # Never replace a manual/maintenance drain with our own marker.
        drained = await self.slurm.read_drained_gpus()
        for node, indices in self.gpu_indices.items():
            for index in sorted(indices):
                key = (node, index)
                wanted = not self.gpu_is_unblocked(node, index)
                if (wanted and key not in drained) or (not wanted and drained.get(key) == GPU_DRAIN_REASON):
                    try:
                        await self.slurm.set_gpu_drained(node, index, wanted)
                    except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                        if strict:
                            raise
                        print(f"GPU occupancy: could not update {node} IDX {index}: {exc}", file=sys.stderr)

    async def initialize_gpu_occupancy(self) -> None:
        # Before accepting any new workflows, block cards whose occupancies
        # are still unknown. A monitor restart is not evidence of free GPUs.
        self.gpu_indices = await self.slurm.read_gpu_indices()
        await self.reconcile_gpu_occupancy(strict=True)

    async def monitor_gpu_occupancy(self) -> None:
        # This independent task never runs in the executor message handler or
        # changes a submitted job's lifetime.
        while True:
            deadline = time.monotonic() + GPU_MONITOR_INTERVAL
            self.gpu_status_changed.clear()
            try:
                await self.reconcile_gpu_occupancy()
            except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                print(f"GPU occupancy: could not read actual drains: {exc}", file=sys.stderr)
            try:
                await asyncio.wait_for(self.gpu_status_changed.wait(), timeout=max(0, deadline - time.monotonic()))
            except TimeoutError:
                pass

    async def cleanup_gpu_occupancy(self) -> None:
        # Keep our existing drains, and best-effort block GPUs that cease to
        # have a live monitor at shutdown. The next serve reads actual state.
        self.gpu_status.clear()
        try:
            await self.reconcile_gpu_occupancy()
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            print(f"GPU occupancy: could not synchronize shutdown drains: {exc}", file=sys.stderr)

    async def poll_slurm_allocations(self) -> None:
        # A failed scancel must not reopen an exclusive device. Retry a
        # confirmed cleanup (including pre-dispatch cancellation) until the
        # reservation release can be established.
        for job in tuple(self.slurm_jobs_by_id.values()):
            if not job.exclusive:
                continue
            workflow = self.workflows_by_id[job.workflow_id]
            if workflow.exclusive_cleanup_confirmed:
                await self.complete_exclusive_cleanup(workflow, job)
            elif job.finished and not job.dispatched_to_executor:
                if await self.release_exclusive_allocation(workflow, job):
                    self.forget_undispatched_exclusive_owner(job)

        def pollable(job):
            if job.allocation_released or job.exclusive_release_in_flight:
                return False
            if job.exclusive and job.dispatched_to_executor:
                # Execution may be finished; report collection and cleanup
                # still hold the allocation and are subject to its walltime.
                return not self.workflows_by_id[job.workflow_id].exclusive_cleanup_confirmed
            return not job.finished and job.execution_exit_code is None

        pending = {
            job_id for job_id, job in self.slurm_jobs_by_id.items()
            if pollable(job)
        }
        if not pending:
            return
        try:
            states = await self.slurm.query_slurm_jobs(pending)
        except (OSError, RuntimeError, TimeoutError) as exc:
            for workflow_id in {
                self.slurm_jobs_by_id[job_id].workflow_id for job_id in pending
                if pollable(self.slurm_jobs_by_id[job_id])
            }:
                await self.cancel_ci_workflow(self.workflows_by_id[workflow_id], f"Slurm query failed: {exc}")
            return
        for job_id in pending:
            job = self.slurm_jobs_by_id[job_id]
            # A done message can arrive while squeue is running. Its scancel
            # is expected to remove the allocation, not cancel the workflow.
            if not pollable(job):
                continue
            workflow = self.workflows_by_id[job.workflow_id]
            state = states.get(job_id)
            # Check running allocations as well as pending ones: a timeout
            # or external release must also stop the real executor process.
            if state not in ACTIVE_SLURM_STATES:
                if not job.exclusive or state is None or state in TERMINAL_SLURM_STATES:
                    job.allocation_released = True
                job.conclusion = "INFRA_ERROR"
                if job.exclusive and job.dispatched_to_executor:
                    # An earlier Slurm termination also starts a bounded
                    # cleanup window. It must not extend the existing hard
                    # deadline for the exclusive job.
                    self.arm_exclusive_deadline(job, EXCLUSIVE_CLEANUP_GRACE_MINUTES * 60)
                if not job.dispatched_to_executor and job.allocation_released:
                    job.finished = True
                    if job.exclusive:
                        self.forget_undispatched_exclusive_owner(job)
                    await self.log_job(workflow, job, f"Slurm Job {job_id} ended: {state or 'not in queue'}")
                await self.cancel_ci_workflow(workflow, f"Slurm Job {job_id} ended: {state or 'not in queue'}")
                continue
            if state != "RUNNING" or job.dispatched_to_executor or workflow.cancelled:
                continue
            try:
                if job.slurm_allocation is None:
                    job.slurm_allocation = await self.slurm.read_slurm_job_allocation(
                        job_id, job.ci_task["resources"],
                    )
                if not workflow.cancelled:
                    await self.send_job_to_executor(workflow, job)
            except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                await self.cancel_ci_workflow(workflow, f"Slurm Job {job_id} allocation failed: {exc}")

    async def send_job_to_executor(self, workflow: Workflow, job: SlurmJob) -> None:
        allocation = job.slurm_allocation
        assert allocation is not None
        node = allocation["executor_name"]
        if node not in self.config.executor_names:
            raise ValueError(f"no executor configured for {node}")
        if node in self.stale_exclusive_nodes:
            raise RuntimeError(f"unconfirmed exclusive owner for {node}: {self.exclusive_owner_path(node)}")
        owner = self.exclusive_node_owners.get(node)
        if owner is not None and owner != job.slurm_job_id:
            # Slurm may already have allocated another job if the previous
            # exclusive allocation hit its time limit. Never start it while
            # that executor's exclusive scope/cleanup remains unconfirmed.
            return
        if job.exclusive:
            self.reserve_exclusive_owner(job, node)
        writer = self.executor_channels_by_name.get(node)
        if writer is None:
            if node in self.connecting_executor_names:
                return
            raise RuntimeError(f"executor {node} has no connected SSH channel")
        task = job.ci_task
        job.dispatched_to_executor = True
        job.allocated_at = time.monotonic()
        workflow.participating_executor_names.add(node)
        message = {
            "type": "task",
            "workflow_id": workflow.workflow_id,
            "repository": workflow.repository_name,
            "task_id": task["task_id"],
            "job_id": job.slurm_job_id,
            "command": task["command"],
            "env": task.get("env", {}),
            "task_inputs": task.get("task_inputs", {}),
            "allocation": {key: allocation[key] for key in ("cpu_ids", "gpu_ids", "memory")},
        }
        if job.exclusive:
            message.update(exclusive=True, deadline_epoch=allocation["deadline_epoch"])
            self.arm_exclusive_deadline(job, allocation["deadline_epoch"] + EXCLUSIVE_CLEANUP_GRACE_MINUTES * 60 - time.time())
        await send_message(writer, message)
        await self.log_job(workflow, job, f"{task['task_id']}: allocated on {node}")

    def start_executor_channels(self) -> None:
        for name in sorted(self.config.executor_names):
            settings = self.config.executors.get(name, {})
            identity = self.config.ssh_root / name / "id_ed25519"
            if not settings.get("ssh_target") or not settings.get("executor_root") or not identity.is_file():
                print(f"executor {name}: SSH target, path or private key is missing; not connecting", file=sys.stderr)
                continue
            self.connecting_executor_names.add(name)
            self.executor_connection_tasks[name] = self.start_background(self.connect_executor_channel(name))

    async def connect_executor_channel(self, executor_name: str) -> None:
        process = None
        try:
            process = await asyncio.create_subprocess_exec(
                *executor_ssh_command(self.config, executor_name, "serve"),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=JSON_LINE_LIMIT,
            )
            ready = await asyncio.wait_for(read_message(process.stdout), timeout=30)
            if ready != {"type": "ready", "executor_name": executor_name}:
                raise ValueError(f"unexpected executor ready message: {ready!r}")
            self.connecting_executor_names.discard(executor_name)
            print(f"executor {executor_name}: connected", file=sys.stderr)
            await self.accept_executor_channel(executor_name, process.stdout, process.stdin)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, TimeoutError) as exc:
            print(f"executor {executor_name}: {exc}", file=sys.stderr)
        finally:
            self.connecting_executor_names.discard(executor_name)
            if process is not None:
                try:
                    process.stdin.close()
                finally:
                    await stop_ssh_process(process)

    async def accept_executor_channel(
        self, executor_name: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        path_component(executor_name)
        if executor_name not in self.config.executor_names:
            raise ValueError(f"unknown executor: {executor_name}")
        if executor_name in self.executor_channels_by_name:
            raise ValueError(f"executor already connected: {executor_name}")
        self.executor_channels_by_name[executor_name] = writer
        try:
            while message := await read_message(reader):
                await self.handle_executor_message(executor_name, message)
        finally:
            await self.disconnect_executor_channel(executor_name, writer, f"executor {executor_name} disconnected")

    async def disconnect_executor_channel(self, executor_name: str, writer, reason: str) -> None:
        # The exclusive watchdog may already have retired this channel and
        # failed its workflows. The later SSH EOF must not repeat those
        # transitions or disconnect a newer channel.
        if self.executor_channels_by_name.get(executor_name) is not writer:
            return
        self.executor_channels_by_name.pop(executor_name, None)
        self.forget_gpu_status(executor_name)
        owner = self.exclusive_node_owners.get(executor_name)
        owner_workflow_id = None
        if owner is not None:
            job = self.slurm_jobs_by_id[owner]
            owner_workflow_id = job.workflow_id
            if job.dispatched_to_executor:
                job.exclusive_channel_lost = True
                self.cancel_exclusive_deadline(job)
        # A lost device cannot confirm an executing process has stopped.
        # Do not manually free that reservation for another process.
        affected = []
        for workflow in tuple(self.workflows_by_id.values()):
            if workflow.workflow_phase == "FINISHED" or executor_name not in workflow.participating_executor_names:
                continue
            if executor_name in workflow.received_report_executor_names:
                continue
            workflow.received_report_executor_names.add(executor_name)
            workflow.report_states[executor_name] = "FAILED"
            for job_id in workflow.slurm_job_ids:
                job = self.slurm_jobs_by_id[job_id]
                if not job.finished and job.dispatched_to_executor and job.slurm_allocation["executor_name"] == executor_name:
                    job.conclusion = "INFRA_ERROR"
                    job.finished = True
            affected.append(workflow)
        if owner_workflow_id is not None:
            # Complete the exclusive failure before cancellation of an old
            # multi-device workflow can await unrelated devices.
            affected.sort(key=lambda workflow: workflow.workflow_id != owner_workflow_id)
        for workflow in affected:
            await self.cancel_ci_workflow(workflow, reason)

    def executor_job(self, executor_name: str, slurm_job_id: int) -> SlurmJob:
        job = self.slurm_jobs_by_id[slurm_job_id]
        if not job.dispatched_to_executor or job.slurm_allocation["executor_name"] != executor_name:
            raise ValueError(f"Job {slurm_job_id} was not assigned to {executor_name}")
        return job

    async def handle_executor_message(self, executor_name: str, message: dict) -> None:
        if message["type"] == "progress":
            await self.forward_executor_progress(executor_name, message["jobs"])
        elif message["type"] == "done":
            job = self.executor_job(executor_name, message["job_id"])
            await self.record_executor_job_done(job, message["exit_code"], message.get("failure_kind"))
        elif message["type"] == "gpu_status":
            self.record_gpu_status(executor_name, message.get("gpus"))
        elif message["type"] == "source_request":
            workflow = self.assigned_workflow(executor_name, message["workflow_id"], "EXECUTING")
            if message["repository"] != workflow.repository_name:
                raise ValueError("executor requested the wrong repository")
            if executor_name not in workflow.source_transfers_in_flight:
                workflow.source_transfers_in_flight.add(executor_name)
                self.start_executor_transfer(executor_name, self.send_repository_source(workflow, executor_name))
        elif message["type"] == "report_ready":
            workflow = self.assigned_workflow(executor_name, message["workflow_id"], "COLLECTING_REPORTS")
            if workflow.exclusive:
                if workflow.exclusive_report_started:
                    raise ValueError("duplicate exclusive workflow report")
                if message.get("error") is not None and not isinstance(message["error"], str):
                    raise ValueError("invalid exclusive workflow report error")
                workflow.exclusive_report_started = True
            self.start_executor_transfer(executor_name, self.receive_executor_report(workflow, executor_name, message.get("error")))
        elif message["type"] == "workflow_cleanup_done":
            workflow = self.assigned_workflow(executor_name, message["workflow_id"], "COLLECTING_REPORTS")
            if not workflow.exclusive or not workflow.exclusive_report_received or workflow.exclusive_cleanup_confirmed:
                raise ValueError("unexpected exclusive workflow cleanup acknowledgement")
            job = self.slurm_jobs_by_id[workflow.slurm_job_ids[0]]
            if self.exclusive_node_owners.get(executor_name) != job.slurm_job_id:
                raise ValueError("exclusive workflow does not own this executor")
            if job.exclusive_deadline_expired or job.exclusive_channel_lost:
                raise ValueError("exclusive cleanup acknowledgement arrived after channel failure")
            error = message.get("error")
            if error is not None and not isinstance(error, str):
                raise ValueError("invalid workflow cleanup error")
            workflow.exclusive_cleanup_error = error
            workflow.exclusive_cleanup_confirmed = True
            self.cancel_exclusive_deadline(job)
            await self.complete_exclusive_cleanup(workflow, job)
        else:
            raise ValueError(f"unknown executor message: {message['type']!r}")

    def assigned_workflow(self, executor_name: str, workflow_id: str, phase: str) -> Workflow:
        workflow = self.workflows_by_id[workflow_id]
        if workflow.workflow_phase != phase or executor_name not in workflow.participating_executor_names:
            raise ValueError(f"unexpected {phase} request for {workflow_id} from {executor_name}")
        return workflow

    async def transfer_ssh(self, executor_name: str, *args: str, stdin=None, stdout=None) -> None:
        process = await asyncio.create_subprocess_exec(
            *executor_ssh_command(self.config, executor_name, *args),
            stdin=stdin if stdin is not None else asyncio.subprocess.DEVNULL,
            stdout=stdout if stdout is not None else asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            _, stderr = await process.communicate()
            if process.returncode:
                raise RuntimeError(stderr.decode(errors="replace").strip() or f"SSH exited {process.returncode}")
        finally:
            await stop_ssh_process(process)

    async def send_repository_source(self, workflow: Workflow, executor_name: str) -> None:
        writer = self.executor_channels_by_name.get(executor_name)
        error = None
        archive_complete = False
        archive_cancelled = False
        try:
            if writer is None:
                raise ConnectionError("executor source channel closed")
            with tempfile.TemporaryFile() as stream:
                await asyncio.to_thread(archive_repository, workflow.repository_source_dir, stream)
                archive_complete = True
                await self.transfer_ssh(executor_name, "receive-source", workflow.repository_name,
                                        workflow.workflow_id, stdin=stream)
        except asyncio.CancelledError:
            # Cancelling to_thread does not stop the producer. Preserve the
            # private source snapshot if it might still be reading it.
            archive_cancelled = not archive_complete
            raise
        except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
            error = str(exc)
        finally:
            if not archive_cancelled:
                workflow.source_transfers_in_flight.discard(executor_name)
        if writer is not None:
            try:
                await send_message(writer, {
                    "type": "source_ready", "workflow_id": workflow.workflow_id,
                    "repository": workflow.repository_name, "error": error,
                })
            except (OSError, RuntimeError) as exc:
                error = error or str(exc)
                writer.close()
        if error is not None:
            await self.cancel_ci_workflow(workflow, f"{executor_name} source transfer failed: {error}")

    async def receive_executor_report(self, workflow: Workflow, executor_name: str,
                                      collection_error: str | None = None) -> None:
        writer = self.executor_channels_by_name.get(executor_name)
        error = collection_error
        if error is None:
            try:
                if writer is None:
                    raise ConnectionError("executor report channel closed")
                with tempfile.TemporaryFile() as stream:
                    await self.transfer_ssh(executor_name, "send-report", workflow.workflow_id, stdout=stream)
                    await asyncio.to_thread(extract_executor_report, stream, workflow.workflow_result_dir / executor_name)
            except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
                error = str(exc)
        if workflow.exclusive:
            # Record before sending the acknowledgement: the executor can
            # complete cleanup while the acknowledgement is draining.
            workflow.exclusive_report_received = True
            workflow.exclusive_report_error = error
        if writer is not None:
            try:
                await send_message(writer, {
                    "type": "report_received", "workflow_id": workflow.workflow_id, "error": error,
                })
            except (OSError, RuntimeError) as exc:
                error = error or str(exc)
                writer.close()
        if workflow.exclusive:
            # An uploaded report is not confirmation that the executor has
            # finished deleting its workspace. The cleanup message completes
            # this path; a lost connection leaves the node gate in place.
            return
        # The SSH channel may have failed and already marked this report as
        # unavailable while an independent transfer was running.
        if workflow.workflow_phase == "FINISHED" or executor_name in workflow.received_report_executor_names:
            return
        if error is None:
            await self.register_executor_report(workflow.workflow_id, executor_name)
        else:
            workflow.received_report_executor_names.add(executor_name)
            # Record the failure without yielding before cancellation. Another
            # node may finish its report and trigger finalization meanwhile.
            workflow.report_states[executor_name] = "FAILED"
            stage = "collection" if collection_error is not None else "transfer"
            await self.cancel_ci_workflow(workflow, f"{executor_name} report {stage} failed: {error}")

    async def forward_executor_progress(self, executor_name: str, updates: list[dict]) -> None:
        by_workflow: dict[str, list[dict]] = {}
        for update in updates:
            job = self.executor_job(executor_name, update["job_id"])
            if not job.finished:
                job.latest_progress = update["progress"]
                by_workflow.setdefault(job.workflow_id, []).append(job.snapshot())
        for workflow_id, jobs in by_workflow.items():
            await self.send_ci_message(self.workflows_by_id[workflow_id], {
                "type": "progress", "workflow_id": workflow_id, "jobs": jobs,
            })

    async def record_executor_job_done(self, job: SlurmJob, execution_exit_code: int, failure_kind=None) -> None:
        if type(execution_exit_code) is not int:
            raise ValueError("executor exit code must be an integer")
        if job.finished:
            return
        workflow = self.workflows_by_id[job.workflow_id]
        job.execution_exit_code = execution_exit_code
        if not job.conclusion:
            job.conclusion = (
                "INFRA_ERROR" if failure_kind == "infrastructure"
                else "PASSED" if execution_exit_code == 0
                else "CANCELLED" if workflow.cancelled
                else "FAILED"
            )
        # The executor has confirmed the actual child process exited; only
        # now release the allocation, irrespective of its Slurm job state.
        if not job.exclusive:
            await self.release_slurm_job(workflow, job)
        job.finished = True
        if execution_exit_code:
            workflow.add_error("task", f"{job.ci_task['task_id']} exited with {execution_exit_code}",
                               task_id=job.ci_task["task_id"], state=job.conclusion)
        await self.log_job(workflow, job, f"{job.ci_task['task_id']}: exit {execution_exit_code}")
        await self.request_workflow_reports(workflow)

    async def release_slurm_job(self, workflow: Workflow, job: SlurmJob) -> None:
        if job.allocation_released:
            return
        job.allocation_released = True
        try:
            await self.slurm.release_slurm_job(job.slurm_job_id)
        except (OSError, RuntimeError, TimeoutError) as exc:
            workflow.add_error("infrastructure", f"could not release Job {job.slurm_job_id}: {exc}")

    async def release_exclusive_allocation(self, workflow: Workflow, job: SlurmJob) -> bool:
        """Release only after the exclusive scope/cleanup has been confirmed.

        A timeout may already have released the allocation. A failed cancel
        is not proof of release, and must not reopen the executor gate.
        """
        if job.allocation_released:
            return True
        if job.exclusive_release_in_flight:
            return False
        job.exclusive_release_in_flight = True
        try:
            error = None
            if not job.exclusive_release_requested:
                try:
                    await self.slurm.release_slurm_job(job.slurm_job_id)
                    job.exclusive_release_requested = True
                except (OSError, RuntimeError, TimeoutError) as exc:
                    error = exc
            try:
                state = (await self.slurm.query_slurm_jobs({job.slurm_job_id})).get(job.slurm_job_id)
                # A successful scancel is only an accepted cancellation
                # request. Confirm it has actually left the active or
                # transitional states before opening the executor gate.
                if state is None or state in TERMINAL_SLURM_STATES:
                    job.allocation_released = True
                    return True
            except (OSError, RuntimeError, TimeoutError) as exc:
                error = error or exc
            if error is not None and not job.exclusive_release_error_recorded:
                job.exclusive_release_error_recorded = True
                workflow.add_error("infrastructure", f"could not release exclusive Job {job.slurm_job_id}: {error}")
            return False
        finally:
            job.exclusive_release_in_flight = False

    def forget_undispatched_exclusive_owner(self, job: SlurmJob) -> None:
        # No task message was sent, so the local executor has no gate to
        # clear. Still wait for confirmation that Slurm released the job.
        if job.dispatched_to_executor or not job.allocation_released:
            return
        node = (job.slurm_allocation or {}).get("executor_name")
        if self.exclusive_node_owners.get(node) == job.slurm_job_id:
            if self.remove_exclusive_owner_marker(self.workflows_by_id[job.workflow_id], job, node):
                self.exclusive_node_owners.pop(node)

    async def complete_exclusive_cleanup(self, workflow: Workflow, job: SlurmJob) -> None:
        if not workflow.exclusive_cleanup_confirmed or workflow.exclusive_completion_in_flight:
            return
        if workflow.workflow_phase not in {"COLLECTING_REPORTS", "FINISHED"}:
            return
        node = job.slurm_allocation["executor_name"]
        if self.exclusive_node_owners.get(node) != job.slurm_job_id:
            return
        workflow.exclusive_completion_in_flight = True
        try:
            if not await self.release_exclusive_allocation(workflow, job):
                return
            if not self.remove_exclusive_owner_marker(workflow, job, node):
                return
            if not job.exclusive_channel_lost:
                writer = self.executor_channels_by_name.get(node)
                if writer is None:
                    return
                try:
                    await send_message(writer, {"type": "exclusive_released", "workflow_id": workflow.workflow_id})
                except (OSError, RuntimeError):
                    writer.close()
                    return
            # Open controller dispatch only after the executor release was
            # sent. Subsequent task messages on the same channel follow it.
            self.exclusive_node_owners.pop(node)
            if job.exclusive_channel_lost:
                # The executor already confirmed cleanup before disconnecting.
                # A new executor need not acknowledge release of the old
                # workflow. The disconnected workflow is reported failed by
                # the channel handler, even if it had already finalized.
                return
            error = workflow.exclusive_report_error
            cleanup_error = workflow.exclusive_cleanup_error
            if error is None and cleanup_error is None:
                await self.register_executor_report(workflow.workflow_id, node)
            else:
                workflow.received_report_executor_names.add(node)
                await self.log_report(workflow, node, "FAILED")
                details = "; ".join(value for value in (error, cleanup_error) if value is not None)
                if workflow.cancelled:
                    # A prior timeout/cancellation must not hide failure of
                    # the executor's report or cleanup.
                    workflow.add_error("report", f"{node}: {details}")
                else:
                    await self.cancel_ci_workflow(workflow, f"{node}: {details}")
                self.maybe_finalize_workflow(workflow)
        finally:
            workflow.exclusive_completion_in_flight = False

    async def finish_undispatched_job(self, workflow: Workflow, job: SlurmJob) -> None:
        if not job.finished and not job.dispatched_to_executor:
            if job.exclusive:
                if await self.release_exclusive_allocation(workflow, job):
                    self.forget_undispatched_exclusive_owner(job)
            else:
                await self.release_slurm_job(workflow, job)
            job.finished = True
            job.conclusion = "CANCELLED"
            await self.log_job(workflow, job, f"{job.ci_task['task_id']}: cancelled before dispatch")

    async def cancel_ci_workflow(self, workflow: Workflow, reason: str, *, kind="infrastructure") -> None:
        if workflow.workflow_phase == "FINISHED":
            return
        if not workflow.cancelled:
            workflow.cancelled = True
            workflow.add_error(kind, reason)
            await self.log(workflow, reason, event="workflow_issue", kind=kind)
            if workflow.workflow_phase == "QUEUED":
                workflow.submission_complete = True
            active_nodes = set()
            for job_id in workflow.slurm_job_ids:
                job = self.slurm_jobs_by_id[job_id]
                if job.finished:
                    continue
                if job.dispatched_to_executor:
                    active_nodes.add(job.slurm_allocation["executor_name"])
                else:
                    await self.finish_undispatched_job(workflow, job)
            for node in active_nodes:
                writer = self.executor_channels_by_name.get(node)
                if writer is not None:
                    try:
                        await send_message(writer, {"type": "cancel", "workflow_id": workflow.workflow_id})
                    except OSError:
                        writer.close()
        await self.request_workflow_reports(workflow)

    async def request_workflow_reports(self, workflow: Workflow) -> None:
        if workflow.workflow_phase in {"COLLECTING_REPORTS", "FINISHED"}:
            self.maybe_finalize_workflow(workflow)
            return
        if not workflow.submission_complete or any(
            not self.slurm_jobs_by_id[job_id].finished for job_id in workflow.slurm_job_ids
        ):
            return
        workflow.workflow_phase = "COLLECTING_REPORTS"
        await self.log(workflow, "Collecting job reports", event="collecting_reports",
                       nodes=sorted(workflow.participating_executor_names))
        for node in workflow.participating_executor_names - workflow.received_report_executor_names:
            writer = self.executor_channels_by_name.get(node)
            if writer is None:
                workflow.add_error("report", f"no report channel for {node}")
                workflow.received_report_executor_names.add(node)
                await self.log_report(workflow, node, "FAILED")
            else:
                try:
                    await send_message(writer, {"type": "finish", "workflow_id": workflow.workflow_id})
                except OSError:
                    writer.close()
        self.maybe_finalize_workflow(workflow)

    async def register_executor_report(self, workflow_id: str, executor_name: str) -> None:
        workflow = self.workflows_by_id[workflow_id]
        if workflow.workflow_phase != "COLLECTING_REPORTS" or executor_name not in workflow.participating_executor_names:
            raise ValueError("unexpected executor report")
        report = workflow.workflow_result_dir / executor_name
        if not report.is_dir():
            raise ValueError("executor report is not saved")
        workflow.received_report_executor_names.add(executor_name)
        await self.log_report(workflow, executor_name, "COLLECTED")
        self.maybe_finalize_workflow(workflow)

    def maybe_finalize_workflow(self, workflow: Workflow) -> None:
        if (
            workflow.workflow_phase == "COLLECTING_REPORTS" and not workflow.finalizing
            and workflow.participating_executor_names <= workflow.received_report_executor_names
        ):
            workflow.finalizing = True
            self.start_background(self.finalize_workflow(workflow))

    def job_index(self, workflow: Workflow) -> list[dict]:
        index = []
        for job_id in workflow.slurm_job_ids:
            job = self.slurm_jobs_by_id[job_id]
            node = job.slurm_allocation["executor_name"] if job.dispatched_to_executor else ""
            entry = {
                **job.snapshot(),
                "executor_name": node,
                "result_dir": str(workflow.workflow_result_dir / node / str(job_id)),
            }
            if workflow.reporting is not None:
                entry["group"] = job.ci_task["group"]
            index.append(entry)
        return index

    def write_job_index(self, workflow: Workflow, index=None) -> Path:
        if index is None:
            index = self.job_index(workflow)
        index_path = workflow.workflow_result_dir / "job_index.json"
        index_path.write_text(json.dumps(index, ensure_ascii=False, indent=2) + "\n")
        return index_path

    async def run_workflow_report_steps(self, workflow: Workflow, job_index_path: Path) -> None:
        # Legacy report scripts may install dependencies into the shared
        # controller Python. Serialize their complete command sequences only,
        # independently of scheduling and the scripts' own pip lock.
        async with self.report_command_lock:
            if not workflow.cancelled:
                await self.run_report_commands(workflow, job_index_path)

    async def run_report_commands(self, workflow: Workflow, job_index_path: Path) -> None:
        for step in workflow.workflow_report_steps:
            command = step["command"]
            await self.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
            env = {
                **os.environ, **step.get("env", {}),
                "CI_WORKFLOW_RESULT_DIR": str(workflow.workflow_result_dir),
                "CI_WORKFLOW_JOB_INDEX": str(job_index_path),
                "CI_WORKFLOW_ID": workflow.workflow_id,
            }
            try:
                process = await asyncio.create_subprocess_exec(
                    *command, cwd=workflow.ci_checkout_dir, env=env,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                )
                assert process.stdout is not None
                async for line in process.stdout:
                    await self.log(workflow, line.decode(errors="replace").rstrip("\r\n"), event="report_output")
                exit_code = await process.wait()
                if exit_code:
                    workflow.add_error("report_command", f"report command {command!r} exited with {exit_code}",
                                       exit_code=exit_code)
                await self.log(workflow, f"Report command exited with {exit_code}", event="report_step",
                               state="FINISHED", exit_code=exit_code)
            except (OSError, ValueError, TypeError) as exc:
                workflow.add_error("report", f"report command {command!r}: {exc}")
                await self.log(workflow, "Report command could not run", event="report_step", state="FAILED")

    async def finalize_workflow(self, workflow: Workflow) -> None:
        # Admission is held through report collection, including failures and
        # cancellation. It must be restored before computing the CI verdict.
        try:
            index = self.job_index(workflow)
            await self.finalize_workflow_reports(workflow, index)
        finally:
            await self.release_device_filter(workflow)
        success = (
            not workflow.cancelled and not workflow.errors
            and len(workflow.slurm_job_ids) == len(workflow.ci_task_list)
            and all(self.slurm_jobs_by_id[job_id].execution_exit_code == 0 for job_id in workflow.slurm_job_ids)
        )
        workflow.workflow_phase = "FINISHED"
        await self.send_ci_message(workflow, {
            "type": "result",
            "workflow_id": workflow.workflow_id,
            "success": success,
            "report_dir": str(workflow.workflow_result_dir),
            "job_count": len(workflow.slurm_job_ids),
            "errors": workflow.errors,
            "issues": workflow.issues,
            "job_results": index,
            "report_states": workflow.report_states,
            "elapsed_seconds": round(time.monotonic() - workflow.started_at, 1),
            "cancelled": workflow.cancelled,
        })
        workflow.ci_return_stream.close()

    async def finalize_workflow_reports(self, workflow: Workflow, index: list[dict]) -> None:
        try:
            job_index_path = self.write_job_index(workflow, index)
            if workflow.reporting is not None:
                await self.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
                summary = await asyncio.to_thread(
                    organize_report, workflow.workflow_result_dir, workflow.ci_checkout_dir,
                    workflow.ci_task_list, index, workflow.reporting, cancelled=workflow.cancelled,
                )
                for error in summary["errors"]:
                    workflow.add_error("report", error)
                await self.log(workflow, "Finished workflow reports", event="report_step", state="FINISHED",
                               exit_code=int(bool(summary["errors"])))
            elif not workflow.cancelled:
                await self.run_workflow_report_steps(workflow, job_index_path)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
            workflow.add_error("report", f"report processing failed: {exc}")
        if workflow.source_prepared:
            if workflow.source_transfers_in_flight:
                # A disconnected executor may leave an active transfer whose
                # tar producer is still reading the snapshot. Keep its data.
                print(f"Source retained for {workflow.workflow_id}: transfer still in flight", file=sys.stderr)
            else:
                try:
                    await asyncio.to_thread(shutil.rmtree, workflow.repository_source_dir)
                except OSError as exc:
                    workflow.add_error("infrastructure", f"source cleanup failed: {exc}")

    async def report_workflow_status(self) -> None:
        now = time.monotonic()
        for workflow in tuple(self.workflows_by_id.values()):
            if workflow.workflow_phase == "FINISHED" or now - workflow.last_heartbeat < 60:
                continue
            workflow.last_heartbeat = now
            jobs = [self.slurm_jobs_by_id[job_id] for job_id in workflow.slurm_job_ids]
            finished = sum(job.finished for job in jobs)
            await self.log(workflow, f"{workflow.workflow_phase}: {finished}/{len(workflow.ci_task_list)} jobs finished",
                           event="workflow_status", phase=workflow.workflow_phase,
                           job_count=len(workflow.ci_task_list), submitted=len(jobs), finished=finished)

    def remove_expired_workflow_results(self) -> None:
        cutoff = time.time() - 10 * 24 * 3600
        for path in self.config.workflow_result_root.iterdir():
            if (
                not re.match(r"^\d{8}-\d{6}-", path.name)
                or path.is_symlink() or not path.is_dir()
                or path.stat().st_mtime >= cutoff
            ):
                continue
            workflow = self.workflows_by_id.get(path.name)
            if workflow is None or workflow.workflow_phase == "FINISHED":
                shutil.rmtree(path)

    async def serve_submitter(self) -> None:
        config = self.config
        config.submitter_socket_path.parent.mkdir(parents=True, exist_ok=True)
        config.repository_source_root.mkdir(parents=True, exist_ok=True)
        config.workflow_result_root.mkdir(parents=True, exist_ok=True)
        config.ssh_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        config.ssh_root.chmod(0o700)
        for executor_name in config.executor_names:
            key_dir = config.ssh_root / executor_name
            key_dir.mkdir(mode=0o700, exist_ok=True)
            key_dir.chmod(0o700)
        if config.submitter_socket_path.exists():
            raise RuntimeError(f"submitter socket already exists: {config.submitter_socket_path}")
        # The controller is already ready; only this daemon owns workflow
        # tokens. Restore defaults before accepting either old or new clients.
        self.initialize_exclusive_owners()
        await self.initialize_gpu_occupancy()
        await self.initialize_device_admission()
        server = await asyncio.start_unix_server(
            self.handle_submitter_connection, path=config.submitter_socket_path, limit=JSON_LINE_LIMIT,
        )
        config.submitter_socket_path.chmod(0o600)
        next_cleanup = 0.0
        next_device_restore = 0.0
        try:
            async with server:
                self.start_executor_channels()
                if any(self.gpu_indices.values()):
                    self.start_background(self.monitor_gpu_occupancy())
                while True:
                    await self.submit_queued_ci_workflows()
                    await self.poll_slurm_allocations()
                    await self.report_workflow_status()
                    if self.device_filter_restore_pending and time.monotonic() >= next_device_restore:
                        await self.retry_device_admission_restorations()
                        next_device_restore = time.monotonic() + 60
                    if time.monotonic() >= next_cleanup:
                        try:
                            await asyncio.to_thread(self.remove_expired_workflow_results)
                        except OSError as exc:
                            print(f"report cleanup: {exc}", file=sys.stderr)
                        next_cleanup = time.monotonic() + 3600
                    await asyncio.sleep(config.poll_interval)
        finally:
            for handle in self.exclusive_deadline_handles.values():
                handle.cancel()
            self.exclusive_deadline_handles.clear()
            for task in tuple(self.background_tasks):
                task.cancel()
            if self.background_tasks:
                await asyncio.gather(*self.background_tasks, return_exceptions=True)
            try:
                await self.cleanup_gpu_occupancy()
                await self.cleanup_device_admission()
            finally:
                config.submitter_socket_path.unlink(missing_ok=True)


def prepare_repository_source(ci_checkout_dir: Path, repository_source_dir: Path) -> None:
    if repository_source_dir.resolve().is_relative_to(ci_checkout_dir):
        raise ValueError("the staged source directory must not be inside its checkout")
    if os.path.lexists(repository_source_dir):
        raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
    repository_source_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=repository_source_dir.parent) as staging_dir:
        checkout = Path(staging_dir) / "checkout"
        # Collection on the controller can generate pytest-rewritten bytecode
        # retaining the controller's absolute source paths. Rebuild all Python
        # caches on the executor rather than transferring controller artifacts.
        shutil.copytree(ci_checkout_dir, checkout, symlinks=True,
                        ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache", "*.pyc", "*.pyo"))
        # The submitter starts preparation once for each reserved workflow ID.
        # Never remove an existing snapshot, even if a copy was interrupted.
        if os.path.lexists(repository_source_dir):
            raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
        checkout.rename(repository_source_dir)


def connect_submitter(config: SubmitterConfig) -> socket.socket:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.connect(str(config.submitter_socket_path))
    except BaseException:
        connection.close()
        raise
    return connection


def query_resource_status(config: SubmitterConfig) -> dict:
    """Request the fixed snapshot through the existing local service socket."""
    with connect_submitter(config) as connection:
        connection.settimeout(60)
        connection.sendall(encode_message({"type": "status"}))
        with connection.makefile("rb") as stream:
            line = stream.readline(JSON_LINE_LIMIT + 1)
    if not line or len(line) > JSON_LINE_LIMIT:
        raise RuntimeError("Invalid resource status response")
    reply = json.loads(line)
    if not isinstance(reply, dict) or reply.get("type") != "status":
        raise RuntimeError("Submitter service does not support resource status; update the controller")
    if reply.get("success") is not True:
        raise RuntimeError("Slurm resource status unavailable")
    snapshot = reply.get("snapshot")
    if not isinstance(snapshot, dict) or snapshot.get("version") != 1:
        raise ValueError("Unsupported resource status version")
    return snapshot


def checked_report_dir(config: SubmitterConfig, message: dict) -> Path:
    report_dir = config.workflow_result_root / path_component(message["workflow_id"])
    if not report_dir.is_dir() or report_dir.resolve() != Path(message["report_dir"]).resolve():
        raise ValueError("unexpected workflow result directory")
    return report_dir


def write_actions_outputs(report_dir: Path) -> None:
    if path := os.environ.get("GITHUB_OUTPUT"):
        directory = str(report_dir)
        if "\n" in directory or "\r" in directory:
            raise ValueError("invalid workflow result directory")
        with open(path, "a", encoding="utf-8") as outputs:
            print(f"report_dir={directory}", file=outputs)
            for key, name in (("summary_report", "summary.json"), ("item_durations", "item_durations.json"),
                              ("artifacts_manifest", "artifacts.json"), ("coverage_report", "coverage.txt")):
                file = report_dir / name
                if file.is_file():
                    print(f"{key}={file}", file=outputs)


def submit_ci_task_list(config: SubmitterConfig, ci_task_list: list[dict], ci_workflow_context: dict,
                        output_format="jsonl") -> int:
    output = SlurmOutput(ci_task_list, ci_workflow_context) if output_format == "actions" else None

    def display(render, *args, **kwargs):
        try:
            render(*args, **kwargs)
        except (OSError, TypeError, ValueError, KeyError, AttributeError) as exc:
            # Presentation failures must not close the live connection and
            # accidentally cancel healthy compute jobs.
            print(f"submitter: output failed: {output.redact(exc)}", file=sys.stderr, flush=True)

    if output is not None:
        display(output.prepare)
    with connect_submitter(config) as connection:
        connection.sendall(encode_message({
            "type": "submit", "ci_task_list": ci_task_list, "ci_workflow_context": ci_workflow_context,
        }))
        with connection.makefile("rb") as stream:
            for line in stream:
                message = json.loads(line)
                # Persist at submission, even when a later task fails or is
                # cancelled. The client can do this with an already-running
                # controller; the socket protocol and daemon state need no change.
                if message.get("type") == "submitted" and "selection" in ci_workflow_context:
                    try:
                        report_dir = checked_report_dir(config, message)
                        write_selection(report_dir, ci_workflow_context["selection"])
                    except (OSError, ValueError, TypeError, KeyError) as error:
                        print(f"submitter: could not save selection.json: {error}", file=sys.stderr)
                if message.get("type") == "result":
                    if type(message.get("success")) is not bool:
                        raise ValueError("invalid workflow result status")
                    summary = {}
                    generic = "reporting" in ci_workflow_context
                    if output is not None or generic:
                        report_dir = None
                        if message.get("report_dir"):
                            report_dir = checked_report_dir(config, message)
                            try:
                                value = json.loads((report_dir / "summary.json").read_text(encoding="utf-8"))
                                if isinstance(value, dict):
                                    summary = value
                            except (OSError, ValueError):
                                pass
                        # An old daemon may accept the new request but not
                        # implement reporting. Verify this boundary without
                        # reprocessing any of the underlying reports.
                        if message["success"] and generic and (
                            report_dir is None or not isinstance(summary.get("tasks"), dict)
                            or summary.get("errors") != []
                            or not (report_dir / "item_durations.json").is_file()
                            or not (report_dir / "artifacts.json").is_file()
                        ):
                            message["success"] = False
                            message.setdefault("errors", []).append("3.1 workflow reports were not produced successfully")
                            line = encode_message(message)
                        elif message["success"] and report_dir is None:
                            raise ValueError("successful workflow result has no report directory")
                        if output is not None and report_dir is not None:
                            write_actions_outputs(report_dir)
                    if output is not None:
                        display(output.finish, message, summary=summary)
                    else:
                        sys.stdout.buffer.write(line)
                        sys.stdout.buffer.flush()
                    return 0 if message["success"] else 1
                if output is None:
                    sys.stdout.buffer.write(line)
                    sys.stdout.buffer.flush()
                else:
                    display(output.handle, message)
    print("submitter connection closed without a result", file=sys.stderr)
    return 1


async def run_submitter(config: SubmitterConfig) -> None:
    task = asyncio.create_task(Submitter(config).serve_submitter())
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("submitter.toml"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    commands.add_parser("status", help="read the resource snapshot from the Submitter service")
    submit = commands.add_parser("submit")
    submit.add_argument("--output-format", choices=("jsonl", "actions"), default="jsonl")
    args = parser.parse_args()
    try:
        config = load_submitter_config(args.config)
        if args.command == "serve":
            asyncio.run(run_submitter(config))
        elif args.command == "status":
            print(json.dumps(query_resource_status(config), ensure_ascii=False))
        else:
            request = json.load(sys.stdin)
            return submit_ci_task_list(config, request["ci_task_list"], request["ci_workflow_context"], args.output_format)
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        print(f"submitter: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
