"""Shared in-process Workflow and Slurm scheduler."""
from __future__ import annotations

import asyncio
import base64
import json
import math
import os
import re
import shlex
import shutil
import sys
import tarfile
import tempfile
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol
from uuid import uuid4

import tomllib

if not Path(__file__).with_name("submission_protocol.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
if not Path(__file__).with_name("allocation_ledger.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "persistent_logs"))
from allocation_ledger import AllocationLedger, task_key, utc_epoch, utc_now
try:
    from service_logs import ServiceLogStore
except ModuleNotFoundError:
    # Source checkout: canonical shared module lives with Executor.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "executor/local"))
    from service_logs import ServiceLogStore
from submission_protocol import ControllerPaths, JSON_LINE_LIMIT, encode_message, path_component, read_message, send_message
from compute.delivery import Delivery_Finish, Delivery_State, Delivery_StatePath
from slurm_config import Pool_Config, Pool_Load

ACTIVE_SLURM_STATES = {"PENDING", "CONFIGURING", "RUNNING"}
GENERAL_FEATURE = "ci_general"
GPU_MONITOR_INTERVAL = 3.0
GPU_STATUS_TTL = 9.0
GPU_DRAIN_REASON = "ci_gpu_occupancy"
EXCLUSIVE_CLEANUP_GRACE_MINUTES = 2
COMPUTE_CLEANUP_GRACE_MINUTES = 2
TERMINAL_SLURM_STATES = {
    "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL",
    "OUT_OF_MEMORY", "PREEMPTED", "REVOKED", "TIMEOUT",
}
TERMINAL_TASK_STATES = {"PASSED", "FAILED", "INFRA_ERROR", "TIMEOUT", "CANCELLED"}


def device_feature(value: str) -> str:
    """A device selector names one stable feature, not a constraint expression."""
    feature = path_component(value)
    if feature == GENERAL_FEATURE:
        raise ValueError(f"{GENERAL_FEATURE} is reserved for ordinary CI admission")
    return feature


@dataclass(frozen=True)
class ControllerConfig(ControllerPaths):
    slurm_bin_dir: Path
    slurm_conf_path: Path
    executor_names: frozenset[str]
    poll_interval: float = 5.0
    cpu_partitions: str = ""
    gpu_partitions: str = ""
    executors: dict[str, dict] = field(default_factory=dict)
    report_retry_attempts: int = 3
    report_retry_interval: float = 5.0
    inventory_path: Path | None = None
    service_log_interval: float = 15.0
    service_log_retention_days: int = 30
    service_log_max_records: int = 100000
    native_pools: dict[str, Pool_Config] = field(default_factory=dict)
    native_config_path: Path | None = None

    @property
    def repository_source_root(self) -> Path:
        return self.core_root / "runner" / "source"

    @property
    def ssh_root(self) -> Path:
        return self.core_root / "ssh"

    @property
    def exclusive_owner_root(self) -> Path:
        return self.core_root / "persistent" / "exclusive_owners"


def load_controller_config(config_path: Path) -> ControllerConfig:
    with config_path.open("rb") as stream:
        settings = tomllib.load(stream)
    native_config_path = config_path.with_name("slurm.toml")
    return Controller_ParseConfig(settings, native_config_path, Pool_Load(native_config_path))


def Controller_ParseConfig(settings: dict, native_config_path: Path,
                           native_pools: dict[str, Pool_Config]) -> ControllerConfig:
    """Validate effective controller settings without starting a scheduler."""
    poll_interval = float(settings.get("poll_interval", 5))
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValueError("poll_interval must be positive")
    report_retry_attempts = settings.get("report_retry_attempts", 3)
    report_retry_interval = settings.get("report_retry_interval", 5.0)
    if type(report_retry_attempts) is not int or report_retry_attempts < 1:
        raise ValueError("report_retry_attempts must be a positive integer")
    if (type(report_retry_interval) not in {int, float} or not math.isfinite(report_retry_interval)
            or report_retry_interval < 0):
        raise ValueError("report_retry_interval must be a finite nonnegative duration")
    service_log_interval = settings.get("service_log_interval", 15)
    service_log_retention_days = settings.get("service_log_retention_days", 30)
    service_log_max_records = settings.get("service_log_max_records", 100000)
    if (type(service_log_interval) not in {int, float} or not math.isfinite(service_log_interval)
            or service_log_interval <= 0):
        raise ValueError("service_log_interval must be positive and finite")
    if (type(service_log_retention_days) is not int or not 1 <= service_log_retention_days <= 36500
            or type(service_log_max_records) is not int or service_log_max_records < 1):
        raise ValueError("invalid service log retention")
    if not isinstance(settings["executor_names"], list):
        raise ValueError("executor_names must be a list")
    names = frozenset(path_component(name) for name in settings["executor_names"])
    if not names:
        raise ValueError("executor_names is empty")
    if names & native_pools.keys():
        raise ValueError("institutional pool names must not collide with local executor names")
    # A missing SSH entry disables automatic connection to that node. Keep
    # that existing behavior; validate the shape of entries that are provided.
    executors = settings.get("executors", {})
    if not isinstance(executors, dict) or any(not isinstance(entry, dict) for entry in executors.values()):
        raise ValueError("executors must be a table of node settings")
    for name, entry in executors.items():
        if entry.get("compute_mode", "user_uid") not in ("user_uid", "shared_direct"):
            raise ValueError(f"invalid compute_mode for executor {name}")
        if any(key in entry and not isinstance(entry[key], str) for key in ("ssh_target", "executor_root")):
            raise ValueError(f"invalid SSH settings for executor {name}")
    return ControllerConfig(
        core_root=Path(settings["core_root"]).expanduser().resolve(),
        slurm_bin_dir=Path(settings["slurm_bin_dir"]).expanduser().resolve(),
        slurm_conf_path=Path(settings["slurm_conf_path"]).expanduser().resolve(),
        executor_names=names,
        poll_interval=poll_interval,
        cpu_partitions=settings.get("cpu_partitions", ""),
        gpu_partitions=settings.get("gpu_partitions", ""),
        executors=executors,
        report_retry_attempts=report_retry_attempts,
        report_retry_interval=float(report_retry_interval),
        inventory_path=Path(settings["inventory_path"]).expanduser().resolve() if settings.get("inventory_path") else None,
        service_log_interval=float(service_log_interval),
        service_log_retention_days=service_log_retention_days,
        service_log_max_records=service_log_max_records,
        native_pools=native_pools,
        native_config_path=native_config_path if native_config_path.is_file() else None,
    )


def executor_ssh_command(config: ControllerConfig, executor_name: str, *args: str) -> list[str]:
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


def extract_executor_report(stream, destination: Path, expected_jobs: set[int] | None = None) -> None:
    stream.seek(0)
    # Validate the complete archive before replacing any live console files.
    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        staging = Path(temp) / "report"
        staging.mkdir()
        with tarfile.open(fileobj=stream, mode="r|*") as archive:
            archive.extractall(path=staging, filter="data")
        job_dirs = list(staging.iterdir())
        if any(not job.name.isdecimal() or job.is_symlink() or not job.is_dir() for job in job_dirs):
            raise ValueError("invalid job directory in executor report")
        if expected_jobs is not None and {job.name for job in job_dirs} != {str(job) for job in expected_jobs}:
            raise ValueError("executor report does not include exactly the expected jobs")
        if not destination.exists():
            staging.rename(destination)
            return
        if destination.is_symlink() or not destination.is_dir():
            raise ValueError("invalid executor report destination")
        backup = Path(temp) / "previous"
        backup.mkdir()
        for job_dir in job_dirs:
            target = destination / job_dir.name
            previous = backup / job_dir.name
            if os.path.lexists(target):
                target.rename(previous)
            try:
                job_dir.rename(target)
            except OSError:
                if os.path.lexists(previous):
                    previous.rename(target)
                raise


def aggregate_console(workflow, index) -> None:
    by_id = {row["task_id"]: row.get("result_dir") for row in index}
    with tempfile.TemporaryDirectory(dir=workflow.workflow_result_dir) as temp:
        path = Path(temp) / "console.log"
        with path.open("wb") as output:
            for task in workflow.tasks:
                task_id = task["task_id"]
                output.write(f"[{task_id}]\n".encode())
                folder = by_id.get(task_id)
                if folder and (log := Path(folder) / "console.log").is_file() and not log.is_symlink():
                    with log.open("rb") as source:
                        shutil.copyfileobj(source, output)
                output.write(b"\n")
        path.replace(workflow.workflow_result_dir / "console.log")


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
    gpu_entries = re.findall(r"gpu(?::([^:(), ]+))?:(\d+)(?:\(IDX:([^)]*)\))?", gres)
    gpu_models = {}
    for model, count_text, indices in gpu_entries:
        count = int(count_text)
        if count == 0:
            continue
        if not indices:
            raise ValueError(f"assigned GPUs have no concrete GRES indices: {gres!r}")
        ids = expand_slurm_ids(indices)
        if len(ids) != count:
            raise ValueError(f"GPU allocation count does not match indices: {gres!r}")
        gpus.extend(ids)
        gpu_models.update({index: model for index in ids})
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
    if "_allowed_nodes" in requested_resources:
        # Only controller-normalized compute requests carry these fields.
        # Do not dispatch on a new/changed node outside the original static
        # candidate set or if Slurm reports an unexpected GRES model.
        allowed_models = requested_resources["_allowed_gpu_models_by_node"]
        if executor_name not in requested_resources["_allowed_nodes"] or executor_name not in allowed_models:
            raise ValueError("Slurm allocated a node outside compute authorization")
        allocated_models = Counter(gpu_models.values())
        if any(not model or count > allowed_models[executor_name].get(model, 0)
               for model, count in allocated_models.items()):
            raise ValueError("Slurm allocated a GPU outside compute authorization")
        allocation["_compute_authorized"] = True
        allocation["gpu_models"] = gpu_models
    if exclusive and int(memory) <= 0:
        raise ValueError("exclusive allocation has no allocated memory")
    timed = bool(requested_resources.get("_compute_deadline") or exclusive)
    start_time = re.search(r"(?<!\S)StartTime=(\S+)", output)
    end_time = re.search(r"(?<!\S)EndTime=(\S+)", output)
    try:
        start_epoch = datetime.fromisoformat(start_time[1]).timestamp() if start_time else None
        end_epoch = datetime.fromisoformat(end_time[1]).timestamp() if end_time else None
    except (ValueError, OverflowError, OSError) as exc:
        if timed:
            raise ValueError("invalid allocation StartTime/EndTime") from exc
        start_epoch = end_epoch = None
    if timed:
        if start_epoch is None or end_epoch is None:
            raise ValueError("timed allocation has no Slurm StartTime/EndTime")
        deadline = start_epoch + requested_resources["minutes"] * 60
        grace = allocation_walltime_minutes(requested_resources) - requested_resources["minutes"]
        if end_epoch < deadline + grace * 60:
            raise ValueError("allocation has insufficient execution/cleanup time")
        allocation["deadline_epoch"] = deadline
    # These facts are needed for usage even for CI; no fabricated time for
    # an older response which did not include an actual start.
    if start_epoch is not None:
        allocation["allocation_started_at"] = utc_epoch(start_epoch)
    if end_epoch is not None:
        allocation["hard_deadline_epoch"] = end_epoch
    if gpu_models:
        allocation["gpu_models"] = gpu_models
    return allocation


def allocation_walltime_minutes(resources: dict, *, compute: bool = False) -> int:
    """User execution time plus bounded cleanup allowance where required."""
    if compute or resources.get("_compute_deadline"):
        return resources["minutes"] + COMPUTE_CLEANUP_GRACE_MINUTES
    return resources["minutes"] + (EXCLUSIVE_CLEANUP_GRACE_MINUTES if resources.get("exclusive") else 0)


def slurm_resource_args(config: ControllerConfig, resources: dict) -> list[str]:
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
        f"--time={allocation_walltime_minutes(resources)}", f"--partition={partition}",
    ]
    if resources.get("_gpu_hold"):
        args.append("--hold")
    if exclusive:
        args.append("--exclusive")
    node = resources.get("node")
    if node and node != "auto":
        args.append(f"--nodelist={node}")
    if "_allowed_nodes" in resources:
        allowed = {path_component(name) for name in resources["_allowed_nodes"]}
        excluded = {path_component(name) for name in resources["_excluded_nodes"]}
        if not allowed or allowed & excluded or node and node != "auto" and node not in allowed:
            raise ValueError("invalid compute resource candidate set")
        if excluded:
            args.append("--exclude=" + ",".join(sorted(excluded)))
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


class SubmissionUnknown(RuntimeError):
    """sbatch may have accepted the request without returning a usable ID."""


class Slurm:
    """Run client commands in the configured Slurm environment, without executing jobs."""

    def __init__(self, config: ControllerConfig):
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
            # The sbatch client may lose its RPC reply after the controller
            # accepted the job. Account for it by submission identity first.
            exception = SubmissionUnknown if command == "sbatch" else RuntimeError
            raise exception(f"{command}: {message or process.returncode}")
        return stdout.decode(errors="replace")

    async def submit_slurm_external_job(self, requested_resources: dict, workflow_id: str, task_id: str) -> int:
        output = await self.run(
            "sbatch", "--external", "--parsable", *slurm_resource_args(self.config, requested_resources),
            f"--job-name={workflow_id}-{task_id}", f"--comment=workflow={workflow_id} task={task_id}",
        )
        job_id = output.strip().split(";", 1)[0]
        if not re.fullmatch(r"[1-9]\d*", job_id):
            raise SubmissionUnknown(f"sbatch returned no valid job ID: {output.strip()}")
        return int(job_id)

    async def find_external_job(self, workflow_id: str, task_id: str) -> int | None:
        output = await self.run("squeue", "--noheader", "--states=all", "--format=%i|%k")
        comment = f"workflow={workflow_id} task={task_id}"
        match = None
        for line in output.splitlines():
            job, separator, text = line.strip().partition("|")
            if not separator or not job:
                raise RuntimeError("incomplete Slurm job listing")
            if text.strip() == comment:
                if match is not None or not job.isdecimal():
                    raise RuntimeError("ambiguous Slurm submission identity")
                match = int(job)
        return match

    async def query_slurm_jobs(self, job_ids: set[int]) -> dict[int, str]:
        if not job_ids:
            return {}
        output = await self.run("squeue", "--noheader", "--states=all", "--format=%i|%T")
        states = {}
        for line in output.splitlines():
            job_id, separator, state = line.strip().partition("|")
            if not separator or not job_id or not state.strip():
                raise RuntimeError("incomplete Slurm state listing")
            if job_id.isdecimal() and int(job_id) in job_ids:
                states[int(job_id)] = state.strip()
        return states

    async def read_slurm_job_allocation(self, slurm_job_id: int, requested_resources: dict) -> dict:
        output = await self.run("scontrol", "show", "job", "-dd", str(slurm_job_id))
        return parse_slurm_job_allocation(output, requested_resources)

    async def release_slurm_job(self, slurm_job_id: int) -> None:
        await self.run("scancel", str(slurm_job_id))

    async def read_terminal_end_time(self, job_id: int, workflow_id: str, task_id: str) -> str | None:
        # EndTime on a RUNNING job is only an estimate. Require a terminal
        # state and the complete allocation identity before using it.
        output = await self.run("scontrol", "show", "job", "-dd", str(job_id))
        if (not re.search(rf"(?<!\S)JobId={job_id}(?:\s|$)", output)
                or not re.search(rf"(?<!\S)Comment=workflow={re.escape(workflow_id)} task={re.escape(task_id)}(?:\s|$)", output)):
            return None
        state = re.search(r"(?<!\S)JobState=(\S+)", output)
        end = re.search(r"(?<!\S)EndTime=(\S+)", output)
        if not state or state[1] not in TERMINAL_SLURM_STATES or not end:
            return None
        try:
            return utc_epoch(datetime.fromisoformat(end[1]).timestamp())
        except (ValueError, OSError, OverflowError):
            return None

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


def parse_queue(output: str, *, with_priority: bool = False) -> list[dict]:
    jobs = []
    for line in output.splitlines():
        if not line.strip():
            continue
        parts = line.strip().split("|", 5 if with_priority else 4)
        if len(parts) != (6 if with_priority else 5) or not parts[0] or not parts[2]:
            raise ValueError("Invalid Slurm queue report")
        job_id, partitions, state, nodes = parts[:4]
        reason = parts[-1]
        # Keep the scheduler reason code, but not free-form operator details.
        reason_code = reason.split(",", 1)[0]
        jobs.append({"job_id": job_id, "partitions": status_labels(partitions), "state": state,
                     "nodes": None if nodes in STATUS_NULL else nodes,
                     "reason": None if reason in STATUS_NULL else (
                         reason_code if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", reason_code) else "Other")})
        if with_priority:
            jobs[-1]["priority"] = int(parts[4]) if parts[4].isdecimal() else None
    return jobs


async def collect_queue_status(slurm: Slurm) -> dict:
    output = await slurm.run("squeue", "--noheader", "--states=all",
                             "--format=%i|%P|%T|%N|%Q|%r")
    jobs = parse_queue(output, with_priority=True)
    if len({job["job_id"] for job in jobs}) != len(jobs):
        raise ValueError("Duplicate Slurm queue entry")
    return {"observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "jobs": jobs}


def queue_positions(snapshot: dict) -> dict[str, int]:
    pending = [job for job in snapshot["jobs"] if job["state"] == "PENDING"]
    # Unknown priorities make every relative position uncertain.
    if any(job["priority"] is None for job in pending):
        return {}
    pending.sort(key=lambda job: (-job["priority"],
                                 int(job["job_id"]) if job["job_id"].isdecimal() else 0,
                                 job["job_id"]))
    return {job["job_id"]: index for index, job in enumerate(pending, 1)}


def project_node_status(slurm: Slurm, nodes: dict, drains: dict, names) -> list[dict]:
    if not names <= nodes.keys():
        raise ValueError("Slurm has not reported every registered CI node")
    result = []
    for name in sorted(names):
        node = nodes[name]
        cpu = capacity(int(node.get("CPUEfctv", node["CPUTot"])), int(node["CPUAlloc"]))
        memory = capacity(int(node["RealMemory"]) - int(node.get("MemSpecLimit", "0")), int(node["AllocMem"]))
        gpus = gpu_resources(node, {index for (key, index) in drains if key == name})
        gpus["automatic_drained_indices"] = sorted(index for (key, index), reason in drains.items()
                                                   if key == name and reason == GPU_DRAIN_REASON)
        features = status_labels(node.get("ActiveFeatures", ""))
        result.append({"node": name, "state": node["State"],
                       "partitions": status_labels(node.get("Partitions", "")),
                       "features": features, "cpu": cpu, "memory_mib": memory, "gpu": gpus,
                       "exclusive_owner": owner_exists(slurm.config.exclusive_owner_root / f"{name}.json"),
                       "ci_general": GENERAL_FEATURE in features})
    return result


async def collect_node_status(slurm: Slurm, names) -> list[dict]:
    """Read only server-approved controller nodes, never an empty wildcard."""
    names = frozenset(names)
    if not names:
        return []
    if not names <= slurm.config.executor_names:
        raise ValueError("Unknown controller node")
    ordered = sorted(names)
    # The selector originates only from the authenticated policy intersected
    # with the controller inventory, not from an arbitrary client command.
    outputs = await asyncio.gather(*(slurm.run("scontrol", "show", "nodes", name, "-d", "-o")
                                     for name in ordered), slurm.run(
        "scontrol", "show", "drainedtres", "TresName=gres/gpu", f"NodeName={','.join(sorted(names))}",
    ), return_exceptions=True)
    if isinstance(outputs[-1], BaseException):
        raise outputs[-1]
    drains = parse_slurm_drained_gpus(outputs[-1])
    result = []
    for name, output in zip(ordered, outputs):
        if isinstance(output, (OSError, RuntimeError, ValueError, TypeError, KeyError)):
            continue
        if isinstance(output, BaseException):
            raise output
        try:
            records = status_records(output, "NodeName")
            result.extend(project_node_status(slurm, records, drains, {name}))
        except (ValueError, TypeError, KeyError):
            # The query layer reports an unknown row for this authorized
            # node instead of discarding healthy neighbors or inventing data.
            continue
    return result


async def collect_resource_status(slurm: Slurm, *, admission: bool = False,
                                  allow_missing=frozenset()) -> dict:
    """Read a fixed, projected snapshot after authorization."""
    node_output, partition_output, queue, drains = await asyncio.gather(
        slurm.run("scontrol", "show", "nodes", "-d", "-o"),
        slurm.run("scontrol", "show", "partitions", "-o"),
        collect_queue_status(slurm),
        slurm.read_drained_gpus(),
    )
    nodes = status_records(node_output, "NodeName")
    partitions = status_records(partition_output, "PartitionName")
    names = slurm.config.executor_names
    missing = names - nodes.keys()
    if admission or not missing <= set(allow_missing):
        result = project_node_status(slurm, nodes, drains, names)
    else:
        result = project_node_status(slurm, nodes, drains, names - missing)
        # Only a known in-progress node transaction permits a missing row;
        # hide no unplanned inventory failures and invent no capacities.
        for name in sorted(missing):
            capacity_unknown = {"total": None, "allocated": None, "unallocated": None}
            result.append({"node": name, "state": "UNKNOWN", "partitions": [], "features": [],
                           "cpu": dict(capacity_unknown), "memory_mib": dict(capacity_unknown),
                           "gpu": {"models": {}, "total": None, "allocated_indices": [],
                                   "drained_indices": [], "free_indices": [], "automatic_drained_indices": []},
                           "exclusive_owner": owner_exists(slurm.config.exclusive_owner_root / f"{name}.json"),
                           "ci_general": False})
        result.sort(key=lambda node: node["node"])
    snapshot = {"version": 1, "observed_at": queue["observed_at"],
            "partitions": {name: {"state": part["State"], "priority_tier": part.get("PriorityTier"),
                                  "exclusive": part.get("Exclusive")} for name, part in partitions.items()},
            "nodes": result, "jobs": [{key: val for key, val in job.items() if key != "priority"}
                                      for job in queue["jobs"]]}
    if admission:
        snapshot["_all_node_names"] = sorted(nodes)
        snapshot["_partition_records"] = partitions
    return snapshot


@dataclass
class SlurmJob:
    slurm_job_id: int
    workflow_id: str
    task: dict
    slurm_allocation: dict | None = None
    dispatched_to_executor: bool = False
    execution_exit_code: int | None = None
    finished: bool = False
    allocation_released: bool = False
    submitted_at: float = field(default_factory=time.monotonic)
    allocated_at: float | None = None
    latest_progress: dict = field(default_factory=dict)
    conclusion: str = ""
    started: bool = False
    cancel_requested: bool = False
    cancel_sent: bool = False
    outcome_probe_pending: bool = False
    next_outcome_probe: float = 0.0
    console_offset: int = 0
    recorded_state: tuple[str, int | None, str | None] | None = None
    release_pending: bool = False
    release_in_flight: bool = False
    release_requested: bool = False
    release_error_recorded: bool = False
    exclusive_owner_error_recorded: bool = False
    exclusive_channel_lost: bool = False
    exclusive_deadline_expired: bool = False
    error: str | None = None
    state_unknown: bool = False
    allocation_started_at: str | None = None
    allocation_ended_at: str | None = None
    allocation_end_observed_at: str | None = None
    worker_started_at: str | None = None
    gpu_committed: dict[str, int] = field(default_factory=dict)

    @property
    def exclusive(self) -> bool:
        return self.task["resources"].get("exclusive") is True

    def snapshot(self) -> dict:
        allocation = self.slurm_allocation or {}
        requested = self.task["resources"]
        allocated = self.allocated_at is not None or self.dispatched_to_executor
        state = ("CANCELLING" if self.cancel_requested and not (self.finished and self.allocation_released)
                 else self.conclusion) or ("UNKNOWN" if self.state_unknown else
                                    "RUNNING" if self.started or self.latest_progress else
                                    "ALLOCATED" if allocated else "QUEUED")
        return {
            "task_id": self.task["task_id"], "job_id": self.slurm_job_id,
            "executor_name": allocation.get("executor_name", ""), "state": state,
            "requested_resources": {key: requested[key] for key in ("cpus", "memory", "gpus", "minutes", "exclusive") if key in requested},
            "allocation": {
                "cpus": len(allocation["cpu_ids"]), "gpus": len(allocation["gpu_ids"]),
                "memory_mib": allocation["memory"],
            } if allocation else {},
            "queue_seconds": max(0, round(self.allocated_at - self.submitted_at, 1)) if self.allocated_at is not None else None,
            "elapsed_seconds": self.latest_progress.get("elapsed_seconds"),
            "progress": self.latest_progress, "exit_code": self.execution_exit_code, "error": self.error,
            "allocation_started_at": self.allocation_started_at,
            "allocation_ended_at": self.allocation_ended_at, "allocation_end_observed_at": self.allocation_end_observed_at,
            "worker_started_at": self.worker_started_at,
            "deadline_epoch": allocation.get("deadline_epoch"),
            "hard_deadline_epoch": allocation.get("hard_deadline_epoch"),
            "gpu_committed": dict(self.gpu_committed),
        }


class WorkflowAdapter(Protocol):
    async def prepare_source(self, workflow: Workflow) -> None: ...
    async def send_event(self, workflow: Workflow, message: dict) -> None: ...
    async def infrastructure_failure(self, workflow: Workflow, reason: str) -> None: ...
    async def finalize_reports(self, workflow: Workflow, index: list[dict]) -> None: ...


@dataclass(frozen=True)
class WorkflowContext:
    id_prefix: str
    repository_name: str
    device_filter: frozenset[str] = frozenset()
    python_path: str | None = None
    pool: str = "local"


@dataclass
class ComputeTask:
    state: str = "PREPARING"
    job_id: int | None = None
    cancel_requested: bool = False
    error: str | None = None
    quota_released: bool = False


@dataclass
class Workflow:
    workflow_id: str
    source: str
    submitter: str
    context: WorkflowContext
    tasks: list[dict]
    repository_source_dir: Path
    workflow_result_dir: Path
    adapter: WorkflowAdapter
    registration_dir: Path
    task_limit: int | None = None
    journal_failed: bool = False
    compute_tasks: dict[str, ComputeTask] = field(default_factory=dict)
    device_filter_nodes: set[str] = field(default_factory=set)
    slurm_job_ids: list[int] = field(default_factory=list)
    participating_executor_names: set[str] = field(default_factory=set)
    received_report_executor_names: set[str] = field(default_factory=set)
    offline_report_nodes: set[str] = field(default_factory=set)
    source_transfers_in_flight: set[str] = field(default_factory=set)
    source_transfer_uncertain_nodes: set[str] = field(default_factory=set)
    workflow_phase: str = "REGISTERED"
    submission_complete: bool = False
    source_prepared: bool = False
    cancelled: bool = False
    errors: list[str] = field(default_factory=list)
    finalizing: bool = False
    issues: list[dict] = field(default_factory=list)
    report_states: dict[str, str] = field(default_factory=dict)
    report_transfers_in_flight: set[str] = field(default_factory=set)
    started_at: float = field(default_factory=time.monotonic)
    last_heartbeat: float = field(default_factory=time.monotonic)
    exclusive: bool = False
    exclusive_report_started: bool = False
    exclusive_report_received: bool = False
    exclusive_report_error: str | None = None
    exclusive_cleanup_confirmed: bool = False
    exclusive_cleanup_error: str | None = None
    exclusive_completion_in_flight: bool = False
    execution_identity: dict | None = None
    delivery: dict | None = None

    @property
    def source_name(self) -> str:
        return self.workflow_id if self.source == "compute" else self.context.repository_name

    def add_error(self, kind: str, message: str, **details) -> None:
        # Keep the original error list and success predicate for old clients.
        self.errors.append(message)
        self.issues.append({"kind": kind, "message": message, **details})


class Scheduler:
    """All state transitions happen on the serve process's asyncio event loop."""

    def __init__(self, config: ControllerConfig, slurm: Slurm | None = None):
        self.config = config
        self.slurm = slurm if slurm is not None else Slurm(config)
        self.pending_workflow_queue: deque[str] = deque()
        self.compute_submit_locks: dict[str, asyncio.Lock] = {}
        self.workflows_by_id: dict[str, Workflow] = {}
        self.slurm_jobs_by_id: dict[int, SlurmJob] = {}
        self.executor_channels_by_name: dict[str, asyncio.StreamWriter] = {}
        self.compute_users = {}
        self.identity_executors = set()
        self.shared_direct_executors = set()
        self.connecting_executor_names: set[str] = set()
        self.background_tasks: set[asyncio.Task] = set()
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
        self.execution_deadline_handles: dict[int, asyncio.TimerHandle] = {}
        self.compute_cleanup_handles: dict[int, asyncio.TimerHandle] = {}
        self.allocation_ledger = AllocationLedger(config.core_root / "persistent" / "allocation_ledger.jsonl")
        self.unsafe_timed_out_nodes = {
            row["node"] for row in self.allocation_ledger.allocations.values()
            if row.get("node") and row.get("timeout_guard") and not row.get("worker_stopped_at")
        }
        from node_admin import NodeAdmin
        self.node_admin = NodeAdmin(self)
        self.service_logs = ServiceLogStore(config.core_root / "persistent" / "service_logs" / "scheduler.sqlite",
                                            retention_days=config.service_log_retention_days,
                                            max_records=config.service_log_max_records)
        self.executor_connection_tasks: dict[str, asyncio.Task] = {}
        self.executor_transfer_tasks: dict[str, set[asyncio.Task]] = {}
        self.console_barriers = {}
        self.uncertain_submissions = {}
        # Recovered records are read-only. We cannot prove whether an old
        # dispatch happened merely by replaying the controller's journal.
        self.recovered_workflows = {}
        self.legacy_unverified_tasks = {}
        for record in self.iter_compute_records():
            workflow_id = record["workflow_id"]
            # A crash can separate the durable task_released event and the
            # ledger write. Only an explicit cleanup acknowledgement suffices.
            released = set(record["confirmed_releases"])
            for row in record["task_list"]:
                task_id = row["task_id"]
                if task_id in released and task_key(workflow_id, task_id) in self.allocation_ledger.reservations:
                    self.allocation_ledger.release(workflow_id, task_id)
                    row["gpu_committed"] = {}
            if not record["finished"]:
                self.recovered_workflows[workflow_id] = record
            else:
                # Old final records are queryable history, but they did not
                # guarantee that the Slurm reservation was actually released.
                for row in record["task_list"]:
                    if record.get("pool", "local") == "local" and row["task_id"] in record["legacy_unverified_task_ids"]:
                        self.legacy_unverified_tasks[(workflow_id, row["task_id"])] = (record["user"], row)
        from native_scheduler import Native_Scheduler
        self.native = Native_Scheduler(self)

    def update_gpu_policy(self, user: str, gpu_limit: int, gpu_model_limits: dict[str, int]) -> None:
        """Publish the newest authenticated numeric policy; no credential is persisted."""
        self.allocation_ledger.update_policy(path_component(user), gpu_limit, gpu_model_limits)

    def _gpu_reserve(self, workflow: Workflow, task: dict) -> bool:
        """Check and persist together, without yielding to another submission or poll."""
        ledger = self.allocation_ledger
        key = task_key(workflow.workflow_id, task["task_id"])
        resources = task["resources"]
        # Exclusive jobs take all GPUs on ONE candidate. The largest total
        # and each model's maximum may come from different nodes.
        total, models = 0, Counter()
        for candidate in resources.get("_allowed_gpu_models_by_node", {}).values():
            counts = Counter()
            for model, count in candidate.items():
                counts[model.casefold()] += count
            total = max(total, sum(counts.values()))
            models |= counts
        if total < resources.get("gpus", 0):
            raise ValueError("missing authorized GPU model counts")
        if not total:
            return True
        user = workflow.submitter
        policy = ledger.policies.get(user)
        if policy is None:
            raise ValueError("missing GPU quota policy")
        used, by_model = ledger.gpu_usage(user)
        if key in ledger.reservations:
            # A fresh JobHeldUser observation confirms that an earlier
            # release did not take effect. Recheck even a reduced policy.
            reserved, previous = ledger.gpu_commitment(key)
            used -= reserved
            by_model.subtract(previous)
        if used + total > policy["gpu_limit"] or any(
                by_model[model] + count > policy["gpu_model_limits"].get(model, 0)
                for model, count in models.items()):
            ledger.release(*key)
            return False
        ledger.reserve(*key, user, dict(models), total=total)
        return True

    def gpu_quota_status(self, user: str) -> dict:
        policy = self.allocation_ledger.policies.get(user)
        total, allocated = self.allocation_ledger.gpu_usage(user)
        return {
            "gpu_committed": total,
            "gpu_model_committed": dict(allocated),
            "gpu_dispatch_remaining": None if policy is None else max(0, policy["gpu_limit"] - total),
            "gpu_model_dispatch_remaining": None if policy is None else {
                model: max(0, limit - allocated[model]) for model, limit in policy["gpu_model_limits"].items()},
            "effective_gpu_limit": None if policy is None else policy["gpu_limit"],
            "effective_gpu_model_limits": None if policy is None else dict(policy["gpu_model_limits"]),
            "gpu_policy_observed_at": None if policy is None else policy["observed_at"],
        }

    def usage_records(self) -> list[dict]:
        return self.allocation_ledger.records()

    def user_task_count(self, user: str) -> int:
        live = sum(not task.quota_released
                   for workflow in self.workflows_by_id.values()
                   if workflow.source == "compute" and workflow.submitter == user
                   for task in workflow.compute_tasks.values())
        recovered = sum(len(record["unreleased_task_ids"])
                        for record in self.recovered_workflows.values()
                        if record["user"] == user)
        legacy = sum(owner == user for owner, _ in self.legacy_unverified_tasks.values())
        return live + recovered + legacy

    async def Compute_Pending(self, user: str) -> list[dict]:
        """Read actual Slurm PENDING jobs and match authenticated workflow ownership."""
        owners = {
            workflow.workflow_id: (workflow.context.pool, workflow.compute_tasks)
            for workflow in self.workflows_by_id.values()
            if workflow.source == "compute" and workflow.submitter == user
            and workflow.workflow_phase != "FINISHED"
        }
        owners.update({
            workflow_id: (record.get("pool", "local"), record["unreleased_task_ids"])
            for workflow_id, record in self.recovered_workflows.items() if record["user"] == user
        })
        for (workflow_id, task_id), (owner, _) in self.legacy_unverified_tasks.items():
            if owner == user:
                owners.setdefault(workflow_id, ("local", set()))[1].add(task_id)
        pools = {
            workflow.context.pool for workflow in self.workflows_by_id.values()
            if workflow.workflow_id in owners and workflow.slurm_job_ids
        }
        pools.update(
            pool for workflow_id, (pool, _) in owners.items()
            if workflow_id in self.recovered_workflows or workflow_id not in self.workflows_by_id
        )
        pools.update(record["pool"] for record in self.native.records.values()
                     if record["workflow_id"] in owners and not record["terminal"] and record.get("submitted_at"))
        if any(workflow_id in owners for workflow_id, _ in self.uncertain_submissions):
            pools.add("local")
        pools = sorted(pools)
        snapshots = await asyncio.gather(*(
            self._compute_local_pending() if pool == "local" else self.native.Scheduler_Pending(pool)
            for pool in pools
        ))
        return [
            {**job, "pool": pool}
            for pool, jobs in zip(pools, snapshots) for job in jobs
            if job["workflow_id"] in owners
            and pool == owners[job["workflow_id"]][0]
            and job["task_id"] in owners[job["workflow_id"]][1]
        ]

    async def _compute_local_pending(self) -> list[dict]:
        output = await self.slurm.run("squeue", "--noheader", "--states=PENDING", "--format=%i|%k|%r")
        pending = []
        for line in output.splitlines():
            job_id, comment, reason = line.strip().split("|", 2)
            if not (identity := re.fullmatch(r"workflow=([\w.-]+) task=([\w.-]+)", comment)):
                continue
            workflow_id, task_id = identity.groups()
            reason_code = reason.split(",", 1)[0]
            pending.append({"workflow_id": workflow_id, "task_id": task_id, "job_id": int(job_id),
                            "reason": reason_code if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", reason_code) else "Other"})
        return pending

    def _compute_uncertain(self, user: str) -> set[tuple[str, str]]:
        pending = {(workflow_id, task_id) for workflow_id, task_id in self.uncertain_submissions
                   if self.workflows_by_id[workflow_id].submitter == user}
        pending.update(
            key for key, record in self.native.records.items()
            if record["source"] == "compute" and record["user"] == user and not record["terminal"]
            and record["job_id"] is None and record.get("submitted_at")
        )
        pending.update(
            key for key, fact in self.allocation_ledger.allocations.items()
            if key[0] in self.recovered_workflows
            and key[1] in self.recovered_workflows[key[0]]["unreleased_task_ids"]
            and fact["source"] == "compute" and fact["user"] == user and fact.get("job_id") is None
            and fact.get("pool", "local") == "local"
        )
        return pending

    async def Compute_SubmitBatch(self, workflow: Workflow, submit) -> None:
        if workflow.source != "compute" or workflow.task_limit is None:
            await submit()
            return
        # The check and sbatch receipts share a lock across all pools for
        # this user. Source preparation and execution stay outside the lock.
        lock = self.compute_submit_locks.setdefault(workflow.submitter, asyncio.Lock())
        async with lock:
            if workflow.cancelled:
                return
            try:
                pending = await self.Compute_Pending(workflow.submitter)
            except (OSError, RuntimeError, ValueError, TimeoutError):
                raise ValueError("Slurm pending task count unavailable") from None
            active = sum(not task.cancel_requested for task in workflow.compute_tasks.values())
            if not active or workflow.cancelled:
                return
            if len(pending) + active > workflow.task_limit:
                raise ValueError("Slurm pending task limit exceeded")
            unknown = self._compute_uncertain(workflow.submitter) - {
                (row["workflow_id"], row["task_id"]) for row in pending
            }
            if len(pending) + len(unknown) + active > workflow.task_limit:
                raise ValueError("Slurm pending task count unavailable while submission is being reconciled")
            await submit()

    async def verify_legacy_allocations(self):
        if not self.legacy_unverified_tasks:
            return
        jobs = {row["job_id"] for _, row in self.legacy_unverified_tasks.values()
                if type(row["job_id"]) is int}
        try:
            states = await self.slurm.query_slurm_jobs(jobs)
        except (OSError, RuntimeError, TimeoutError, ValueError):
            return
        for key, (_, row) in tuple(self.legacy_unverified_tasks.items()):
            job_id = row["job_id"]
            if (type(job_id) is int
                    and (states.get(job_id) is None or states.get(job_id) in TERMINAL_SLURM_STATES)
                    and (type(row["exit_code"]) is int or not row["executor_name"])):
                # A successful queue observation plus a known completion (or
                # no executor assignment) is sufficient. An unknown worker
                # exit still needs explicit operational reconciliation.
                self.legacy_unverified_tasks.pop(key)

    def iter_compute_records(self, *, user=None):
        root = self.config.workflow_result_root
        if not root.exists():
            return
        for directory in sorted(root.iterdir()):
            if not directory.is_dir() or directory.is_symlink():
                continue
            try:
                record = self.load_compute_record(directory.name, user=user)
            except ValueError:
                continue
            if record is not None:
                yield record

    def load_compute_record(self, workflow_id: str, *, user=None) -> dict | None:
        """Read the existing registration journal and (if final) result index.

        Missing final/index records must not manufacture a successful outcome.
        A previous daemon's unreleased tasks are reported as UNKNOWN.
        """
        directory = self.config.workflow_result_root / path_component(workflow_id)
        if directory.is_symlink():
            return None
        journal_path = directory / "scheduler.jsonl"
        try:
            with journal_path.open(encoding="utf-8") as journal:
                registration = json.loads(journal.readline())
                if not isinstance(registration, dict) or registration.get("event") != "registered":
                    return None
                if registration.get("source") != "compute" or registration.get("workflow_id") != workflow_id:
                    return None
                owner = registration.get("submitter")
                if user is not None and owner != user:
                    return None
                task_ids = registration.get("task_ids")
                if (not isinstance(owner, str) or not owner or not isinstance(task_ids, list)
                        or any(not isinstance(task_id, str) for task_id in task_ids)
                        or len(task_ids) != len(set(task_ids))):
                    raise RuntimeError(f"invalid compute registration: {workflow_id}")
                report_dir = Path(registration.get("result_dir", directory))
                rows = {task_id: {"task_id": task_id, "state": "PREPARING", "job_id": None,
                                  "executor_name": "", "exit_code": None, "error": None,
                                  "result_dir": None} for task_id in task_ids}
                for task_id, resources in registration.get("task_resources", {}).items():
                    if task_id in rows and isinstance(resources, dict):
                        rows[task_id]["requested_resources"] = resources
                released = set()
                recorded_tasks = set()
                final = None
                for line in journal:
                    try:
                        event = json.loads(line)
                    except ValueError:
                        # A torn last fsync record must not free reservations.
                        break
                    if not isinstance(event, dict) or event.get("workflow_id") != workflow_id:
                        continue
                    kind = event.get("event")
                    task_id = event.get("task_id")
                    if kind == "task_state" and isinstance(task_id, str) and task_id in rows:
                        row = rows[task_id]
                        recorded_tasks.add(task_id)
                        row.update({key: event[key] for key in ("state", "job_id", "executor_name",
                                                                "exit_code", "error") if key in event})
                        if row["state"] == "SUBMITTED":
                            row["state"] = "QUEUED"
                    elif kind == "tasks_failed":
                        for failed_id in event.get("task_ids", []):
                            if failed_id in rows:
                                recorded_tasks.add(failed_id)
                                rows[failed_id].update(state=event.get("state", "FAILED"), error=event.get("error"))
                    elif kind == "task_released" and isinstance(task_id, str) and task_id in rows:
                        released.add(task_id)
                    elif kind == "finished" and type(event.get("success")) is bool:
                        final = event
        except FileNotFoundError:
            return None
        except (ValueError, UnicodeError) as exc:
            raise RuntimeError(f"cannot read compute registration: {workflow_id}") from exc
        confirmed_releases = list(released)
        if final is not None:
            # Final records pre-dating quota release markers remain valid
            # history. The index adds details; the journal is the fallback.
            try:
                index = json.loads((report_dir / "job_index.json").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                index = []
            if isinstance(index, list):
                for row in index:
                    if isinstance(row, dict) and isinstance(row.get("task_id"), str) and row["task_id"] in rows:
                        target = rows[row["task_id"]]
                        target.update({key: row[key] for key in ("requested_resources", "allocation", "queue_seconds",
                                                                "elapsed_seconds", "progress") if key in row})
                        if row["task_id"] not in recorded_tasks:
                            # Legacy indexes can contain terminal states not
                            # written separately into their old journal.
                            if isinstance(row.get("state"), str) and row["state"] in TERMINAL_TASK_STATES:
                                target["state"] = row["state"]
                            if type(row.get("job_id")) is int:
                                target["job_id"] = row["job_id"]
                            if isinstance(row.get("executor_name"), str):
                                target["executor_name"] = row["executor_name"]
                            if type(row.get("exit_code")) is int:
                                target["exit_code"] = row["exit_code"]
                            if isinstance(row.get("error"), str):
                                target["error"] = row["error"]
            for task_id in final.get("unsubmitted_task_ids", []):
                if task_id in rows and rows[task_id]["state"] not in TERMINAL_TASK_STATES:
                    rows[task_id]["state"] = "CANCELLED" if final.get("cancelled") else "FAILED"
            # Old final rows can be incomplete; keep such tasks UNKNOWN.
            legacy_unreleased = [task_id for task_id in task_ids if task_id not in released and rows[task_id]["job_id"] is not None]
            released.update(task_ids)
        else:
            legacy_unreleased = []
        for task_id, row in rows.items():
            if task_id not in released or row["state"] not in TERMINAL_TASK_STATES:
                row["state"] = "UNKNOWN"
                row["error"] = row["error"] or "task outcome is not confirmed by the retained controller records"
            allocation_fact = self.allocation_ledger.allocations.get(task_key(workflow_id, task_id), {})
            if allocation_fact:
                row.update(allocation_started_at=allocation_fact.get("started_at"),
                           allocation_ended_at=allocation_fact.get("ended_at"),
                           allocation_end_observed_at=allocation_fact.get("end_observed_at"),
                           worker_started_at=allocation_fact.get("worker_started_at"),
                           deadline_epoch=allocation_fact.get("deadline_epoch"),
                           hard_deadline_epoch=allocation_fact.get("hard_deadline_epoch"))
                if allocation_fact.get("cpu_ids") is not None:
                    row["allocation"] = {"cpus": len(allocation_fact["cpu_ids"]),
                                         "gpus": len(allocation_fact.get("gpu_ids") or []),
                                         "memory_mib": allocation_fact.get("memory_mib")}
            row["gpu_committed"] = self.allocation_ledger.gpu_commitment(task_key(workflow_id, task_id))[1]
            node = row.get("executor_name")
            job_id = row.get("job_id")
            if isinstance(node, str) and node and type(job_id) is int:
                try:
                    candidate = report_dir / path_component(node) / str(job_id)
                    row["result_dir"] = str(candidate) if candidate.is_dir() else None
                except ValueError:
                    row["result_dir"] = None
            else:
                row["result_dir"] = None
        pool = registration.get("pool", "local")
        if pool != "local":
            for row in rows.values():
                row["pool"] = pool
                fact = self.allocation_ledger.allocations.get(task_key(workflow_id, row["task_id"]), {})
                if fact.get("cpus") is not None and isinstance(fact.get("gpu_model_counts"), dict):
                    row["allocation"] = {"cpus": fact["cpus"], "gpus": sum(fact["gpu_model_counts"].values()),
                                         "memory_mib": fact.get("memory_mib")}
                    row["elapsed_seconds"] = fact.get("elapsed_seconds")
                    row["node"] = fact.get("node")
        return {
            "workflow_id": workflow_id, "user": owner, "source": "compute",
            "pool": pool,
            "ledger_version": registration.get("ledger_version"),
            "report_dir": str(report_dir), "finished_at": final.get("finished_at") if final else None,
            "delivery": Delivery_State(self.config.core_root, registration),
            "success": final["success"] if final else None, "finished": final is not None,
            "task_list": list(rows.values()),
            "confirmed_releases": confirmed_releases,
            "unreleased_task_ids": [task_id for task_id in task_ids if task_id not in released],
            "legacy_unverified_task_ids": legacy_unreleased,
        }

    def register_workflow(
        self, *, source: str, submitter: str, context: WorkflowContext,
        tasks: list[dict], adapter: WorkflowAdapter,
        task_limit: int | None = None,
        delivery: dict | None = None, execution_identity: dict | None = None, gpu_limit: int | None = None,
        gpu_model_limits: dict[str, int] | None = None,
    ) -> Workflow:
        """Reserve the ID and persist the complete admitted batch before publishing it."""
        if context.pool != "local" and context.pool not in self.config.native_pools:
            raise ValueError("unknown institutional pool")
        if context.pool != "local" and (self.native.permission_client is None or self.native.report_token_file is None):
            raise ValueError("institutional usage reporter is not configured")
        if source == "compute":
            if gpu_limit is not None:
                self.update_gpu_policy(submitter, gpu_limit, gpu_model_limits or {})
            tasks = [dict(task, task_id=f"task-{i}") for i, task in enumerate(tasks)]
            # Every new ordinary Task enforces its requested walltime at
            # the actual Slurm allocation start; recovered old records are
            # never redispatched. CI keeps its original timing contract.
            if context.pool == "local":
                tasks = [dict(task, resources={**task["resources"], "_compute_deadline": True})
                         for task in tasks]
        prefix = path_component(context.id_prefix)
        if delivery and any(
            other.workflow_phase != "FINISHED" and other.delivery and
            other.delivery["mode"] == delivery["mode"] and other.delivery["path"] == delivery["path"] and
            (delivery["mode"] == "direct" or other.submitter == submitter)
            for other in self.workflows_by_id.values()
        ):
            raise ValueError("result directory already reserved")
        result_root = self.config.workflow_result_root
        result_root.mkdir(parents=True, exist_ok=True)
        # Keep both completed reports and in-memory workflow IDs reserved.
        # mkdir is exclusive, including when a report from an earlier daemon exists.
        for _ in range(10):
            workflow_id = f"{prefix}-{uuid4().hex}"
            if workflow_id in self.workflows_by_id:
                continue
            registration_dir = result_root / workflow_id
            try:
                registration_dir.mkdir(mode=0o700 if source == "compute" else 0o777)
            except FileExistsError:
                continue
            break
        else:
            raise RuntimeError("could not reserve a unique workflow result directory")
        workflow = Workflow(
            workflow_id=workflow_id, source=source, submitter=submitter, context=context,
            tasks=tasks, adapter=adapter, registration_dir=registration_dir, task_limit=task_limit,
            workflow_result_dir=registration_dir, execution_identity=execution_identity, delivery=delivery,
            repository_source_dir=self.config.repository_source_root / workflow_id,
            exclusive=any(task["resources"].get("exclusive") is True for task in tasks),
        )
        try:
            registration = {"source": source, "submitter": submitter, "task_ids": [t["task_id"] for t in tasks]}
            if context.pool != "local":
                registration["pool"] = context.pool
                registration["task_resources"] = {task["task_id"]: task["resources"] for task in tasks}
            if source == "compute" and submitter in self.allocation_ledger.policies:
                registration["ledger_version"] = 1
                if context.pool == "local":
                    registration["task_resources"] = {
                        task["task_id"]: {key: task["resources"][key] for key in ("cpus", "memory", "gpus", "minutes", "exclusive")
                                          if key in task["resources"]}
                        for task in tasks}
            if source == "compute":
                registration["delivery"] = delivery
            self.append_event(workflow, "registered", **registration)
            self.sync_directory(registration_dir)
            self.sync_directory(result_root)
            self.sync_directory(result_root.parent)
        except OSError:
            (registration_dir / "scheduler.jsonl").unlink(missing_ok=True)
            registration_dir.rmdir()
            raise
        self.workflows_by_id[workflow_id] = workflow
        if source == "compute":
            workflow.workflow_phase = "UPLOADING"
            workflow.compute_tasks = {task["task_id"]: ComputeTask() for task in tasks}
        return workflow

    def enqueue_workflow(self, workflow: Workflow) -> bool:
        """Publish a registered workflow exactly once when its submitter declares it ready."""
        if self.workflows_by_id.get(workflow.workflow_id) is not workflow:
            raise ValueError("workflow is not registered with this scheduler")
        if workflow.cancelled or workflow.workflow_phase not in {"REGISTERED", "UPLOADING"}:
            return False
        workflow.workflow_phase = "QUEUED"
        if workflow.context.pool == "local":
            self.pending_workflow_queue.append(workflow.workflow_id)
        else:
            self.native.Scheduler_Enqueue(workflow)
        return True

    def release_task_quota(self, workflow: Workflow, task_id: str) -> None:
        """Release only after durable confirmation of this task's cleanup."""
        record = workflow.compute_tasks.get(task_id)
        if record is None or record.quota_released or workflow.journal_failed:
            return
        try:
            self.append_event(workflow, "task_released", task_id=task_id)
            self.allocation_ledger.release(workflow.workflow_id, task_id)
        except OSError as exc:
            workflow.journal_failed = True
            workflow.add_error("infrastructure", f"cannot record task cleanup: {exc}")
            return  # Keep the Task quota reserved if durable confirmation failed.
        record.quota_released = True
        if workflow.context.pool == "local" and record.job_id in self.slurm_jobs_by_id:
            self.slurm_jobs_by_id[record.job_id].gpu_committed.clear()

    def release_job_quota(self, workflow: Workflow, job: SlurmJob) -> None:
        if (job.finished and job.allocation_released and job.conclusion in TERMINAL_TASK_STATES
                and (not job.dispatched_to_executor or job.execution_exit_code is not None)
                and (not job.exclusive
                     or (job.slurm_job_id not in self.exclusive_node_owners.values()
                         and (not job.dispatched_to_executor or workflow.exclusive_cleanup_confirmed)))):
            self.release_task_quota(workflow, job.task["task_id"])

    def finish_unsubmitted_task(self, workflow: Workflow, task_id: str, state: str,
                                error: str | None = None, *, tolerate_journal_failure: bool = False) -> bool:
        """One pre-Job terminal transition; only use after no submission is proven."""
        if state not in {"FAILED", "CANCELLED"}:
            raise ValueError("invalid unsubmitted Task conclusion")
        record = workflow.compute_tasks[task_id]
        if record.quota_released:
            return True
        durable = False
        try:
            if workflow.journal_failed:
                raise OSError("workflow journal is unavailable")
            self.append_event(workflow, "task_state", task_id=task_id, state=state,
                              job_id=None, exit_code=None, error=error)
            durable = True
        except OSError as exc:
            if not tolerate_journal_failure:
                raise
            if not workflow.journal_failed:
                workflow.add_error("infrastructure", f"could not record Task conclusion: {exc}")
            workflow.journal_failed = True
        # Infrastructure shutdown may still stop a local task after an
        # unavailable journal, but it cannot free a durable commitment.
        record.state, record.error = state, error
        if durable:
            self.release_task_quota(workflow, task_id)
        return durable and record.quota_released

    async def fail_unsubmitted_tasks(self, workflow: Workflow, tasks: list[dict], reason: str, *,
                                     reconciled: bool = False) -> None:
        # A generic infrastructure failure is not proof that an ambiguous
        # sbatch did not create a job. Explicit successful reconciliation is.
        excluded = {"CANCELLED"} if reconciled else {"CANCELLED", "RECONCILING"}
        ids = [task["task_id"] for task in tasks if workflow.compute_tasks[task["task_id"]].state not in excluded]
        if not ids:
            return
        workflow.add_error("infrastructure", reason, task_ids=ids)
        journal_was_failed = workflow.journal_failed
        for task_id in ids:
            self.finish_unsubmitted_task(workflow, task_id, "FAILED", reason, tolerate_journal_failure=True)
        if not journal_was_failed and workflow.journal_failed:
            await workflow.adapter.infrastructure_failure(workflow, "could not persist Task failure")

    async def fail_upload(self, workflow: Workflow, reason: str) -> None:
        await self.fail_unsubmitted_tasks(workflow, workflow.tasks, reason)
        workflow.submission_complete = True
        await self.request_workflow_reports(workflow)

    def compute_task_status(self, workflow, task_id):
        record = workflow.compute_tasks[task_id]
        if workflow.context.pool != "local":
            native = self.native.Scheduler_Record(workflow.workflow_id, task_id)
            if native is not None:
                return {**self.native.Task_Snapshot(native), "workflow_id": workflow.workflow_id}
        if record.job_id is None:
            state = record.state
            if state not in {"FAILED", "CANCELLED"}:
                if workflow.cancelled and workflow.submission_complete and state != "RECONCILING":
                    state = "CANCELLED"
                elif record.cancel_requested:
                    state = "CANCELLING"
            status = {"task_id": task_id, "job_id": None, "state": state, "executor_name": "",
                      "exit_code": None, "error": record.error, "result_dir": None,
                      "requested_resources": {key: task["resources"][key]
                                              for task in workflow.tasks if task["task_id"] == task_id
                                              for key in ("cpus", "memory", "gpus", "minutes", "exclusive")
                                              if key in task["resources"]},
                      "allocation": {}, "queue_seconds": None, "elapsed_seconds": None, "progress": {},
                      "allocation_started_at": None, "allocation_ended_at": None, "allocation_end_observed_at": None,
                      "worker_started_at": None,
                      "deadline_epoch": None, "hard_deadline_epoch": None}
        else:
            job = self.slurm_jobs_by_id[record.job_id]
            status = job.snapshot()
            status["result_dir"] = (str(workflow.workflow_result_dir / status["executor_name"] / str(record.job_id))
                                    if job.dispatched_to_executor else None)
            if (status["result_dir"] is not None and workflow.workflow_phase == "FINISHED"
                    and not Path(status["result_dir"]).is_dir()):
                status["result_dir"] = None
        if workflow.context.pool != "local":
            status["pool"] = workflow.context.pool
        else:
            status["gpu_committed"] = self.allocation_ledger.gpu_commitment(task_key(workflow.workflow_id, task_id))[1]
        status.setdefault("gpu_committed", {})
        return {**status, "workflow_id": workflow.workflow_id}

    async def cancel_compute_task(self, workflow, task_id):
        if workflow.context.pool != "local":
            await self.native.Task_Cancel(workflow, task_id)
            return self.compute_task_status(workflow, task_id)
        record = workflow.compute_tasks[task_id]
        job = self.slurm_jobs_by_id.get(record.job_id)
        if record.cancel_requested or record.state in {"FAILED", "CANCELLED"} or (job and job.conclusion):
            return self.compute_task_status(workflow, task_id)
        if record.state == "PREPARING":
            self.finish_unsubmitted_task(workflow, task_id, "CANCELLED")
        else:
            self.append_event(workflow, "cancel_requested", task_id=task_id, job_id=record.job_id)
        record.cancel_requested = True
        if job is not None:
            job.cancel_requested = True
            await self.advance_task_cancellation(workflow, job)
        return self.compute_task_status(workflow, task_id)

    async def advance_task_cancellation(self, workflow, job):
        if job.dispatched_to_executor and job.execution_exit_code is None:
            node = job.slurm_allocation["executor_name"]
            writer = self.executor_channels_by_name.get(node)
            if writer is None:
                self.schedule_outcome_probe(workflow, job, node)
            elif not job.cancel_sent:
                job.cancel_sent = True
                try:
                    message = {"type": "cancel_task", "workflow_id": workflow.workflow_id,
                               "task_id": job.task["task_id"], "job_id": job.slurm_job_id}
                    if job.conclusion == "TIMEOUT":
                        message["reason"] = "timeout"
                    await send_message(writer, message)
                except OSError:
                    job.cancel_sent = False
                    writer.close()
            return
        if job.exclusive and job.dispatched_to_executor:
            # Collection and node cleanup precede release of an exclusive allocation.
            job.finished = True
            await self.request_workflow_reports(workflow)
            return
        if not await self.release_confirmed_allocation(workflow, job) or job.finished:
            return
        if job.exclusive and not job.dispatched_to_executor:
            self.forget_undispatched_exclusive_owner(job)
        job.finished = True
        job.conclusion = job.conclusion or "CANCELLED"
        if job.conclusion == "TIMEOUT":
            workflow.add_error("task", job.error or "Task execution timed out",
                               task_id=job.task["task_id"], state=job.conclusion)
        await self.record_task_state(workflow, job, job.conclusion)
        self.release_job_quota(workflow, job)
        await self.log_job(workflow, job, f"{job.task['task_id']}: {job.conclusion.lower()}")
        await self.request_workflow_reports(workflow)

    def schedule_outcome_probe(self, workflow, job, node):
        if not job.outcome_probe_pending and time.monotonic() >= job.next_outcome_probe:
            job.outcome_probe_pending = True
            self.start_background(self.probe_task_outcome(workflow, job, node))

    async def probe_task_outcome(self, workflow, job, node):
        try:
            with tempfile.TemporaryFile() as output:
                args = ("task-outcome", workflow.workflow_id, job.task["task_id"], str(job.slurm_job_id))
                await asyncio.wait_for(self.transfer_ssh(node, *args, stdout=output), 10)
                output.seek(0)
                report = json.load(output)
            if not isinstance(report, dict) or (report.get("workflow_id"), report.get("task_id"), report.get("job_id")) != (
                    workflow.workflow_id, job.task["task_id"], job.slurm_job_id):
                return
            stopped = report.get("cancelled") is True
            reason = "infrastructure" if stopped and not job.cancel_requested else report.get("failure_kind")
            await self.record_executor_job_done(job, report["exit_code"], reason, cancelled=stopped)
        except (OSError, RuntimeError, ValueError, KeyError):
            pass  # Keep CANCELLING until this executor proves the outcome.
        finally:
            job.outcome_probe_pending = False
            job.next_outcome_probe = time.monotonic() + 5

    @staticmethod
    def append_event(workflow: Workflow, event: str, **fields) -> None:
        # Only registration can create the journal. A missing journal on an
        # update must surface as an error before dispatch can continue.
        flags = os.O_WRONLY | (os.O_CREAT | os.O_EXCL if event == "registered" else os.O_APPEND)
        fd = os.open(workflow.registration_dir / "scheduler.jsonl", flags, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(encode_message({"event": event, "workflow_id": workflow.workflow_id, **fields}))
            stream.flush()
            os.fsync(stream.fileno())

    async def record_task_state(self, workflow: Workflow, job: SlurmJob, state: str) -> bool:
        if workflow.journal_failed:
            return False
        transition = (state, job.execution_exit_code, job.error)
        if job.recorded_state == transition:
            return True
        try:
            details = {"error": job.error} if workflow.source == "compute" else {}
            self.append_event(workflow, "task_state", task_id=job.task["task_id"], job_id=job.slurm_job_id,
                              state=state, executor_name=(job.slurm_allocation or {}).get("executor_name"),
                              exit_code=job.execution_exit_code, **details)
        except OSError as exc:
            workflow.journal_failed = True
            reason = f"could not record Job {job.slurm_job_id} ({state}): {exc}"
            if workflow.cancelled:
                workflow.add_error("infrastructure", reason)
            else:
                await workflow.adapter.infrastructure_failure(workflow, reason)
            return False
        job.recorded_state = transition
        return True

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

    def cancel_compute_deadline(self, job: SlurmJob) -> None:
        for handles in (self.execution_deadline_handles, self.compute_cleanup_handles):
            handle = handles.pop(job.slurm_job_id, None)
            if handle is not None:
                handle.cancel()

    def arm_compute_deadline(self, workflow: Workflow, job: SlurmJob) -> None:
        if job.finished or job.execution_exit_code is not None:
            return
        allocation = job.slurm_allocation or {}
        soft = allocation.get("deadline_epoch")
        hard = allocation.get("hard_deadline_epoch")
        if type(soft) not in (int, float) or type(hard) not in (int, float):
            raise ValueError("compute allocation has no validated execution deadline")
        if job.slurm_job_id in self.execution_deadline_handles:
            return
        hard = min(hard, soft + COMPUTE_CLEANUP_GRACE_MINUTES * 60)
        loop = asyncio.get_running_loop()
        self.execution_deadline_handles[job.slurm_job_id] = loop.call_later(
            max(0, soft - time.time()), self._compute_deadline_reached, job.slurm_job_id)
        # Protect an unconfirmed scope before Slurm is allowed to reuse the
        # resources. Do not extend either deadline after a reconnect.
        self.compute_cleanup_handles[job.slurm_job_id] = loop.call_later(
            max(0, hard - time.time() - min(5, COMPUTE_CLEANUP_GRACE_MINUTES * 30)),
            self._compute_cleanup_due, job.slurm_job_id)

    def _compute_deadline_reached(self, job_id: int) -> None:
        self.execution_deadline_handles.pop(job_id, None)
        job = self.slurm_jobs_by_id.get(job_id)
        if job is not None:
            self.start_background(self.expire_compute_task(job))

    async def expire_compute_task(self, job: SlurmJob) -> None:
        if job.finished or job.execution_exit_code is not None:
            return
        workflow = self.workflows_by_id[job.workflow_id]
        if job.cancel_requested and job.conclusion != "TIMEOUT":
            # Preserve an earlier explicit cancellation.
            return
        job.conclusion = "TIMEOUT"
        self.log_service("warning", f"task execution deadline reached for Job {job.slurm_job_id}")
        job.error = "Task execution time limit reached"
        job.cancel_requested = True
        record = workflow.compute_tasks.get(job.task["task_id"])
        if record is not None:
            record.cancel_requested = True
        await self.record_task_state(workflow, job, "CANCELLING")
        await self.advance_task_cancellation(workflow, job)

    def _compute_cleanup_due(self, job_id: int) -> None:
        self.compute_cleanup_handles.pop(job_id, None)
        job = self.slurm_jobs_by_id.get(job_id)
        if job is not None:
            self.start_background(self.protect_unconfirmed_timeout(job))

    async def protect_unconfirmed_timeout(self, job: SlurmJob) -> None:
        if not job.dispatched_to_executor or job.execution_exit_code is not None:
            return
        node = (job.slurm_allocation or {}).get("executor_name")
        if not node:
            return
        self.unsafe_timed_out_nodes.add(node)
        self.log_service("error", f"protecting node {node}: worker stop unconfirmed")
        workflow = self.workflows_by_id[job.workflow_id]
        try:
            self.allocation_ledger.note_allocation(workflow.workflow_id, job.task["task_id"], timeout_guard=True)
        except OSError as exc:
            workflow.add_error("infrastructure", f"could not persist timeout protection: {exc}")
        try:
            async with self.node_admin.lock:
                raw = await self.slurm.run("scontrol", "show", "nodes", node, "-o")
                current = status_records(raw, "NodeName").get(node, {})
                if not current or "DRAIN" not in current.get("State", ""):
                    await self.slurm.run("scontrol", "update", f"NodeName={node}", "State=DRAIN",
                                         "Reason=stage3_unconfirmed_timeout")
        except (OSError, RuntimeError, ValueError, TimeoutError) as exc:
            workflow.add_error("infrastructure", f"timeout node protection failed on {node}: {exc}")
        await self.advance_task_cancellation(workflow, job)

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
        if workflow.cancelled and workflow.source != "compute":
            # Preserve the cleanup failure even if the soft timeout or an
            # earlier Slurm termination had already cancelled the workflow.
            workflow.add_error("infrastructure", reason)
        if workflow.source == "compute":
            if job.execution_exit_code is None:
                job.state_unknown = True
            workflow.add_error("infrastructure", reason)
        else:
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

    async def log(self, workflow: Workflow, message: str, **details) -> None:
        await workflow.adapter.send_event(workflow, {"type": "log", "message": message, **details})

    async def log_job(self, workflow: Workflow, job: SlurmJob, message: str) -> None:
        self.log_service("info", f"Job {job.slurm_job_id} state {job.snapshot()['state']}")
        await self.log(workflow, message, event="job_state", job=job.snapshot())

    async def log_report(self, workflow: Workflow, node: str, state: str) -> None:
        workflow.report_states[node] = state
        self.log_service("info" if state != "FAILED" else "warning", f"Executor {node} report {state}")
        await self.log(workflow, f"{node}: report {state.lower()}", event="report_state", node=node, state=state)

    async def submit_queued_workflows(self) -> None:
        # Every workflow owns its source and execution environments. Slurm,
        # not the repository name, determines when its tasks can run.
        while self.pending_workflow_queue:
            workflow = self.workflows_by_id[self.pending_workflow_queue.popleft()]
            if workflow.cancelled or workflow.workflow_phase != "QUEUED":
                continue
            workflow.workflow_phase = "EXECUTING"
            self.start_background(self.prepare_and_submit_workflow(workflow))

    async def prepare_and_submit_workflow(self, workflow: Workflow) -> None:
        try:
            await workflow.adapter.prepare_source(workflow)
            workflow.source_prepared = True
            if not workflow.cancelled:
                await self.acquire_device_filter(workflow)
            await self.Compute_SubmitBatch(workflow, lambda: self._submit_ready_tasks(workflow))
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            if workflow.source == "compute" and not workflow.slurm_job_ids:
                await self.fail_unsubmitted_tasks(workflow, workflow.tasks, f"cannot prepare workflow: {exc}")
            else:
                await workflow.adapter.infrastructure_failure(workflow, f"cannot submit workflow: {exc}")
        finally:
            if workflow.source == "compute" and workflow.cancelled:
                submitted = {self.slurm_jobs_by_id[j].task["task_id"] for j in workflow.slurm_job_ids}
                for task in workflow.tasks:
                    task_id = task["task_id"]
                    if task_id not in submitted and workflow.compute_tasks[task_id].state not in {"RECONCILING", "FAILED", "CANCELLED"}:
                        self.finish_unsubmitted_task(workflow, task_id, "CANCELLED", tolerate_journal_failure=True)
            workflow.submission_complete = True
            await self.request_workflow_reports(workflow)

    async def _submit_ready_tasks(self, workflow):
        for task in workflow.tasks:
            if workflow.cancelled:
                break
            task_id = task["task_id"]
            record = workflow.compute_tasks.get(task_id)
            if record is not None and record.cancel_requested:
                continue
            resources = task["resources"]
            try:
                # CI retains its existing pause during a node inventory change.
                while workflow.source == "ci" and self.node_admin.reconfiguring and not workflow.cancelled:
                    await asyncio.sleep(self.config.poll_interval)
                async with self.node_admin.lock:
                    if workflow.cancelled or (record is not None and record.cancel_requested):
                        if record is not None and record.state != "CANCELLED":
                            self.finish_unsubmitted_task(workflow, task_id, "CANCELLED", tolerate_journal_failure=True)
                        continue
                    if record is not None:
                        if not self._gpu_reserve(workflow, task):
                            resources["_gpu_hold"] = True
                        record.state = "SUBMITTING"
                    self.allocation_ledger.note_allocation(
                        workflow.workflow_id, task_id, job_id=None, source=workflow.source,
                        user=workflow.submitter, node=None, cpu_ids=None, gpu_ids=None, gpu_models={},
                        started_at=None, ended_at=None, start_confirmed=False, end_confirmed=False,
                        observed_at=utc_now(), end_observed_at=None, release_confirmed=False)
                    job_id = await self.slurm.submit_slurm_external_job(resources, workflow.workflow_id, task_id)
            except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                if record is None:
                    raise
                if record.state == "SUBMITTING" and isinstance(exc, (SubmissionUnknown, TimeoutError)):
                    record.state, record.error = "RECONCILING", str(exc)
                    self.uncertain_submissions[(workflow.workflow_id, task_id)] = task
                    self.append_event(workflow, "submission_unknown", task_id=task_id, error=str(exc))
                elif record.cancel_requested:
                    self.finish_unsubmitted_task(workflow, task_id, "CANCELLED", tolerate_journal_failure=True)
                else:
                    await self.fail_unsubmitted_tasks(workflow, [task], f"{task_id}: {exc}")
                continue
            if not await self.bind_submitted_job(workflow, task, job_id):
                break

    async def bind_submitted_job(self, workflow, task, job_id):
        job = SlurmJob(job_id, workflow.workflow_id, task)
        record = workflow.compute_tasks.get(task["task_id"])
        if record is not None:
            record.job_id, record.state = job_id, "SUBMITTED"
            job.cancel_requested = record.cancel_requested
            job.gpu_committed = self.allocation_ledger.gpu_commitment(
                task_key(workflow.workflow_id, task["task_id"]))[1]
        self.slurm_jobs_by_id[job_id] = job
        workflow.slurm_job_ids.append(job_id)
        try:
            self.allocation_ledger.note_allocation(
                workflow.workflow_id, task["task_id"], job_id=job_id, source=workflow.source,
                user=workflow.submitter, node=None, cpu_ids=None, gpu_ids=None, gpu_models={},
                started_at=None, ended_at=None, start_confirmed=False, end_confirmed=False,
                observed_at=utc_now(), end_observed_at=None)
        except OSError as exc:
            workflow.add_error("infrastructure", f"cannot record backend Job {job_id}: {exc}")
            await self.finish_undispatched_job(workflow, job)
            await workflow.adapter.infrastructure_failure(workflow, "cannot persist allocation intent")
            return False
        recorded = await self.record_task_state(workflow, job, "SUBMITTED")
        if workflow.cancelled or not recorded:
            await self.finish_undispatched_job(workflow, job)
            return False
        if job.cancel_requested:
            await self.advance_task_cancellation(workflow, job)
        else:
            await self.log_job(workflow, job, f"{task['task_id']}: submitted External Job {job_id}")
        return True

    async def reconcile_submissions(self):
        for key, task in tuple(self.uncertain_submissions.items()):
            workflow_id, task_id = key
            workflow = self.workflows_by_id[workflow_id]
            record = workflow.compute_tasks[task_id]
            try:
                job_id = await self.slurm.find_external_job(workflow.workflow_id, task_id)
            except (OSError, RuntimeError, ValueError):
                continue
            del self.uncertain_submissions[key]
            if job_id is not None:
                await self.bind_submitted_job(workflow, task, job_id)
            else:
                try:
                    # Absence from a complete queue is proof of no active
                    # allocation, not proof that it was never allocated.
                    self.allocation_ledger.note_allocation(
                        workflow.workflow_id, task_id, source=workflow.source, user=workflow.submitter,
                        end_observed_at=utc_now(), end_confirmed=False, release_confirmed=True)
                except OSError:
                    self.uncertain_submissions[key] = task
                    continue
                if record.cancel_requested:
                    self.finish_unsubmitted_task(workflow, task_id, "CANCELLED", tolerate_journal_failure=True)
                else:
                    await self.fail_unsubmitted_tasks(workflow, [task], record.error, reconciled=True)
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
        if not workflow.context.device_filter:
            return
        async with self.node_admin.lock, self.device_filter_lock:
            if workflow.cancelled:
                return
            nodes = await self.slurm.read_node_features()
            try:
                for node, current in nodes.items():
                    if not workflow.context.device_filter & current.available:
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
        async with self.node_admin.lock, self.device_filter_lock:
            nodes = sorted(workflow.device_filter_nodes)
            await self._release_device_filter(workflow)
        await self.log(workflow, "Device filter released: " + ", ".join(nodes))

    async def cleanup_device_admission(self) -> None:
        # Called after the server stops accepting requests and its background
        # tasks have been cancelled. An interrupted transition may not have
        # reached token registration; its pending restoration still exists.
        async with self.node_admin.lock, self.device_filter_lock:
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
        async with self.node_admin.lock, self.device_filter_lock:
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
        async with self.node_admin.lock:
            await self._reconcile_gpu_occupancy(strict=strict)

    async def _reconcile_gpu_occupancy(self, *, strict: bool = False) -> None:
        if not any(self.gpu_indices.values()):
            return
        # Query native state on every pass, including after failed writes.
        # Never replace a manual/maintenance drain with our own marker.
        drained = await self.slurm.read_drained_gpus()
        for node, indices in self.gpu_indices.items():
            for index in sorted(indices):
                key = (node, index)
                manual = self.node_admin.manual_gpu_drained(node, index)
                wanted = manual or not self.gpu_is_unblocked(node, index)
                if (wanted and key not in drained) or (not wanted and drained.get(key) == GPU_DRAIN_REASON):
                    try:
                        if manual and key not in drained:
                            await self.slurm.run("scontrol", "update", "TresName=gres/gpu",
                                                 f"NodeName={node}", f"Index={index}",
                                                 "Action=Drain", "Reason=stage3_manual_gpu")
                        else:
                            await self.slurm.set_gpu_drained(node, index, wanted)
                        self.log_service("info", f"GPU protection {node} IDX {index}: {'drained' if wanted else 'resumed'}")
                    except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                        if strict:
                            raise
                        print(f"GPU occupancy: could not update {node} IDX {index}: {exc}", file=sys.stderr)
                        self.log_service("warning", f"GPU protection reconciliation failed: {node} IDX {index}")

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

    def record_allocation_observed(self, workflow: Workflow, job: SlurmJob) -> None:
        allocation = job.slurm_allocation
        assert allocation is not None
        resources = job.task["resources"]
        if resources.get("_compute_deadline"):
            actual = Counter(str(model).casefold() for model in allocation.get("gpu_models", {}).values())
            candidates = resources.get("_allowed_gpu_models_by_node", {})
            node = allocation["executor_name"]
            permitted = {model.casefold(): count for model, count in candidates.get(node, {}).items()}
            if (candidates and node not in candidates
                    or sum(actual.values()) != len(allocation["gpu_ids"])
                    or any(count > permitted.get(model, 0) for model, count in actual.items())):
                raise ValueError("Slurm allocation exceeds the authorized GPU resources")
            job.gpu_committed = dict(actual)
        start = allocation.get("allocation_started_at")
        observed = utc_now()
        job.allocation_started_at = start
        job.allocated_at = (time.monotonic() + datetime.fromisoformat(start).timestamp() - time.time()
                            if start is not None else time.monotonic())
        self.allocation_ledger.note_allocation(
            workflow.workflow_id, job.task["task_id"], job_id=job.slurm_job_id, source=workflow.source,
            user=workflow.submitter, node=allocation["executor_name"], cpu_ids=allocation["cpu_ids"],
            gpu_ids=allocation["gpu_ids"], gpu_models={str(k): v for k, v in allocation.get("gpu_models", {}).items()},
            memory_mib=allocation["memory"], started_at=start, start_confirmed=start is not None,
            observed_at=observed, deadline_epoch=allocation.get("deadline_epoch"),
            hard_deadline_epoch=allocation.get("hard_deadline_epoch"))
        if job.task["resources"].get("_compute_deadline"):
            self.arm_compute_deadline(workflow, job)

    async def confirm_allocation_released(self, workflow: Workflow, job: SlurmJob) -> bool:
        """Only called after a successful terminal/absent Slurm observation."""
        if job.allocation_released:
            return True
        ended = None
        observed = utc_now()
        try:
            reader = getattr(self.slurm, "read_terminal_end_time", None)
            if reader is not None:
                ended = await reader(job.slurm_job_id, workflow.workflow_id, job.task["task_id"])
                if not isinstance(ended, str):
                    ended = None
        except (OSError, RuntimeError, TimeoutError, ValueError, TypeError):
            pass
        if job.allocation_released:
            return True
        # The exact Slurm EndTime is unavailable when the job has already
        # left the queue. Record observed time as an estimate, never guess
        # an exact end from the requested duration.
        if ended is not None:
            try:
                end_epoch = datetime.fromisoformat(ended).timestamp()
                start_epoch = (datetime.fromisoformat(job.allocation_started_at).timestamp()
                               if job.allocation_started_at else None)
                if end_epoch > datetime.fromisoformat(observed).timestamp() + 1 or (
                        start_epoch is not None and end_epoch < start_epoch):
                    ended = None
            except (TypeError, ValueError, OverflowError, OSError):
                ended = None
        try:
            self.allocation_ledger.note_allocation(
                workflow.workflow_id, job.task["task_id"], job_id=job.slurm_job_id, source=workflow.source,
                user=workflow.submitter, ended_at=ended, end_observed_at=observed,
                end_confirmed=ended is not None, release_confirmed=True)
        except OSError as exc:
            if not job.release_error_recorded:
                job.release_error_recorded = True
                workflow.add_error("infrastructure", f"could not persist allocation release for Job {job.slurm_job_id}: {exc}")
            job.release_pending = True
            return False
        job.allocation_ended_at = ended
        job.allocation_end_observed_at = observed
        job.allocation_released = True
        job.release_pending = False
        if not job.dispatched_to_executor or job.execution_exit_code is not None:
            self.cancel_compute_deadline(job)
        return True

    async def _gpu_unhold(self, workflow: Workflow, job: SlurmJob, reason: str | None) -> None:
        resources = job.task["resources"]
        if reason != "JobHeldUser":
            # Never release an administrator's hold or a different job.
            # A lost reply can leave our job already eligible.
            if reason and job.gpu_committed:
                resources.pop("_gpu_hold", None)
            return
        try:
            admitted = self._gpu_reserve(workflow, job.task)
            key = task_key(workflow.workflow_id, job.task["task_id"])
            job.gpu_committed = self.allocation_ledger.gpu_commitment(key)[1]
            if admitted:
                await self.slurm.run("scontrol", "release", str(job.slurm_job_id))
                resources.pop("_gpu_hold", None)
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            # The job might already be runnable. Retain the reservation
            # until a fresh Slurm observation confirms its state.
            self.log_service("warning", f"Cannot lift GPU hold for Job {job.slurm_job_id}: {exc}")

    async def poll_slurm_allocations(self) -> None:
        await self.reconcile_submissions()
        await self.verify_legacy_allocations()
        # A failed scancel must not reopen an exclusive device. Retry a
        # confirmed cleanup (including pre-dispatch cancellation) until the
        # reservation release can be established.
        for job in tuple(self.slurm_jobs_by_id.values()):
            workflow = self.workflows_by_id[job.workflow_id]
            if job.finished and job.release_pending and not job.exclusive:
                if await self.release_confirmed_allocation(workflow, job):
                    job.release_pending = False
                    self.release_job_quota(workflow, job)
                    self.maybe_finalize_workflow(workflow)
                continue
            if job.cancel_requested and not job.finished:
                await self.advance_task_cancellation(workflow, job)
                continue
            node = (job.slurm_allocation or {}).get("executor_name")
            if job.dispatched_to_executor and not job.finished and node in workflow.offline_report_nodes:
                self.schedule_outcome_probe(workflow, job, node)
                continue
            if not job.exclusive:
                continue
            if workflow.exclusive_cleanup_confirmed:
                await self.complete_exclusive_cleanup(workflow, job)
            elif job.finished and not job.dispatched_to_executor:
                if await self.release_confirmed_allocation(workflow, job):
                    self.forget_undispatched_exclusive_owner(job)
                    self.release_job_quota(workflow, job)
                    self.maybe_finalize_workflow(workflow)

        def pollable(job):
            if job.finished and not job.exclusive:
                # Finished compute jobs awaiting release are handled above
                # with the confirmation protocol, never the legacy scancel-only path.
                return False
            if job.cancel_requested:
                return False
            if (job.dispatched_to_executor and not job.finished and job.slurm_allocation["executor_name"]
                    in self.workflows_by_id[job.workflow_id].offline_report_nodes):
                return False
            if job.allocation_released or job.release_in_flight:
                return False
            if job.release_pending:
                return True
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
                if pollable(self.slurm_jobs_by_id[job_id]) and not self.slurm_jobs_by_id[job_id].release_pending
            }:
                workflow = self.workflows_by_id[workflow_id]
                if workflow.source == "ci":
                    await workflow.adapter.infrastructure_failure(workflow, f"Slurm query failed: {exc}")
                else:
                    for job_id in workflow.slurm_job_ids:
                        job = self.slurm_jobs_by_id[job_id]
                        if job_id in pending and not job.finished and not job.dispatched_to_executor:
                            job.state_unknown = True
                            await self.record_task_state(workflow, job, "UNKNOWN")
            return
        held_reasons = {}
        if any(states.get(j) == "PENDING" and self.slurm_jobs_by_id[j].task["resources"].get("_gpu_hold")
               for j in pending):
            try:
                held_reasons = {(row["job_id"], row["workflow_id"], row["task_id"]): row["reason"]
                                for row in await self._compute_local_pending()}
            except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                self.log_service("warning", f"Cannot check Slurm GPU holds: {exc}")
        for job_id in sorted(pending):
            job = self.slurm_jobs_by_id[job_id]
            # A done message can arrive while squeue is running. Its scancel
            # is expected to remove the allocation, not cancel the workflow.
            if not pollable(job):
                continue
            workflow = self.workflows_by_id[job.workflow_id]
            state = states.get(job_id)
            if workflow.source == "compute" and state in ACTIVE_SLURM_STATES and job.state_unknown:
                job.state_unknown = False
                await self.record_task_state(workflow, job, job.snapshot()["state"])
            if job.finished and job.release_pending:
                if state is None or state in TERMINAL_SLURM_STATES:
                    await self.confirm_allocation_released(workflow, job)
                else:
                    await self.release_confirmed_allocation(workflow, job)
                continue
            # Check running allocations as well as pending ones: a timeout
            # or external release must also stop the real executor process.
            if state not in ACTIVE_SLURM_STATES:
                if workflow.source == "compute":
                    # Slurm transitional states and unconfirmed worker
                    # outcomes must not be mistaken for completed execution.
                    if state is not None and state not in TERMINAL_SLURM_STATES:
                        job.state_unknown = True
                        await self.record_task_state(workflow, job, "UNKNOWN")
                        continue
                    if not await self.confirm_allocation_released(workflow, job):
                        continue
                    if job.execution_exit_code is None:
                        job.error = f"Slurm Job {job_id} ended: {state or 'not in queue'}"
                        job.conclusion = "TIMEOUT" if state in {"TIMEOUT", "DEADLINE"} else "INFRA_ERROR"
                    job.state_unknown = False
                    if job.dispatched_to_executor and job.execution_exit_code is None:
                        # Request a stop, retaining the quota until its
                        # exact worker confirms the actual process exit.
                        job.cancel_requested = True
                        await self.record_task_state(workflow, job, "CANCELLING")
                        await self.advance_task_cancellation(workflow, job)
                    elif not job.dispatched_to_executor:
                        job.finished = True
                        if job.exclusive:
                            self.forget_undispatched_exclusive_owner(job)
                        workflow.add_error("task", job.error, task_id=job.task["task_id"], state=job.conclusion)
                        await self.record_task_state(workflow, job, job.conclusion)
                        self.release_job_quota(workflow, job)
                        await self.log_job(workflow, job, job.error)
                        await self.request_workflow_reports(workflow)
                    elif job.exclusive:
                        # Report collection may still hold an exclusive
                        # gate even after a successful computation.
                        self.arm_exclusive_deadline(job, EXCLUSIVE_CLEANUP_GRACE_MINUTES * 60)
                    continue
                if state is None or state in TERMINAL_SLURM_STATES:
                    if not await self.confirm_allocation_released(workflow, job):
                        continue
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
                await self.record_task_state(workflow, job, job.conclusion)
                await workflow.adapter.infrastructure_failure(workflow, f"Slurm Job {job_id} ended: {state or 'not in queue'}")
                continue
            if job.dispatched_to_executor or workflow.cancelled or workflow.journal_failed:
                continue
            resources = job.task["resources"]
            if state == "PENDING" and resources.get("_gpu_hold"):
                reason = held_reasons.get((job_id, workflow.workflow_id, job.task["task_id"]))
                await self._gpu_unhold(workflow, job, reason)
                continue
            if state != "RUNNING":
                continue
            try:
                if resources.get("_gpu_hold") and not job.gpu_committed:
                    raise ValueError("held job started without a Core GPU reservation")
                if job.slurm_allocation is None:
                    job.slurm_allocation = await self.slurm.read_slurm_job_allocation(
                        job_id, job.task["resources"],
                    )
                    self.record_allocation_observed(workflow, job)
                    if job.cancel_requested:
                        continue
                    if not workflow.cancelled and not await self.record_task_state(workflow, job, "ALLOCATED"):
                        continue
                if not workflow.cancelled:
                    await self.send_job_to_executor(workflow, job)
            except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
                if not job.cancel_requested and not job.finished:
                    await workflow.adapter.infrastructure_failure(workflow, f"Slurm Job {job_id} allocation failed: {exc}")

    async def send_job_to_executor(self, workflow: Workflow, job: SlurmJob) -> None:
        if job.cancel_requested or job.finished:
            return
        allocation = job.slurm_allocation
        assert allocation is not None
        node = allocation["executor_name"]
        if node not in self.config.executor_names:
            raise ValueError(f"no executor configured for {node}")
        if workflow.source == "compute" and "_allowed_nodes" in job.task["resources"]:
            if allocation.get("_compute_authorized") is not True or node not in job.task["resources"]["_allowed_nodes"]:
                raise ValueError("Slurm allocation is not verified for compute authorization")
        if node in self.node_admin.reconfiguring:
            return
        if job.task["resources"].get("_compute_deadline") and time.time() >= allocation["deadline_epoch"]:
            await self.expire_compute_task(job)
            return
        if node in self.unsafe_timed_out_nodes:
            raise RuntimeError(f"unconfirmed timed-out worker on {node}")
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
        task = job.task
        if workflow.source == "compute":
            mode = self.config.executors.get(node, {}).get("compute_mode", "user_uid")
            if mode == "shared_direct":
                if node not in self.shared_direct_executors:
                    raise ValueError("executor cannot launch shared_direct tasks")
            elif not workflow.execution_identity or node not in self.identity_executors:
                raise ValueError("executor cannot launch a verified user identity")
        if job.allocated_at is None:
            self.record_allocation_observed(workflow, job)
        job.dispatched_to_executor = True
        workflow.participating_executor_names.add(node)
        message = {
            "type": "task",
            "workflow_id": workflow.workflow_id,
            "repository": workflow.source_name,
            "task_id": task["task_id"],
            "job_id": job.slurm_job_id,
            "command": task["command"],
            "stream_console": True,
            "env": task.get("env", {}),
            "task_inputs": task.get("task_inputs", {}),
            "allocation": {key: allocation[key] for key in ("cpu_ids", "gpu_ids", "memory")},
        }
        if workflow.source == "compute":
            message.update(source="compute", python_path=workflow.context.python_path, compute_mode=mode)
            if mode == "user_uid":
                message["identity"] = workflow.execution_identity
            if job.task["resources"].get("_compute_deadline"):
                message.update(deadline_epoch=allocation["deadline_epoch"], deadline_required=True)
        elif "pytest_event_file" in task:
            message["pytest_event_file"] = task["pytest_event_file"]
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
            identity_capable = ready.pop("compute_identity_v1", False) if isinstance(ready, dict) else False
            shared_capable = ready.pop("compute_shared_direct_v1", False) if isinstance(ready, dict) else False
            if ready != {"type": "ready", "executor_name": executor_name, "compute_deadline_v3": True}:
                raise ValueError("Executor is missing the Stage 3 deadline protocol; deploy matching versions")
            if type(identity_capable) is not bool or type(shared_capable) is not bool or (identity_capable and shared_capable):
                raise ValueError("invalid executor compute capabilities")
            self.connecting_executor_names.discard(executor_name)
            print(f"executor {executor_name}: connected", file=sys.stderr)
            await self.accept_executor_channel(executor_name, process.stdout, process.stdin,
                                               identity_capable=identity_capable, shared_capable=shared_capable)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, TimeoutError) as exc:
            self.log_service("warning", f"executor connection failed: {executor_name}")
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
        *, identity_capable=False, shared_capable=False,
    ) -> None:
        path_component(executor_name)
        if executor_name not in self.config.executor_names:
            raise ValueError(f"unknown executor: {executor_name}")
        if executor_name in self.executor_channels_by_name:
            raise ValueError(f"executor already connected: {executor_name}")
        self.executor_channels_by_name[executor_name] = writer
        if identity_capable:
            self.identity_executors.add(executor_name)
        if shared_capable:
            self.shared_direct_executors.add(executor_name)
        self.log_service("info", f"executor connected: {executor_name}")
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
        self.identity_executors.discard(executor_name)
        self.shared_direct_executors.discard(executor_name)
        self.log_service("warning", f"executor disconnected: {executor_name}")
        for (node, _), barrier in tuple(self.console_barriers.items()):
            if node == executor_name and not barrier.done():
                barrier.set_exception(ConnectionError("executor disconnected during attach"))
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
            node_jobs = [self.slurm_jobs_by_id[i] for i in workflow.slurm_job_ids
                         if self.slurm_jobs_by_id[i].dispatched_to_executor and
                         self.slurm_jobs_by_id[i].slurm_allocation["executor_name"] == executor_name]
            if workflow.source == "compute":
                # A missing channel cannot confirm a stop. Receipts and the
                # final archive can still travel on independent SSH transfers.
                workflow.offline_report_nodes.add(executor_name)
                for job in node_jobs:
                    if not job.finished and job.execution_exit_code is None:
                        if not job.cancel_requested:
                            job.state_unknown = True
                            await self.record_task_state(workflow, job, "UNKNOWN")
                        self.schedule_outcome_probe(workflow, job, executor_name)
                if workflow.workflow_phase == "COLLECTING_REPORTS" and not workflow.exclusive_cleanup_confirmed:
                    self.start_compute_report_recovery(workflow, executor_name)
                continue
            workflow.received_report_executor_names.add(executor_name)
            workflow.report_states[executor_name] = "FAILED"
            for job in node_jobs:
                if not job.finished:
                    if job.cancel_requested:
                        # A missing channel is not a stop acknowledgement. Recover
                        # this job's own completion receipt over the transfer channel.
                        job.cancel_sent = False
                        continue
                    job.conclusion = "INFRA_ERROR"
                    job.finished = True
                    await self.record_task_state(workflow, job, job.conclusion)
            if workflow.source == "compute" and any(job.cancel_requested for job in node_jobs):
                workflow.add_error("report", reason, executor=executor_name)
                await self.request_workflow_reports(workflow)
            else:
                affected.append(workflow)
        if owner_workflow_id is not None:
            # Complete the exclusive failure before cancellation of an old
            # multi-device workflow can await unrelated devices.
            affected.sort(key=lambda workflow: workflow.workflow_id != owner_workflow_id)
        for workflow in affected:
            await workflow.adapter.infrastructure_failure(workflow, reason)

    def executor_job(self, executor_name: str, slurm_job_id: int) -> SlurmJob:
        job = self.slurm_jobs_by_id[slurm_job_id]
        if not job.dispatched_to_executor or job.slurm_allocation["executor_name"] != executor_name:
            raise ValueError(f"Job {slurm_job_id} was not assigned to {executor_name}")
        return job

    async def receive_console(self, node, message):
        job = self.executor_job(node, message["job_id"])
        if job.finished:
            return
        workflow = self.workflows_by_id[job.workflow_id]
        data = base64.b64decode(message["data"], validate=True)
        offset = message["offset"]
        if type(offset) is not int or offset < 0 or offset > job.console_offset:
            raise ValueError("invalid console stream offset")
        data = data[job.console_offset - offset:]
        if not data:
            return
        folder = workflow.workflow_result_dir / node / str(job.slurm_job_id)
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / "console.log").open("ab") as output:
            output.write(data)
        offset = job.console_offset
        job.console_offset += len(data)
        await workflow.adapter.send_event(workflow, {
            "type": "console", "workflow_id": job.workflow_id, "task_id": job.task["task_id"],
            "job_id": job.slurm_job_id, "offset": offset, "data": base64.b64encode(data).decode("ascii"),
        })

    async def console_boundaries(self, workflow):
        if workflow.context.pool != "local":
            return await self.native.Console_Boundaries(workflow)
        ends = {}
        nodes = {}
        for job_id in workflow.slurm_job_ids:
            job = self.slurm_jobs_by_id[job_id]
            ends[job_id] = job.console_offset
            if job.dispatched_to_executor and not job.finished and job.execution_exit_code is None:
                nodes.setdefault(job.slurm_allocation["executor_name"], []).append(job_id)

        async def read_boundary(node, ids):
            key = (node, uuid4().hex)
            barrier = asyncio.get_running_loop().create_future()
            self.console_barriers[key] = barrier
            try:
                writer = self.executor_channels_by_name.get(node)
                if writer is None:
                    raise ConnectionError(f"no console channel for {node}")
                await send_message(writer, {"type": "console_boundary", "workflow_id": workflow.workflow_id,
                                            "job_ids": ids, "subscription_id": key[1]})
                response = await asyncio.wait_for(barrier, 15)
                for job_id in ids:
                    end = response.get(str(job_id))
                    if end is None and self.slurm_jobs_by_id[job_id].finished:
                        end = self.slurm_jobs_by_id[job_id].console_offset
                    if type(end) is not int or end < 0:
                        raise ValueError("executor could not establish a console boundary")
                    ends[job_id] = end
            finally:
                self.console_barriers.pop(key, None)
                barrier.cancel()
        replies = await asyncio.gather(*(read_boundary(node, ids) for node, ids in nodes.items()), return_exceptions=True)
        for reply in replies:
            if isinstance(reply, BaseException):
                raise reply
        return ends

    async def mark_worker_started(self, job: SlurmJob) -> None:
        if job.started or job.conclusion or job.finished:
            return
        workflow = self.workflows_by_id[job.workflow_id]
        job.started = True
        job.worker_started_at = utc_now()
        try:
            self.allocation_ledger.note_allocation(workflow.workflow_id, job.task["task_id"],
                                                   worker_started_at=job.worker_started_at)
        except OSError:
            workflow.journal_failed = True
            await workflow.adapter.infrastructure_failure(workflow, "could not persist worker start")
            return
        if not job.cancel_requested and await self.record_task_state(workflow, job, "RUNNING"):
            await self.log_job(workflow, job, f"{job.task['task_id']}: started on {job.slurm_allocation['executor_name']}")

    async def handle_executor_message(self, executor_name: str, message: dict) -> None:
        if message["type"] == "console":
            await self.receive_console(executor_name, message)
        elif message["type"] == "console_boundary":
            barrier = self.console_barriers.get((executor_name, message["subscription_id"]))
            if barrier and not barrier.done():
                barrier.set_result(message["ends"])
        elif message["type"] == "cancel_task_error":
            job = self.slurm_jobs_by_id.get(message["job_id"])
            if (job and job.cancel_requested and job.slurm_allocation["executor_name"] == executor_name and
                    (job.workflow_id, job.task["task_id"]) == (message.get("workflow_id"), message.get("task_id"))):
                job.cancel_sent = False
                self.schedule_outcome_probe(self.workflows_by_id[job.workflow_id], job, executor_name)
        elif message["type"] == "started":
            job = self.executor_job(executor_name, message["job_id"])
            await self.mark_worker_started(job)
        elif message["type"] == "progress":
            await self.forward_executor_progress(executor_name, message["jobs"])
        elif message["type"] == "done":
            job = self.executor_job(executor_name, message["job_id"])
            await self.record_executor_job_done(job, message["exit_code"], message.get("failure_kind"),
                                                cancelled=message.get("cancelled") is True)
        elif message["type"] == "gpu_status":
            self.record_gpu_status(executor_name, message.get("gpus"))
        elif message["type"] == "source_request":
            workflow = self.assigned_workflow(executor_name, message["workflow_id"], "EXECUTING")
            if message["repository"] != workflow.source_name:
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
            if workflow.source == "compute":
                self.start_compute_report_recovery(workflow, executor_name, ready=True, error=message.get("error"))
            else:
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
                transfer = self.transfer_ssh(executor_name, "receive-source", workflow.source_name,
                                             workflow.workflow_id, stdin=stream)
                if workflow.source == "compute":
                    try:
                        await asyncio.wait_for(transfer, 120)
                    except TimeoutError:
                        workflow.source_transfer_uncertain_nodes.add(executor_name)
                        raise
                else:
                    await transfer
        except asyncio.CancelledError:
            # Cancelling to_thread does not stop the producer. Preserve the
            # private source snapshot if it might still be reading it.
            archive_cancelled = not archive_complete
            raise
        except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
            error = ("source transfer timed out; remote publish unconfirmed" if isinstance(exc, TimeoutError) else str(exc))
        finally:
            if not archive_cancelled and executor_name not in workflow.source_transfer_uncertain_nodes:
                workflow.source_transfers_in_flight.discard(executor_name)
                if workflow.source == "compute" and asyncio.current_task().cancelling():
                    self.start_background(self.request_workflow_reports(workflow))
        if writer is not None:
            try:
                await send_message(writer, {
                    "type": "source_ready", "workflow_id": workflow.workflow_id,
                    "repository": workflow.source_name, "error": error,
                })
            except (OSError, RuntimeError) as exc:
                error = error or str(exc)
                writer.close()
        if error is not None:
            await workflow.adapter.infrastructure_failure(workflow, f"{executor_name} source transfer failed: {error}")
        if not (workflow.source_transfers_in_flight - workflow.source_transfer_uncertain_nodes):
            await self.request_workflow_reports(workflow)

    async def receive_executor_report(self, workflow: Workflow, executor_name: str,
                                      collection_error: str | None = None) -> None:
        if workflow.source == "compute":
            await self.collect_compute_report(workflow, executor_name, ready=True, error=collection_error)
            return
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
        if (workflow.workflow_phase == "FINISHED" or executor_name in workflow.received_report_executor_names
                or executor_name in workflow.offline_report_nodes):
            return
        if error is None:
            await self.register_executor_report(workflow.workflow_id, executor_name)
        else:
            workflow.received_report_executor_names.add(executor_name)
            # Record the failure without yielding before cancellation. Another
            # node may finish its report and trigger finalization meanwhile.
            workflow.report_states[executor_name] = "FAILED"
            stage = "collection" if collection_error is not None else "transfer"
            await workflow.adapter.infrastructure_failure(workflow, f"{executor_name} report {stage} failed: {error}")

    def start_compute_report_recovery(self, workflow: Workflow, node: str, *, ready=False, error=None):
        if node in workflow.received_report_executor_names or node in workflow.report_transfers_in_flight:
            return
        workflow.report_transfers_in_flight.add(node)
        self.start_executor_transfer(node, self.collect_compute_report(workflow, node, ready=ready, error=error))

    async def collect_compute_report(self, workflow: Workflow, node: str, *, ready=False, error=None):
        """Retry collection/transfer locally; never submit another Task."""
        writer = self.executor_channels_by_name.get(node) if ready else None
        tasks = [(job.task["task_id"], job.slurm_job_id) for i in workflow.slurm_job_ids
                 if (job := self.slurm_jobs_by_id[i]).dispatched_to_executor
                 and job.slurm_allocation["executor_name"] == node]
        from_receipts = not ready or error is not None
        try:
            for attempt in range(self.config.report_retry_attempts):
                if attempt:
                    await self.log_report(workflow, node, "RETRYING")
                    await asyncio.sleep(self.config.report_retry_interval)
                # A report_ready containing an error is the initial failed
                # collection attempt. Retry via exact completion receipts,
                # which locate both original and already moved result files.
                if attempt == 0 and error is not None:
                    continue
                try:
                    with tempfile.TemporaryFile() as request, tempfile.TemporaryFile() as archive:
                        args = ("send-report", workflow.workflow_id)
                        if from_receipts:
                            request.write(json.dumps(tasks).encode("utf-8"))
                            request.seek(0)
                            await self.transfer_ssh(node, *args, "--from-receipts", stdin=request, stdout=archive)
                        else:
                            await self.transfer_ssh(node, *args, stdout=archive)
                        await asyncio.to_thread(extract_executor_report, archive, workflow.workflow_result_dir / node,
                                                {job_id for _, job_id in tasks})
                    error = None
                    break
                except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
                    error = str(exc)
                    if self.executor_channels_by_name.get(node) is not writer:
                        from_receipts = True
            if workflow.exclusive:
                workflow.exclusive_report_received = True
                workflow.exclusive_report_error = error
            if writer is not None and self.executor_channels_by_name.get(node) is writer:
                try:
                    await send_message(writer, {"type": "report_received", "workflow_id": workflow.workflow_id,
                                                "error": error})
                except (OSError, RuntimeError):
                    # Verified local files are retained if the remote
                    # cleanup acknowledgement is lost; do not re-transfer
                    # a report whose source may already have been deleted.
                    writer.close()
            if workflow.exclusive:
                if self.executor_channels_by_name.get(node) is not writer or writer is None:
                    # A verified report and a verified executor gate are
                    # different facts. Record the report, but keep the quota
                    # and node isolated until cleanup is confirmed.
                    await self.log_report(workflow, node, "COLLECTED" if error is None else "FAILED")
                    if error is not None:
                        workflow.add_error("report", f"{node} report recovery failed: {error}", executor=node)
                    if workflow.exclusive_cleanup_confirmed:
                        job = self.slurm_jobs_by_id[workflow.slurm_job_ids[0]]
                        await self.complete_exclusive_cleanup(workflow, job)
                return  # existing exclusive cleanup acknowledgement owns finalization
            if error is None:
                await self.register_executor_report(workflow.workflow_id, node)
            else:
                workflow.add_error("report", f"{node} report recovery failed: {error}", executor=node)
                workflow.received_report_executor_names.add(node)
                await self.log_report(workflow, node, "FAILED")
                self.maybe_finalize_workflow(workflow)
        finally:
            workflow.report_transfers_in_flight.discard(node)

    async def recover_node_report(self, workflow, node):
        tasks = [(job.task["task_id"], job.slurm_job_id) for i in workflow.slurm_job_ids
                 if (job := self.slurm_jobs_by_id[i]).dispatched_to_executor and job.slurm_allocation["executor_name"] == node]
        try:
            with tempfile.TemporaryFile() as request, tempfile.TemporaryFile() as archive:
                request.write(json.dumps(tasks).encode("utf-8"))
                request.seek(0)
                await self.transfer_ssh(node, "send-report", workflow.workflow_id, "--from-receipts",
                                        stdin=request, stdout=archive)
                await asyncio.to_thread(extract_executor_report, archive, workflow.workflow_result_dir / node)
            await self.register_executor_report(workflow.workflow_id, node)
        except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
            workflow.add_error("report", f"{node} report recovery failed: {exc}", executor=node)
            workflow.received_report_executor_names.add(node)
            await self.log_report(workflow, node, "FAILED")
            self.maybe_finalize_workflow(workflow)

    async def forward_executor_progress(self, executor_name: str, updates: list[dict]) -> None:
        by_workflow: dict[str, list[dict]] = {}
        for update in updates:
            job = self.executor_job(executor_name, update["job_id"])
            if not job.finished:
                first_progress = bool(update["progress"]) and not job.latest_progress
                job.latest_progress = update["progress"]
                if first_progress:
                    await self.mark_worker_started(job)
                by_workflow.setdefault(job.workflow_id, []).append(job.snapshot())
        for workflow_id, jobs in by_workflow.items():
            workflow = self.workflows_by_id[workflow_id]
            await workflow.adapter.send_event(workflow, {
                "type": "progress", "workflow_id": workflow_id, "jobs": jobs,
            })

    async def record_executor_job_done(self, job: SlurmJob, execution_exit_code: int, failure_kind=None, *, cancelled=False) -> None:
        if type(execution_exit_code) is not int:
            raise ValueError("executor exit code must be an integer")
        if job.finished or job.execution_exit_code is not None:
            return
        workflow = self.workflows_by_id[job.workflow_id]
        job.execution_exit_code = execution_exit_code
        self.cancel_compute_deadline(job)
        try:
            self.allocation_ledger.note_allocation(workflow.workflow_id, job.task["task_id"], worker_stopped_at=utc_now())
            node = (job.slurm_allocation or {}).get("executor_name")
            if node in self.unsafe_timed_out_nodes and not any(
                    row.get("node") == node and row.get("timeout_guard") and not row.get("worker_stopped_at")
                    for row in self.allocation_ledger.allocations.values()):
                self.unsafe_timed_out_nodes.discard(node)
        except OSError:
            workflow.journal_failed = True
            workflow.add_error("infrastructure", "could not persist worker stop")
        job.state_unknown = False
        if not job.conclusion:
            job.conclusion = (
                "INFRA_ERROR" if failure_kind == "infrastructure"
                else "TIMEOUT" if workflow.source == "compute" and failure_kind == "timeout"
                else "CANCELLED" if job.cancel_requested and cancelled
                else "PASSED" if execution_exit_code == 0
                else "CANCELLED" if workflow.cancelled
                else "FAILED"
            )
        if execution_exit_code and job.error is None and job.conclusion != "CANCELLED":
            job.error = f"{job.task['task_id']} exited with {execution_exit_code}"
        # The executor has confirmed the actual child process exited; only
        # now release the allocation, irrespective of its Slurm job state.
        if job.cancel_requested:
            if workflow.source == "compute" and job.conclusion not in {"PASSED", "CANCELLED"}:
                workflow.add_error("task", job.error or f"{job.task['task_id']} {job.conclusion.lower()}",
                                   task_id=job.task["task_id"], state=job.conclusion)
            await self.advance_task_cancellation(workflow, job)
            return
        if not job.exclusive:
            job.release_pending = not await self.release_confirmed_allocation(workflow, job)
        job.finished = True
        if execution_exit_code:
            workflow.add_error("task", f"{job.task['task_id']} exited with {execution_exit_code}",
                               task_id=job.task["task_id"], state=job.conclusion)
        await self.record_task_state(workflow, job, job.conclusion)
        self.release_job_quota(workflow, job)
        await self.log_job(workflow, job, f"{job.task['task_id']}: exit {execution_exit_code}")
        await self.request_workflow_reports(workflow)

    async def release_confirmed_allocation(self, workflow: Workflow, job: SlurmJob) -> bool:
        """Release only after the exclusive scope/cleanup has been confirmed.

        A timeout may already have released the allocation. A failed cancel
        is not proof of release, and must not reopen the executor gate.
        """
        if job.allocation_released:
            return True
        if job.release_in_flight:
            return False
        job.release_in_flight = True
        try:
            error = None
            if not job.release_requested:
                try:
                    await self.slurm.release_slurm_job(job.slurm_job_id)
                    job.release_requested = True
                except (OSError, RuntimeError, TimeoutError) as exc:
                    error = exc
            try:
                state = (await self.slurm.query_slurm_jobs({job.slurm_job_id})).get(job.slurm_job_id)
                # A successful scancel is only an accepted cancellation
                # request. Confirm it has actually left the active or
                # transitional states before opening the executor gate.
                if state is None or state in TERMINAL_SLURM_STATES:
                    return await self.confirm_allocation_released(workflow, job)
            except (OSError, RuntimeError, TimeoutError) as exc:
                error = error or exc
            if error is not None and not job.release_error_recorded:
                job.release_error_recorded = True
                label = "exclusive Job" if job.exclusive else "Job"
                workflow.add_error("infrastructure", f"could not release {label} {job.slurm_job_id}: {error}")
            return False
        finally:
            job.release_in_flight = False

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
            if not await self.release_confirmed_allocation(workflow, job):
                return
            if job.cancel_requested:
                await self.record_task_state(workflow, job, job.conclusion)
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
            self.release_job_quota(workflow, job)
            if job.exclusive_channel_lost:
                # The executor already confirmed cleanup before disconnecting.
                # No new executor acknowledgement is needed for the old gate.
                if workflow.source != "compute":
                    self.maybe_finalize_workflow(workflow)
                    return
            error = workflow.exclusive_report_error
            cleanup_error = workflow.exclusive_cleanup_error
            if error is None and cleanup_error is None:
                await self.register_executor_report(workflow.workflow_id, node)
            else:
                workflow.received_report_executor_names.add(node)
                await self.log_report(workflow, node, "FAILED")
                details = "; ".join(value for value in (error, cleanup_error) if value is not None)
                if workflow.cancelled or workflow.source == "compute":
                    # A prior timeout/cancellation must not hide failure of
                    # the executor's report or cleanup.
                    workflow.add_error("report", f"{node}: {details}")
                else:
                    await workflow.adapter.infrastructure_failure(workflow, f"{node}: {details}")
                self.maybe_finalize_workflow(workflow)
        finally:
            workflow.exclusive_completion_in_flight = False

    async def finish_undispatched_job(self, workflow: Workflow, job: SlurmJob) -> None:
        if not job.finished and not job.dispatched_to_executor:
            if job.cancel_requested:
                await self.advance_task_cancellation(workflow, job)
                return
            if job.exclusive:
                if await self.release_confirmed_allocation(workflow, job):
                    self.forget_undispatched_exclusive_owner(job)
            else:
                job.release_pending = not await self.release_confirmed_allocation(workflow, job)
            job.finished = True
            job.conclusion = "CANCELLED"
            await self.record_task_state(workflow, job, job.conclusion)
            self.release_job_quota(workflow, job)
            await self.log_job(workflow, job, f"{job.task['task_id']}: cancelled before dispatch")

    async def cancel_workflow(self, workflow: Workflow, reason: str, *, kind="infrastructure") -> None:
        if workflow.context.pool != "local":
            await self.native.Workflow_Cancel(workflow, reason, kind)
            return
        if workflow.workflow_phase == "FINISHED":
            return
        if not workflow.cancelled:
            workflow.cancelled = True
            workflow.add_error(kind, reason)
            await self.log(workflow, reason, event="workflow_issue", kind=kind)
            if workflow.workflow_phase in {"REGISTERED", "QUEUED", "UPLOADING"}:
                workflow.submission_complete = True
                for task in workflow.tasks:
                    task_id = task["task_id"]
                    if workflow.source == "compute" and workflow.compute_tasks[task_id].state not in TERMINAL_TASK_STATES:
                        self.finish_unsubmitted_task(workflow, task_id, "CANCELLED", tolerate_journal_failure=True)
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
        if workflow.context.pool != "local":
            await self.native.Workflow_Finalize(workflow)
            return
        if workflow.workflow_phase in {"COLLECTING_REPORTS", "FINISHED"}:
            self.maybe_finalize_workflow(workflow)
            return
        if not workflow.submission_complete or any(r.state == "RECONCILING" for r in workflow.compute_tasks.values()):
            return
        if any(not self.slurm_jobs_by_id[job_id].finished for job_id in workflow.slurm_job_ids):
            return
        if workflow.source == "compute" and workflow.source_transfers_in_flight:
            # Every task is already stopped/finished. A receiver still
            # publishing its source must not be asked to clean up, nor
            # indefinitely delay the confirmed task outcomes. Keep its
            # workspace and source for diagnosis and mark this report gap.
            workflow.source_transfer_uncertain_nodes.update(workflow.source_transfers_in_flight)
        workflow.workflow_phase = "COLLECTING_REPORTS"
        await self.log(workflow, "Collecting job reports", event="collecting_reports",
                       nodes=sorted(workflow.participating_executor_names))
        for node in workflow.participating_executor_names - workflow.received_report_executor_names:
            writer = self.executor_channels_by_name.get(node)
            if node in workflow.source_transfer_uncertain_nodes:
                # Do not ask a receiver of an unconfirmed source transfer
                # to clean up a directory which might still be publishing.
                workflow.received_report_executor_names.add(node)
                workflow.add_error("report", f"{node}: source publication unconfirmed; workspace retained")
                await self.log_report(workflow, node, "FAILED")
            elif workflow.source == "compute" and (node in workflow.offline_report_nodes or writer is None):
                self.start_compute_report_recovery(workflow, node)
            elif node in workflow.offline_report_nodes:
                self.start_background(self.recover_node_report(workflow, node))
            elif writer is None:
                workflow.add_error("report", f"no report channel for {node}")
                workflow.received_report_executor_names.add(node)
                await self.log_report(workflow, node, "FAILED")
            else:
                try:
                    await send_message(writer, {"type": "finish", "workflow_id": workflow.workflow_id})
                except OSError:
                    writer.close()
                    if workflow.source == "compute":
                        workflow.offline_report_nodes.add(node)
                        self.start_compute_report_recovery(workflow, node)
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
            # CI can return an infrastructure failure while a protected
            # exclusive scope is still unconfirmed. The durable release
            # and accounting facts remain separate; compute quota is held.
            and all(not self.slurm_jobs_by_id[i].cancel_requested or self.slurm_jobs_by_id[i].allocation_released
                    for i in workflow.slurm_job_ids)
            and (workflow.source != "compute" or workflow.journal_failed
                 or all(record.quota_released for record in workflow.compute_tasks.values()))
        ):
            workflow.finalizing = True
            self.start_background(self.finalize_workflow(workflow))

    def job_index(self, workflow: Workflow) -> list[dict]:
        if workflow.context.pool != "local":
            return self.native.Workflow_Index(workflow)
        index = []
        for job_id in workflow.slurm_job_ids:
            job = self.slurm_jobs_by_id[job_id]
            node = job.slurm_allocation["executor_name"] if job.dispatched_to_executor else ""
            result = workflow.workflow_result_dir / node / str(job_id)
            entry = {
                **job.snapshot(),
                "executor_name": node,
                "result_dir": (str(result)
                               if workflow.source != "compute" or (node and result.is_dir()) else None),
            }
            index.append(entry)
        return index

    async def finalize_workflow(self, workflow: Workflow) -> None:
        # Admission is held through report collection, including failures and
        # cancellation. It must be restored before computing the CI verdict.
        try:
            index = self.job_index(workflow)
            await workflow.adapter.finalize_reports(workflow, index)
            try:
                await asyncio.to_thread(aggregate_console, workflow, index)
            except OSError as exc:
                workflow.add_error("report", f"cannot aggregate console logs: {exc}")
            await self.cleanup_source(workflow)
        finally:
            if workflow.context.pool == "local":
                await self.release_device_filter(workflow)
        if workflow.context.pool != "local":
            success = (not workflow.cancelled and not workflow.errors
                       and len(index) == len(workflow.tasks)
                       and all(row.get("state") == "PASSED" and row.get("exit_code") == 0 for row in index))
        else:
            success = (
                not workflow.cancelled and not workflow.errors
                and len(workflow.slurm_job_ids) == len(workflow.tasks)
                and all(self.slurm_jobs_by_id[job_id].execution_exit_code == 0 for job_id in workflow.slurm_job_ids)
                and (workflow.source != "compute"
                     or all(self.slurm_jobs_by_id[job_id].conclusion == "PASSED" for job_id in workflow.slurm_job_ids))
            )
        if not workflow.journal_failed:
            submitted = ({row["task_id"] for row in index if row.get("job_id") is not None}
                         if workflow.context.pool != "local" else
                         {self.slurm_jobs_by_id[job_id].task["task_id"] for job_id in workflow.slurm_job_ids})
            try:
                details = {"finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds")} if workflow.source == "compute" else {}
                self.append_event(workflow, "finished", success=success, cancelled=workflow.cancelled,
                                  unsubmitted_task_ids=[task["task_id"] for task in workflow.tasks
                                                        if task["task_id"] not in submitted], **details)
            except OSError as exc:
                workflow.journal_failed = True
                workflow.add_error("infrastructure", f"could not record workflow completion: {exc}")
                success = False
        delivery = {}
        if workflow.source == "compute":
            delivery["delivery"] = (await asyncio.to_thread(Delivery_Finish, self, workflow)
                                    if workflow.delivery else {"status": "skipped"})
        workflow.workflow_phase = "FINISHED"
        await workflow.adapter.send_event(workflow, {
            "type": "result",
            **delivery,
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

    async def cleanup_source(self, workflow: Workflow) -> None:
        if workflow.source_prepared:
            if workflow.source_transfers_in_flight or workflow.source_transfer_uncertain_nodes:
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
            if workflow.context.pool != "local":
                jobs = self.native.Workflow_Records(workflow)
                finished = sum(job["terminal"] for job in jobs)
                submitted = sum(job["job_id"] is not None for job in jobs)
            else:
                jobs = [self.slurm_jobs_by_id[job_id] for job_id in workflow.slurm_job_ids]
                finished = sum(job.finished for job in jobs)
                submitted = len(jobs)
            await self.log(workflow, f"{workflow.workflow_phase}: {finished}/{len(workflow.tasks)} jobs finished",
                           event="workflow_status", phase=workflow.workflow_phase,
                           job_count=len(workflow.tasks), submitted=submitted, finished=finished)

    def remove_expired_workflow_results(self) -> None:
        cutoff = time.time() - 10 * 24 * 3600
        retained = set(self.recovered_workflows) | {workflow_id for workflow_id, _ in self.legacy_unverified_tasks.copy()}
        retained.update(row["workflow_id"] for row in self.native.records.values()
                        if row["reserved"] or row.get("report_state") == "FAILED")
        for path in self.config.workflow_result_root.iterdir():
            if (
                not re.match(r"^\d{8}-\d{6}-", path.name)
                or path.is_symlink() or not path.is_dir()
                or path.stat().st_mtime >= cutoff
            ):
                continue
            workflow = self.workflows_by_id.get(path.name)
            if (path.name not in retained
                    and (workflow is None or workflow.workflow_phase == "FINISHED")):
                shutil.rmtree(path)
                Delivery_StatePath(self.config.core_root, path.name).unlink(missing_ok=True)

    def log_service(self, level: str, message: str) -> None:
        try:
            self.service_logs.emit(level.upper(), message)
        except Exception:
            # Logging is operational evidence, not a job execution gate.
            print("service log write failed", file=sys.stderr)

    async def collect_executor_logs(self, node: str) -> None:
        try:
            for _ in range(5):
                state = await asyncio.to_thread(self.service_logs.collector_state, node)
                with tempfile.TemporaryFile() as request, tempfile.TemporaryFile() as output:
                    request.write(json.dumps({**state, "limit": 100}).encode("utf-8"))
                    request.seek(0)
                    await asyncio.wait_for(self.transfer_ssh(node, "service-logs", stdin=request, stdout=output), 10)
                    output.seek(0)
                    payload = output.read(8 * 1024 * 1024 + 1)
                    if len(payload) > 8 * 1024 * 1024:
                        raise ValueError("executor service-log page too large")
                    page = json.loads(payload)
                await asyncio.to_thread(self.service_logs.ingest_page, node, page)
                if not page.get("has_more"):
                    break
        except Exception:
            try:
                await asyncio.to_thread(self.service_logs.mark_collection_error, node)
            except Exception:
                pass

    async def monitor_service_logs(self) -> None:
        while True:
            await asyncio.gather(*(self.collect_executor_logs(node) for node in sorted(self.config.executor_names)))
            await asyncio.sleep(max(1.0, self.config.service_log_interval))

    async def initialize(self) -> None:
        config = self.config
        config.repository_source_root.mkdir(parents=True, exist_ok=True)
        config.workflow_result_root.mkdir(parents=True, exist_ok=True)
        config.ssh_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        config.ssh_root.chmod(0o700)
        for executor_name in config.executor_names | config.native_pools.keys():
            key_dir = config.ssh_root / executor_name
            key_dir.mkdir(mode=0o700, exist_ok=True)
            key_dir.chmod(0o700)
        self.initialize_exclusive_owners()
        await self.verify_legacy_allocations()
        # Recover a persisted dynamic-node transaction before strict GPU/
        # node inventory checks. Incomplete recovery fails startup closed.
        await self.node_admin.reconcile()
        await self.initialize_gpu_occupancy()
        await self.initialize_device_admission()

    async def run(self) -> None:
        next_cleanup = 0.0
        next_device_restore = 0.0
        self.start_executor_channels()
        if self.config.native_pools:
            self.start_background(self.native.Scheduler_Run())
        self.log_service("info", "scheduler started")
        self.start_background(self.monitor_service_logs())
        if any(self.gpu_indices.values()):
            self.start_background(self.monitor_gpu_occupancy())
        while True:
            await self.submit_queued_workflows()
            await self.poll_slurm_allocations()
            try:
                await self.node_admin.reconcile()
            except (OSError, RuntimeError, ValueError, TimeoutError) as exc:
                print(f"node administration reconciliation: {exc}", file=sys.stderr)
                self.log_service("warning", "node administration reconciliation failed")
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
            await asyncio.sleep(self.config.poll_interval)

    async def shutdown(self) -> None:
        self.log_service("info", "scheduler stopping")
        for handles in (self.exclusive_deadline_handles, self.execution_deadline_handles, self.compute_cleanup_handles):
            for handle in handles.values():
                handle.cancel()
            handles.clear()
        for task in tuple(self.background_tasks):
            task.cancel()
        if self.background_tasks:
            await asyncio.gather(*self.background_tasks, return_exceptions=True)
        await self.cleanup_gpu_occupancy()
        await self.cleanup_device_admission()
