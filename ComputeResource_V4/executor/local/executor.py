#!/usr/bin/env python3
"""One executor per device. Slurm allocates resources; this program runs jobs.

Stage 3 requires a finite deadline on every compute Task. The startup ready
message advertises that capability; upgrade controller and executors together.
"""

import argparse
import asyncio
import base64
import fcntl
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from collections import deque
from dataclasses import dataclass, field, replace
from pathlib import Path
from time import monotonic, time

from gpu_occupancy import (GPU_EXEMPTIONS_FILENAME, GPU_STATUS_INTERVAL, GPU_ConfiguredIndices,
                           GPU_LoadExemptions, check_gpu_occupancy)
from job_worker import ScopeCleanupError, confirm_scope_stopped, job_scope_name, monotonic_deadline, write_job_test_inputs
from shared_direct import SharedDirect_Start, SharedDirect_Stop
from compute_launcher import Identity_Verify, Launcher_Request
from service_logs import ServiceLogStore


PROGRESS_INTERVAL = 5
MESSAGE_LIMIT = 32 * 1024 * 1024
GPU_POLICY_PATH = Path("/usr/local/bin/compute-launcher.gpu.json")


@dataclass(frozen=True)
class ExecutorConfig:
    executor_name: str
    executor_root_dir: Path
    base_python_path: Path
    slurm_cpu_to_os_cpu: dict
    slurm_gpu_to_cuda_device: dict
    local_resource_groups: dict | list
    gpu_occupancy_monitor: bool = True
    service_log_retention_days: int = 30
    service_log_max_records: int = 100000
    compute_mode: str = "user_uid"
    gpu_isolation: bool = False
    gpu_process_exemptions: frozenset[tuple[str, str]] = frozenset()

    def __post_init__(self):
        if type(self.gpu_isolation) is not bool:
            raise ValueError("gpu_isolation must be a boolean")
        if self.gpu_isolation and (self.compute_mode != "user_uid" or not self.gpu_occupancy_monitor):
            raise ValueError("gpu_isolation requires user_uid and gpu_occupancy_monitor")


@dataclass(frozen=True)
class WorkflowEnvironmentPaths:
    venv_dir: Path
    venv_python: Path
    pip_lock_path: Path

    @property
    def ready_marker(self) -> Path:
        return self.venv_dir.parent / ".venv-ready"


@dataclass(frozen=True)
class ExecutorPaths:
    job_worker_program_path: Path
    ci_task_root: Path
    workflow_source_root: Path
    workflow_env_root: Path
    controller_pip_lock_path: Path
    device_workflow_result_root: Path

    @classmethod
    def from_config(cls, config):
        ci_task_root = config.executor_root_dir / "ci_task"
        # The two programs are deployed together and can also be run from the
        # source directory while developing the executor.
        return cls(
            job_worker_program_path=Path(__file__).resolve().with_name("job_worker.py"),
            ci_task_root=ci_task_root,
            workflow_source_root=ci_task_root / "source",
            workflow_env_root=ci_task_root / "envs",
            controller_pip_lock_path=config.executor_root_dir / "pip.lock",
            device_workflow_result_root=ci_task_root / "result",
        )

    def workflow_source(self, workflow_id) -> Path:
        return self.workflow_source_root / checked_path_segment(workflow_id)

    def outcome_path(self, workflow_id, job_id):
        return self.ci_task_root / "outcomes" / checked_path_segment(workflow_id) / str(int(job_id))

    def workflow_source_lock(self, workflow_id) -> Path:
        return self.workflow_source_root / ".locks" / f"{checked_path_segment(workflow_id)}.lock"

    def workflow_environment(self, workflow_id) -> WorkflowEnvironmentPaths:
        directory = self.workflow_env_root / checked_path_segment(workflow_id)
        venv_dir = directory / ".venv"
        return WorkflowEnvironmentPaths(
            venv_dir=venv_dir,
            venv_python=venv_dir / "bin" / "python",
            pip_lock_path=directory / "pip.lock",
        )


@dataclass
class JobState:
    slurm_job_id: int
    workflow_id: str
    ci_task_id: str
    repository_name: str
    task_command: list
    task_environment: dict
    task_inputs: dict
    slurm_allocation: dict
    local_job_resources: dict = field(default_factory=dict)
    repository_source_dir: Path | None = None
    job_result_dir: Path | None = None
    job_worker_process: asyncio.subprocess.Process | None = None
    worker_monitor: asyncio.Task | None = None
    latest_pytest_progress: dict = field(default_factory=dict)
    execution_exit_code: int | None = None
    cancel_requested: bool = False
    failure_kind: str | None = None
    exclusive: bool = False
    deadline_epoch: float | None = None
    python_path: str | None = None
    worker_ready: bool = False
    identity: dict | None = None
    shared_output: Path | None = None
    worker_start: int | None = None
    worker_scope: str | None = None
    stopped_by_request: bool = False
    stream_console: bool = False
    pytest_event_file: str | None = "results/pytest-events.jsonl"
    console_offset: int = 0
    console_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    local_deadline: float | None = field(init=False, default=None)
    timeout_requested: bool = False
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    deadline_wakeup: asyncio.TimerHandle | None = None
    gpu_isolation: bool = False

    def __post_init__(self):
        if self.python_path is not None:
            self.local_deadline = monotonic_deadline(self.deadline_epoch)

    @property
    def shared_direct(self):
        return self.shared_output is not None

    @property
    def _worker_managed(self):
        """Compute and isolated CI workers must acknowledge startup and termination."""
        return self.python_path is not None or self.gpu_isolation

    def startup_exit_code(self):
        if self.cancel_requested:
            return 143
        if self.timeout_requested or (self.local_deadline is not None and monotonic() >= self.local_deadline):
            return 124
        if self.python_path is None and self.deadline_epoch is not None and time() >= self.deadline_epoch:
            return 124
        return None

    def console_end(self):
        if self.job_result_dir is None:
            return 0
        try:
            info = (self.job_result_dir / "console.log").lstat()
        except FileNotFoundError:
            return 0
        return info.st_size if stat.S_ISREG(info.st_mode) else 0


@dataclass
class DeviceWorkflow:
    repository_name: str
    slurm_job_ids: list[int]
    device_workflow_result_dir: Path
    device_report_uploaded: bool = False
    source_ready: bool = False
    environment_ready: bool = False
    closed: bool = False
    python_path: str | None = None
    identity: dict | None = None


class AdmissionQueue:
    """A single-consumer queue that can select the current node owner first.

    A FIFO get followed by an admission wait would deadlock if a normal report
    were queued ahead of the exclusive workflow's own report. Keep disallowed
    work queued and wake the consumer whenever admission changes.
    """

    def __init__(self):
        self.items = deque()
        self.changed = asyncio.Event()
        self.drained = asyncio.Event()
        self.drained.set()
        self.unfinished = 0

    def put_nowait(self, item):
        self.items.append(item)
        self.unfinished += 1
        self.drained.clear()
        self.changed.set()

    def qsize(self):
        return len(self.items)

    async def get(self, allowed):
        while True:
            for item in self.items:
                if allowed(item):
                    self.items.remove(item)
                    return item
            self.changed.clear()
            await self.changed.wait()

    def task_done(self):
        self.unfinished -= 1
        if not self.unfinished:
            self.drained.set()

    async def join(self):
        await self.drained.wait()


def load_executor_config(path):
    path = Path(path)
    with path.open("rb") as stream:
        settings = tomllib.load(stream)
    config = Executor_ParseConfig(settings)
    exemptions = GPU_LoadExemptions(path.with_name(GPU_EXEMPTIONS_FILENAME), config.executor_name)
    return replace(config, gpu_process_exemptions=exemptions)


def Executor_ParseConfig(settings):
    """Validate the effective node settings before starting an executor."""
    def _executor_mapping(name):
        table = settings[name]
        if not isinstance(table, dict):
            raise ValueError(f"{name} must be a mapping table")
        mapping = {}
        for key, value in table.items():
            try:
                index = int(key)
            except (ValueError, TypeError):
                raise ValueError(f"{name} requires integer resource indexes") from None
            if settings.get("gpu_isolation") and name == "slurm_gpu_to_cuda_device" and index in mapping:
                raise ValueError("gpu_isolation requires unique Slurm GPU indexes")
            local_ids = value if isinstance(value, list) else [value]
            if index < 0 or any(type(item) is not int or item < 0 for item in local_ids):
                raise ValueError(f"{name} requires nonnegative resource indexes")
            mapping[index] = value
        return mapping

    mode = settings.get("compute_mode", "user_uid")
    if mode not in ("user_uid", "shared_direct"):
        raise ValueError("invalid compute_mode")
    gpu_occupancy_monitor = settings.get("gpu_occupancy_monitor", True)
    if not isinstance(gpu_occupancy_monitor, bool):
        raise ValueError("gpu_occupancy_monitor must be a boolean")
    retention = settings.get("service_log_retention_days", 30)
    max_records = settings.get("service_log_max_records", 100000)
    if type(retention) is not int or not 1 <= retention <= 36500 or type(max_records) is not int or max_records < 1:
        raise ValueError("invalid service log retention configuration")
    return ExecutorConfig(
        executor_name=settings["executor_name"],
        compute_mode=mode,
        executor_root_dir=Path(settings["executor_root_dir"]).expanduser().absolute(),
        base_python_path=Path(settings["base_python_path"]).expanduser().absolute(),
        slurm_cpu_to_os_cpu=_executor_mapping("slurm_cpu_to_os_cpu"),
        slurm_gpu_to_cuda_device=_executor_mapping("slurm_gpu_to_cuda_device"),
        local_resource_groups=settings.get("local_resource_groups", {}),
        gpu_occupancy_monitor=gpu_occupancy_monitor,
        gpu_isolation=settings.get("gpu_isolation", False),
        service_log_retention_days=retention, service_log_max_records=max_records,
    )


def executor_service_logs(config):
    return ServiceLogStore(config.executor_root_dir / "logs" / "service.sqlite3",
                           source="executor", node=config.executor_name,
                           retention_days=config.service_log_retention_days,
                           max_records=config.service_log_max_records)


def checked_path_segment(value):
    if not isinstance(value, str) or not value or value in (".", "..") or Path(value).name != value:
        raise ValueError(f"Invalid directory name: {value!r}")
    return value


def map_slurm_ids(ids, mapping):
    mapped = []
    for resource_id in ids:
        local_ids = mapping[int(resource_id)]
        mapped.extend(local_ids if isinstance(local_ids, list) else [local_ids])
    return list(dict.fromkeys(mapped))


def map_slurm_cpu_ids(slurm_cpu_ids, config):
    return map_slurm_ids(slurm_cpu_ids, config.slurm_cpu_to_os_cpu)


def map_slurm_gpu_ids(slurm_gpu_ids, config):
    return map_slurm_ids(slurm_gpu_ids, config.slurm_gpu_to_cuda_device)


def resolve_local_job_resources(slurm_allocation, config):
    os_cpu_ids = map_slurm_cpu_ids(slurm_allocation["cpu_ids"], config)
    cuda_device_ids = map_slurm_gpu_ids(slurm_allocation["gpu_ids"], config)
    memory_limit = int(slurm_allocation["memory"])
    if not os_cpu_ids or memory_limit <= 0:
        raise ValueError("Missing allocated CPU or memory")
    return {
        "os_cpu_ids": os_cpu_ids,
        "cuda_device_ids": cuda_device_ids,
        "memory_limit": memory_limit,
    }


def receive_repository_source(config, repository_name, workflow_id, source_stream):
    checked_path_segment(repository_name)
    paths = ExecutorPaths.from_config(config)
    destination = paths.workflow_source(workflow_id)
    lock_path = paths.workflow_source_lock(workflow_id)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    # Separate SSH receiver processes must never replace a published checkout,
    # including when the same transfer is requested twice.
    with lock_path.open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if os.path.lexists(destination):
            raise FileExistsError(f"Workflow source already exists: {destination}")
        # An interrupted transfer must not leave a checkout that can be reused.
        with tempfile.TemporaryDirectory(dir=destination.parent) as staging_dir:
            with tarfile.open(fileobj=source_stream, mode="r|*") as archive:
                archive.extractall(staging_dir, filter="data")
            # The receiver must consume the full stream before reporting success;
            # this also lets the sending process finish the tar padding normally.
            while source_stream.read(65536):
                pass
            if os.path.lexists(destination):
                raise FileExistsError(f"Workflow source already exists: {destination}")
            Path(staging_dir).rename(destination)


def ensure_shared_venv(config: ExecutorConfig, paths: WorkflowEnvironmentPaths, *, already_ready=False) -> Path:
    # Only the parent's serial preparation queue creates environments. A venv
    # that was already given to workers (or its lock) must not be replaced.
    def venv_files_valid():
        return (paths.venv_python.is_file() and os.access(paths.venv_python, os.X_OK)
                and (paths.venv_dir / "pyvenv.cfg").is_file())

    marker_exists = paths.ready_marker.is_file()
    if config.gpu_isolation and marker_exists and not already_ready:
        raise RuntimeError("Cannot reuse a previous CI workspace on an isolated node")
    if already_ready or marker_exists:
        if not marker_exists or not venv_files_valid() or not paths.pip_lock_path.is_file():
            raise RuntimeError(f"Ready workflow environment is incomplete: {paths.venv_dir}")
        return paths.venv_python

    paths.pip_lock_path.parent.mkdir(mode=0o700 if config.gpu_isolation else 0o777, parents=True, exist_ok=True)
    paths.pip_lock_path.touch(exist_ok=True)
    # A failed or interrupted creation can leave bin/python behind. Until the
    # ready marker exists no worker can have used this environment.
    if paths.venv_dir.exists():
        shutil.rmtree(paths.venv_dir)
    flags = ["-I"] if config.gpu_isolation else []
    subprocess.run([str(config.base_python_path), *flags, "-m", "venv", str(paths.venv_dir)],
                   stdout=sys.stderr, check=True)
    if not venv_files_valid():
        raise RuntimeError(f"Workflow virtual environment was not created: {paths.venv_dir}")
    paths.ready_marker.touch()
    return paths.venv_python


def read_task_outcome(paths, workflow_id, task_id, job_id):
    report = json.loads(paths.outcome_path(workflow_id, job_id).read_text())
    if (report["workflow_id"], report["task_id"], report["job_id"]) != (workflow_id, task_id, job_id):
        raise ValueError("completion receipt does not match this task")
    return report


def _worker_confirmStopped(job):
    pid = job.job_worker_process.pid
    if job.shared_direct:
        SharedDirect_Stop(pid, job.worker_start)
        if job.worker_scope:
            confirm_scope_stopped(job.worker_scope)
    elif job.gpu_isolation:
        confirm_scope_stopped(job_scope_name(job.slurm_job_id, pid, True), isolated=True)
    else:
        confirm_scope_stopped(job_scope_name(job.slurm_job_id, pid, job.python_path is not None))


def _output_prepare(job, ci_environment=None):
    if job.shared_direct:
        output = job.shared_output
        for parent in (output.parent.parent, output.parent):
            parent.mkdir(mode=0o711, exist_ok=True)
            if parent.is_symlink():
                raise ValueError("invalid shared output parent")
            parent.chmod(0o711)
        output.mkdir(mode=0o700)
        (job.job_result_dir / ".compute").write_text("shared_direct")
        write_job_test_inputs(output, job.task_inputs)
        output.chmod(0o777)
        return
    uid = Identity_Verify(job.identity, ci=job.python_path is None).pw_uid
    source, job_dir = job.repository_source_dir, job.job_result_dir
    (job_dir / ".compute").write_text(str(uid))
    output = job_dir / "output"
    output.mkdir(mode=0o700)
    # Ancestors above the executor root are provisioned by the node administrator.
    setfacl = "/usr/bin/setfacl" if job.gpu_isolation else "setfacl"
    subprocess.run([setfacl, "-m", f"u:{uid}:--x", str(job_dir.parent), str(source.parent),
                    str(job_dir)], check=True)
    if job.python_path is not None:
        subprocess.run([setfacl, "-R", "-P", "-m", f"u:{uid}:rX,g::---,o::---", str(source)], check=True)
    elif ci_environment is not None:
        # Only prepare a fresh workflow. Never revisit a tree that a CI job
        # could already have modified, and never follow venv interpreter links.
        access = f"u:{uid}:rwX,g::---,o::---,d:u::rwx,d:u:{os.geteuid()}:rwx,d:g::---,d:o::---"
        subprocess.run([setfacl, "-R", "-P", "-m", access, str(source),
                        str(ci_environment.venv_dir)], check=True)
        subprocess.run([setfacl, "-m", f"u:{uid}:rw-", str(ci_environment.pip_lock_path)], check=True)
        subprocess.run([setfacl, "-m", f"u:{uid}:--x", str(ci_environment.venv_dir.parent),
                        str(ci_environment.venv_dir.parent.parent)], check=True)
    subprocess.run([setfacl, "-m", f"u:{uid}:rwx,d:u::rwx,d:u:{os.geteuid()}:r-x,d:g::---,d:o::---",
                    str(output)], check=True)


def _output_archive(archive, job_dir, shared_output):
    """Never follow a link or race a renamed directory while reading as the service."""
    owner = (job_dir / ".compute").read_text()
    shared = owner == "shared_direct"
    output = shared_output if shared else job_dir / "output"

    def _output_add(directory, prefix):
        for name in sorted(os.listdir(directory)):
            if prefix == job_dir.name and name == "scratch":
                continue
            if prefix == job_dir.name and name == "console.log":
                raise ValueError("console.log is reserved for the service")
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
            try:
                info = os.fstat(fd)
                if not shared and str(info.st_uid) != owner:
                    raise PermissionError("unexpected compute output owner")
                member = tarfile.TarInfo(f"{prefix}/{name}")
                if stat.S_ISDIR(info.st_mode):
                    member.type, member.mode = tarfile.DIRTYPE, 0o700
                    archive.addfile(member)
                    _output_add(fd, member.name)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    member.size, member.mode = info.st_size, 0o600
                    with os.fdopen(fd, "rb", closefd=False) as stream:
                        archive.addfile(member, stream)
                else:
                    raise ValueError("unsupported compute output")
            finally:
                os.close(fd)
    if (job_dir / ".handoff-pending").exists():
        raise ValueError("task output permission handoff failed")
    archive.add(job_dir, arcname=job_dir.name, recursive=False)
    archive.add(job_dir / "console.log", arcname=f"{job_dir.name}/console.log")
    if shared or output.is_dir():
        fd = os.open(output, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            _output_add(fd, job_dir.name)
        finally:
            os.close(fd)


def send_device_workflow_report(config, workflow_id, output_stream, completed_tasks=None):
    paths = ExecutorPaths.from_config(config)
    device_workflow_result_dir = paths.device_workflow_result_root / checked_path_segment(workflow_id)
    if completed_tasks is None:
        directories = sorted(device_workflow_result_dir.iterdir())
    else:
        # The control stream closed before finish/report_ready. Each receipt
        # identifies a completed job, whose files may already have been moved.
        directories = []
        for task_id, job_id in completed_tasks:
            read_task_outcome(paths, workflow_id, task_id, job_id)
            collected = device_workflow_result_dir / str(job_id)
            directories.append(collected if collected.is_dir() else paths.ci_task_root / str(job_id))

    def report_files(member):
        parts = Path(member.name).parts
        # Scratch contains temporary build files and wheel-only/other test
        # fixtures, not reports. In particular, venv and pandoc links must
        # not be exported as if they were result files.
        return None if len(parts) > 1 and parts[1] == "scratch" else member

    with tarfile.open(fileobj=output_stream, mode="w|") as archive:
        for job_dir in directories:
            if (job_dir / ".compute").is_file():
                _output_archive(archive, job_dir, paths.ci_task_root / "outputs" / workflow_id / job_dir.name)
            else:
                archive.add(job_dir, arcname=job_dir.name, filter=report_files)


class Executor:
    def __init__(self, config):
        self.config = config
        self.paths = ExecutorPaths.from_config(config)
        self.controller_input_transport = None
        self.submitter_read_stream = None
        self.pending_job_queue = AdmissionQueue()
        self.pending_workflow_report_queue = AdmissionQueue()
        self.device_workflows_by_id = {}
        self.executor_jobs_by_slurm_id = {}
        self.finished_workflow_ids = set()
        self.source_requests = {}
        self.report_requests = {}
        self.exclusive_workflow_id = None
        self.exclusive_cleanup_done = False
        self.active_report_workflow_id = None
        self.fatal_failure = None
        self.ci_identity = None
        self.gpu_uuids = []
        self.service_logs = executor_service_logs(config)

    def _gpu_probe(self):
        """Validate the launcher's PCI-ordered inventory before accepting any jobs."""
        try:
            probe = json.loads(Launcher_Request({"operation": "gpu_probe"}, isolated=True))
            identity, uuids = probe["identity"], probe["uuids"]
            if Identity_Verify(identity, ci=True).pw_uid == os.geteuid():
                raise ValueError("CI needs a separate execution identity")
            GPU_ConfiguredIndices(self.config.slurm_gpu_to_cuda_device, uuids)
        except (KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
            raise ValueError(f"GPU isolation probe failed ({error})") from error
        self.ci_identity, self.gpu_uuids = identity, uuids

    def log_service(self, level, message):
        try:
            self.service_logs.emit(level, message)
        except Exception:
            # Operational logging is not a resource/termination confirmation.
            print("Executor service log unavailable", file=sys.stderr, flush=True)

    def admission_changed(self):
        self.pending_job_queue.changed.set()
        self.pending_workflow_report_queue.changed.set()

    def prepare_allowed(self, job_id):
        job = self.executor_jobs_by_slurm_id[job_id]
        # A cancelled/expired ordinary task needs no executable preparation.
        if job.python_path is not None and job.startup_exit_code() is not None:
            return True
        if self.exclusive_workflow_id is None:
            return True
        # The serial preparation queue already waits for a previously started
        # source/venv preparation. Also let an in-flight report and any live
        # ordinary worker finish; queued unrelated work must not block us.
        return (job.workflow_id == self.exclusive_workflow_id
                and self.active_report_workflow_id is None
                and not any(other.workflow_id != job.workflow_id and other.job_worker_process is not None
                            and other.execution_exit_code is None for other in self.executor_jobs_by_slurm_id.values()))

    def report_allowed(self, workflow_id):
        return self.exclusive_workflow_id in (None, workflow_id)

    def release_exclusive_workflow(self, workflow_id):
        if self.exclusive_workflow_id != workflow_id or not self.exclusive_cleanup_done:
            raise ValueError(f"Unexpected exclusive release for {workflow_id}")
        self.exclusive_workflow_id = None
        self.exclusive_cleanup_done = False
        self.admission_changed()

    async def open_controller_channel(self):
        self.submitter_read_stream = asyncio.StreamReader(limit=MESSAGE_LIMIT)
        self.controller_input_transport, _ = await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(self.submitter_read_stream), sys.stdin.buffer,
        )

    async def send_to_submitter(self, message):
        # stdout is the established controller channel. No executor-side SSH
        # client or identity is needed. Test processes write only job logs.
        print(json.dumps(message, ensure_ascii=False), flush=True)

    async def receive_submitter_messages(self):
        async for line in self.submitter_read_stream:
            message = json.loads(line)
            message_type = message["type"]
            if message_type == "task":
                self.accept_assigned_job(message)
            elif message_type == "cancel":
                self.stop_cancelled_workflow_jobs(message["workflow_id"])
            elif message_type == "cancel_task":
                job = self.executor_jobs_by_slurm_id.get(message["job_id"])
                if (job is None or job.python_path is None or
                        (job.workflow_id, job.ci_task_id) != (message["workflow_id"], message["task_id"])):
                    await self.send_to_submitter({**message, "type": "cancel_task_error"})
                elif job.execution_exit_code is None:
                    if message.get("reason") not in (None, "timeout"):
                        raise ValueError("Invalid Task stop reason")
                    self.stop_requested_job(job, timeout=message.get("reason") == "timeout")
                # The original done is already on this reliable stream, or is
                # waiting behind its last console bytes. Never send it early.
            elif message_type == "console_boundary":
                ends = {str(job_id): job.console_end() for job_id in message["job_ids"]
                        if (job := self.executor_jobs_by_slurm_id.get(job_id)) and job.workflow_id == message["workflow_id"]}
                await self.send_to_submitter({"type": "console_boundary", "subscription_id": message["subscription_id"],
                                              "ends": ends})
            elif message_type == "finish":
                self.queue_workflow_report(message["workflow_id"])
            elif message_type == "source_ready":
                key = (message["workflow_id"], message["repository"])
                future = self.source_requests.get(key)
                if future is not None and not future.done():
                    future.set_result(message.get("error"))
                elif future is None and message["workflow_id"] not in self.finished_workflow_ids:
                    raise ValueError("Unexpected source transfer response")
            elif message_type == "report_received":
                self.report_requests[message["workflow_id"]].set_result(message.get("error"))
            elif message_type == "exclusive_released":
                self.release_exclusive_workflow(message["workflow_id"])
            else:
                raise ValueError(f"Unknown submitter message: {message_type}")

    def accept_assigned_job(self, assigned_job):
        workflow_id = checked_path_segment(assigned_job["workflow_id"])
        repository_name = checked_path_segment(assigned_job["repository"])
        slurm_job_id = int(assigned_job["job_id"])
        if slurm_job_id <= 0 or slurm_job_id in self.executor_jobs_by_slurm_id:
            raise ValueError(f"Invalid or duplicate Slurm job ID: {slurm_job_id}")
        if workflow_id in self.finished_workflow_ids:
            raise ValueError(f"Workflow has already finished: {workflow_id}")
        workflow = self.device_workflows_by_id.get(workflow_id)
        python_path = None
        if assigned_job.get("source") == "compute":
            python_path = assigned_job["python_path"]
            if not isinstance(python_path, str) or not Path(python_path).is_absolute():
                raise ValueError("invalid compute interpreter path")
        exclusive = assigned_job.get("exclusive", False)
        if type(exclusive) is not bool:
            raise ValueError("Task exclusive must be a boolean")
        deadline_required = assigned_job.get("deadline_required", False)
        if type(deadline_required) is not bool or (deadline_required and python_path is None):
            raise ValueError("Invalid deadline requirement")
        deadline_epoch = assigned_job.get("deadline_epoch") if exclusive or python_path is not None else None
        if (exclusive or python_path is not None) and (
                type(deadline_epoch) not in (int, float) or not 0 < deadline_epoch < float("inf")):
            raise ValueError("Task requires a finite positive deadline_epoch")
        identity = assigned_job.get("identity") if python_path is not None else self.ci_identity
        if self.config.gpu_isolation:
            if self.ci_identity is None:
                raise ValueError("GPU isolation probe has not completed")
            if python_path is not None and isinstance(identity, dict) and identity.get("uid") == self.ci_identity["uid"]:
                raise ValueError("CI identity is reserved")
        shared = python_path is not None and self.config.compute_mode == "shared_direct"
        if python_path is not None:
            if assigned_job.get("compute_mode", "user_uid") != self.config.compute_mode:
                raise ValueError("task compute_mode does not match executor")
            if shared and "identity" in assigned_job:
                raise ValueError("shared_direct must not receive a personal identity")
            if not shared and not isinstance(identity, dict):
                raise ValueError("missing execution identity")
        if exclusive:
            if self.exclusive_workflow_id is not None or workflow is not None:
                raise ValueError(f"Conflicting exclusive task for {workflow_id}")
        elif self.exclusive_workflow_id == workflow_id:
            raise ValueError("Exclusive workflow must contain only one task")
        if workflow is not None:
            if workflow.identity != identity:
                raise ValueError("workflow execution identity changed")
            if workflow.closed:
                raise ValueError(f"Workflow has already finished: {workflow_id}")
            if workflow.python_path != python_path:
                raise ValueError(f"Workflow interpreter changed: {workflow_id}")
            if workflow.repository_name != repository_name:
                raise ValueError(f"Workflow repository changed: {workflow_id}")
        job = JobState(
            slurm_job_id=slurm_job_id,
            workflow_id=workflow_id,
            ci_task_id=assigned_job["task_id"],
            repository_name=repository_name,
            task_command=assigned_job["command"],
            task_environment=assigned_job["env"],
            task_inputs=assigned_job.get("task_inputs", {}),
            slurm_allocation=assigned_job["allocation"],
            identity=identity,
            gpu_isolation=self.config.gpu_isolation,
            shared_output=self.paths.ci_task_root / "outputs" / workflow_id / str(slurm_job_id) if shared else None,
            exclusive=exclusive, deadline_epoch=deadline_epoch, python_path=python_path,
            stream_console=assigned_job.get("stream_console") is True,
            pytest_event_file=assigned_job.get("pytest_event_file", "results/pytest-events.jsonl"),
        )
        if workflow is None:
            workflow = DeviceWorkflow(repository_name, [], self.paths.device_workflow_result_root / workflow_id,
                                      python_path=python_path, identity=identity)
            self.device_workflows_by_id[workflow_id] = workflow
        workflow.slurm_job_ids.append(slurm_job_id)
        self.executor_jobs_by_slurm_id[slurm_job_id] = job
        if job.local_deadline is not None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                # Wake the preparation queue at expiry even if its exclusive
                # admission gate has not changed.
                job.deadline_wakeup = loop.call_later(max(0, job.local_deadline - monotonic()), self.admission_changed)
        if exclusive:
            self.exclusive_workflow_id = workflow_id
            self.exclusive_cleanup_done = False
            self.admission_changed()
        self.pending_job_queue.put_nowait(slurm_job_id)

    def queue_workflow_report(self, workflow_id):
        if workflow_id in self.finished_workflow_ids:
            return
        workflow = self.device_workflows_by_id[workflow_id]
        if not workflow.closed:
            workflow.closed = True
            self.pending_workflow_report_queue.put_nowait(workflow_id)

    def stop_cancelled_workflow_jobs(self, workflow_id):
        workflow = self.device_workflows_by_id.get(workflow_id)
        if not workflow:
            return
        for slurm_job_id in workflow.slurm_job_ids:
            job = self.executor_jobs_by_slurm_id[slurm_job_id]
            self.stop_requested_job(job)

    def stop_requested_job(self, job, *, timeout=False):
        if job.execution_exit_code is not None:
            return
        if not job.cancel_requested and not job.timeout_requested:
            job.timeout_requested = timeout
            job.cancel_requested = not timeout
        job.stop_event.set()
        self.admission_changed()
        if job._worker_managed and not job.worker_ready:
            return
        if job.job_worker_process is not None and job.job_worker_process.returncode is None:
            try:
                if job.timeout_requested:
                    job.job_worker_process.send_signal(signal.SIGUSR1)
                else:
                    job.job_worker_process.terminate()
            except ProcessLookupError:
                pass

    def create_job_result_dir(self, job):
        directory = self.paths.ci_task_root / str(job.slurm_job_id)
        directory.mkdir(mode=0o700, parents=True, exist_ok=not job._worker_managed)
        job.job_result_dir = directory
        if job._worker_managed:
            (directory / ".compute").touch()
        return job.job_result_dir

    async def ensure_local_repository_source(self, job):
        destination = self.paths.workflow_source(job.workflow_id)
        workflow = self.device_workflows_by_id[job.workflow_id]
        if not workflow.source_ready:
            key = (job.workflow_id, job.repository_name)
            source_ready = self.source_requests.get(key)
            if source_ready is None:
                source_ready = asyncio.get_running_loop().create_future()
                self.source_requests[key] = source_ready
                await self.send_to_submitter({"type": "source_request", "workflow_id": job.workflow_id,
                                              "repository": job.repository_name})
            if job.python_path is not None:
                stopped = asyncio.create_task(job.stop_event.wait())
                try:
                    remaining = max(0, job.local_deadline - monotonic()) if job.local_deadline is not None else None
                    await asyncio.wait((source_ready, stopped), timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    stopped.cancel()
                    await asyncio.gather(stopped, return_exceptions=True)
                if job.startup_exit_code() is not None:
                    # Never cancel a shared source transfer when only this
                    # Task expires. A later Task can reuse its result.
                    return None
            error = await asyncio.shield(source_ready)
            self.source_requests.pop(key, None)
            if error is not None:
                raise RuntimeError(f"Source transfer failed: {error}")
            if not destination.is_dir():
                raise FileNotFoundError(f"Controller reported missing source directory: {destination}")
            workflow.source_ready = True
        elif not destination.is_dir():
            raise FileNotFoundError(f"Ready workflow source is missing: {destination}")
        job.repository_source_dir = destination
        return destination

    def build_job_spec(self, job, workflow_paths):
        spec = {
            "slurm_job_id": job.slurm_job_id,
            "workflow_id": job.workflow_id,
            "repository_source_dir": str(job.repository_source_dir),
            "job_result_dir": str(job.job_result_dir),
            "task_command": job.task_command,
            "task_environment": job.task_environment,
            "local_job_resources": job.local_job_resources,
        }
        if not job.shared_direct:
            spec["task_inputs"] = job.task_inputs
        if job.gpu_isolation:
            spec.update(gpu_isolation=True, identity=job.identity)
        if job.python_path is not None:
            spec.update(source="compute", python_path=job.python_path, compute_mode=self.config.compute_mode)
            if job.shared_direct:
                spec["output"] = str(job.shared_output)
            else:
                spec["identity"] = job.identity
            spec.update(deadline_epoch=job.deadline_epoch, deadline_monotonic=job.local_deadline,
                        deadline_required=True)
        else:
            spec.update(shared_venv_python=str(workflow_paths.venv_python),
                        pip_lock_path=str(workflow_paths.pip_lock_path), venv_scope="workflow",
                        pytest_event_file=job.pytest_event_file)
        if job.exclusive:
            spec.update(exclusive=True, deadline_epoch=job.deadline_epoch)
        return spec

    async def prepare_queued_jobs(self):
        while True:
            slurm_job_id = await self.pending_job_queue.get(self.prepare_allowed)
            job = self.executor_jobs_by_slurm_id[slurm_job_id]
            try:
                self.create_job_result_dir(job)
                workflow_paths = self.paths.workflow_environment(job.workflow_id)
                workflow = self.device_workflows_by_id[job.workflow_id]
                if job.startup_exit_code() is None:
                    await self.ensure_local_repository_source(job)
                    if job.startup_exit_code() is None:
                        ci_environment = None
                        if job.python_path is None and (not job.gpu_isolation or not workflow.environment_ready):
                            await asyncio.to_thread(ensure_shared_venv, self.config, workflow_paths,
                                                    already_ready=workflow.environment_ready)
                            ci_environment = workflow_paths
                        if job._worker_managed:
                            await asyncio.to_thread(_output_prepare, job, ci_environment)
                        if ci_environment is not None:
                            workflow.environment_ready = True
                        job.local_job_resources = resolve_local_job_resources(job.slurm_allocation, self.config)
                        if job.gpu_isolation:
                            job.local_job_resources["gpu_uuids"] = [
                                self.gpu_uuids[index] for index in job.local_job_resources["cuda_device_ids"]]
                exit_code = job.startup_exit_code()
                if exit_code is not None:
                    job.stopped_by_request = job.cancel_requested
                    reason = "cancelled" if exit_code == 143 else "timed out"
                    (job.job_result_dir / "console.log").write_text(f"Task {reason} before job launch.\n")
                    await self.record_job_completion(job, exit_code,
                                                     "timeout" if job.python_path is not None and exit_code == 124 else None)
                else:
                    await self.launch_job_worker(job, self.build_job_spec(job, workflow_paths))
            except Exception as error:
                self.log_service("ERROR", f"Job {job.slurm_job_id} preparation failed ({type(error).__name__})")
                if job.job_worker_process is not None:
                    await self.stop_job_worker(job)
                    if (job.exclusive or job._worker_managed) and job.execution_exit_code is None:
                        await asyncio.to_thread(_worker_confirmStopped, job)
                        # The worker could have started a launcher before an
                        # IPC failure. Without its completion event the
                        # controller must keep ownership closed.
                        raise ScopeCleanupError("Worker launch failed without confirmation") from error
                if job.job_result_dir is not None:
                    with (job.job_result_dir / "console.log").open("a", encoding="utf-8") as log:
                        print(f"Executor: {error}", file=log)
                if job.execution_exit_code is None:
                    if job.cancel_requested and job.python_path is None:
                        await self.record_job_completion(job, 143)
                    else:
                        await self.record_job_completion(job, 1, "infrastructure")
            finally:
                self.pending_job_queue.task_done()

    async def send_job_spec_to_worker(self, process, job_spec):
        process.stdin.write((json.dumps(job_spec, ensure_ascii=False) + "\n").encode())
        await process.stdin.drain()
        process.stdin.close()
        await process.stdin.wait_closed()

    async def launch_job_worker(self, job, job_spec):
        command = [str(self.config.base_python_path), str(self.paths.job_worker_program_path)]
        if job.shared_direct:
            job.job_worker_process, job.worker_start, job.worker_scope = await SharedDirect_Start(
                command, job.slurm_job_id, job.local_job_resources["memory_limit"], MESSAGE_LIMIT)
            job_spec["worker_scope"] = job.worker_scope
        else:
            if job._worker_managed:
                (job.job_result_dir / ".handoff-pending").touch()
            job.job_worker_process = await asyncio.create_subprocess_exec(
                *command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=MESSAGE_LIMIT)
        await self.send_job_spec_to_worker(job.job_worker_process, job_spec)
        job.worker_monitor = asyncio.create_task(self.receive_job_worker_messages(job))
        if job.cancel_requested or job.timeout_requested:
            self.stop_requested_job(job)

    async def stop_job_worker(self, job):
        process = job.job_worker_process
        if process is None:
            return
        if process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
        if not job.exclusive and not job._worker_managed:
            await process.wait()
            return
        try:
            await asyncio.wait_for(process.wait(), 45)
        except TimeoutError:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await asyncio.wait_for(process.wait(), 5)

    def record_job_progress(self, job, progress):
        job.latest_pytest_progress = progress

    async def receive_job_worker_messages(self, job):
        try:
            await self.monitor_job_worker(job)
        except (Exception, asyncio.CancelledError) as error:
            # Worker monitors run independently of the service coroutines.
            # Any exclusive monitor failure must close the controller channel,
            # not silently strand the workflow waiting for a completion ACK.
            if (job.exclusive or job._worker_managed) and self.fatal_failure is not None and not self.fatal_failure.done():
                self.fatal_failure.set_result(error)
            raise

    async def monitor_job_worker(self, job):
        process = job.job_worker_process
        exit_code = None
        failure_kind = None
        try:
            async for line in process.stdout:
                message = json.loads(line)
                if message["type"] == "worker_ready" and job._worker_managed:
                    job.worker_ready = True
                    if job.cancel_requested or job.timeout_requested:
                        self.stop_requested_job(job)
                elif message["type"] == "started":
                    await self.send_to_submitter({"type": "started", "job_id": job.slurm_job_id})
                elif message["type"] == "progress":
                    first = not job.latest_pytest_progress
                    self.record_job_progress(job, message["progress"])
                    if first:
                        await self.send_to_submitter({"type": "progress", "jobs": [
                            {"job_id": job.slurm_job_id, "progress": job.latest_pytest_progress},
                        ]})
                elif message["type"] == "done":
                    exit_code = int(message["exit_code"])
                    failure_kind = message.get("failure_kind")
                    job.stopped_by_request = message.get("cancelled") is True
                else:
                    raise ValueError(f"Unknown worker message: {message['type']}")
        except Exception as error:
            print(f"Worker {job.slurm_job_id}: {error}", file=sys.stderr, flush=True)
            self.log_service("ERROR", f"Job {job.slurm_job_id} worker channel failed ({type(error).__name__})")
            await self.stop_job_worker(job)
        returncode = await process.wait()
        if job.exclusive or job._worker_managed:
            # Verify separately from the worker. A signal, worker crash or
            # launcher exit must not give the controller a false done ACK.
            await asyncio.to_thread(_worker_confirmStopped, job)
            if exit_code is None and not job.shared_direct:
                # A worker could die while systemd-run was still creating
                # its unit. An absent scope alone does not rule that out.
                raise ScopeCleanupError("Worker exited without a completion event")
        if exit_code is None:
            # If a worker died without reporting completion, its actual test
            # scope may still exist. Release the Slurm job only after stopping it.
            if not job.shared_direct:  # The direct session has already been checked above.
                scope_name = f"ci-job-{job.slurm_job_id}-{process.pid}.scope"
                await asyncio.to_thread(subprocess.run, ["systemctl", "--user", "stop", scope_name],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
            exit_code = (128 - returncode if returncode < 0 else returncode) or 1
            failure_kind = "infrastructure"
        if job.cancel_requested and job.python_path is None:
            exit_code = 143
            failure_kind = None
        if job._worker_managed and not job.shared_direct:
            unit = job_scope_name(job.slurm_job_id, process.pid, True)
            request = {"operation": "grant", "unit": unit, "identity": job.identity,
                       "resources": job.local_job_resources, "output": str(job.job_result_dir / "output")}
            try:
                if job.gpu_isolation:
                    request.update(operation="gpu_grant", gpu_isolation=True, ci=job.python_path is None)
                    await asyncio.to_thread(Launcher_Request, request, 135, isolated=True)
                else:
                    await asyncio.to_thread(Launcher_Request, request, 135)
                (job.job_result_dir / ".handoff-pending").unlink()
            except (OSError, subprocess.SubprocessError, RuntimeError):
                self.log_service("ERROR", f"Job {job.slurm_job_id} output ACL handoff failed")
            finally:
                await asyncio.to_thread(_worker_confirmStopped, job)
        await self.record_job_completion(job, exit_code, failure_kind)

    async def flush_console(self, job):
        if not job.stream_console:
            return
        async with job.console_lock:
            end = job.console_end()
            if end <= job.console_offset:
                return
            target = job.job_result_dir / "console.log"
            fd = os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    return
                stream.seek(job.console_offset)
                while job.console_offset < end:
                    data = stream.read(min(48 * 1024, end - job.console_offset))
                    if not data:
                        break
                    await self.send_to_submitter({"type": "console", "job_id": job.slurm_job_id,
                                                  "offset": job.console_offset,
                                                  "data": base64.b64encode(data).decode("ascii")})
                    job.console_offset += len(data)
                    await asyncio.sleep(0)  # Allow cancel and boundary messages during a large flush.

    async def record_job_completion(self, job, exit_code, failure_kind=None):
        job.execution_exit_code = exit_code
        if job.deadline_wakeup is not None:
            job.deadline_wakeup.cancel()
            job.deadline_wakeup = None
        job.failure_kind = failure_kind
        if failure_kind in {"timeout", "infrastructure"}:
            self.log_service("WARNING", f"Job {job.slurm_job_id} completed with {failure_kind}")
        message = {"type": "done", "job_id": job.slurm_job_id, "exit_code": exit_code}
        if failure_kind:
            message["failure_kind"] = failure_kind
        if job.python_path is not None:
            message["cancelled"] = job.stopped_by_request
            # A failed final console/control write must still leave independent
            # evidence for an outstanding cancellation of this exact task.
            receipt = self.paths.outcome_path(job.workflow_id, job.slurm_job_id)
            try:
                receipt.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                temp = receipt.with_suffix(".tmp")
                temp.write_text(json.dumps({**message, "workflow_id": job.workflow_id, "task_id": job.ci_task_id}))
                temp.replace(receipt)
            except OSError as error:
                print(f"Could not save completion receipt for job {job.slurm_job_id}: {error}", file=sys.stderr)
                self.log_service("ERROR", f"Job {job.slurm_job_id} completion receipt could not be saved")
        await self.flush_console(job)
        if job.latest_pytest_progress:
            await self.send_to_submitter({"type": "progress", "jobs": [
                {"job_id": job.slurm_job_id, "progress": job.latest_pytest_progress},
            ]})
        await self.send_to_submitter(message)
        self.admission_changed()

    async def report_executor_progress(self):
        while True:
            await asyncio.sleep(PROGRESS_INTERVAL)
            for job in tuple(self.executor_jobs_by_slurm_id.values()):
                if job.execution_exit_code is None:
                    await self.flush_console(job)
            jobs = [
                {"job_id": job.slurm_job_id, "progress": job.latest_pytest_progress}
                for job in self.executor_jobs_by_slurm_id.values()
                if job.execution_exit_code is None and job.latest_pytest_progress
            ]
            if jobs:
                await self.send_to_submitter({"type": "progress", "jobs": jobs})

    async def report_gpu_occupancy(self):
        mapping = self.config.slurm_gpu_to_cuda_device
        previous = None
        while True:
            started = monotonic()
            if not self.config.gpu_occupancy_monitor:
                # Keep the heartbeat without querying this node's devices.
                states = {str(index): "disabled" for index in mapping}
            else:
                # Snapshot live allocations before probing off the event loop.
                active_scopes = {
                    (job.worker_scope if job.shared_direct else
                     job_scope_name(job.slurm_job_id, job.job_worker_process.pid, job._worker_managed)):
                        frozenset(job.slurm_allocation["gpu_ids"])
                    for job in self.executor_jobs_by_slurm_id.values()
                    if job.execution_exit_code is None and job.job_worker_process is not None
                    and (not job.shared_direct or job.worker_scope)
                }
                try:
                    states = await asyncio.to_thread(
                        check_gpu_occupancy, mapping, active_scopes,
                        isolated=self.config.gpu_isolation, exemptions=self.config.gpu_process_exemptions,
                    )
                except Exception:
                    # An unexpected local probe failure must not stop CI execution.
                    states = {str(index): "unknown" for index in mapping}
            await self.send_to_submitter({"type": "gpu_status", "gpus": states})
            if states != previous:
                counts = ", ".join(f"{state}={list(states.values()).count(state)}"
                                   for state in ("free", "busy", "unknown", "disabled"))
                self.log_service("WARNING" if "unknown" in states.values() else "INFO", f"GPU observation: {counts}")
                previous = states
            await asyncio.sleep(max(0.0, GPU_STATUS_INTERVAL - (monotonic() - started)))

    def collect_device_workflow_report(self, workflow):
        jobs = [self.executor_jobs_by_slurm_id[job_id] for job_id in workflow.slurm_job_ids]
        for job in jobs:
            if job.execution_exit_code is None:
                raise RuntimeError(f"Workflow finish arrived while job {job.slurm_job_id} is running")
        report_dir = workflow.device_workflow_result_dir
        report_dir.mkdir(parents=True, exist_ok=True)
        for job in jobs:
            destination = report_dir / str(job.slurm_job_id)
            if not destination.exists():
                shutil.move(str(job.job_result_dir), destination)
        return report_dir

    async def finish_device_workflow(self, workflow_id):
        workflow = self.device_workflows_by_id[workflow_id]
        workflow.closed = True
        collection_error = None
        try:
            await asyncio.to_thread(self.collect_device_workflow_report, workflow)
        except OSError as error:
            collection_error = str(error)
        report_received = asyncio.get_running_loop().create_future()
        self.report_requests[workflow_id] = report_received
        try:
            message = {"type": "report_ready", "workflow_id": workflow_id}
            if collection_error is not None:
                message["error"] = collection_error
            await self.send_to_submitter(message)
            error = await report_received
        finally:
            self.report_requests.pop(workflow_id, None)
        exclusive = self.exclusive_workflow_id == workflow_id
        if error is not None or (collection_error is not None and workflow.python_path is None):
            print(f"Report failed for {workflow_id}: {collection_error or error}", file=sys.stderr, flush=True)
            self.log_service("ERROR", "Workflow report transfer failed")
            if exclusive:
                # Keep failed report data for diagnosis. No transfer or cleanup
                # is still running, so explicit completion is safe.
                self.exclusive_cleanup_done = True
                await self.send_to_submitter({"type": "workflow_cleanup_done", "workflow_id": workflow_id,
                                              "error": collection_error or error})
            return
        workflow.device_report_uploaded = True
        source_request = self.source_requests.get((workflow_id, workflow.repository_name))
        if source_request is not None and not source_request.done():
            # A source receiver is an independent process. Do not delete its
            # lock/workspace while its publish result remains unknown.
            raise RuntimeError("Workflow source transfer not confirmed before cleanup")
        self.source_requests.pop((workflow_id, workflow.repository_name), None)
        cleanup_error = await asyncio.to_thread(self.clear_workflow_resources, workflow_id, workflow)
        self.finished_workflow_ids.add(workflow_id)
        for slurm_job_id in workflow.slurm_job_ids:
            self.executor_jobs_by_slurm_id.pop(slurm_job_id, None)
        self.device_workflows_by_id.pop(workflow_id)
        if exclusive:
            self.exclusive_cleanup_done = True
            message = {"type": "workflow_cleanup_done", "workflow_id": workflow_id}
            if cleanup_error:
                message["error"] = cleanup_error
            await self.send_to_submitter(message)

    async def finish_queued_workflows(self):
        # A report transfer can be slow. Keep the long-lived SSH channel
        # receiver, task preparation and periodic progress running while the
        # independent report transfer is in progress.
        while True:
            workflow_id = await self.pending_workflow_report_queue.get(self.report_allowed)
            self.active_report_workflow_id = workflow_id
            try:
                await self.finish_device_workflow(workflow_id)
            finally:
                self.active_report_workflow_id = None
                self.pending_workflow_report_queue.task_done()
                self.admission_changed()

    def clear_workflow_resources(self, workflow_id, workflow):
        # Only called after all jobs have stopped and this report is acknowledged.
        # Cleanup is independent of other workflows and never removes ci_task/.
        errors = []
        directories = [self.paths.workflow_source(workflow_id), workflow.device_workflow_result_dir]
        if workflow.python_path is None:
            directories.append(self.paths.workflow_environment(workflow_id).venv_dir.parent)
        else:
            directories.append(self.paths.ci_task_root / "outcomes" / workflow_id)
            if self.config.compute_mode == "shared_direct":
                directories.append(self.paths.ci_task_root / "outputs" / workflow_id)
        for path in directories:
            try:
                shutil.rmtree(path)
            except FileNotFoundError:
                pass
            except OSError as error:
                print(f"Workflow {workflow_id} cleanup: {error}", file=sys.stderr, flush=True)
                self.log_service("ERROR", "Workflow workspace cleanup failed")
                errors.append(str(error))
        try:
            self.paths.workflow_source_lock(workflow_id).unlink(missing_ok=True)
        except OSError as error:
            print(f"Workflow {workflow_id} source lock cleanup: {error}", file=sys.stderr, flush=True)
            self.log_service("ERROR", "Workflow source lock cleanup failed")
            errors.append(str(error))
        return "; ".join(errors) or None

    async def run_executor(self):
        if self.config.gpu_isolation:
            await asyncio.to_thread(self._gpu_probe)
        else:
            try:
                GPU_POLICY_PATH.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ValueError("Managed GPU node requires gpu_isolation")
        self.paths.ci_task_root.mkdir(parents=True, exist_ok=True)
        self.paths.controller_pip_lock_path.touch(exist_ok=True)
        await self.open_controller_channel()
        ready = {"type": "ready", "executor_name": self.config.executor_name, "compute_deadline_v3": True}
        if self.config.gpu_isolation:
            ready["compute_identity_v1"] = True
        elif self.config.compute_mode == "shared_direct":
            if os.access("/usr/bin/taskset", os.X_OK):
                ready["compute_shared_direct_v1"] = True
            else:
                self.log_service("WARNING", "shared_direct requires taskset")
        else:
            try:
                if (await asyncio.to_thread(Launcher_Request, {"operation": "probe"}, 5)).strip() == b"compute_identity_v1":
                    ready["compute_identity_v1"] = True
            except (RuntimeError, OSError, subprocess.SubprocessError):
                self.log_service("WARNING", "User execution unavailable on this node")
        await self.send_to_submitter(ready)
        self.log_service("INFO", "Executor control channel ready")
        self.fatal_failure = asyncio.get_running_loop().create_future()
        tasks = [asyncio.create_task(coroutine()) for coroutine in (
            self.receive_submitter_messages, self.prepare_queued_jobs,
            self.report_executor_progress, self.finish_queued_workflows,
        )]
        if self.config.slurm_gpu_to_cuda_device:
            tasks.append(asyncio.create_task(self.report_gpu_occupancy()))
        try:
            completed, _pending = await asyncio.wait([*tasks, self.fatal_failure], return_when=asyncio.FIRST_COMPLETED)
            if self.fatal_failure in completed:
                raise self.fatal_failure.result()
            for task in completed:
                task.result()
        finally:
            self.fatal_failure.cancel()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            jobs = list(self.executor_jobs_by_slurm_id.values())
            for job in jobs:
                if job.deadline_wakeup is not None:
                    job.deadline_wakeup.cancel()
            await asyncio.gather(*(self.stop_job_worker(job) for job in jobs), return_exceptions=True)
            await asyncio.gather(*(job.worker_monitor for job in jobs if job.worker_monitor),
                                 return_exceptions=True)
            self.controller_input_transport.close()
            self.log_service("INFO", "Executor control channel stopped")


async def run_executor(config):
    executor = Executor(config)
    task = asyncio.create_task(executor.run_executor())
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).resolve().with_name("executor.toml"))
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("serve", help="Handle the controller's stdin/stdout channel")
    receive_source = commands.add_parser("receive-source", help="Receive a repository's tar stream from stdin")
    receive_source.add_argument("repository")
    receive_source.add_argument("workflow_id")
    send_report = commands.add_parser("send-report", help="Write a completed workflow report tar stream to stdout")
    send_report.add_argument("workflow_id")
    send_report.add_argument("--from-receipts", action="store_true")
    outcome = commands.add_parser("task-outcome")
    outcome.add_argument("workflow_id")
    outcome.add_argument("task_id")
    outcome.add_argument("job_id", type=int)
    commands.add_parser("service-logs", help="Read the fixed Executor service log incrementally")
    args = parser.parse_args()
    config = None
    try:
        config = load_executor_config(args.config)
        if args.command == "receive-source":
            receive_repository_source(config, args.repository, args.workflow_id, sys.stdin.buffer)
        elif args.command == "send-report":
            tasks = json.load(sys.stdin) if args.from_receipts else None
            send_device_workflow_report(config, args.workflow_id, sys.stdout.buffer, tasks)
        elif args.command == "task-outcome":
            print(json.dumps(read_task_outcome(ExecutorPaths.from_config(config), args.workflow_id, args.task_id, args.job_id)))
        elif args.command == "service-logs":
            data = sys.stdin.buffer.read(16385)
            if not 0 < len(data) <= 16384:
                raise ValueError("invalid service log collection request")
            request = json.loads(data)
            if not isinstance(request, dict) or set(request) != {"generation", "cursor", "limit"}:
                raise ValueError("invalid service log collection request")
            page = executor_service_logs(config).pull(**request)
            print(json.dumps(page, ensure_ascii=False), flush=True)
        else:
            asyncio.run(run_executor(config))
    except (OSError, ValueError, KeyError, ConnectionError, tarfile.TarError, subprocess.CalledProcessError,
            ScopeCleanupError) as error:
        if config is not None and args.command != "service-logs":
            try:
                executor_service_logs(config).emit("ERROR", f"Executor operation failed ({type(error).__name__})")
            except Exception:
                pass
        print(f"Executor: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
