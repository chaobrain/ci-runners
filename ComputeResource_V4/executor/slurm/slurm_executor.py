#!/usr/bin/env python3
"""Account-level executor for native Slurm on a shared filesystem."""

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_CEILING
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib

# These are pure archive/progress helpers, not an executor implementation.
if not Path(__file__).with_name("archive_transfer.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "protocol"))
if not Path(__file__).with_name("ci_pytest_progress.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "local"))

from archive_transfer import Archive_Extract
from ci_pytest_progress import PytestProgress, read_job_pytest_events
from slurm_gpu_quota import Quota_AssociationArgs, Quota_ConfigArgs, Quota_VerifyAssociation, Quota_VerifyConfig


TERMINAL_STATES = {
    "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED",
    "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "REVOKED", "TIMEOUT",
}
ACCOUNTING_FIELDS = (
    "JobIDRaw,State%32,ExitCode,ElapsedRaw,AllocCPUS,AllocTRES%4096,NodeList%1024,Start,End,Partition,Comment%4096,JobName%4096"
)
ACTIVE_ALLOCATION_STATES = {"RUNNING", "COMPLETING", "SUSPENDED"}


# Main Slurm operations

def Slurm_Submit(root, request, settings=None):
    job_dir = _executor_job_dir(root, request)
    source = root / "source" / request["workflow_id"]
    if not source.is_dir() or source.is_symlink():
        raise ValueError("Workflow source must be staged on the shared filesystem")
    resources = request["resources"]
    command = request["command"]
    if not isinstance(command, list) or not command or not all(isinstance(arg, str) for arg in command):
        raise ValueError("command must be a nonempty argv list")

    compiler = (settings or {}).get("base_python_path", sys.executable)
    partition = (settings or {}).get("partitions", {}).get(resources.get("partition"), {})
    if request.get("source") == "ci" and (resources["gpus"] or settings and not partition.get("ci")):
        raise ValueError("institutional CI requires a CPU partition")
    manifest_path = job_dir / "task.json"
    with _executor_lock(job_dir):
        if (job_dir / "refused.json").is_file():
            return _executor_unknown(job_dir, request)
        if manifest_path.is_file():
            # A task is never submitted twice, including after an SSH or
            # sbatch reply is lost. Its durable intent is authoritative.
            existing = _executor_receipt(job_dir, request, settings)
            if existing is not None:
                return {"type": "submitted", **_executor_identity(request), **existing}
            return _executor_unknown(job_dir, request)

        gpu_gres_type = None
        submit_settings = settings
        if request.get("source") == "compute" and resources["gpus"]:
            account, gpu_gres_type = _slurm_compute_account(settings or {}, request)
            submit_settings = {**settings, "account": account}
        args = _slurm_resource_args(resources, submit_settings)
        result_dir = job_dir / "result"
        result_dir.mkdir(mode=0o700, exist_ok=True)
        manifest = {
            **_executor_identity(request), "command": command,
            "env": request.get("env", {}), "task_inputs": request.get("task_inputs", {}),
            "resources": resources, "source": request.get("source"),
            "python_path": request.get("python_path"), "base_python_path": compiler,
            "pytest_event_file": request.get("pytest_event_file", "results/pytest-events.jsonl"),
            "source_dir": str(source), "result_dir": str(result_dir),
            "workflow_env_dir": str(root / "envs" / request["workflow_id"]),
            "gpu_model": partition.get("gpu_model") or resources.get("gpu_type") or resources.get("gpu_group"),
            "gpu_gres_type": gpu_gres_type,
            "submitted_at": datetime.now().isoformat(timespec="seconds"),
        }
        if request.get("source") == "compute":
            # Keep the account's receipts, locks, Slurm stdout and manifest private.
            output = _executor_output_dir(root, request)
            for parent in (output.parent.parent, output.parent):
                parent.mkdir(mode=0o711, exist_ok=True)
                if parent.is_symlink():
                    raise ValueError("invalid output parent")
                parent.chmod(0o711)
            output.mkdir(mode=0o700)
            manifest["output_dir"] = str(output)
            for name, content in manifest["task_inputs"].items():
                target = _executor_result_path(output, name)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(json.dumps(content, ensure_ascii=False) + "\n", encoding="utf-8")
            output.chmod(0o777)
        _executor_write_json(manifest_path, manifest)
        try:
            output = _executor_run(
                settings, "sbatch", "--parsable", *args,
                f"--job-name={_executor_job_name(request)}",
                f"--comment={_executor_comment(request)}",
                f"--chdir={source}", f"--output={result_dir / 'console.log'}",
                str(Path(__file__).with_name("batch_job.sh").resolve()),
                compiler, str(Path(__file__).resolve()), "run-task", str(manifest_path),
            )
            job_id, _, cluster = output.partition(";")
            if not re.fullmatch(r"[1-9]\d*", job_id):
                raise ValueError("sbatch did not return a Job ID")
        except (FileNotFoundError, PermissionError) as error:
            # exec() did not start sbatch; no allocation could have resulted.
            _executor_write_json(job_dir / "refused.json", {"error": str(error)})
            return _executor_unknown(job_dir, request)
        except subprocess.CalledProcessError as error:
            # Explicit validation denials from slurmctld prove that this
            # submission was rejected. A generic RPC/transport error does not.
            reason = _slurm_submission_refusal(error)
            if reason is not None:
                _executor_write_json(job_dir / "refused.json", {"error": reason})
                return _executor_unknown(job_dir, request)
            return {**_executor_unknown(job_dir, request), "error": str(error)}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            # A failed/late reply does not prove that Slurm refused the job.
            return {**_executor_unknown(job_dir, request), "error": str(error)}
        receipt = {"job_id": int(job_id), "cluster": cluster or None}
        _executor_write_json(job_dir / "job.json", receipt)
        return {"type": "submitted", **_executor_identity(request), **receipt}


def Slurm_Query(root, request, settings=None):
    directory = _executor_job_dir(root, request)
    if not (directory / "task.json").is_file() and not request.get("settle_submission"):
        return _executor_unknown(directory, request)
    with _executor_lock(directory):
        if (request.get("settle_submission") and not (directory / "task.json").is_file()
                and not (directory / "refused.json").is_file()):
            # Fence a delayed submit RPC before claiming that no job exists.
            _executor_write_json(directory / "refused.json", {"error": "institutional submission did not arrive"})
        receipt = _executor_receipt(directory, request, settings)
        if receipt is None:
            return _executor_unknown(directory, request)
        job_id = receipt["job_id"]
        manifest = _executor_read_json(directory / "task.json")
        terminal = _executor_read_json(directory / "terminal.json", default=None)
        if terminal is not None and terminal.get("usage") is not None:
            return terminal
        response = {
            "type": "task_status", **_executor_identity(request), **receipt,
            "state": "UNKNOWN", "result_dir": manifest["result_dir"],
        }
        try:
            queue = _executor_run(settings, "squeue", "--noheader", "--states=all",
                                  f"--jobs={job_id}", "--format=%T|%N|%k|%r")
        except subprocess.CalledProcessError:
            queue = ""
        active = None
        for line in queue.splitlines():
            fields = [value.strip() for value in line.split("|")]
            if len(fields) != 4:
                continue
            state, node, comment, reason = fields
            if comment != _executor_comment(request):
                continue
            if state not in TERMINAL_STATES:
                active = {**response, "state": state, "node": node,
                          "queue_reason": _slurm_queue_reason(reason) if state == "PENDING" else None}
                if state not in ACTIVE_ALLOCATION_STATES:
                    return _executor_progress(directory, manifest, active)
                break

        # Absence from squeue is not proof of completion. Wait for accounting.
        # A confirmed terminal state and complete usage are separate facts.
        try:
            accounting = _executor_run(
                settings, "sacct", "--noheader", "--parsable2", "--allocations", f"--jobs={job_id}",
                f"--format={ACCOUNTING_FIELDS}",
            )
        except (OSError, subprocess.SubprocessError):
            if terminal is not None:
                return terminal
            if active is not None:
                return _executor_progress(directory, manifest, active)
            raise
        for line in accounting.splitlines():
            fields = [value.strip() for value in line.split("|")]
            if len(fields) < 9 or fields[0] != str(job_id):
                continue
            _, state, exit_code, elapsed, cpus, tres, node, start, end = fields[:9]
            actual_partition = fields[9] if len(fields) > 9 else None
            if len(fields) > 10 and fields[10] and fields[10] != _executor_comment(request):
                continue
            if len(fields) > 11 and fields[11] != _executor_job_name(request):
                continue
            state = state.split()[0].rstrip("+")
            response.update(state=state, node=node)
            if state in TERMINAL_STATES:
                if not re.fullmatch(r"\d+:\d+", exit_code):
                    return terminal or response
                try:
                    usage = _slurm_usage(manifest, elapsed, cpus, tres, start, end, actual_partition)
                except ValueError as error:
                    response.update(type="done", exit_code=exit_code, usage=None, usage_error=str(error))
                else:
                    response.update(type="done", exit_code=exit_code, usage=usage)
                response = _executor_progress(directory, manifest, response)
                _executor_write_json(directory / "terminal.json", response)
                return response
            if state in ACTIVE_ALLOCATION_STATES:
                try:
                    response["usage"] = _slurm_usage(manifest, elapsed, cpus, tres, start, end, actual_partition)
                except ValueError:
                    pass
                else:
                    if active is not None:
                        active["usage"] = response["usage"]
            return _executor_progress(directory, manifest, active or response)
        return terminal or _executor_progress(directory, manifest, active or response)


def Slurm_Cancel(root, request, settings=None):
    directory = _executor_job_dir(root, request)
    if not (directory / "task.json").is_file():
        return _executor_unknown(directory, request)
    with _executor_lock(directory):
        receipt = _executor_receipt(directory, request, settings)
        if receipt is None:
            return _executor_unknown(directory, request)
        terminal = _executor_read_json(directory / "terminal.json", default=None)
        if terminal is not None:
            return terminal
        # A persisted receipt may outlive the cluster's numeric Job ID.
        # Confirm this exact task is still active before sending cancellation.
        try:
            active = _executor_run(settings, "squeue", "--noheader", "--states=all",
                                   f"--jobs={receipt['job_id']}", "--format=%i|%k")
        except subprocess.CalledProcessError:
            active = ""
        if f"{receipt['job_id']}|{_executor_comment(request)}" not in active.splitlines():
            return {"type": "task_status", **_executor_identity(request), **receipt, "state": "UNKNOWN"}
        _executor_run(settings, "scancel", str(receipt["job_id"]))
        return {"type": "cancel_requested", **_executor_identity(request), **receipt}


def Slurm_Resources(settings=None):
    output = _executor_run(settings, "sinfo", "--noheader", "--format=%P|%a|%D|%G")
    partitions = []
    configured = (settings or {}).get("partitions", {})
    for line in output.splitlines():
        name, state, nodes, gres = line.split("|")
        name = name.rstrip("*")
        if not configured or name in configured:
            partitions.append({"partition": name, "state": state, "nodes": int(nodes), "gres": gres})
    nodes = []
    try:
        details = _executor_run(settings, "sinfo", "--noheader", "--Node", "--format=%N|%P|%T|%c|%m|%G")
        for line in details.splitlines():
            node, partition, state, cpus, memory, gres = line.split("|")
            partition = partition.rstrip("*")
            if not configured or partition in configured:
                nodes.append({"node": node, "partition": partition, "state": state,
                              "cpus": int(cpus), "memory_mib": int(memory), "gres": gres})
    except (OSError, ValueError, subprocess.SubprocessError):
        # Older Slurm output may not expose a detailed per-node view.
        nodes = []
    return {"type": "resources", "partitions": partitions, "nodes": nodes}


def Slurm_PendingQueue(settings=None):
    output = _executor_run(settings, "squeue", "--noheader", "--me", "--states=PENDING", "--format=%i|%k|%r")
    jobs = []
    identities = set()
    for line in output.splitlines():
        fields = line.split("|", 2)
        if len(fields) != 3:
            raise ValueError("incomplete institutional Slurm queue")
        job_id, comment, reason = (field.strip() for field in fields)
        match = re.fullmatch(r"workflow=([A-Za-z0-9_.-]+) task=([A-Za-z0-9_.-]+)", comment)
        if match is None:
            continue
        workflow_id, task_id = map(_executor_path_segment, match.groups())
        if (workflow_id, task_id) in identities or not re.fullmatch(r"[1-9]\d*", job_id):
            raise ValueError("ambiguous institutional Slurm queue task")
        identities.add((workflow_id, task_id))
        jobs.append({"workflow_id": workflow_id, "task_id": task_id, "job_id": int(job_id),
                     "reason": _slurm_queue_reason(reason)})
    return {"type": "pending_queue", "jobs": jobs}


def _slurm_queue_reason(reason):
    code = reason.split(",", 1)[0]
    if not code:
        return None
    return code if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", code) else "Other"


# Executor entry points

def Executor_RunTask(manifest):
    """Executor_SharedSlurm runs the command under the institution's batch allocation."""
    task = _executor_read_json(manifest)
    job_id = os.environ["SLURM_JOB_ID"]
    result_dir = Path(task.get("output_dir", task["result_dir"]))
    environment = _executor_environment(task)
    command = list(task["command"])
    for relative_path, content in ({} if "output_dir" in task else task.get("task_inputs", {})).items():
        target = _executor_result_path(result_dir, relative_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content, ensure_ascii=False) + "\n", encoding="utf-8")
    if task.get("source") == "compute":
        python = Path(task["python_path"])
        if command[0] in ("python", "python3"):
            command[0] = str(python)
        environment["PATH"] = os.pathsep.join((str(python.parent), environment.get("PATH", os.defpath)))
        if (python.parent.parent / "pyvenv.cfg").is_file():
            environment["VIRTUAL_ENV"] = str(python.parent.parent)
    elif task.get("source") == "ci":
        venv_python, pip_lock = _executor_ci_venv(task)
        for path in (result_dir / "scratch" / "bin", result_dir / "temp", result_dir / "results"):
            path.mkdir(parents=True, exist_ok=True)
        environment.update(
            CI_LOCAL="true", CI_PIP_LOCK=str(pip_lock), CI_VENV_SCOPE="workflow",
            CI_TASK_TMP=str(result_dir / "scratch"), RUNNER_TEMP=str(result_dir / "temp"),
            CI_RESULTS_DIR=str(result_dir / "results"), COVERAGE_FILE=str(result_dir / ".coverage"),
            VIRTUAL_ENV=str(venv_python.parent.parent),
            PATH=os.pathsep.join((str(venv_python.parent), environment.get("PATH", os.defpath))),
        )
        event_file = task.get("pytest_event_file")
        if event_file is None:
            environment.pop("CI_PYTEST_EVENT_FILE", None)
            environment.pop("CI_PYTEST_EVENTS", None)
        else:
            path = _executor_result_path(result_dir, event_file)
            path.parent.mkdir(parents=True, exist_ok=True)
            environment.update(CI_PYTEST_EVENTS="1", CI_PYTEST_EVENT_FILE=str(path))
    environment.update(
        CI_WORKFLOW_ID=task["workflow_id"], CI_SLURM_JOB_ID=job_id, CI_JOB_RESULT_DIR=str(result_dir),
    )
    _executor_write_json(manifest.parent / "started.json", {"time": time.time(), "job_id": int(job_id)})
    # Run within Slurm's allocation/cgroups. Slurm itself owns cancellation
    # and timeout, and the batch process's stdout and stderr go to console.log.
    process = subprocess.run(command, cwd=task["source_dir"], env=environment, check=False)
    return process.returncode if process.returncode >= 0 else 128 - process.returncode


def Executor_ReceiveSource(root, repository, workflow_id, stream):
    _executor_path_segment(repository)
    destination = root / "source" / _executor_path_segment(workflow_id)
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with _executor_lock(root / "source-locks" / workflow_id):
        if destination.is_dir() and not destination.is_symlink():
            # The workflow ID is immutable. A lost SSH completion reply can
            # cause a repeated transfer, but never replace an existing source.
            while stream.read(65536):
                pass
            return
        with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
            unpacked = Path(staging) / "checkout"
            unpacked.mkdir(mode=0o700)
            Archive_Extract(stream, unpacked)
            while stream.read(65536):
                pass
            unpacked.rename(destination)


def Executor_SendReport(root, workflow_id, task_id, stream):
    request = {"workflow_id": workflow_id, "task_id": task_id}
    directory = _executor_job_dir(root, request)
    def _executor_report_member(member):
        parts = Path(member.name).parts
        # Match the local executor: scratch is for temporary build files.
        return None if len(parts) > 1 and parts[1] == "scratch" else member

    with _executor_lock(directory):
        terminal = _executor_read_json(directory / "terminal.json")
        result_dir = directory / "result"
        if not result_dir.is_dir() or result_dir.is_symlink():
            raise FileNotFoundError("task result is unavailable")
        with tarfile.open(fileobj=stream, mode="w|", dereference=False) as archive:
            archive.add(result_dir, arcname=str(terminal["job_id"]), filter=_executor_report_member)
            manifest = _executor_read_json(directory / "task.json")
            if "output_dir" in manifest:
                output = _executor_output_dir(root, request)
                if output.is_symlink() or not output.is_dir():
                    raise ValueError("shared task output unavailable")
                for entry in sorted(output.iterdir()):
                    if entry.name == "console.log":
                        raise ValueError("console.log is reserved for task output")
                    archive.add(entry, arcname=f'{terminal["job_id"]}/{entry.name}', filter=_executor_report_member)


def Executor_Cleanup(root, workflow_id, task_id):
    directory = _executor_job_dir(root, {"workflow_id": workflow_id, "task_id": task_id})
    if not directory.exists():
        return
    with _executor_lock(directory):
        if not ((directory / "terminal.json").is_file() or (directory / "refused.json").is_file()):
            raise ValueError("cannot clean a task without a terminal outcome")
        # Keep the small receipt for accounting and reconnects; delete data
        # only after the controller has acknowledged the report.
        result_dir = directory / "result"
        if result_dir.exists():
            shutil.rmtree(result_dir)
        manifest_path = directory / "task.json"
        if manifest_path.is_file():
            manifest = _executor_read_json(manifest_path)
            if "output_dir" in manifest:
                output = _executor_output_dir(root, {"workflow_id": workflow_id, "task_id": task_id})
                if output.exists():
                    shutil.rmtree(output)
            # Retain only the accounting/reconciliation metadata, not the
            # user's command, environment, inputs or interpreter settings.
            keys = ("workflow_id", "task_id", "resources", "gpu_model",
                    "submitted_at", "result_dir")
            _executor_write_json(manifest_path, {key: manifest[key] for key in keys})


def Executor_CleanupSource(root, workflow_id):
    workflow = _executor_path_segment(workflow_id)
    job_root = root / "jobs" / workflow
    if job_root.is_dir():
        for directory in job_root.iterdir():
            if (directory / "task.json").is_file() and not (
                (directory / "terminal.json").is_file() or (directory / "refused.json").is_file()
            ):
                raise ValueError("cannot clean source for an active or uncertain job")
    with _executor_lock(root / "source-locks" / workflow):
        outputs = root / "outputs" / workflow
        if outputs.is_dir() and not outputs.is_symlink() and not any(outputs.iterdir()):
            outputs.rmdir()
        for directory in (root / "source" / workflow, root / "envs" / workflow):
            if directory.exists():
                shutil.rmtree(directory)


def Executor_Console(root, request, settings=None):
    directory = _executor_job_dir(root, request)
    receipt = _executor_receipt(directory, request, settings)
    if receipt is None:
        return _executor_unknown(directory, request)
    offset = request.get("offset", 0)
    if type(offset) is not int or offset < 0:
        raise ValueError("invalid console offset")
    path = directory / "result" / "console.log"
    data = b""
    end_offset = offset
    if path.is_file() and not path.is_symlink():
        with path.open("rb") as stream:
            end_offset = os.fstat(stream.fileno()).st_size
            stream.seek(offset)
            data = stream.read(48 * 1024)
    return {"type": "console", **_executor_identity(request), **receipt,
            "offset": offset, "data": base64.b64encode(data).decode("ascii"),
            "end_offset": end_offset}


def Executor_RPC(root, request, settings=None):
    handlers = {"task": Slurm_Submit, "query_task": Slurm_Query,
                "cancel_task": Slurm_Cancel, "console": Executor_Console}
    try:
        if request["type"] == "resources":
            return Slurm_Resources(settings)
        if request["type"] == "pending_queue":
            return Slurm_PendingQueue(settings)
        return handlers[request["type"]](root, request, settings)
    except (KeyError, ValueError, TypeError, OSError, subprocess.SubprocessError) as error:
        if isinstance(request, dict) and request.get("type") == "task":
            # Validation failures before recording an intent prove that
            # nothing was submitted. Existing intents are never guessed at.
            try:
                directory = _executor_job_dir(root, request)
            except (KeyError, ValueError, TypeError):
                pass
            else:
                with _executor_lock(directory):
                    if not (directory / "task.json").is_file():
                        _executor_write_json(directory / "refused.json", {"error": str(error)})
                        return {**_executor_unknown(directory, request), "accepted": False}
        return {"type": "error", "error": str(error)}


def Executor_Serve(root, name, settings=None):
    print(json.dumps({"type": "ready", "executor_name": name}), flush=True)
    for line in sys.stdin:
        try:
            response = Executor_RPC(root, json.loads(line), settings)
        except (ValueError, TypeError) as error:
            response = {"type": "error", "error": str(error)}
        print(json.dumps(response, ensure_ascii=False), flush=True)


# Private helpers

def _executor_identity(request):
    return {key: request[key] for key in ("workflow_id", "task_id")}


def _executor_path_segment(value):
    if not isinstance(value, str) or value in (".", "..") or not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
        raise ValueError("invalid workflow or task identifier")
    return value


def _executor_job_dir(root, request):
    return root / "jobs" / _executor_path_segment(request["workflow_id"]) / _executor_path_segment(request["task_id"])


def _executor_output_dir(root, request):
    return root / "outputs" / _executor_path_segment(request["workflow_id"]) / _executor_path_segment(request["task_id"])


def _executor_result_path(root, relative):
    path = (root / relative).resolve()
    if Path(relative).is_absolute() or path == root.resolve() or not path.is_relative_to(root.resolve()):
        raise ValueError("task path must be inside the result directory")
    return path


@contextmanager
def _executor_lock(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / ".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


_MISSING = object()


def _executor_read_json(path, default=_MISSING):
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        if default is not _MISSING:
            return default
        raise
    return json.loads(text)


def _executor_write_json(path, data):
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def _executor_comment(request):
    return f"workflow={request['workflow_id']} task={request['task_id']}"


def _executor_job_name(request):
    return f"{request['workflow_id']}-{request['task_id']}"


def _executor_unknown(directory, request):
    refusal = _executor_read_json(directory / "refused.json", default=None)
    known = refusal is not None or not (directory / "task.json").is_file()
    return {"type": "task_status", **_executor_identity(request), "job_id": None,
            "state": "NOT_SUBMITTED" if known else "UNKNOWN", "submission_known": known,
            "submission_refused": refusal is not None,
            **(refusal or {})}


def _executor_receipt(directory, request, settings):
    receipt = _executor_read_json(directory / "job.json", default=None)
    if receipt is None and (directory / "task.json").is_file() and not (directory / "refused.json").is_file():
        receipt = _slurm_find_job(directory, request, settings)
        if receipt is not None:
            _executor_write_json(directory / "job.json", receipt)
    if receipt is not None and "job_id" in request and request["job_id"] != receipt["job_id"]:
        raise ValueError("Job ID does not match the submitted task")
    return receipt


def _slurm_find_job(directory, request, settings):
    """Recover only a positive exact comment match for a durable intent."""
    wanted = _executor_comment(request)
    job_name = _executor_job_name(request)
    manifest = _executor_read_json(directory / "task.json")
    since = (datetime.fromisoformat(manifest["submitted_at"]) - timedelta(days=1)).date().isoformat()
    candidates = {}
    for args in (
        ("squeue", "--noheader", "--states=all", f"--name={job_name}", "--format=%i|%k"),
        ("sacct", "--noheader", "--parsable2", "--allocations", f"--starttime={since}",
         f"--name={job_name}", "--format=JobIDRaw,Comment%4096,Cluster,JobName%4096"),
    ):
        try:
            rows = _executor_run(settings, *args)
        except (OSError, subprocess.SubprocessError):
            continue
        for line in rows.splitlines():
            fields = [value.strip() for value in line.split("|")]
            # Historic comments are optional site accounting data. The
            # unique generated JobName can recover a short completed job
            # when the comment was not stored.
            exact = len(fields) >= 2 and (fields[1] == wanted or
                                         not fields[1] and len(fields) >= 4 and fields[3] == job_name)
            if exact and re.fullmatch(r"[1-9]\d*", fields[0]):
                number = int(fields[0])
                cluster = fields[2] if len(fields) > 2 else None
                candidates[number] = cluster or candidates.get(number)
    if len(candidates) != 1:
        return None
    number, cluster = next(iter(candidates.items()))
    return {"job_id": number, "cluster": cluster}


def _slurm_submission_refusal(error):
    if not isinstance(error.stderr, str):
        return None
    prefix = "Batch job submission failed: "
    denials = (
        "Invalid account or account/partition combination",
        "Invalid partition name", "Invalid qos specification",
        "Requested node configuration is not available",
        "Invalid generic resource", "Invalid time limit",
        "Job violates accounting/QOS policy",
    )
    for line in error.stderr.splitlines():
        if prefix in line:
            reason = line.split(prefix, 1)[1]
            if reason.startswith(denials):
                return reason
    return None


def _slurm_memory_mib(value):
    match = re.fullmatch(r"(\d+(?:\.\d+)?)([KMGTP]?)", value, re.I)
    if match is None:
        raise ValueError("accounting memory is unavailable")
    number, unit = match.groups()
    size = Decimal(number) * Decimal(1024) ** ("KMGTP".index(unit.upper() or "M") - 1)
    return int(size.to_integral_value(rounding=ROUND_CEILING))


def _slurm_timestamp(value):
    # sacct's standard timestamps are in the site's local timezone, which
    # need not match the central controller's timezone.
    try:
        return datetime.fromisoformat(value).astimezone().isoformat()
    except (TypeError, ValueError):
        return None


def _slurm_usage(manifest, elapsed, cpus, alloc_tres, start, end, actual_partition):
    if not elapsed.isdecimal() or not cpus.isdecimal():
        raise ValueError("accounting duration or CPU count is unavailable")
    seconds, cpu_count = int(elapsed), int(cpus)
    tres = dict(item.split("=", 1) for item in alloc_tres.split(",") if "=" in item)
    if seconds == 0 and cpu_count == 0 and start in {"", "Unknown", "None", "N/A"}:
        # A queued job cancelled before any allocation has no usage.
        return {"elapsed_seconds": 0, "cpus": 0, "memory_mib": 0, "gpus": {},
                "alloc_tres": alloc_tres, "started_at": None, "ended_at": _slurm_timestamp(end)}
    if not tres or "mem" not in tres:
        raise ValueError("actual resource accounting has not arrived")
    gpu_entries = {key.removeprefix("gres/gpu:"): int(value) for key, value in tres.items()
                   if key.startswith("gres/gpu:") and value.isdecimal()}
    gpu_count = int(tres["gres/gpu"]) if "gres/gpu" in tres else sum(gpu_entries.values())
    model = manifest.get("gpu_model")
    gres_type = manifest.get("gpu_gres_type")
    if gres_type and (gpu_count != manifest["resources"]["gpus"] or gpu_entries != {gres_type: gpu_count}):
        raise ValueError("actual GPU allocation differs from the authorized request")
    expected_partition = manifest["resources"].get("partition")
    if actual_partition and expected_partition and actual_partition != expected_partition:
        raise ValueError("actual partition differs from the assigned partition")
    if gpu_count:
        if model is not None:
            gpus = {model: gpu_count}
        elif gpu_entries and sum(gpu_entries.values()) == gpu_count:
            gpus = gpu_entries
        else:
            raise ValueError("actual GPU model is unavailable")
    else:
        gpus = {}
    if manifest["resources"]["gpus"] and not gpu_count:
        raise ValueError("GPU allocation accounting has not arrived")
    return {"elapsed_seconds": seconds, "cpus": cpu_count, "memory_mib": _slurm_memory_mib(tres["mem"]),
            "gpus": gpus, "alloc_tres": alloc_tres,
            "started_at": _slurm_timestamp(start), "ended_at": _slurm_timestamp(end)}


def _executor_progress(directory, manifest, response):
    console = directory / "result" / "console.log"
    try:
        if console.is_file() and not console.is_symlink():
            response["console_size"] = console.stat().st_size
        started = _executor_read_json(directory / "started.json", default=None)
        if started is not None:
            usage = response.get("usage") or {}
            elapsed = usage.get("elapsed_seconds", max(0.0, time.time() - started["time"]))
            progress = PytestProgress()
            if manifest.get("source") == "ci" and manifest.get("pytest_event_file"):
                event_file = _executor_result_path(Path(manifest["result_dir"]), manifest["pytest_event_file"])
                read_job_pytest_events(event_file, 0, progress)
            response["progress"] = progress.summary(elapsed)
    except (OSError, ValueError, TypeError, KeyError):
        # Progress is advisory and cannot prevent a terminal accounting read.
        pass
    return response


def _executor_environment(task):
    environment = os.environ.copy()
    if task.get("source") == "compute":
        environment = {key: value for key, value in environment.items()
                       if not key.startswith(("CI_", "GITHUB_", "COMPUTE_SUBMITTER_"))
                       and key not in ("VIRTUAL_ENV", "COVERAGE_FILE")}
    protected = {"CUDA_VISIBLE_DEVICES", "CUDA_DEVICE_ORDER", "ROCR_VISIBLE_DEVICES",
                 "GPU_DEVICE_ORDINAL", "NVIDIA_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES"}
    environment.update({key: value for key, value in task["env"].items()
                        if not key.startswith("SLURM_") and key not in protected})
    if task.get("resources", {}).get("gpus") == 0:
        environment["CUDA_VISIBLE_DEVICES"] = ""
    return environment


def _executor_ci_venv(task):
    directory = Path(task["workflow_env_dir"])
    venv = directory / ".venv"
    python = venv / "bin" / "python"
    ready = directory / ".venv-ready"
    pip_lock = directory / "pip.lock"
    with _executor_lock(directory):
        if not ready.is_file():
            if venv.exists():
                shutil.rmtree(venv)
            subprocess.run([task["base_python_path"], "-m", "venv", str(venv)], check=True)
            if not python.is_file() or not os.access(python, os.X_OK) or not (venv / "pyvenv.cfg").is_file():
                raise RuntimeError("Workflow virtual environment was not created")
            pip_lock.touch()
            ready.touch()
        elif (not python.is_file() or not os.access(python, os.X_OK)
              or not (venv / "pyvenv.cfg").is_file() or not pip_lock.is_file()):
            raise RuntimeError("Workflow virtual environment is incomplete")
    return python, pip_lock


def _slurm_compute_account(settings, request):
    user = _executor_path_segment(request.get("compute_user"))
    account = settings.get("compute_accounts", {}).get(user)
    if not account:
        raise ValueError("institutional Slurm GPU quota account is unavailable")
    resources = request["resources"]
    partitions = settings.get("partitions", {})
    selected = partitions[resources["partition"]]
    model = selected["gpu_model"].casefold()
    gres_type = (selected.get("gres_type") or settings.get("gpu_type") or "").casefold()
    if not gres_type:
        raise ValueError("institutional GPU partition requires a typed Slurm GRES")
    policy = resources.get("_gpu_quota")
    if (not isinstance(policy, dict) or type(policy.get("total")) is not int
            or not isinstance(policy.get("models"), dict)):
        raise ValueError("institutional GPU permission is unavailable")
    limits = {key.casefold(): value for key, value in policy["models"].items()}
    if (type(limits.get(model)) is not int or not 0 < resources["gpus"] <= limits[model]
            or resources["gpus"] > policy["total"]):
        raise ValueError("institutional GPU request exceeds permission limit")
    model_by_gres = {}
    gres_limits = {}
    for partition in partitions.values():
        name = partition.get("gpu_model")
        gres = partition.get("gres_type") or settings.get("gpu_type")
        if not name or not gres:
            continue
        name, gres = name.casefold(), _executor_path_segment(gres).casefold()
        if model_by_gres.setdefault(gres, name) != name:
            raise ValueError("institutional GPU models must use distinct Slurm GRES types")
        if name in limits:
            gres_limits[gres] = limits[name]
    if sum(name == model for name in model_by_gres.values()) != 1:
        raise ValueError("institutional GPU model must use a single Slurm GRES type")
    try:
        cluster = Quota_VerifyConfig(_executor_run(settings, *Quota_ConfigArgs()), models=gres_limits)
        association = _executor_run(settings, *Quota_AssociationArgs(account, cluster))
    except (OSError, subprocess.SubprocessError):
        raise ValueError("institutional Slurm GPU quota is unavailable") from None
    Quota_VerifyAssociation(association, account, policy["total"], gres_limits)
    return account, gres_type


def _slurm_resource_args(resources, settings=None):
    cpus, gpus, minutes = (resources[key] for key in ("cpus", "gpus", "minutes"))
    if any(type(n) is not int for n in (cpus, gpus, minutes)) or cpus < 1 or gpus < 0 or minutes < 1:
        raise ValueError("invalid CPU, GPU or time request")
    memory = resources["memory"]
    if not isinstance(memory, str) or not re.fullmatch(r"[1-9]\d*[KMGTP]?", memory, re.I):
        raise ValueError("invalid memory request")
    args = ["--nodes=1", "--ntasks=1", f"--cpus-per-task={cpus}",
            f"--mem={memory}", f"--time={minutes}"]
    settings = settings or {}
    partition = resources.get("partition")
    configured = settings.get("partitions", {})
    if configured and partition not in configured:
        raise ValueError("partition is not configured for this executor")
    if configured:
        model = configured[partition].get("gpu_model")
        requested_model = resources.get("gpu_type") or resources.get("gpu_group")
        if bool(gpus) != bool(model) or requested_model and requested_model.casefold() != (model or "").casefold():
            raise ValueError("GPU request does not match the configured partition")
    if partition:
        args.append(f"--partition={partition}")
    for key in ("account", "qos"):
        if settings.get(key):
            args.append(f"--{key}={settings[key]}")
    if resources.get("exclusive"):
        raise ValueError("native executor does not allow unaccounted exclusive allocations")
    if gpus:
        partition_config = configured.get(partition, {})
        gres_type = partition_config.get("gres_type") or settings.get("gpu_type")
        if not configured and not gres_type:
            gres_type = resources.get("gpu_type") or resources.get("gpu_group")
        count = f"{gres_type}:{gpus}" if gres_type else str(gpus)
        if settings.get("gpu_request", "gpus") == "gres":
            args.append(f"--gres=gpu:{count}")
        else:
            args.append(f"--gpus={count}")
    return args


def _executor_run(settings, *args):
    return _slurm_run(*args, settings=settings) if settings else _slurm_run(*args)


def _slurm_run(*args, settings=None):
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("SBATCH_", "SQUEUE_", "SACCT_"))}
    environment.update(LC_ALL="C", SLURM_TIME_FORMAT="standard")
    binaries = (settings or {}).get("slurm_bin_dir")
    if binaries:
        args = (str(Path(binaries) / args[0]), *args[1:])
    return subprocess.run(args, env=environment, check=True, capture_output=True,
                          text=True, timeout=30).stdout.strip()


def _executor_config(path):
    with path.open("rb") as stream:
        settings = tomllib.load(stream)
    root = Path(settings.get("executor_root", settings.get("root", ""))).expanduser()
    name = settings.get("pool", settings.get("name"))
    _executor_path_segment(name)
    if not root.is_absolute() or not Path(settings["base_python_path"]).is_absolute():
        raise ValueError("executor root and base Python path must be absolute")
    if settings.get("slurm_bin_dir") and not Path(settings["slurm_bin_dir"]).is_absolute():
        raise ValueError("Slurm command directory must be absolute")
    if settings.get("gpu_request", "gpus") not in ("gpus", "gres"):
        raise ValueError("invalid GPU request style")
    accounts = settings.get("compute_accounts", {})
    if not isinstance(accounts, dict):
        raise ValueError("invalid institutional compute accounts")
    for user, account in accounts.items():
        _executor_path_segment(user)
        _executor_path_segment(account)
    names = {account.casefold() for account in accounts.values()}
    if len(names) != len(accounts) or settings.get("account", "").casefold() in names:
        raise ValueError("institutional compute accounts must be dedicated to one user")
    return root.resolve(), name, settings


def _executor_main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="mode", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--root", type=Path)
    serve.add_argument("--name")
    rpc = commands.add_parser("rpc")
    rpc.add_argument("--root", type=Path)
    receive = commands.add_parser("receive-source")
    receive.add_argument("repository")
    receive.add_argument("workflow_id")
    report = commands.add_parser("send-report")
    report.add_argument("workflow_id")
    report.add_argument("task_id")
    cleanup = commands.add_parser("cleanup")
    cleanup.add_argument("workflow_id")
    cleanup.add_argument("task_id")
    cleanup_source = commands.add_parser("cleanup-source")
    cleanup_source.add_argument("workflow_id")
    outcome = commands.add_parser("task-outcome")
    outcome.add_argument("workflow_id")
    outcome.add_argument("task_id")
    outcome.add_argument("job_id", type=int)
    worker = commands.add_parser("run-task")
    worker.add_argument("manifest", type=Path)
    args = parser.parse_args()
    try:
        if args.mode == "run-task":
            return Executor_RunTask(args.manifest)
        if args.config:
            root, name, settings = _executor_config(args.config)
        else:
            if not getattr(args, "root", None):
                parser.error("--config is required (or --root for an example rpc/serve)")
            root = args.root.expanduser().resolve()
            name = getattr(args, "name", None) or "slurm"
            settings = None
        if args.mode == "serve":
            Executor_Serve(root, name, settings)
        elif args.mode == "rpc":
            print(json.dumps(Executor_RPC(root, json.load(sys.stdin), settings), ensure_ascii=False), flush=True)
        elif args.mode == "receive-source":
            Executor_ReceiveSource(root, args.repository, args.workflow_id, sys.stdin.buffer)
        elif args.mode == "send-report":
            Executor_SendReport(root, args.workflow_id, args.task_id, sys.stdout.buffer)
        elif args.mode == "cleanup":
            Executor_Cleanup(root, args.workflow_id, args.task_id)
        elif args.mode == "cleanup-source":
            Executor_CleanupSource(root, args.workflow_id)
        elif args.mode == "task-outcome":
            response = Slurm_Query(root, {"workflow_id": args.workflow_id, "task_id": args.task_id,
                                          "job_id": args.job_id}, settings)
            print(json.dumps(response, ensure_ascii=False))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError, tarfile.TarError) as error:
        print(f"Executor: {error}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_executor_main())
