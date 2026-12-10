#!/usr/bin/env python3
"""Run one assigned CI job; exchange a job description and JSON events with executor.py."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack
from pathlib import Path

from ci_pytest_progress import PytestProgress, read_job_pytest_events


PROGRESS_INTERVAL = 5


class ScopeCleanupError(RuntimeError):
    """The executor must not release an exclusive allocation without confirmation."""


class ComputeCancelled(Exception):
    """The worker prevented launch or stopped the live command."""


class ComputeTimedOut(Exception):
    """The controller-assigned execution deadline expired."""


def read_job_spec_from_parent():
    return json.load(sys.stdin)


def write_job_test_inputs(job_result_dir, task_inputs):
    root = job_result_dir.resolve()
    for relative_path, content in task_inputs.items():
        destination = (root / relative_path).resolve()
        if not destination.is_relative_to(root) or destination == root or Path(relative_path).is_absolute():
            raise ValueError(f"Invalid job input path: {relative_path}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(content, ensure_ascii=False) + "\n", encoding="utf-8")


def build_job_environment(job_spec):
    job_result_dir = Path(job_spec["job_result_dir"])
    shared_venv_python = Path(job_spec["shared_venv_python"])
    # A legacy executor does not advertise workflow isolation. Never let a
    # task claim that isolation by overriding its own environment variables.
    venv_scope = job_spec.get("venv_scope", "repository")
    if venv_scope not in ("workflow", "repository"):
        raise ValueError(f"Unknown virtual environment scope: {venv_scope}")
    job_scratch = job_result_dir / "scratch"
    runner_temp = job_result_dir / "temp"
    results_dir = job_result_dir / "results"
    for directory in (job_scratch / "bin", runner_temp, results_dir):
        directory.mkdir(parents=True, exist_ok=True)
    environment = os.environ.copy()
    environment.update({key: str(value) for key, value in job_spec["task_environment"].items()})
    environment.update(
        CI_LOCAL="true",
        CI_PIP_LOCK=job_spec["pip_lock_path"],
        CI_VENV_SCOPE=venv_scope,
        CI_WORKFLOW_ID=job_spec["workflow_id"],
        CI_SLURM_JOB_ID=str(job_spec["slurm_job_id"]),
        CI_TASK_TMP=str(job_scratch),
        CI_JOB_RESULT_DIR=str(job_result_dir),
        RUNNER_TEMP=str(runner_temp),
        CI_RESULTS_DIR=str(results_dir),
        COVERAGE_FILE=str(job_result_dir / ".coverage"),
        VIRTUAL_ENV=str(shared_venv_python.parent.parent),
        PATH=os.pathsep.join((str(shared_venv_python.parent), environment.get("PATH", os.defpath))),
        CUDA_DEVICE_ORDER="PCI_BUS_ID",
        CUDA_VISIBLE_DEVICES=",".join(map(str, job_spec["local_job_resources"]["cuda_device_ids"])),
    )
    event_file = job_spec.get("pytest_event_file", "results/pytest-events.jsonl")
    if event_file is None:
        environment.pop("CI_PYTEST_EVENT_FILE", None)
        environment.pop("CI_PYTEST_EVENTS", None)
    else:
        path = (job_result_dir / event_file).resolve()
        if not path.is_relative_to(job_result_dir.resolve()) or path == job_result_dir.resolve():
            raise ValueError("pytest event path is outside the job result directory")
        path.parent.mkdir(parents=True, exist_ok=True)
        environment.update(CI_PYTEST_EVENTS="1", CI_PYTEST_EVENT_FILE=str(path))
    return environment


def build_compute_environment(job_spec):
    python = Path(job_spec["python_path"])
    environment = {k: v for k, v in os.environ.items()
                   if not k.startswith(("CI_", "GITHUB_", "COMPUTE_SUBMITTER_"))
                   and k not in {"VIRTUAL_ENV", "COVERAGE_FILE"}}
    environment.update(job_spec["task_environment"])
    environment.update(
        PATH=os.pathsep.join((str(python.parent), environment.get("PATH", os.defpath))),
        CI_JOB_RESULT_DIR=job_spec["job_result_dir"],
        CUDA_DEVICE_ORDER="PCI_BUS_ID",
        CUDA_VISIBLE_DEVICES=",".join(map(str, job_spec["local_job_resources"]["cuda_device_ids"])),
    )
    if (python.parent.parent / "pyvenv.cfg").is_file():
        environment["VIRTUAL_ENV"] = str(python.parent.parent)
    return environment


def launch_compute_command(directory):
    # This helper runs inside the assigned scope and CPU set. Only the actual
    # task inherits its supplied environment. Popen confirms exec succeeded.
    payload = json.loads((directory / "command.json").read_text(encoding="utf-8"))
    stop = directory / "stop-request"
    if stop.exists():
        (directory / "stopping").touch()
        return 143
    deadline = payload.get("deadline_monotonic")
    if deadline is not None and time.monotonic() >= deadline:
        (directory / "timed-out").touch()
        return 124
    with subprocess.Popen(payload["command"], env=payload["environment"]) as process:
        (directory / "started").touch(exist_ok=False)
        while True:
            try:
                return normalize_exit_code(process.wait(timeout=0.05))
            except subprocess.TimeoutExpired:
                if stop.exists() and process.poll() is None:
                    # Signal the actual command before asking the outer worker
                    # to stop the whole scope. Popen rechecks for a natural exit.
                    process.terminate()
                    if process.returncode is not None:
                        return normalize_exit_code(process.returncode)
                    (directory / "stopping").touch()
                    # Keep the launcher and its process group owned until the
                    # outer worker stops the scope, including surviving children.
                    while True:
                        signal.pause()


def monotonic_deadline(epoch, local_deadline=None):
    """Convert the authority's wall-clock deadline once; never extend it locally."""
    if type(epoch) not in (int, float) or not 0 < epoch < float("inf"):
        raise ValueError("Task requires a finite positive deadline_epoch")
    deadline = time.monotonic() + max(0.0, epoch - time.time())
    if local_deadline is not None:
        if type(local_deadline) not in (int, float) or not 0 <= local_deadline < float("inf"):
            raise ValueError("Invalid local monotonic deadline")
        deadline = min(deadline, local_deadline)
    return deadline


def monitor_compute_process(process, scope_name, directory, cancelled, deadline, forced_timeout=None):
    marker = directory / "started"
    reported = False
    cancel_first = False
    while True:
        finished = process.poll() is not None
        if not reported and marker.exists():
            print(json.dumps({"type": "started"}), flush=True)
            reported = True
        if (directory / "timed-out").exists():
            stop_job_test_process(process, scope_name, strict=True)
            confirm_scope_stopped(scope_name)
            raise ComputeTimedOut
        if (directory / "stopping").exists():
            stop_job_test_process(process, scope_name, strict=True)
            confirm_scope_stopped(scope_name)
            raise ComputeCancelled
        if finished:
            break
        timed_out = ((deadline is not None and time.monotonic() >= deadline)
                     or (forced_timeout is not None and forced_timeout.is_set()))
        if cancelled.is_set() and not timed_out:
            cancel_first = True
            (directory / "stop-request").touch()
        if timed_out:
            stop_job_test_process(process, scope_name, strict=True)
            confirm_scope_stopped(scope_name)
            if cancel_first:
                raise ComputeCancelled
            raise ComputeTimedOut
        time.sleep(0.05)
    if not reported:
        raise RuntimeError(f"compute command did not start (launcher exit {process.returncode})")
    return normalize_exit_code(process.returncode)


def job_scope_name(slurm_job_id, worker_pid):
    return f"ci-job-{int(slurm_job_id)}-{worker_pid}.scope"


def build_resource_limited_command(job_spec, scope_name):
    resources = job_spec["local_job_resources"]
    cpu_ids = resources["os_cpu_ids"]
    if not cpu_ids or resources["memory_limit"] <= 0:
        raise ValueError("A job must have allocated CPU IDs and a positive memory limit")
    return [
        "systemd-run", "--user", "--scope", "--quiet", f"--unit={scope_name}",
        "-p", f"MemoryMax={resources['memory_limit']}M",
        "taskset", "-c", ",".join(map(str, cpu_ids)), *job_spec["task_command"],
    ]


def start_job_test_process(job_spec, command, environment, console_log):
    return subprocess.Popen(
        command,
        cwd=job_spec["repository_source_dir"],
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=console_log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )


def stop_job_test_process(process, scope_name, *, exclusive=False, strict=False):
    # The real test descendants run inside this user scope, not just in the
    # worker's process. Stop both the scope and the launching process group.
    bounded = exclusive or strict
    try:
        subprocess.run(["systemctl", "--user", "stop", scope_name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, check=False, timeout=10)
    except subprocess.TimeoutExpired:
        kill_kwargs = {"timeout": 5} if bounded else {}
        subprocess.run(["systemctl", "--user", "kill", "--signal=KILL", scope_name],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, **kill_kwargs)
    if bounded and process.poll() is not None:
        # The scope stop already reaped the launcher. Do not signal a now
        # unowned process-group number; the scope is verified separately.
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if bounded:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired as error:
                raise ScopeCleanupError(f"Launcher for {scope_name} did not stop") from error
        else:
            process.wait()


def confirm_scope_stopped(scope_name):
    """Stop an exclusive unit, including background descendants, and verify it is dead.

    An already exited/garbage-collected unit is fine, but an inaccessible user
    systemd instance (or any other ambiguous state) is not proof of cleanup.
    """
    try:
        stop = ["systemctl", "--user", "stop", scope_name]
        try:
            subprocess.run(stop, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=10)
        except subprocess.TimeoutExpired:
            subprocess.run(["systemctl", "--user", "kill", "--signal=KILL", scope_name],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=5)
            subprocess.run(stop, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=5)
        result = subprocess.run(["systemctl", "--user", "show", scope_name,
                                 "--property=LoadState", "--property=ActiveState", "--property=SubState"],
                                capture_output=True, check=False, text=True, timeout=5)
        properties = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
        if properties.get("ActiveState") == "inactive" and properties.get("SubState") == "dead" and (
            result.returncode == 0 and properties.get("LoadState") == "loaded"
            or properties.get("LoadState") == "not-found"
        ):
            return
    except (OSError, subprocess.SubprocessError) as error:
        raise ScopeCleanupError(f"Could not confirm stopped scope {scope_name}: {error}") from error
    raise ScopeCleanupError(f"Could not confirm stopped scope {scope_name}: {result.stdout.strip()}")


def send_job_progress_to_parent(progress):
    print(json.dumps({"type": "progress", "progress": progress}, ensure_ascii=False), flush=True)


def send_job_done_to_parent(exit_code, failure_kind=None, *, cancelled=False):
    message = {"type": "done", "exit_code": exit_code}
    if cancelled:
        message["cancelled"] = True
    if failure_kind:
        message["failure_kind"] = failure_kind
    print(json.dumps(message), flush=True)


def normalize_exit_code(exit_code):
    return 128 - exit_code if exit_code < 0 else exit_code


def monitor_job_test_process(process, scope_name, event_file, cancelled, deadline_epoch=None):
    progress = PytestProgress() if event_file is not None else None
    offset = 0
    started = time.monotonic()
    next_report = started + PROGRESS_INTERVAL
    timed_out = False
    if progress is not None:
        send_job_progress_to_parent(progress.summary(0.0))
    else:
        print(json.dumps({"type": "started"}), flush=True)
    while process.poll() is None:
        if cancelled.is_set():
            stop_job_test_process(process, scope_name, exclusive=deadline_epoch is not None)
            break
        if deadline_epoch is not None and time.time() >= deadline_epoch:
            timed_out = True
            stop_job_test_process(process, scope_name, exclusive=True)
            break
        now = time.monotonic()
        if now >= next_report:
            if progress is not None:
                offset = read_job_pytest_events(event_file, offset, progress)
                send_job_progress_to_parent(progress.summary(now - started))
            next_report = now + PROGRESS_INTERVAL
        cancelled.wait(min(0.2, max(0, next_report - now)))
    if progress is not None:
        read_job_pytest_events(event_file, offset, progress)
        send_job_progress_to_parent(progress.summary(time.monotonic() - started))
    return 143 if cancelled.is_set() else 124 if timed_out else normalize_exit_code(process.wait())


def run_job_worker(job_spec, cancelled, forced_timeout=None):
    compute = job_spec.get("source") == "compute"
    exclusive = job_spec.get("exclusive", False)
    epoch = job_spec.get("deadline_epoch") if compute or exclusive else None
    if compute:
        deadline = monotonic_deadline(epoch, job_spec.get("deadline_monotonic"))
    else:
        deadline = epoch
        if exclusive and (type(deadline) not in (int, float) or not 0 < deadline < float("inf")):
            raise ValueError("Exclusive job requires a finite positive deadline_epoch")
    result_dir = Path(job_spec["job_result_dir"])
    result_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        console_log = stack.enter_context((result_dir / "console.log").open("a", encoding="utf-8"))
        try:
            write_job_test_inputs(result_dir, job_spec["task_inputs"])
            launch_dir = None
            if compute:
                launch_dir = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                argv = list(job_spec["task_command"])
                if argv[0] in ("python", "python3"):
                    argv[0] = job_spec["python_path"]
                (launch_dir / "command.json").write_text(json.dumps({
                    "command": argv, "environment": build_compute_environment(job_spec),
                    "deadline_monotonic": deadline,
                }), encoding="utf-8")
                job_spec = {**job_spec, "task_command": [
                    sys.executable, "-Es", str(Path(__file__).resolve()), "--launch-compute", str(launch_dir),
                ]}
                environment = os.environ.copy()
            else:
                environment = build_job_environment(job_spec)
            scope_name = job_scope_name(job_spec["slurm_job_id"], os.getpid())
            command = build_resource_limited_command(job_spec, scope_name)
            if cancelled.is_set():
                if launch_dir is not None:
                    raise ComputeCancelled
                return 143
            if ((deadline is not None and (time.monotonic() if compute else time.time()) >= deadline)
                    or (compute and forced_timeout is not None and forced_timeout.is_set())):
                if launch_dir is not None:
                    raise ComputeTimedOut
                return 124
            process = start_job_test_process(job_spec, command, environment, console_log)
            try:
                if launch_dir is not None:
                    return monitor_compute_process(process, scope_name, launch_dir, cancelled, deadline, forced_timeout)
                event_file = environment.get("CI_PYTEST_EVENT_FILE")
                return monitor_job_test_process(process, scope_name, Path(event_file) if event_file else None,
                                                cancelled, deadline)
            finally:
                try:
                    if process.poll() is None:
                        stop_job_test_process(process, scope_name, exclusive=exclusive, strict=compute)
                except Exception as error:
                    if exclusive or compute:
                        raise ScopeCleanupError(f"Could not stop launcher for {scope_name}: {error}") from error
                    raise
                finally:
                    if exclusive or compute:
                        confirm_scope_stopped(scope_name)
        except (ComputeCancelled, ComputeTimedOut):
            raise
        except Exception as error:
            print(f"Job worker: {error}", file=console_log, flush=True)
            raise


def main():
    cancelled = threading.Event()
    forced_timeout = threading.Event()

    def cancel(_signum, _frame):
        cancelled.set()

    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGINT, cancel)
    signal.signal(signal.SIGUSR1, lambda *_: forced_timeout.set())
    failure_kind = None
    stopped = False
    try:
        spec = read_job_spec_from_parent()
        if spec.get("source") == "compute":
            print(json.dumps({"type": "worker_ready"}), flush=True)
        exit_code = run_job_worker(spec, cancelled, forced_timeout)
    except ComputeCancelled:
        exit_code, stopped = 143, True
    except ComputeTimedOut:
        exit_code, failure_kind = 124, "timeout"
    except ScopeCleanupError as error:
        # The executor will retry and independently confirm the scope state.
        # No completion event may claim safe release when systemd is uncertain.
        print(f"Job worker: {error}", file=sys.stderr)
        return 1
    except Exception as error:
        print(f"Job worker: {error}", file=sys.stderr)
        exit_code = 1
        failure_kind = "infrastructure"
    send_job_done_to_parent(exit_code, failure_kind, cancelled=stopped)
    return exit_code


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--launch-compute":
        sys.exit(launch_compute_command(Path(sys.argv[2])))
    sys.exit(main())
