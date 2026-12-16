#!/usr/bin/env python3
"""Run one assigned CI job; exchange a job description and JSON events with executor.py."""

import json
import os
import pwd
import selectors
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlsplit

from compute_launcher import Compute_Command, Launcher_Command, Launcher_Request
from ci_pytest_progress import PytestProgress, read_job_pytest_events
from shared_direct import SharedDirect_MemoryLimited


PROGRESS_INTERVAL = 5
CI_PYPI_CONFIG = Path(__file__).with_name("ci-pypi.toml")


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


def apply_ci_pypi_defaults(environment):
    try:
        with CI_PYPI_CONFIG.open("rb") as stream:
            config = tomllib.load(stream)
    except FileNotFoundError:
        return

    index = config["index_url"]
    url = urlsplit(index)
    if url.scheme != "https" or not url.hostname or url.username is not None or url.query or url.fragment:
        raise ValueError("ci-pypi.toml requires an HTTPS index URL without credentials, query or fragment")
    ca_bundle = Path(config["ca_bundle"])
    reader_netrc = Path(config["netrc"])
    if not ca_bundle.is_absolute() or not reader_netrc.is_absolute():
        raise ValueError("ci-pypi.toml requires absolute CA bundle and netrc paths")
    environment.setdefault("PIP_INDEX_URL", index)
    if "UV_INDEX_URL" not in environment:
        environment.setdefault("UV_DEFAULT_INDEX", environment["PIP_INDEX_URL"])
    environment.setdefault("PIP_CERT", str(ca_bundle))
    environment.setdefault("SSL_CERT_FILE", str(ca_bundle))
    environment.setdefault("NETRC", str(reader_netrc))


def build_job_environment(job_spec):
    job_result_dir = Path(job_spec["job_result_dir"])
    isolated = job_spec.get("gpu_isolation", False)
    if isolated:
        job_result_dir /= "output"
    shared_venv_python = Path(job_spec["shared_venv_python"])
    # A legacy executor does not advertise workflow isolation. Never let a
    # task claim that isolation by overriding its own environment variables.
    venv_scope = job_spec.get("venv_scope", "repository")
    if venv_scope not in ("workflow", "repository"):
        raise ValueError(f"Unknown virtual environment scope: {venv_scope}")
    job_scratch = job_result_dir / "scratch"
    runner_temp = job_result_dir / "temp"
    results_dir = job_result_dir / "results"
    if isolated:
        # Only the unprivileged child creates files in the task's writable tree.
        environment = {"LANG": "C.UTF-8", "PATH": "/usr/local/bin:/usr/bin:/bin"}
    else:
        for directory in (job_scratch / "bin", runner_temp, results_dir):
            directory.mkdir(parents=True, exist_ok=True)
        environment = os.environ.copy()
    environment.update({key: str(value) for key, value in job_spec["task_environment"].items()})
    if isolated and job_spec.get("source") != "compute":
        apply_ci_pypi_defaults(environment)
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
        path = job_result_dir / event_file
        if isolated:
            relative = Path(event_file)
            if relative.is_absolute() or not relative.parts or ".." in relative.parts:
                raise ValueError("pytest event path is outside the job result directory")
        else:
            path = path.resolve()
            if not path.is_relative_to(job_result_dir.resolve()) or path == job_result_dir.resolve():
                raise ValueError("pytest event path is outside the job result directory")
            path.parent.mkdir(parents=True, exist_ok=True)
        environment.update(CI_PYTEST_EVENTS="1", CI_PYTEST_EVENT_FILE=str(path))
    return environment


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


def _pytest_report(request, progress, offset, started):
    """Sample only a task-owned regular file under the designated output directory."""
    output = Path(request["output"])
    parts = Path(request["env"]["CI_PYTEST_EVENT_FILE"]).relative_to(output).parts
    try:
        with ExitStack() as stack:
            flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
            directory = os.open(output, flags)
            stack.callback(os.close, directory)
            for name in parts[:-1]:
                directory = os.open(name, flags, dir_fd=directory)
                stack.callback(os.close, directory)
            fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            if stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == request["identity"]["uid"]:
                # Keep the checked inode pinned while the shared parser reads it.
                offset = read_job_pytest_events(Path(f"/proc/self/fd/{fd}"), offset, progress)
    except OSError:
        # Events are optional and can disappear while the command is running.
        pass
    send_job_progress_to_parent(progress.summary(time.monotonic() - started))
    return offset


def monitor_compute_process(process, scope_name, console_log, cancelled, deadline, forced_timeout=None, *,
                            isolated_request=None):
    isolated = {"isolated": True} if isolated_request else {}
    events = isolated_request and isolated_request["ci"] and isolated_request["env"].get("CI_PYTEST_EVENT_FILE")
    progress = PytestProgress() if events else None
    started = None
    offset = 0
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        selector.register(process.stderr, selectors.EVENT_READ)
        while selector.get_map() or process.poll() is None:
            now = time.monotonic()
            expired = (deadline is not None and now >= deadline) or (forced_timeout and forced_timeout.is_set())
            if expired or cancelled.is_set():
                stop_job_test_process(process, scope_name, strict=True, **isolated)
                if progress is not None and started is not None:
                    _pytest_report(isolated_request, progress, offset, started)
                if expired:
                    raise ComputeTimedOut
                raise ComputeCancelled
            if progress is not None and started is not None and now >= next_report:
                offset = _pytest_report(isolated_request, progress, offset, started)
                next_report = now + PROGRESS_INTERVAL
            for key, _ in selector.select(0.05):
                data = os.read(key.fd, 65536)
                if not data:
                    selector.unregister(key.fileobj)
                elif key.fileobj is process.stderr:
                    console_log.buffer.write(data)
                    console_log.buffer.flush()
                elif data.strip() == b"started" and started is None:
                    started = time.monotonic()
                    if progress is None:
                        print(json.dumps({"type": "started"}), flush=True)
                    else:
                        next_report = started + PROGRESS_INTERVAL
                        send_job_progress_to_parent(progress.summary(0.0))
                elif data.strip() == b"timeout":
                    raise ComputeTimedOut
    if started is None:
        raise RuntimeError(f"compute command did not start (launcher exit {process.returncode})")
    if progress is not None:
        _pytest_report(isolated_request, progress, offset, started)
    return normalize_exit_code(process.returncode)


def _Executor_SharedDirect(spec, cancelled, forced_timeout, deadline, log):
    """Run user code as the login account, in a group separate from the worker."""
    resources = spec["local_job_resources"]
    command, env = Compute_Command(spec["python_path"], spec["task_command"], spec["task_environment"],
                                   resources, spec["output"], pwd.getpwuid(os.geteuid()))
    env.update(CI_WORKFLOW_ID=spec["workflow_id"], CI_SLURM_JOB_ID=str(spec["slurm_job_id"]))
    if not SharedDirect_MemoryLimited(spec.get("worker_scope"), resources["memory_limit"]):
        print("提示：本节点无法实施内存上限，申请的内存仅计入调度。", file=log, flush=True)
    if cancelled.is_set():
        raise ComputeCancelled
    if time.monotonic() >= deadline or (forced_timeout and forced_timeout.is_set()):
        raise ComputeTimedOut
    cpus = ",".join(map(str, resources["os_cpu_ids"]))
    with subprocess.Popen(["/usr/bin/taskset", "-c", cpus, *command], process_group=0,
                          cwd=spec["repository_source_dir"], env=env, stdin=subprocess.DEVNULL,
                          stdout=log, stderr=subprocess.STDOUT) as task:
        try:
            print(json.dumps({"type": "started"}), flush=True)
            while task.poll() is None:
                if time.monotonic() >= deadline or (forced_timeout and forced_timeout.is_set()):
                    raise ComputeTimedOut
                if cancelled.wait(0.05):
                    raise ComputeCancelled
            return normalize_exit_code(task.returncode)
        finally:
            # An unreaped child pins the PGID. The executor also checks the entire
            # worker session after exit, including a command that left children.
            if task.poll() is None:
                try:
                    os.killpg(task.pid, signal.SIGTERM)
                    task.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    os.killpg(task.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def _Executor_UserUID(spec, cancelled, forced_timeout, deadline, log):
    unit = job_scope_name(spec["slurm_job_id"], os.getpid(), True)
    isolated = spec.get("gpu_isolation", False)
    ci = isolated and spec.get("source") != "compute"
    request = {
        "operation": "gpu_run" if isolated else "run", "unit": unit, "identity": spec["identity"],
        "source": spec["repository_source_dir"], "output": str(Path(spec["job_result_dir"]) / "output"),
        "env": build_job_environment(spec) if ci else spec["task_environment"], "command": spec["task_command"],
        "python": spec["shared_venv_python"] if ci else spec["python_path"],
        "resources": spec["local_job_resources"], "inputs": spec["task_inputs"], "deadline": deadline,
    }
    if isolated:
        request.update(gpu_isolation=True, ci=ci)
    if cancelled.is_set():
        raise ComputeCancelled
    if (deadline is not None and time.monotonic() >= deadline) or (forced_timeout and forced_timeout.is_set()):
        raise ComputeTimedOut
    launcher_options = {"isolated": True} if isolated else {}
    process_options = {"env": {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}, "cwd": "/"} if isolated else {}
    with tempfile.TemporaryFile() as payload:
        payload.write(json.dumps(request).encode())
        payload.seek(0)
        with subprocess.Popen(Launcher_Command(**launcher_options), stdin=payload, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, start_new_session=True, **process_options) as process:
            try:
                return monitor_compute_process(process, unit, log, cancelled, deadline, forced_timeout,
                                               isolated_request=request if isolated else None)
            finally:
                if process.poll() is None:
                    stop_job_test_process(process, unit, strict=True, **launcher_options)
                confirm_scope_stopped(unit, **launcher_options)


def job_scope_name(slurm_job_id, worker_pid, compute=False):
    suffix = "service" if compute else "scope"
    return f"ci-job-{int(slurm_job_id)}-{worker_pid}.{suffix}"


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


def stop_job_test_process(process, scope_name, *, exclusive=False, strict=False, isolated=False):
    # The real test descendants run inside this user scope, not just in the
    # worker's process. Stop both the scope and the launching process group.
    bounded = exclusive or strict
    if scope_name.endswith(".service"):
        confirm_scope_stopped(scope_name, isolated=isolated)
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=5)
            except ProcessLookupError:
                pass
            except subprocess.TimeoutExpired as error:
                raise ScopeCleanupError("compute launcher is still running") from error
        return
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


def confirm_scope_stopped(scope_name, *, isolated=False):
    """Stop an exclusive unit, including background descendants, and verify it is dead.

    An already exited/garbage-collected unit is fine, but an inaccessible user
    systemd instance (or any other ambiguous state) is not proof of cleanup.
    """
    if scope_name.endswith(".service"):
        try:
            options = {"isolated": True} if isolated else {}
            Launcher_Request({"operation": "stop", "unit": scope_name}, **options)
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            raise ScopeCleanupError(f"could not stop {scope_name}") from error
        return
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
    isolated = job_spec.get("gpu_isolation", False)
    epoch = job_spec.get("deadline_epoch") if compute or exclusive or isolated else None
    if compute or (isolated and (exclusive or epoch is not None)):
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
            if compute or isolated:
                if job_spec.get("compute_mode") == "shared_direct":
                    if isolated:
                        raise ValueError("GPU isolation requires a controlled service")
                    return _Executor_SharedDirect(job_spec, cancelled, forced_timeout, deadline, console_log)
                return _Executor_UserUID(job_spec, cancelled, forced_timeout, deadline, console_log)
            write_job_test_inputs(result_dir, job_spec["task_inputs"])
            environment = build_job_environment(job_spec)
            scope_name = job_scope_name(job_spec["slurm_job_id"], os.getpid())
            command = build_resource_limited_command(job_spec, scope_name)
            if cancelled.is_set():
                return 143
            if deadline is not None and time.time() >= deadline:
                return 124
            process = start_job_test_process(job_spec, command, environment, console_log)
            try:
                event_file = environment.get("CI_PYTEST_EVENT_FILE")
                return monitor_job_test_process(process, scope_name, Path(event_file) if event_file else None,
                                                cancelled, deadline)
            finally:
                try:
                    if process.poll() is None:
                        stop_job_test_process(process, scope_name, exclusive=exclusive)
                except Exception as error:
                    if exclusive:
                        raise ScopeCleanupError(f"Could not stop launcher for {scope_name}: {error}") from error
                    raise
                finally:
                    if exclusive:
                        confirm_scope_stopped(scope_name)
        except (ComputeCancelled, ComputeTimedOut) as error:
            if compute:
                raise
            # The CI protocol represents cancellation and expiry by exit code alone.
            return 143 if isinstance(error, ComputeCancelled) else 124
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
        if sys.argv[1:] == ["--shared-scope"]:
            print("shared-ready", flush=True)
        spec = read_job_spec_from_parent()
        if spec.get("source") == "compute" or spec.get("gpu_isolation"):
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
    sys.exit(main())
