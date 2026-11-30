#!/usr/bin/env python3
"""Run one assigned CI job; exchange a job description and JSON events with executor.py."""

import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from ci_pytest_progress import PytestProgress, read_job_pytest_events


PROGRESS_INTERVAL = 5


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
        CI_PYTEST_EVENTS="1",
        CI_PYTEST_EVENT_FILE=str(results_dir / "pytest-events.jsonl"),
        VIRTUAL_ENV=str(shared_venv_python.parent.parent),
        PATH=os.pathsep.join((str(shared_venv_python.parent), environment.get("PATH", os.defpath))),
        CUDA_DEVICE_ORDER="PCI_BUS_ID",
        CUDA_VISIBLE_DEVICES=",".join(map(str, job_spec["local_job_resources"]["cuda_device_ids"])),
    )
    return environment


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


def stop_job_test_process(process, scope_name):
    # The real test descendants run inside this user scope, not just in the
    # worker's process. Stop both the scope and the launching process group.
    try:
        subprocess.run(["systemctl", "--user", "stop", scope_name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, check=False, timeout=10)
    except subprocess.TimeoutExpired:
        subprocess.run(["systemctl", "--user", "kill", "--signal=KILL", scope_name],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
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
        process.wait()


def send_job_progress_to_parent(progress):
    print(json.dumps({"type": "progress", "progress": progress}, ensure_ascii=False), flush=True)


def send_job_done_to_parent(exit_code, failure_kind=None):
    message = {"type": "done", "exit_code": exit_code}
    if failure_kind:
        message["failure_kind"] = failure_kind
    print(json.dumps(message), flush=True)


def normalize_exit_code(exit_code):
    return 128 - exit_code if exit_code < 0 else exit_code


def monitor_job_test_process(process, scope_name, event_file, cancelled):
    progress = PytestProgress()
    offset = 0
    started = time.monotonic()
    next_report = started + PROGRESS_INTERVAL
    send_job_progress_to_parent(progress.summary(0.0))
    while process.poll() is None:
        if cancelled.is_set():
            stop_job_test_process(process, scope_name)
            break
        now = time.monotonic()
        if now >= next_report:
            offset = read_job_pytest_events(event_file, offset, progress)
            send_job_progress_to_parent(progress.summary(now - started))
            next_report = now + PROGRESS_INTERVAL
        cancelled.wait(min(0.2, max(0, next_report - now)))
    read_job_pytest_events(event_file, offset, progress)
    send_job_progress_to_parent(progress.summary(time.monotonic() - started))
    return 143 if cancelled.is_set() else normalize_exit_code(process.wait())


def run_job_worker(job_spec, cancelled):
    result_dir = Path(job_spec["job_result_dir"])
    result_dir.mkdir(parents=True, exist_ok=True)
    with (result_dir / "console.log").open("a", encoding="utf-8") as console_log:
        try:
            write_job_test_inputs(result_dir, job_spec["task_inputs"])
            environment = build_job_environment(job_spec)
            scope_name = job_scope_name(job_spec["slurm_job_id"], os.getpid())
            command = build_resource_limited_command(job_spec, scope_name)
            if cancelled.is_set():
                return 143
            process = start_job_test_process(job_spec, command, environment, console_log)
            try:
                return monitor_job_test_process(
                    process, scope_name, Path(environment["CI_PYTEST_EVENT_FILE"]), cancelled,
                )
            finally:
                if process.poll() is None:
                    stop_job_test_process(process, scope_name)
        except Exception as error:
            print(f"Job worker: {error}", file=console_log, flush=True)
            raise


def main():
    cancelled = threading.Event()

    def cancel(_signum, _frame):
        cancelled.set()

    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGINT, cancel)
    failure_kind = None
    try:
        exit_code = run_job_worker(read_job_spec_from_parent(), cancelled)
    except Exception as error:
        print(f"Job worker: {error}", file=sys.stderr)
        exit_code = 1
        failure_kind = "infrastructure"
    send_job_done_to_parent(exit_code, failure_kind)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
