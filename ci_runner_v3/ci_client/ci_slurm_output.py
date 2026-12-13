# Copyright 2026 BrainX Ecosystem Limited. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# ==============================================================================

"""Render the Slurm event stream as native Actions logs and a job summary."""

import base64
from collections import Counter
from contextlib import contextmanager
from html import escape
from itertools import chain
import json
import os
from pathlib import Path, PurePosixPath
import re
import sys
import time
from uuid import uuid4
import math

if not Path(__file__).with_name("ci_pytest_progress.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "executor/local"))
from ci_pytest_progress import EXTRA, PRIMARY


ANSI = re.compile(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b\[[0-?]*[ -/]*[@-~]|\x1b[@-Z\\-_]")
CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
# The Actions log and job summary are public: an absolute host path loses its
# host part, a private network address and an executor's name are hidden.
HOST_PATH = re.compile(r"(?:(?<=file://)|(?<![\w./~%+@-]))/(?!/)[^\s:'\"`<>|,;()\[\]{}]+")
SYSTEM_PATH = re.compile(r"/(?:usr|bin|lib\d*|etc|dev|proc|sys)(?:/|$)")
CHECKOUT = re.compile(r".*/ci_task/source/[^/]+/")  # an executor's repository checkout
PRIVATE_ADDRESS = re.compile(
    r"\b(?:10(?:\.\d{1,3}){3}|192\.168(?:\.\d{1,3}){2}|172\.(?:1[6-9]|2\d|3[01])(?:\.\d{1,3}){2})\b"
)
FAILURE_STATES = {"FAILED", "INFRA_ERROR", "TIMEOUT"}
TERMINAL_STATES = FAILURE_STATES | {"PASSED", "CANCELLED"}


def clean(value):
    return CONTROL.sub("", ANSI.sub("", str(value)))


def public_path(match):
    path = match.group()
    if SYSTEM_PATH.match(path):
        return path
    if checkout := CHECKOUT.match(path):
        return path[checkout.end():]
    if (packages := path.find("/site-packages/")) >= 0:
        return "…" + path[packages:]
    return "…"


def one_line(value):
    return clean(value).replace("\r", " ").replace("\n", " ")


def command_data(value):
    return clean(value).replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def command_property(value):
    return command_data(value).replace(":", "%3A").replace(",", "%2C")


def md(value):
    return escape(one_line(value)).replace("|", "\\|").replace("`", "\\`")


def duration(seconds):
    if not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
        return "—"
    minutes, seconds = divmod(round(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return (
        f"{hours}h {minutes:02d}m {seconds:02d}s"
        if hours
        else f"{minutes}m {seconds:02d}s"
        if minutes
        else f"{seconds}s"
    )


def counts_text(counts):
    return " | ".join(f"{counts[key]} {key}" for key in (*PRIMARY, *EXTRA) if key in counts)


def resource_text(resources):
    fields = []
    if "cpus" in resources:
        fields.append(f"CPUs={resources['cpus']}")
    if "memory_mib" in resources:
        fields.append(f"RAM={resources['memory_mib']} MiB")
    elif "memory" in resources:
        fields.append(f"RAM={resources['memory']}")
    if "gpus" in resources:
        fields.append(f"GPUs={resources['gpus']}")
    if "minutes" in resources:
        fields.append(f"timeout={resources['minutes']}m")
    return " | ".join(fields)


def read_json(path, default):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, type(default)) else default
    except (OSError, ValueError):
        return default


def result_path(report, row):
    if report is None or row.get("job_id") is None or not row.get("result_dir"):
        return None
    candidate = Path(row["result_dir"])
    return candidate if candidate.resolve().is_relative_to(report.resolve()) else None


def safe_file(value):
    if not value:
        return ""
    path = PurePosixPath(value)
    return str(path) if not path.is_absolute() and ".." not in path.parts else ""


def _task_label(task, job_id):
    return f"{task} #{job_id}" if job_id is not None else task


class SlurmOutput:
    def __init__(self, tasks, context):
        self.tasks = tasks
        self.context = context
        self.jobs = {}
        self.last_failure = {}
        self.last_overview = None
        self.last_overview_at = None
        self.nodes = {}
        self.console_printed = {}
        self.console_fragments = {}

    def node(self, name):
        """A run-local alias of an executor, so a log still shows which tasks shared one."""
        return self.nodes.setdefault(name, f"node-{len(self.nodes) + 1}") if name else ""

    def redact(self, value):
        text = PRIVATE_ADDRESS.sub("…", HOST_PATH.sub(public_path, str(value)))
        for name, alias in self.nodes.items():
            text = re.sub(rf"(?<![\w.-]){re.escape(name)}(?![\w-])", alias, text)
        return text

    @contextmanager
    def group(self, title):
        print(f"::group::{command_data(title)}", flush=True)
        try:
            yield
        finally:
            print("::endgroup::", flush=True)

    def raw(self, lines):
        # Treat test-controlled output literally, including any Actions commands.
        marker = uuid4().hex
        print(f"::stop-commands::{marker}")
        try:
            for line in lines:
                print(self.redact(clean(line).rstrip("\r\n")))
        finally:
            print(f"::{marker}::", flush=True)

    def prepare(self):
        with self.group("Prepare workflow"):
            print(f"{self.context['repository_name']} / {self.context['workflow_name']}, {len(self.tasks)} tasks")
        with self.group("Requested resources"):
            for task in self.tasks:
                print(f"{task['task_id']}: {resource_text(task['resources'])}")
        print("────────── Framework · submission and progress ──────────", flush=True)

    def progress(self, job):
        task = job["task_id"]
        progress = job["progress"]
        self.jobs[task] = job
        node = self.node(job.get("executor_name"))
        failure = progress.get("last_failed")
        failures = progress.get("failed", 0) + progress.get("errors", 0)
        previous_failure, previous_count = self.last_failure.get(task, (None, 0))
        if failure and (failure != previous_failure or failures > previous_count):
            self.last_failure[task] = failure, failures
            label = _task_label(task, job.get("job_id"))
            location = f" · {node}" if node else ""
            print(f"[{label}] Test failed: {self.redact(one_line(failure))}{location} | {job['state']} | "
                  f"{counts_text(progress)} | {duration(job.get('elapsed_seconds'))}", flush=True)

    def _workflow_progress(self):
        now = time.monotonic()
        if self.last_overview_at is not None and now - self.last_overview_at < 60:
            return
        states = Counter(job["state"] for job in self.jobs.values())
        running = []
        for job in self.jobs.values():
            if job["state"] == "RUNNING":
                progress = job.get("progress", {})
                running.append((
                    _task_label(job["task_id"], job.get("job_id")),
                    self.node(job.get("executor_name")) or "—",
                    counts_text(progress) if progress.get("has_pytest") else "—",
                    duration(job.get("elapsed_seconds")),
                ))
        overview = states, tuple((task, node, counts) for task, node, counts, _ in running)
        if overview == self.last_overview:
            return
        self.last_overview = overview
        self.last_overview_at = now

        failed = sum(states[state] for state in FAILURE_STATES)
        finished = sum(states[state] for state in TERMINAL_STATES)
        details = [f"finished {finished}/{len(self.tasks)}", f"passed {states['PASSED']}", f"failed {failed}",
                   f"running {states['RUNNING']}", f"queued {states['QUEUED']}"]
        remaining = len(self.tasks) - len(self.jobs)
        if remaining > 0:
            details.append(f"awaiting submission {remaining}")
        for state in sorted(states.keys() - FAILURE_STATES - {"PASSED", "RUNNING", "QUEUED"}):
            details.append(f"{state.lower()} {states[state]}")
        print("[workflow] Progress | " + " | ".join(details), flush=True)
        if running:
            width = max(len("Task"), *(len(row[0]) for row in running))
            with self.group(f"Running tasks ({len(running)})"):
                print(f"{'Task':<{width}}  {'Node':<8}  {'Elapsed':>12}  Pytest")
                for task, node, counts, elapsed in running:
                    print(f"{task:<{width}}  {node:<8}  {elapsed:>12}  {counts}")

    def handle(self, event):
        if event["type"] == "submitted":
            print(f"[workflow] Submitted {event['workflow_id']} | {len(self.tasks)} tasks", flush=True)
        elif event["type"] == "console":
            job = event["job_id"]
            fragment = self.console_fragments.get(job, b"")
            printed = self.console_printed.get(job, 0)
            if fragment is None or event["offset"] != printed + len(fragment):
                return
            data = fragment + base64.b64decode(event["data"], validate=True)
            boundary = data.rfind(b"\n") + 1
            if boundary:
                label = _task_label(event["task_id"], job)
                with self.group(f"Program output · {label}"):
                    self.raw(data[:boundary].decode("utf-8", errors="replace").split("\n")[:-1])
                self.console_printed[job] = printed + boundary
            tail = data[boundary:]
            # Leave a very long unterminated line for the final file reader.
            self.console_fragments[job] = tail if len(tail) <= 1024 * 1024 else None
        elif event["type"] == "progress":
            for job in event["jobs"]:
                self.progress(job)
            self._workflow_progress()
        elif event["type"] == "log":
            if event.get("event") == "job_state":
                job = event["job"]
                self.jobs[job["task_id"]] = job
                label = _task_label(job["task_id"], job.get("job_id"))
                print(
                    (f"[{label}] {job['state']} {self.node(job.get('executor_name'))} "
                     f"{resource_text(job.get('allocation', {}))}").rstrip(),
                    flush=True,
                )
            elif event.get("event") == "workflow_status":
                self._workflow_progress()
            elif event.get("event") == "report_output":
                print(f"[report] {self.redact(one_line(event['message']))}", flush=True)
            else:
                print(f"[workflow] {self.redact(one_line(event['message']))}", flush=True)

    def _final_console(self, name, job, folder):
        job_id = job.get("job_id")
        title = f"Program output · {_task_label(name, job_id)} · {job.get('state', 'NOT_REPORTED')}"
        if folder and (path := folder / "console.log").is_file() and not path.is_symlink():
            with path.open("rb") as console:
                console.seek(self.console_printed.get(job_id, 0))
                if first := console.readline():
                    with self.group(title):
                        self.raw(line.decode("utf-8", errors="replace") for line in chain((first,), console))
            return
        with self.group(title):
            if tail := self.console_fragments.get(job_id):
                self.raw([tail.decode("utf-8", errors="replace")])
            print("Console log unavailable.")

    def finish(self, result, summary=None):
        directory = result.get("report_dir")
        report = Path(directory) if directory else None
        if summary is None:
            summary = read_json(report / "summary.json", {}) if report else {}
        jobs = {task: job for task, job in self.jobs.items() if job["state"] in TERMINAL_STATES}
        jobs.update((job["task_id"], job) for job in result.get("job_results", []))
        for job in jobs.values():
            self.node(job.get("executor_name"))
        errors = list(dict.fromkeys([*result.get("errors", []), *summary.get("errors", [])]))
        status = "Passed" if result["success"] and not errors else "Failed"
        lines = [
            f"## Slurm CI · {status}",
            "",
            "| Task | Node | Job | State | Pytest | Queue | Elapsed |",
            "|---|---|---|---|---|---|---|",
        ]
        failures = []
        tasks = sorted(self.tasks, key=lambda task: jobs.get(task["task_id"], {}).get("state") not in FAILURE_STATES)
        for task in tasks:
            name = task["task_id"]
            job = jobs.get(name, {})
            state = job.get("state", "NOT_REPORTED")
            folder = result_path(report, job)
            normalized = summary.get("tasks", {}).get(name, {})
            counts = normalized.get("pytest", {})
            if not counts and not normalized and job.get("progress", {}).get("has_pytest"):
                counts = {key: job["progress"][key] for key in (*PRIMARY, *EXTRA) if key in job["progress"]}
            columns = (
                name,
                self.node(job.get("executor_name")) or "—",
                job.get("job_id") if job.get("job_id") is not None else "—",
                state,
                counts_text(counts) or "—",
                duration(job.get("queue_seconds")),
                duration(job.get("elapsed_seconds")),
            )
            lines.append("| " + " | ".join(md(value) for value in columns) + " |")
            self._final_console(name, job, folder)
            if state in FAILURE_STATES:
                cases = normalized.get("failures", [])
                for case in cases:
                    message = self.redact(case["name"] + (f" — {case['message']}" if case["message"] else ""))
                    file = safe_file(case.get("file", ""))
                    location = f",file={command_property(file)}" if file else ""
                    if location and type(case.get("line")) is int and case["line"] > 0:
                        location += f",line={int(case['line'])}"
                    print(f"::error title={command_property(name)}{location}::{command_data(message)}")
                    failures.append(f"- {md(name)} · {md(message)}")
                if not cases:
                    print(f"::error title={command_property(name)}::{state}, exit {job.get('exit_code')}")

        if failures:
            lines.extend(["", "### Failed tests", "", *failures])
        lines.extend(["", "### Reports", ""])
        for node, state in result.get("report_states", {}).items():
            lines.append(f"- {md(self.node(node))} · {md(state)}")
        if not summary.get("reports"):
            lines.append("- Workflow reports unavailable")
        for name, entry in summary.get("reports", {}).items():
            detail = entry["status"] + (" · " + str(entry["total"]) if entry.get("total") else "")
            if entry.get("reason"):
                detail += " — " + entry["reason"]
            lines.append(f"- {md(name)} · {md(self.redact(detail))}")
        if errors:
            lines.extend(["", "### Workflow errors", ""])
            for error in errors:
                lines.append(f"- {md(self.redact(error))}")
                print(f"[workflow] {self.redact(one_line(error))}")
        states = Counter(job.get("state") for job in jobs.values())
        finished = sum(states[state] for state in TERMINAL_STATES)
        failed = sum(states[state] for state in FAILURE_STATES)
        cancelled = f" | cancelled {states['CANCELLED']}" if states["CANCELLED"] else ""
        print("────────── Framework · workflow result ──────────", flush=True)
        print(f"Slurm CI: {status} | finished {finished}/{len(self.tasks)} | passed {states['PASSED']} | "
              f"failed {failed}{cancelled}", flush=True)
        if path := os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(path, "a", encoding="utf-8") as stream:
                stream.write("\n".join(lines) + "\n")
