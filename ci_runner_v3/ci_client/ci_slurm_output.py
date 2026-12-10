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
from contextlib import contextmanager
from html import escape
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


class SlurmOutput:
    def __init__(self, tasks, context):
        self.tasks = tasks
        self.context = context
        self.last_progress = {}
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

    def progress(self, job):
        task = job["task_id"]
        progress = job["progress"]
        counts = {key: progress[key] for key in (*PRIMARY, *EXTRA) if key in progress}
        failure = progress.get("last_failed")
        now = time.monotonic()
        last = self.last_progress.get(task)
        if last:
            since, previous, last_failure = last
            new_failure = failure and (
                failure != last_failure
                or counts.get("failed", 0) + counts.get("errors", 0)
                > previous.get("failed", 0) + previous.get("errors", 0)
            )
            if not new_failure and (now - since < 30 or (counts == previous and now - since < 60)):
                return
        self.last_progress[task] = (now, counts, failure)
        details = counts_text(counts) if progress.get("has_pytest") else "no pytest results yet"
        print(
            f"[{task} @ {self.node(job['executor_name'])}] {job['state']} | {details} | "
            f"{duration(job['elapsed_seconds'])}",
            flush=True,
        )
        if failure and (not last or new_failure):
            print(f"[{task}] Failed: {self.redact(one_line(failure))}", flush=True)

    def handle(self, event):
        if event["type"] == "submitted":
            print(f"Submitted {event['workflow_id']}", flush=True)
        elif event["type"] == "console":
            job = event["job_id"]
            fragment = self.console_fragments.get(job, b"")
            printed = self.console_printed.get(job, 0)
            if fragment is None or event["offset"] != printed + len(fragment):
                return
            data = fragment + base64.b64decode(event["data"], validate=True)
            boundary = data.rfind(b"\n") + 1
            if boundary:
                self.raw(data[:boundary].decode("utf-8", errors="replace").splitlines())
                self.console_printed[job] = printed + boundary
            tail = data[boundary:]
            # Leave a very long unterminated line for the final file reader.
            self.console_fragments[job] = tail if len(tail) <= 1024 * 1024 else None
        elif event["type"] == "progress":
            for job in event["jobs"]:
                self.progress(job)
        elif event["type"] == "log":
            if event.get("event") == "job_state":
                job = event["job"]
                print(
                    f"[{job['task_id']} #{job['job_id']}] {job['state']} {self.node(job['executor_name'])} "
                    f"{resource_text(job['allocation'])}".rstrip(),
                    flush=True,
                )
            elif event.get("event") == "report_output":
                print(f"[report] {self.redact(one_line(event['message']))}", flush=True)
            else:
                print(f"[workflow] {self.redact(one_line(event['message']))}", flush=True)

    def finish(self, result, summary=None):
        directory = result.get("report_dir")
        report = Path(directory) if directory else None
        if summary is None:
            summary = read_json(report / "summary.json", {}) if report else {}
        jobs = {job["task_id"]: job for job in result.get("job_results", [])}
        for job in jobs.values():
            self.node(job.get("executor_name"))
        errors = list(dict.fromkeys([*result.get("errors", []), *summary.get("errors", [])]))
        status = "Passed" if result["success"] and not errors else "Failed"
        lines = [
            f"## Slurm CI · {status}",
            "",
            "| Task | Node | Job | State | Pytest | Elapsed |",
            "|---|---|---|---|---|---|",
        ]
        failures = []
        for task in self.tasks:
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
                job.get("job_id", "—"),
                state,
                counts_text(counts) or "—",
                duration(job.get("elapsed_seconds")),
            )
            lines.append("| " + " | ".join(md(value) for value in columns) + " |")
            with self.group(f"{name} · {state}"):
                if folder and (console_path := folder / "console.log").is_file() and not console_path.is_symlink():
                    with console_path.open("rb") as console:
                        console.seek(self.console_printed.get(job.get("job_id"), 0))
                        self.raw(line.decode("utf-8", errors="replace") for line in console)
                else:
                    print("Console log unavailable.")
            if state in ("FAILED", "INFRA_ERROR"):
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
        print(f"Slurm CI: {status}", flush=True)
        if path := os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(path, "a", encoding="utf-8") as stream:
                stream.write("\n".join(lines) + "\n")
