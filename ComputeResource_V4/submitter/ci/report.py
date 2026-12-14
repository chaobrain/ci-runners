"""Standard, stage-neutral reports for one completed workflow."""
from __future__ import annotations

import asyncio
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from scheduler import Scheduler, Workflow
    from .admission import CIPlan

try:
    from ci_pytest_progress import PRIMARY, EXTRA, PytestProgress
except ModuleNotFoundError:
    # In a checkout the shared progress reader lives with the executor.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "executor/local"))
    from ci_pytest_progress import PRIMARY, EXTRA, PytestProgress


def relative_path(value, *, glob=False):
    if not isinstance(value, str) or not value or any(ord(c) < 32 for c in value) or "\\" in value:
        raise ValueError("invalid report path")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() == "." or ".." in path.parts:
        raise ValueError(f"report path must be relative: {value!r}")
    if not glob and any(c in value for c in "*?[]"):
        raise ValueError(f"report path must name a file: {value!r}")
    return value


def under(root: Path, value: str) -> Path:
    path = (root / value).resolve()
    if not path.is_relative_to(root.resolve()) or path == root.resolve():
        raise ValueError(f"report path is outside its directory: {value!r}")
    return path


def read_events(path, *, successful):
    progress = PytestProgress()
    started, finished = set(), set()
    phases = {}
    failed = {}
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            try:
                event = json.loads(line)
            except ValueError:
                if successful:
                    raise ValueError("invalid pytest event JSONL") from None
                continue
            if not isinstance(event, dict) or not isinstance(event.get("session_id"), str) or not event["session_id"]:
                raise ValueError("invalid pytest event session")
            session = event["session_id"]
            kind = event.get("type")
            if successful and (session in finished or (kind != "sessionstart" and session not in started)):
                raise ValueError("unexpected pytest event outside an active session")
            if kind == "sessionstart":
                if session in started:
                    raise ValueError("duplicate pytest sessionstart")
                started.add(session)
            elif kind == "sessionfinish":
                finished.add(session)
            elif kind in ("report", "test_report"):
                nodeid, phase, duration = event.get("nodeid"), event.get("when"), event.get("duration")
                if not isinstance(nodeid, str) or not nodeid or not isinstance(phase, str):
                    raise ValueError("invalid pytest item report")
                if type(duration) not in (int, float) or not 0 <= duration <= sys.float_info.max:
                    raise ValueError("invalid pytest item duration")
                if phase in ("setup", "call", "teardown"):
                    # A parent call contains subtest timings. Take the longest
                    # phase once per session/item rather than summing subreports.
                    key = session, nodeid, phase
                    phases[key] = max(duration, phases.get(key, 0))
                if event.get("outcome") == "failed":
                    line_no = event.get("line")
                    failed[nodeid] = {"name": nodeid, "file": nodeid.split("::", 1)[0],
                                      "line": line_no if type(line_no) is int and line_no > 0 else None,
                                      "message": ""}
            progress.record_event(event)
    if successful and (not started or started != finished or not set(progress.sessions) <= started):
        raise ValueError("pytest events lack complete sessions")
    counts = progress.counts()
    if successful and (counts.get("failed", 0) or counts.get("errors", 0)):
        raise ValueError("pytest events report failures despite successful task")
    samples = defaultdict(float)
    for (session, nodeid, _phase), duration in phases.items():
        samples[session, nodeid] += duration
    if any(not math.isfinite(seconds) for seconds in samples.values()):
        raise ValueError("invalid accumulated pytest item duration")
    return counts, samples, failed


def collect_junit(job_dir, destination, patterns, failed, *, successful):
    paths = set()
    for pattern in patterns:
        matches = [path for path in job_dir.glob(pattern) if path.is_file()]
        if successful and not matches:
            raise ValueError(f"missing declared JUnit report: {pattern}")
        paths.update(matches)
    counts = dict.fromkeys((*PRIMARY, *EXTRA), 0)
    executed = False
    lookup = {}
    for nodeid in failed:
        parts = nodeid.split("::")
        if len(parts) > 1:
            lookup[(".".join([parts[0].removesuffix(".py").replace("/", "."), *parts[1:-1]]), parts[-1])] = nodeid
    for path in sorted(paths):
        relative = path.relative_to(job_dir)
        actual = under(job_dir, relative.as_posix())
        root = ET.parse(actual).getroot()
        if root.tag not in {"testsuite", "testsuites"}:
            raise ValueError(f"invalid JUnit root in {relative}")
        for case in root.iter("testcase"):
            errors, failures = case.findall("error"), case.findall("failure")
            skipped = case.find("skipped") is not None
            executed |= not skipped
            if errors or failures:
                counts["errors" if errors else "failed"] += 1
                if successful:
                    raise ValueError("JUnit reports failures despite successful task")
                classname, name = case.get("classname", ""), case.get("name", "")
                label = lookup.get((classname, name), "::".join(part for part in (classname, name) if part))
                problem = (failures + errors)[0]
                failure = failed.setdefault(label, {"name": label, "file": case.get("file", ""), "line": None, "message": ""})
                failure["message"] = failure["message"] or (problem.get("message") or problem.tag).strip()[:280]
            else:
                counts["skipped" if skipped else "passed"] += 1
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(actual, target)
    return counts, len(paths), executed


def combine_coverage(report, checkout, policy, inputs):
    """Use the caller's declared tool version and config, never global pip."""
    if not inputs:
        raise ValueError("no coverage data from participating tasks")
    minimum = policy["minimum"]
    with tempfile.TemporaryDirectory(prefix="ci-coverage-") as directory:
        scratch = Path(directory)
        packages = scratch / "packages"
        pip_env = {key: value for key, value in os.environ.items()
                   if key not in ("PIP_TARGET", "PIP_PREFIX", "PIP_ROOT", "PIP_USER")}
        installed = subprocess.run(
            [sys.executable, "-I", "-m", "pip", "install", "--disable-pip-version-check", "--target", str(packages),
             "--ignore-installed", "--no-user", "--no-deps", "coverage==" + policy["version"]],
            cwd=checkout, env=pip_env, capture_output=True, text=True,
        )
        if installed.returncode:
            raise ValueError(f"coverage tool installation failed (exit {installed.returncode})")
        env = {key: value for key, value in os.environ.items() if not key.startswith("COVERAGE_")}
        env.update(PYTHONPATH=str(packages), PYTHONNOUSERSITE="1", COVERAGE_FILE=str(scratch / "combined.data"))
        command = [sys.executable, "-s", "-P", "-m", "coverage"]
        rcfile = f"--rcfile={under(checkout, policy['config'])}"
        combined = subprocess.run([*command, "combine", rcfile, "--quiet", "--keep", *map(str, inputs)],
                                  cwd=checkout, env=env, text=True, capture_output=True)
        if combined.returncode or combined.stderr:
            raise ValueError("coverage combine failed: " + (combined.stdout + combined.stderr).strip())
        outcome = subprocess.run([*command, "report", rcfile, f"--fail-under={minimum}"],
                                 cwd=checkout, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        (report / "coverage.txt").write_text(outcome.stdout, encoding="utf-8")
        total = re.search(r"^TOTAL\s+.*?\s+(\d+(?:\.\d+)?%)\s*$", outcome.stdout, re.MULTILINE)
        result = {"status": "PASSED", "files": len(inputs), "minimum": minimum}
        if total:
            result["total"] = total.group(1)
        if outcome.returncode or not total:
            result["status"] = "FAILED"
            result["reason"] = (f"coverage {total.group(1)} is below {minimum}%" if outcome.returncode == 2 and total
                                else f"coverage report failed (exit {outcome.returncode})")
        return result


def organize_ci_report(report: Path, checkout: Path, tasks, index, reporting, *, cancelled=False):
    """Produce one normalized report; raw framework artifacts remain untouched."""
    expected = {task["task_id"]: task for task in tasks}
    jobs = {job["task_id"]: job for job in index}
    errors = []
    if len(jobs) != len(index):
        errors.append("duplicate task IDs in job index")
    if expected.keys() != jobs.keys():
        errors.append("actual task IDs differ from requested tasks")
    durations, artifact_manifest, normalized = defaultdict(lambda: defaultdict(list)), {}, {}
    reports = {}
    junit_count = 0
    junit_errors = []
    coverage_inputs = []
    coverage_success = not cancelled
    for task_id, task in expected.items():
        job = jobs.get(task_id)
        if not job:
            continue
        successful = job.get("state") == "PASSED" and job.get("exit_code") == 0
        if not successful and job.get("exit_code") == 0:
            errors.append(f"{task_id}: task is not PASSED despite a successful exit code")
        spec = task["reports"]
        row = normalized[task_id] = {"pytest": {}, "failures": []}
        failed, counts = {}, {}
        try:
            job_dir = Path(job["result_dir"]).resolve()
            if not job_dir.is_relative_to(report.resolve()) or job_dir == report.resolve():
                raise ValueError("job result path is outside the workflow report")
        except (ValueError, OSError, KeyError, TypeError) as error:
            errors.append(f"{task_id}: {error}")
            continue
        if "pytest_events" in spec:
            try:
                path = under(job_dir, spec["pytest_events"])
                if path.is_file():
                    counts, samples, failed = read_events(path, successful=successful)
                    for (_, nodeid), seconds in samples.items():
                        durations[task["group"]][nodeid].append(seconds)
                elif successful:
                    raise ValueError("missing declared pytest events")
            except (ValueError, OSError, UnicodeError, TypeError, KeyError) as error:
                errors.append(f"{task_id}: {error}")
        executed, junit_files = True, 0
        if "junit" in spec:
            try:
                junit_counts, junit_files, executed = collect_junit(job_dir, report / "junit" / task_id,
                                                                    spec["junit"], failed, successful=successful)
                junit_count += junit_files
                if not counts and junit_files:
                    counts = {key: value for key, value in junit_counts.items() if key in PRIMARY or value}
            except (ValueError, OSError, ET.ParseError) as error:
                junit_errors.append(f"{task_id}: {error}")
        row["pytest"], row["failures"] = counts, list(failed.values())
        if "coverage" in spec:
            coverage_success &= successful
            try:
                path = under(job_dir, spec["coverage"])
                if path.is_file():
                    coverage_inputs.append(path)
                elif successful and (not junit_files or executed):
                    raise ValueError("missing coverage data from executed tests")
            except (ValueError, OSError) as error:
                errors.append(f"{task_id}: {error}")
        for name, relative in spec.get("artifacts", {}).items():
            try:
                path = under(job_dir, relative)
                if path.is_file():
                    artifact_manifest.setdefault(task_id, {})[name] = path.relative_to(report.resolve()).as_posix()
                elif successful:
                    raise ValueError(f"missing declared artifact: {name}")
            except (ValueError, OSError) as error:
                errors.append(f"{task_id}: {error}")
    errors.extend(junit_errors)
    reports["junit"] = {"status": "FAILED" if junit_errors else "COLLECTED" if junit_count else "NOT_PRODUCED",
                        "files": junit_count}
    if junit_errors:
        reports["junit"]["reason"] = "; ".join(junit_errors)
    if "coverage" not in reporting:
        reports["coverage"] = {"status": "SKIPPED", "reason": "coverage not requested"}
    elif not coverage_success or errors:
        reports["coverage"] = {"status": "SKIPPED", "reason": "required tasks or reports did not pass"}
    else:
        try:
            reports["coverage"] = combine_coverage(report, checkout, reporting["coverage"], coverage_inputs)
            if reports["coverage"]["status"] != "PASSED":
                errors.append("coverage: " + reports["coverage"]["reason"])
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            reports["coverage"] = {"status": "FAILED", "reason": str(error)}
            errors.append(f"coverage: {error}")
    # Repeated executions of the same item in a group are timing samples, not
    # additional work for the next selection's single nodeid.
    timing = {group: {nodeid: sum(seconds / len(samples) for seconds in samples) for nodeid, samples in items.items()}
              for group, items in durations.items()}
    summary = {"reports": reports, "errors": errors, "tasks": normalized}
    for name, value in (("summary.json", summary), ("item_durations.json", timing), ("artifacts.json", artifact_manifest)):
        (report / name).write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return summary


class CIReport:
    """Collect per-workflow reports and serialize repository commands on this controller."""

    def __init__(self, scheduler: Scheduler):
        self.scheduler = scheduler
        self.command_lock = asyncio.Lock()

    async def finalize(self, workflow: Workflow, index: list[dict], plan: CIPlan) -> None:
        try:
            if plan.reporting is not None:
                groups = {task["task_id"]: task["group"] for task in workflow.tasks}
                for entry in index:
                    entry["group"] = groups[entry["task_id"]]
            job_index_path = workflow.workflow_result_dir / "job_index.json"
            job_index_path.write_text(json.dumps(index, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            if plan.reporting is not None:
                await self.scheduler.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
                summary = await asyncio.to_thread(
                    organize_ci_report, workflow.workflow_result_dir, plan.checkout,
                    workflow.tasks, index, plan.reporting, cancelled=workflow.cancelled,
                )
                for error in summary["errors"]:
                    workflow.add_error("report", error)
                await self.scheduler.log(workflow, "Finished workflow reports", event="report_step", state="FINISHED",
                                         exit_code=int(bool(summary["errors"])))
            elif plan.report_steps and not workflow.cancelled:
                # Report commands can install into the shared controller Python.
                async with self.command_lock:
                    if not workflow.cancelled:
                        await self.run_commands(workflow, job_index_path, plan)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
            workflow.add_error("report", f"report processing failed: {exc}")

    async def run_commands(self, workflow: Workflow, job_index_path: Path, plan: CIPlan) -> None:
        for step in plan.report_steps:
            command = step["command"]
            await self.scheduler.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
            env = {
                **os.environ, **step.get("env", {}),
                "CI_WORKFLOW_RESULT_DIR": str(workflow.workflow_result_dir),
                "CI_WORKFLOW_JOB_INDEX": str(job_index_path),
                "CI_WORKFLOW_ID": workflow.workflow_id,
            }
            try:
                process = await asyncio.create_subprocess_exec(
                    *command, cwd=plan.checkout, env=env,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                )
                assert process.stdout is not None
                async for line in process.stdout:
                    await self.scheduler.log(workflow, line.decode(errors="replace").rstrip("\r\n"), event="report_output")
                exit_code = await process.wait()
                if exit_code:
                    workflow.add_error("report_command", f"report command {command!r} exited with {exit_code}",
                                       exit_code=exit_code)
                await self.scheduler.log(workflow, f"Report command exited with {exit_code}", event="report_step",
                                         state="FINISHED", exit_code=exit_code)
            except (OSError, ValueError, TypeError) as exc:
                workflow.add_error("report", f"report command {command!r}: {exc}")
                await self.scheduler.log(workflow, "Report command could not run", event="report_step", state="FAILED")
