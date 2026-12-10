"""Validate a CI plan and preserve the repository's shard identities."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re

from scheduler import ControllerConfig, WorkflowContext, device_feature, slurm_resource_args
from slurm_config import Pool_ConstrainTasks
from submission_protocol import path_component

from .report import relative_path, under


@dataclass(frozen=True)
class CIPlan:
    context: WorkflowContext
    tasks: list[dict]
    checkout: Path
    report_steps: list[dict]
    reporting: dict | None


def ci_device_filter_features(context: dict) -> frozenset[str]:
    labels = context.get("device_filter", [])
    if not isinstance(labels, list):
        raise ValueError("device_filter must be a list of device features")
    return frozenset(device_feature(label) for label in labels)


def ci_workflow_id_prefix(context: dict) -> str:
    started_at = context["workflow_started_at"]
    if not re.fullmatch(r"[0-9]{8}-[0-9]{6}", started_at):
        raise ValueError("workflow_started_at must use YYYYMMDD-HHMMSS")
    repository = path_component(context["repository_name"])
    name = re.sub(r"[^A-Za-z0-9_.-]+", "-", context["workflow_name"]).strip("-.")
    return f"{started_at}-{repository}-{path_component(name)}"


def validate_ci_reporting(tasks, context, checkout: Path):
    """Validate declarations once, before any job can be scheduled."""
    if "reporting" not in context:
        return None
    reporting = context["reporting"]
    if not isinstance(reporting, dict) or type(reporting.get("version")) is not int or reporting["version"] != 1:
        raise ValueError("unsupported reporting version")
    if set(reporting) - {"version", "coverage"} or "workflow_report_steps" in context:
        raise ValueError("generic reporting is incompatible with legacy report steps")
    coverage = reporting.get("coverage")
    participants = False
    for task in tasks:
        if not isinstance(task.get("group"), str) or not task["group"].strip() or any(ord(c) < 32 for c in task["group"]):
            raise ValueError("every reported task must declare a nonempty group")
        reports = task.get("reports")
        if not isinstance(reports, dict) or set(reports) - {"junit", "pytest_events", "coverage", "artifacts"}:
            raise ValueError("invalid task reports declaration")
        if "junit" in reports:
            if not isinstance(reports["junit"], list) or not reports["junit"]:
                raise ValueError("junit must declare at least one path or glob")
            for path in reports["junit"]:
                relative_path(path, glob=True)
        for name in ("pytest_events", "coverage"):
            if name in reports:
                relative_path(reports[name])
        participants |= "coverage" in reports
        artifacts = reports.get("artifacts", {})
        if not isinstance(artifacts, dict):
            raise ValueError("artifacts must be a mapping")
        for name, path in artifacts.items():
            if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or name in {".", ".."}:
                raise ValueError("invalid artifact name")
            relative_path(path)
    if participants != ("coverage" in reporting):
        raise ValueError("coverage policy and participating tasks must both be declared")
    if participants:
        if not isinstance(coverage, dict) or set(coverage) != {"version", "config", "minimum"}:
            raise ValueError("invalid coverage policy")
        version, minimum = coverage["version"], coverage["minimum"]
        if not isinstance(version, str) or not re.fullmatch(r"[0-9][A-Za-z0-9.+!_-]*", version):
            raise ValueError("invalid coverage tool version")
        if type(minimum) not in (int, float) or not 0 <= minimum <= 100:
            raise ValueError("invalid coverage minimum")
        if not under(checkout, relative_path(coverage["config"])).is_file():
            raise ValueError("coverage configuration is missing")
    return reporting


def admit_ci_tasks(config: ControllerConfig, ci_task_list: list[dict], ci_workflow_context: dict) -> CIPlan:
    if not isinstance(ci_task_list, list) or not ci_task_list:
        raise ValueError("CI task list is empty")
    pool = path_component(ci_workflow_context.get("pool", "local"))
    task_ids = []
    for task in ci_task_list:
        task_ids.append(path_component(task["task_id"]))
        if not isinstance(task["command"], list) or not task["command"]:
            raise ValueError("CI task command is empty")
        if not all(isinstance(arg, str) for arg in task["command"]) or not task["command"][0]:
            raise ValueError("CI task command must contain a program and string arguments")
        if pool == "local":
            slurm_resource_args(config, task["resources"])
    exclusive = any(task["resources"].get("exclusive") is True for task in ci_task_list)
    if exclusive and len(ci_task_list) != 1:
        raise ValueError("exclusive workflow must contain exactly one task")
    if len(set(task_ids)) != len(task_ids):
        raise ValueError("CI task IDs must be distinct")
    device_filter = ci_device_filter_features(ci_workflow_context)
    if pool != "local":
        if pool not in config.native_pools:
            raise ValueError("institutional pool unavailable")
        if device_filter:
            raise ValueError("institutional CI does not support private device filters")
        ci_task_list = Pool_ConstrainTasks(config.native_pools[pool], ci_task_list, "ci")
    checkout = Path(ci_workflow_context["ci_checkout_dir"]).resolve(strict=True)
    if not checkout.is_dir():
        raise ValueError("CI checkout is not a directory")
    repository_name = path_component(ci_workflow_context["repository_name"])
    reporting = validate_ci_reporting(ci_task_list, ci_workflow_context, checkout)
    ci_task_list = [
        {**task, "pytest_event_file": task["reports"].get("pytest_events") if reporting is not None
         else "results/pytest-events.jsonl"}
        for task in ci_task_list
    ]
    context = WorkflowContext(ci_workflow_id_prefix(ci_workflow_context), repository_name, device_filter, pool=pool)
    steps = ci_workflow_context.get("workflow_report_steps", [])
    if not isinstance(steps, list):
        raise ValueError("workflow_report_steps must be a list")
    for step in steps:
        command = step.get("command") if isinstance(step, dict) else None
        if not isinstance(command, list) or not command or not all(isinstance(arg, str) for arg in command) or not command[0]:
            raise ValueError("CI report command must contain a program and string arguments")
        env = step.get("env", {})
        if not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
            raise ValueError("CI report command env must map strings to strings")
    return CIPlan(context, ci_task_list, checkout, steps, reporting)
