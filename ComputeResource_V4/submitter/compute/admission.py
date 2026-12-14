"""Authorize ordinary compute submissions against user policy and Slurm inventory."""
from __future__ import annotations

import asyncio
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import re

from scheduler import (
    Scheduler, WorkflowContext, allocation_walltime_minutes, collect_resource_status, device_feature,
    path_component, slurm_resource_args,
)
from permission_client import ComputePermission, PermissionClient, DEFAULT_MAX_PACKAGE_BYTES
from slurm_config import Pool_ConstrainTasks
from submission_protocol import validate_submit_context, validate_submit_request, validate_submit_tasks
from .delivery import Delivery_Plan, Delivery_ValidatePath


@dataclass(frozen=True)
class ComputeUser:
    name: str
    result_roots: tuple[Path, ...]
    account: str | None
    ssh_target: str | None = None
    ssh_result_root: Path | None = None


def load_users(settings: dict) -> dict[str, ComputeUser]:
    users = {}
    accounts = set()
    policies = settings.get("users", {})
    if not isinstance(policies, dict):
        raise ValueError("users must be a table of compute submitters")
    for name, policy in policies.items():
        path_component(name)
        if not isinstance(policy, dict):
            raise ValueError(f"expected a policy table for {name}")
        if set(policy) - {"waiting_limit", "result_roots", "account", "ssh_target", "ssh_result_root"}:
            raise ValueError("unknown result or account policy; migrate credentials to the permission server")
        roots = policy.get("result_roots", [])
        if not isinstance(roots, list) or any(not isinstance(p, str) or not Path(p).is_absolute() for p in roots):
            raise ValueError("result_roots must be a list of absolute directories")
        account = path_component(policy["account"]) if "account" in policy else None
        if account is not None:
            if account.casefold() in accounts:
                raise ValueError("compute users require distinct Slurm Accounts")
            accounts.add(account.casefold())
        target, remote = policy.get("ssh_target"), policy.get("ssh_result_root")
        if target is not None or remote is not None:
            if (not isinstance(target, str) or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.@-]*", target)
                    or not isinstance(remote, str)):
                raise ValueError("configure one ssh_target and absolute ssh_result_root per user")
            remote = Delivery_ValidatePath(remote)
        users[name] = ComputeUser(name, tuple(Delivery_ValidatePath(p).resolve() for p in roots),
                                  account, target, remote)
    return users


@dataclass(frozen=True)
class ComputePlan:
    context: WorkflowContext
    tasks: list[dict]
    user: ComputeUser
    task_limit: int
    delivery: dict | None
    identity: dict
    package: dict


class ComputeAdmission:
    def __init__(self, scheduler: Scheduler, settings: dict):
        self.scheduler = scheduler
        self.max_package_bytes = settings.get("max_package_bytes", DEFAULT_MAX_PACKAGE_BYTES)
        self.users = load_users(settings)
        self._policy_lock = asyncio.Lock()

    async def check(self, request: dict, permissions: PermissionClient) -> ComputePlan:
        validate_submit_request(request)
        context = request["workflow_context"]
        validate_submit_context(context)
        if context["package"]["size"] > self.max_package_bytes:
            raise ValueError("source package exceeds max_package_bytes")
        pool = context.get("pool", "local")
        if pool == "local":
            # Serialize authorization with policy publication so a slower, older
            # response cannot replace newer shared admission constraints.
            async with self._policy_lock:
                permission = await permissions.query_compute(request["token"], execution=True)
                self.scheduler.update_gpu_policy(permission.user, permission.gpu_limit, permission.gpu_model_limits)
        else:
            permission = await permissions.query_compute(request["token"], pool, execution=True)
        if (not permission.compute_enabled or pool not in permission.allowed_pools
                or pool == "local" and not permission.allowed_nodes):
            raise ValueError("compute permission denied")
        if pool != "local" and (permission.balance is None or permission.balance <= 0):
            raise ValueError("institutional pool balance must be positive")
        user = self.users.get(permission.user, ComputeUser(permission.user, (), None))
        delivery = Delivery_Plan(context, user, self.scheduler.config.core_root)
        limits = {model.casefold(): count for model, count in permission.gpu_model_limits.items()}
        allowed_models = {model.casefold() for model in permission.allowed_gpu_models}
        if pool == "local":
            tasks = validate_compute_tasks(request["task_list"], self.scheduler, user)
            validate_task_minutes(tasks, permission)
            try:
                snapshot = await collect_resource_status(self.scheduler.slurm, admission=True)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError):
                # Ordinary users must not receive private operator diagnostics.
                raise ValueError("Slurm resource status unavailable") from None
            tasks = constrain_tasks(tasks, self.scheduler.config, permission, snapshot)
            pool_models = {model.casefold() for node in snapshot["nodes"] for model in node["gpu"]["models"]}
            limits = {model: count for model, count in limits.items() if model in pool_models}
        else:
            if pool not in self.scheduler.config.native_pools:
                raise ValueError("institutional pool unavailable")
            tasks = request["task_list"]
            validate_submit_tasks(tasks)
            validate_task_minutes(tasks, permission)
            gpu_models = {model: min(count, permission.gpu_limit) for model, count in limits.items()
                          if model in allowed_models}
            tasks = Pool_ConstrainTasks(self.scheduler.config.native_pools[pool], tasks, "compute", gpu_models=gpu_models)
        for task in tasks:
            resources = task["resources"]
            if resources["gpus"] or any(resources.get("_allowed_gpu_models_by_node", {}).values()):
                if pool == "local" and user.account is None:
                    raise ValueError("GPU quota requires a configured Slurm Account for this user")
                resources["_gpu_quota"] = {"total": permission.gpu_limit, "models": limits}
        prefix = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-compute")
        workflow_context = WorkflowContext(prefix, "", python_path=context["environment"]["python_path"], pool=pool)
        return ComputePlan(workflow_context, tasks, user, permission.task_limit, delivery, permission.identity, context["package"])


def validate_compute_tasks(tasks, scheduler: Scheduler, user: ComputeUser) -> list[dict]:
    validate_submit_tasks(tasks)
    normalized = []
    for task in tasks:
        resources = dict(task["resources"])
        if user.account is not None:
            resources["account"] = user.account
        slurm_resource_args(scheduler.config, resources)
        if resources.get("exclusive") and len(tasks) != 1:
            raise ValueError("exclusive workflow must contain exactly one task")
        normalized.append({**task, "resources": resources})
    return normalized


def _memory_mib(value: str) -> int:
    match = re.fullmatch(r"([0-9]+)([KMGTP]?)", value, re.I)
    if not match:
        raise ValueError("invalid Slurm memory request")
    count = int(match[1])
    unit = match[2].upper() or "M"
    if unit == "K":
        return (count + 1023) // 1024
    return count * 1024 ** ("MGTP".index(unit))


def _minutes(value: str) -> float:
    if value in {"UNLIMITED", "INFINITE"}:
        return float("inf")
    days, separator, remainder = value.partition("-")
    if separator:
        if not days.isdecimal():
            raise ValueError("invalid Slurm partition time limit")
        day_minutes = int(days) * 1440
    else:
        remainder, day_minutes = days, 0
    if not re.fullmatch(r"(?:\d+:){1,2}\d+", remainder):
        raise ValueError("invalid Slurm partition time limit")
    parts = [int(x) for x in remainder.split(":")]
    if len(parts) == 2:
        return day_minutes + parts[0] + parts[1] / 60
    return day_minutes + parts[0] * 60 + parts[1] + parts[2] / 60


def _within(value, limit):
    if limit is None or limit in {"UNLIMITED", "INFINITE", "0"}:
        return True
    if not isinstance(limit, str) or not limit.isdecimal():
        raise ValueError("invalid Slurm partition resource limit")
    return value <= int(limit)


def _constraint_matches(value, features):
    # Only feature expressions with well-defined membership against the
    # reported node features are accepted for ordinary compute admission.
    # Slurm's single-node AND/OR expressions are evaluated left-to-right.
    if not re.fullmatch(r"[A-Za-z0-9_.-]+(?:[&|][A-Za-z0-9_.-]+)*", value):
        raise ValueError("unsupported compute constraint expression")
    tokens = re.split(r"([&|])", value)
    matched = tokens[0] in features
    for operator, name in zip(tokens[1::2], tokens[2::2]):
        matched = (matched and name in features) if operator == "&" else (matched or name in features)
    return matched


def _partition_fits(partition, resources, memory, node):
    if not resources.get("exclusive") and (
        partition.get("Exclusive") == "NODE" or partition.get("OverSubscribe") == "EXCLUSIVE"
    ):
        return False
    minimum = partition.get("MinNodes", "0")
    if not minimum.isdecimal():
        raise ValueError("invalid Slurm partition resource limit")
    if int(minimum) > 1:
        return False
    cpus = node["cpu"]["total"] if resources.get("exclusive") else resources["cpus"]
    if not _within(cpus, partition.get("MaxCPUsPerNode")):
        return False
    minutes = allocation_walltime_minutes(resources, compute=True)
    if "MaxTime" in partition and minutes > _minutes(partition["MaxTime"]):
        return False
    effective_memory = memory or node["memory_mib"]["total"]
    if not _within(effective_memory, partition.get("MaxMemPerNode")):
        return False
    max_per_cpu = partition.get("MaxMemPerCPU")
    if max_per_cpu not in {None, "0", "UNLIMITED", "INFINITE"} and not _within(
        (effective_memory + cpus - 1) // cpus, max_per_cpu
    ):
        return False
    return True


def validate_task_minutes(tasks, permission):
    for task in tasks:
        minutes = task["resources"]["minutes"]
        if type(minutes) is not int or not 0 < minutes < permission.max_task_minutes:
            raise ValueError("task minutes must be positive and less than max_task_minutes")


def constrain_tasks(tasks: list[dict], config, permission: ComputePermission, snapshot: dict) -> list[dict]:
    """Check the entire batch without reserving any tasks or mutating the original."""
    if not permission.compute_enabled or "local" not in permission.allowed_pools or not permission.allowed_nodes:
        raise ValueError("compute permission denied")
    validate_task_minutes(tasks, permission)
    known_nodes = set(snapshot["_all_node_names"])
    if not set(config.executor_names) <= known_nodes:
        raise ValueError("incomplete Slurm resource inventory")
    for name in known_nodes:
        path_component(name)
    allowed_nodes = set(permission.allowed_nodes) & set(config.executor_names)
    allowed_models = {name.casefold() for name in permission.allowed_gpu_models}
    limits = {}
    for model, limit in permission.gpu_model_limits.items():
        canonical = model.casefold()
        if canonical in limits:
            raise ValueError("ambiguous GPU model permission")
        limits[canonical] = limit
    partitions = snapshot["_partition_records"]
    normalized = []
    for task in tasks:
        resources = dict(task["resources"])
        resources["_compute_deadline"] = True
        gpus = resources["gpus"]
        exclusive = resources.get("exclusive") is True
        if gpus > permission.gpu_limit:
            raise ValueError("GPU request exceeds permission limit")
        group, gpu_type = resources.get("gpu_group"), resources.get("gpu_type")
        for model in (group, gpu_type):
            if model is not None:
                path_component(model)
        if group and gpu_type and group.casefold() != gpu_type.casefold():
            raise ValueError("conflicting GPU model selectors")
        requested_model = (group or gpu_type or "").casefold()
        if requested_model and not gpus:
            raise ValueError("GPU model specified for CPU-only task")
        raw_partition = resources.get("partition") or (config.gpu_partitions if gpus else config.cpu_partitions)
        requested_partitions = raw_partition.split(",")
        for part in requested_partitions:
            path_component(part)
        explicit_node = resources.get("node", "auto")
        if explicit_node != "auto":
            path_component(explicit_node)
        feature = device_feature(resources["device"]) if "device" in resources else None
        constraint = resources.get("constraint")
        if constraint is not None:
            _constraint_matches(constraint, set())  # validate independently of inventory
        memory = _memory_mib(resources["memory"])
        # One partition and, for GPU jobs, one concrete GRES type are selected
        # for the entire job. Keep all feasible nodes for that combination;
        # Slurm, not the Submitter, decides which candidate actually runs.
        candidates = defaultdict(dict)
        for node in snapshot["nodes"]:
            name = node["node"]
            if name not in allowed_nodes or explicit_node not in {"auto", name}:
                continue
            if resources["cpus"] > node["cpu"]["total"] or memory > node["memory_mib"]["total"]:
                continue
            features = set(node["features"])
            if feature is not None and feature not in features:
                continue
            if constraint is not None and not _constraint_matches(constraint, features):
                continue
            models = node["gpu"]["models"]
            permitted_models = {
                model: min(count, limits.get(model.casefold(), 0))
                for model, count in models.items()
                if model.casefold() in allowed_models and model != "untyped"
            }
            if exclusive and (node["gpu"]["total"] > permission.gpu_limit or any(
                count > permitted_models.get(model, 0) for model, count in models.items()
            )):
                continue
            if gpus:
                types = [model for model, count in permitted_models.items()
                         if count >= gpus and (not requested_model or model.casefold() == requested_model)]
            else:
                types = [None]
            for partition in requested_partitions:
                if partition not in partitions or partition not in node["partitions"]:
                    continue
                if not _partition_fits(partitions[partition], resources, memory, node):
                    continue
                for model in types:
                    allowance = dict(models) if exclusive else ({model: gpus} if model else {})
                    candidates[(partition, model)][name] = allowance
        if not candidates:
            raise ValueError("no authorized Slurm resource satisfies task request")
        selected_partition, selected_model = min(
            candidates, key=lambda item: (-len(candidates[item]), requested_partitions.index(item[0]), item[1] or "")
        )
        chosen = candidates[(selected_partition, selected_model)]
        resources["partition"] = selected_partition
        resources.pop("gpu_group", None)
        if selected_model is not None:
            resources["gpu_type"] = path_component(selected_model)
        resources["_allowed_nodes"] = sorted(chosen)
        resources["_excluded_nodes"] = sorted(known_nodes - chosen.keys())
        # Internal limits, not an expanded external request. Recheck actual
        # allocated node + concrete typed GPU counts before Worker dispatch.
        resources["_allowed_gpu_models_by_node"] = chosen
        slurm_resource_args(config, resources)
        normalized.append({**task, "resources": resources})
    return normalized
