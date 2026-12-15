"""Read-only compute queries, scoped by the controller's authenticated identity."""
from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import datetime, timezone
import re
import time

from scheduler import (
    GPU_STATUS_TTL, TERMINAL_TASK_STATES, collect_node_status, collect_queue_status, collect_resource_status,
    path_component, queue_positions,
)
from submission_protocol import validate_control_request

READ_ERRORS = (OSError, RuntimeError, ValueError, TypeError, KeyError)
NOT_FOUND = "unknown compute workflow or task"
TASK_FIELDS = (
    "task_id", "job_id", "state", "executor_name", "requested_resources", "allocation",
    "queue_seconds", "elapsed_seconds", "progress", "exit_code", "error", "result_dir",
    "allocation_started_at", "allocation_ended_at", "worker_started_at", "deadline_epoch",
    "hard_deadline_epoch", "queue_reason", "wait_reason", "gpu_committed",
)
HISTORY_TASK_FIELDS = TASK_FIELDS


def observed_at():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def own_live(scheduler, user):
    return {workflow.workflow_id: workflow for workflow in scheduler.workflows_by_id.values()
            if workflow.source == "compute" and workflow.submitter == user}


async def _queue_pending(scheduler, user):
    """Take one ownership-scoped Slurm snapshot for counts and task projections."""
    try:
        return {(row["workflow_id"], row["task_id"]): row
                for row in await scheduler.Compute_Pending(user)}
    except READ_ERRORS:
        return None


def _queue_quota(pending, limit):
    count = None if pending is None else len(pending)
    return {"user_pending_count": count, "submitter_waiting": count, "task_limit": limit,
            "task_remaining": None if count is None else max(0, limit - count)}


def find_workflow(scheduler, workflow_id, user):
    workflow = scheduler.workflows_by_id.get(path_component(workflow_id))
    if workflow is not None:
        if workflow.source != "compute" or workflow.submitter != user:
            raise ValueError(NOT_FOUND)
        return workflow, None
    record = scheduler.load_compute_record(workflow_id, user=user)
    if record is None or record.get("source") != "compute" or record.get("user") != user:
        raise ValueError(NOT_FOUND)
    return None, record


def load_history(scheduler, workflow_id, user):
    """The caller must authenticate first; None user is reserved for admin cancel."""
    record = scheduler.load_compute_record(path_component(workflow_id), user=user)
    if (record is None or record.get("source") != "compute" or not record.get("finished")
            or (user is not None and record.get("user") != user)):
        return None
    return record


def historical_task_status(scheduler, history, task_id):
    task_id = path_component(task_id)
    task = next((row for row in history["task_list"] if row["task_id"] == task_id), None)
    if task is None:
        raise ValueError(NOT_FOUND)
    fields = {name: task[name] for name in TASK_FIELDS if name in task}
    if history.get("pool", "local") != "local":
        fields.update(pool=history["pool"], node=task.get("node"))
    fields.setdefault("executor_name", "")
    fields.setdefault("error", None)
    fields.setdefault("exit_code", None)
    fields.setdefault("job_id", None)
    fields.setdefault("result_dir", None)
    for key in ("requested_resources", "allocation", "progress"):
        fields.setdefault(key, {})
    for key in ("queue_seconds", "elapsed_seconds", "allocation_started_at", "allocation_ended_at",
                "worker_started_at", "deadline_epoch", "hard_deadline_epoch", "wait_reason"):
        fields.setdefault(key, None)
    return {**fields, "workflow_id": history["workflow_id"], "waiting": False, "queued": False,
            "user_pending_count": None, "submitter_waiting": None, "queue_position": None, "queue_reason": None}


def _workflow_pool(workflow, record=None):
    return workflow.context.pool if workflow is not None else record.get("pool", "local")


def _pool_check(scheduler, pool):
    if pool != "local" and pool not in scheduler.config.native_pools:
        raise ValueError("unknown institutional pool")


async def _pool_queue(scheduler, pool):
    if pool == "local":
        return await collect_queue_status(scheduler.slurm)
    _pool_check(scheduler, pool)
    return await scheduler.native.Pool_Status(pool)


def _pool_positions(queue):
    # A site without visible job priorities cannot supply a queue position.
    return queue_positions({**queue, "jobs": [
        {**job, "priority": job.get("priority"), "job_id": str(job["job_id"])} for job in queue["jobs"]
    ]})


async def positions_or_unknown(scheduler, pool="local"):
    try:
        return _pool_positions(await _pool_queue(scheduler, pool))
    except READ_ERRORS:
        # A Task's known execution status is still useful if Slurm cannot
        # determine its place in the queue.
        return {}


def _queue_project(status, pending, positions):
    row = pending.get((status["workflow_id"], status["task_id"])) if pending is not None else None
    queued = None if pending is None else row is not None
    state = status["state"]
    if queued and state not in TERMINAL_TASK_STATES and state != "CANCELLING":
        state = "QUEUED"
    elif not queued and state == "QUEUED":
        # The controller's last poll can lag behind allocation or cancellation.
        state = "UNKNOWN"
    reason = row.get("reason") if row else None
    job_id = row["job_id"] if row else status.get("job_id")
    count = None if pending is None else len(pending)
    return {**status, "state": state, "job_id": job_id, "queued": queued, "waiting": queued,
            "queue_reason": reason, "wait_reason": reason,
            "user_pending_count": count, "submitter_waiting": count,
            "queue_position": positions.get(str(job_id)) if queued else None}


def _task_live(scheduler, workflow, task_id):
    if path_component(task_id) not in workflow.compute_tasks:
        raise ValueError(NOT_FOUND)
    status = scheduler.compute_task_status(workflow, task_id)
    if _workflow_pool(workflow) != "local":
        status = {**status, "pool": _workflow_pool(workflow)}
    return status


async def query_task_status(scheduler, workflow, task_id):
    # Do not issue even a read-only queue command for a missing task.
    status = _task_live(scheduler, workflow, task_id)
    pending = await _queue_pending(scheduler, workflow.submitter)
    positions = (await positions_or_unknown(scheduler, _workflow_pool(workflow))
                 if pending and (workflow.workflow_id, task_id) in pending else {})
    return _queue_project(status, pending, positions)


def workflow_tasks(scheduler, workflow, record, pending, positions):
    if workflow is not None:
        tasks = [_task_live(scheduler, workflow, task["task_id"]) for task in workflow.tasks]
    else:
        tasks = [historical_task_status(scheduler, record, task["task_id"]) for task in record["task_list"]]
    return [_queue_project(task, pending, positions) for task in tasks]


def active_workflows(scheduler, user):
    live = own_live(scheduler, user)
    # Recovered unfinished work is unknown, not a confirmed historical result.
    for workflow_id, record in scheduler.recovered_workflows.items():
        if workflow_id not in scheduler.workflows_by_id and record["user"] == user:
            yield None, record
    for workflow in live.values():
        if workflow.workflow_phase != "FINISHED":
            yield workflow, None


def history_projection(record):
    result = {"workflow_id": record["workflow_id"], "success": record["success"],
            "finished_at": record.get("finished_at"), "report_dir": record["report_dir"],
            "task_list": [{key: row.get(key) for key in HISTORY_TASK_FIELDS}
                          for row in record["task_list"]]}
    if record.get("delivery") is not None:
        result["delivery"] = record["delivery"]
    if record.get("pool", "local") != "local":
        result["pool"] = record["pool"]
        for projected, task in zip(result["task_list"], record["task_list"]):
            projected.update(pool=record["pool"], node=task.get("node"))
    return result


def job_holds_resources(scheduler, job, workflow):
    """External Slurm release is not proof that a dispatched scope has stopped."""
    return (not job.allocation_released
            or (job.dispatched_to_executor and not job.finished)
            or (job.exclusive and job.dispatched_to_executor
                and (not workflow.exclusive_cleanup_confirmed
                     or job.slurm_job_id in scheduler.exclusive_node_owners.values())))


def live_usage(scheduler, user, pending):
    """Current ordinary Task usage; unconfirmed allocations stay unknown."""
    running = []
    totals = Counter()
    model_totals = Counter()
    queued = pending or {}
    unknown = (any(record["user"] == user and record.get("pool", "local") == "local"
                   and any((record["workflow_id"], task_id) not in queued for task_id in record["unreleased_task_ids"])
                   for record in scheduler.recovered_workflows.values())
               or any(owner == user for owner, _ in scheduler.legacy_unverified_tasks.values()))
    unknown_cpu = unknown_ram = unknown_gpu = unknown_model = bool(unknown)
    for workflow in own_live(scheduler, user).values():
        if _workflow_pool(workflow) != "local":
            continue
        running_ids = []
        for task in workflow.tasks:
            task_id = task["task_id"]
            if (workflow.workflow_id, task_id) in queued:
                continue
            record = workflow.compute_tasks[task_id]
            job = scheduler.slurm_jobs_by_id.get(record.job_id)
            resources = task["resources"]
            may_use_gpu = resources.get("gpus", 0) or resources.get("exclusive")
            if job is None:
                if record.state in {"SUBMITTING", "RECONCILING", "UNKNOWN"}:
                    unknown_cpu = unknown_ram = True
                    if may_use_gpu:
                        unknown_gpu = unknown_model = True
                continue
            if (job.started or job.latest_progress) and not job.finished and not job.state_unknown:
                running_ids.append(task_id)
            if not job_holds_resources(scheduler, job, workflow):
                continue
            allocation = job.slurm_allocation
            if allocation is None:
                # A known queued job may have acquired resources since the
                # last poll. Do not use its requested counts in place of facts.
                unknown_cpu = unknown_ram = True
                if may_use_gpu:
                    unknown_gpu = unknown_model = True
                continue
            cpu_ids, gpu_ids, ram = allocation.get("cpu_ids"), allocation.get("gpu_ids"), allocation.get("memory")
            if cpu_ids is None:
                unknown_cpu = True
            else:
                totals["cpu"] += len(cpu_ids)
            if type(ram) is not int:
                unknown_ram = True
            else:
                totals["memory_mib"] += ram
            if job.allocation_released:
                continue
            if gpu_ids is None:
                unknown_gpu = unknown_model = True
                continue
            totals["gpu"] += len(gpu_ids)
            models = allocation.get("gpu_models") or {}
            for index in gpu_ids:
                model = models.get(index, models.get(str(index)))
                if not model:
                    unknown_model = True
                else:
                    model_totals[model.casefold()] += 1
        if running_ids:
            running.append({"workflow_id": workflow.workflow_id, "task_count": len(running_ids),
                            "task_ids": running_ids})
    return running, {
        "cpu_used": None if unknown_cpu else totals["cpu"],
        "memory_used_mib": None if unknown_ram else totals["memory_mib"],
        "gpu_used": None if unknown_gpu else totals["gpu"],
        "gpu_model_used": None if unknown_model else dict(model_totals),
    }


def gpu_models_for_node(scheduler, node, gpu):
    """Use the deployed Slurm device order, never infer mixed types by count."""
    total = gpu["total"]
    if type(total) is not int or total < 1:
        return {}
    models = gpu["models"]
    if len(models) == 1 and sum(models.values()) == total:
        model = next(iter(models))
        return {index: model if model != "untyped" else None for index in range(total)}
    try:
        lines = scheduler.config.slurm_conf_path.with_name("gres.conf").read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        return {}
    devices = []
    for line in lines:
        fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
        if fields.get("NodeName") != node or fields.get("Name") != "gpu":
            continue
        match = re.fullmatch(r"/dev/nvidia([0-9]+)", fields.get("File", ""))
        if match is None or not fields.get("Type"):
            return {}
        devices.append((int(match[1]), fields["Type"]))
    # The repository's generated gres.conf uses one record per device File,
    # sorted by minor; confirm the aggregate against the current Slurm report.
    if (len(devices) != total or len({minor for minor, _ in devices}) != total
            or Counter(model for _, model in devices) != models):
        return {}
    return {index: model for index, (_, model) in enumerate(sorted(devices))}


def allocated_users(scheduler, allowed_nodes):
    node_users = defaultdict(set)
    card_users = defaultdict(set)
    for job in scheduler.slurm_jobs_by_id.values():
        workflow = scheduler.workflows_by_id[job.workflow_id]
        if not job_holds_resources(scheduler, job, workflow) or job.slurm_allocation is None:
            continue
        node = job.slurm_allocation["executor_name"]
        if node not in allowed_nodes:
            continue
        user = workflow.submitter
        node_users[node].add(user)
        for index in job.slurm_allocation.get("gpu_ids", ()):
            card_users[node, index].add(user)
    return node_users, card_users


def device_state(node, index, current, owners):
    gpu = node["gpu"]
    state = set(node["state"].split("+"))
    if index in gpu["allocated_indices"] or owners or current == "busy":
        return "busy"
    if state & {"DOWN", "FAIL", "FAILING", "INVALID_REG", "MAINT", "FUTURE"}:
        return "failed"
    if index in gpu["drained_indices"] or state & {"DRAIN", "DRAINING", "DRAINED"}:
        return "drained"
    if (current == "free" and not node.get("exclusive_owner")
            and state and state <= {"IDLE", "MIXED", "ALLOCATED", "EXTERNAL", "DEGRADED"}
            and index in gpu["free_indices"]):
        return "free"
    return "unknown"


def unknown_node(name):
    capacity = {"total": None, "allocated": None, "unallocated": None}
    return {"node": name, "state": "UNKNOWN", "partitions": [], "cpu": dict(capacity),
            "memory_mib": dict(capacity), "users": [],
            "gpu": {"models": {}, "total": None, "allocated_indices": [], "drained_indices": [],
                    "free_indices": [], "devices": []}}


def project_nodes(scheduler, nodes, *, public=False):
    """Shared owner, freshness and per-device status projection for both scopes."""
    node_users, card_users = allocated_users(scheduler, {node["node"] for node in nodes})
    projected = []
    now = time.monotonic()
    for node in nodes:
        name = node["node"]
        gpu = node["gpu"]
        models = gpu_models_for_node(scheduler, name, gpu)
        record = scheduler.gpu_status.get(name)
        connected = name in scheduler.executor_channels_by_name
        age = max(0.0, now - record[0]) if record is not None else None
        fresh = age is not None and connected and age < GPU_STATUS_TTL
        states = record[1] if fresh else {}
        devices = []
        for index in range(gpu["total"] or 0):
            owners = card_users[name, index]
            devices.append({"index": index, "model": models.get(index),
                            "state": device_state(node, index, states.get(index), owners),
                            "user": next(iter(owners)) if len(owners) == 1 else None,
                            "executor_state": record[1].get(index) if record is not None else None,
                            "slurm_allocated": index in gpu["allocated_indices"],
                            "slurm_drained": index in gpu["drained_indices"],
                            "automatic_drained": index in gpu.get("automatic_drained_indices", ())})
        row = ({key: node[key] for key in ("node", "state", "partitions", "cpu", "memory_mib")}
               if public else dict(node))
        row.update({"users": sorted(node_users[name]), "executor_connected": connected,
                    "gpu": {**gpu, "devices": devices, "observation_fresh": fresh,
                            "observation_age_seconds": age}})
        # Administrator status includes the management intent and protection
        # details. Personal projection still contains only authorized nodes.
        admin = getattr(scheduler, "node_admin", None)
        if not public and admin is not None:
            row = admin.project(row)
        projected.append(row)
    return projected


async def _pool_user_status(scheduler, permission, pool, pending):
    """Report site capacity separately from this user's verified allocation facts."""
    _pool_check(scheduler, pool)
    user = permission.user
    visible = permission.compute_enabled and pool in permission.allowed_pools
    snapshot = await scheduler.native.Pool_Status(pool) if visible else {}
    partitions = snapshot.get("partitions", {})
    queued = pending or {}
    running = []
    unknown_cpu = unknown_gpu = unknown_memory = False
    totals = Counter()
    models = Counter()
    for row in scheduler.native.records.values():
        if row["pool"] != pool or row["user"] != user or row["source"] != "compute" or row["terminal"]:
            continue
        if (row["workflow_id"], row["task_id"]) in queued:
            continue
        resources = row["resources"]
        usage = row.get("usage")
        if usage and not usage.get("ended_at"):
            totals.update(cpu=usage["cpus"], memory_mib=usage["memory_mib"])
            models.update({model.casefold(): count for model, count in usage["gpus"].items()})
        elif usage is None and (row["job_id"] is not None or row["state"] in {"SUBMITTING", "RECONCILING", "UNKNOWN"}):
            unknown_cpu = unknown_memory = True
            if resources.get("gpus"):
                unknown_gpu = True
        if row["state"] == "RUNNING":
            running.append((row["workflow_id"], row["task_id"]))
    running_by_workflow = defaultdict(list)
    for workflow_id, task_id in running:
        running_by_workflow[workflow_id].append(task_id)
    gpu_used = None if unknown_gpu else sum(models.values())
    model_used = None if unknown_gpu else dict(models)
    gpu_remaining = None if unknown_gpu else max(0, permission.gpu_limit - gpu_used)
    model_remaining = None if unknown_gpu else {model: max(0, limit - models[model.casefold()])
                                                for model, limit in permission.gpu_model_limits.items()}
    return {"type": "user_status", "user": user, "pool": pool, "compute_enabled": permission.compute_enabled,
            "allowed_pools": list(permission.allowed_pools), "allowed_gpu_models": list(permission.allowed_gpu_models),
            "allowed_nodes": list(permission.allowed_nodes), "observed_at": snapshot.get("observed_at", observed_at()),
            "balance": permission.balance, "max_task_minutes": permission.max_task_minutes,
            "user_task_count": scheduler.user_task_count(user), **_queue_quota(pending, permission.task_limit),
            "running_task_count": len(running), "running_workflow_count": len(running_by_workflow),
            "running_workflows": [{"workflow_id": workflow_id, "task_count": len(task_ids), "task_ids": task_ids}
                                  for workflow_id, task_ids in running_by_workflow.items()],
            "cpu_used": None if unknown_cpu else totals["cpu"], "memory_used_mib": None if unknown_memory else totals["memory_mib"],
            "gpu_used": gpu_used, "gpu_model_used": model_used,
            "gpu_limit": permission.gpu_limit, "gpu_model_limits": permission.gpu_model_limits,
            "gpu_committed": gpu_used, "gpu_model_committed": model_used,
            "gpu_policy_source": "permission_service",
            "gpu_remaining": gpu_remaining, "gpu_model_remaining": model_remaining,
            "gpu_dispatch_remaining": gpu_remaining, "gpu_model_dispatch_remaining": model_remaining,
            "partitions": partitions, "nodes": snapshot.get("nodes", []),
            "executor_connected": snapshot.get("executor_connected", False)}


async def _user_status(scheduler, permission, pool, pending):
    if pool != "local":
        return await _pool_user_status(scheduler, permission, pool, pending)
    user = permission.user
    names = (set(permission.allowed_nodes) & scheduler.config.executor_names
             if permission.compute_enabled and "local" in permission.allowed_pools else set())
    nodes = []
    if names:
        # If device facts are unavailable, the user's task and permission
        # information remains queryable; never report imaginary free cards.
        try:
            visible = {node["node"]: node for node in await collect_node_status(scheduler.slurm, names)}
            nodes = [visible.get(name, unknown_node(name)) for name in sorted(names)]
        except READ_ERRORS:
            nodes = [unknown_node(name) for name in sorted(names)]

    public_nodes = project_nodes(scheduler, nodes, public=True)
    running, usage = live_usage(scheduler, user, pending)
    gpu_used = usage["gpu_used"]
    gpu_model_used = usage["gpu_model_used"]
    return {"type": "user_status", "user": user, "compute_enabled": permission.compute_enabled,
            "allowed_pools": list(permission.allowed_pools), "allowed_gpu_models": list(permission.allowed_gpu_models),
            "allowed_nodes": list(permission.allowed_nodes), "observed_at": observed_at(),
            "max_task_minutes": permission.max_task_minutes, "user_task_count": scheduler.user_task_count(user),
            **_queue_quota(pending, permission.task_limit),
            "running_task_count": sum(row["task_count"] for row in running),
            "running_workflow_count": len(running), "running_workflows": running,
            "gpu_limit": permission.gpu_limit, "gpu_model_limits": permission.gpu_model_limits,
            **usage, **scheduler.gpu_quota_status(user),
            "gpu_policy_source": "last_authenticated_submission",
            "gpu_model_remaining": {model: max(0, limit - gpu_model_used.get(model.casefold(), 0))
                                    for model, limit in permission.gpu_model_limits.items()} if gpu_model_used is not None else None,
            "gpu_remaining": max(0, permission.gpu_limit - gpu_used) if gpu_used is not None else None,
            "nodes": public_nodes}


async def query_compute(scheduler, permission, request):
    """Dispatch a strictly validated request after the permission server accepts it."""
    action = request["type"]
    user = permission.user
    workflow_id = request.get("workflow_id")
    pool_filter = request.get("pool")
    if pool_filter is not None:
        _pool_check(scheduler, pool_filter)
    if action == "query_user_status":
        return await _user_status(scheduler, permission, pool_filter or "local", await _queue_pending(scheduler, user))
    if action == "query_history":
        if workflow_id is not None:
            record = load_history(scheduler, workflow_id, user)
            if record is None:
                raise ValueError(NOT_FOUND)
            records = [record]
        else:
            records = history_records(scheduler, user)
        if pool_filter is not None:
            records = [record for record in records if record.get("pool", "local") == pool_filter]
            if workflow_id is not None and not records:
                raise ValueError(NOT_FOUND)
        return {"type": "history", "workflows": [history_projection(record) for record in records]}
    if action == "query_workflow":
        if workflow_id is not None:
            workflows = [find_workflow(scheduler, workflow_id, user)]
        else:
            workflows = list(active_workflows(scheduler, user))
        if pool_filter is not None:
            workflows = [(workflow, record) for workflow, record in workflows
                         if _workflow_pool(workflow, record) == pool_filter]
            if workflow_id is not None and not workflows:
                raise ValueError(NOT_FOUND)
        pending = await _queue_pending(scheduler, user)
        return {"type": "workflows", **_queue_quota(pending, permission.task_limit),
                "workflows": await project_workflows(scheduler, workflows, pending)}

    workflow, record = find_workflow(scheduler, workflow_id, user)
    if action == "query_task":
        task_id = request["task_id"]
        if workflow is not None:
            result = await query_task_status(scheduler, workflow, task_id)
        else:
            result = historical_task_status(scheduler, record, task_id)
            if not record["finished"]:
                pending = await _queue_pending(scheduler, user)
                positions = (await positions_or_unknown(scheduler, _workflow_pool(workflow, record))
                             if pending and (workflow_id, task_id) in pending else {})
                result = _queue_project(result, pending, positions)
        return {"type": "task", **result}
    if action == "query_queue":
        pool = _workflow_pool(workflow, record)
        try:
            queue = await _pool_queue(scheduler, pool)
        except READ_ERRORS:
            raise ValueError("Slurm queue status unavailable") from None
        pending = await _queue_pending(scheduler, user)
        tasks = workflow_tasks(scheduler, workflow, record, pending, _pool_positions(queue))
        jobs = queue["jobs"]
        pending_count = (sum(job["state"] == "PENDING" for job in jobs)
                         if queue.get("pending_known", True) else None)
        result = {"type": "queue", "workflow_id": workflow_id, "observed_at": queue["observed_at"],
                "job_count": len(jobs) if pending_count is not None else None, "pending_count": pending_count,
                "running_count": sum(job["state"] == "RUNNING" for job in jobs), "task_count": len(tasks),
                "user_task_count": scheduler.user_task_count(user), **_queue_quota(pending, permission.task_limit),
                "task_list": [{key: task[key] for key in ("task_id", "job_id", "state", "queued", "queue_reason",
                                                          "queue_position")}
                              for task in tasks]}
        if pool != "local":
            result["pool"] = pool
        return result
    raise ValueError("invalid compute query")


async def project_workflows(scheduler, workflows, pending):
    workflow_ids = {workflow.workflow_id if workflow is not None else record["workflow_id"]
                    for workflow, record in workflows}
    pools = sorted({row.get("pool", "local") for row in (pending or {}).values()
                    if row["workflow_id"] in workflow_ids})
    positions = dict(zip(pools, await asyncio.gather(*(positions_or_unknown(scheduler, pool) for pool in pools))))
    results = []
    for workflow, record in workflows:
        pool = _workflow_pool(workflow, record)
        row = {"workflow_id": workflow.workflow_id if workflow is not None else record["workflow_id"],
               "task_list": workflow_tasks(scheduler, workflow, record, pending, positions.get(pool, {}))}
        if pool != "local":
            row["pool"] = pool
        results.append(row)
    return results


def history_records(scheduler, user):
    return [record for record in scheduler.iter_compute_records(user=user)
            if record.get("source") == "compute" and record.get("user") == user and record.get("finished")]


async def query_user_info(scheduler, requester, permission, request):
    cursor, limit = request.get("cursor"), request.get("limit", 100)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("invalid history page limit")
    if cursor is not None:
        path_component(cursor)
    records = sorted(history_records(scheduler, permission.user), key=lambda row: row["workflow_id"])
    pool_filter = request.get("pool")
    workflows = list(active_workflows(scheduler, permission.user))
    if pool_filter is not None:
        _pool_check(scheduler, pool_filter)
        records = [record for record in records if record.get("pool", "local") == pool_filter]
        workflows = [(workflow, record) for workflow, record in workflows
                     if _workflow_pool(workflow, record) == pool_filter]
    page = [row for row in records if cursor is None or row["workflow_id"] > cursor][:limit + 1]
    next_cursor = page[limit - 1]["workflow_id"] if len(page) > limit else None
    policy = asdict(permission)
    policy.pop("identity", None)
    if policy.get("balance") is None:
        policy.pop("balance", None)
    pending = await _queue_pending(scheduler, permission.user)
    return {"type": "user_info", "requester": requester, "user": permission.user,
            "permission": policy,
            "status": await _user_status(scheduler, permission, pool_filter or "local", pending),
            "active_workflows": await project_workflows(scheduler, workflows, pending),
            "history": {"workflows": [history_projection(row) for row in page[:limit]], "next_cursor": next_cursor}}


async def cancel_user_tasks(scheduler, user):
    # Freeze target Tasks before any awaits; later registrations are out of
    # scope. Never pass historical Slurm IDs to the cancel mechanism.
    live = [(workflow, task["task_id"]) for workflow in own_live(scheduler, user).values()
            for task in workflow.tasks]
    recovered = [(record["workflow_id"], task["task_id"], task["state"])
                 for wid, record in scheduler.recovered_workflows.items()
                 if wid not in scheduler.workflows_by_id and record["user"] == user
                 and record.get("source") == "compute" for task in record["task_list"]]
    selected = {(workflow.workflow_id, task_id) for workflow, task_id in live} | {
        (workflow_id, task_id) for workflow_id, task_id, _ in recovered}
    recovered.extend((workflow_id, task_id, "UNKNOWN")
                     for (workflow_id, task_id), (owner, _) in scheduler.legacy_unverified_tasks.items()
                     if owner == user and (workflow_id, task_id) not in selected)

    outcomes = []
    counts = {"requested": 0, "skipped": 0, "failed": 0}
    for workflow, task_id in live:
        record = workflow.compute_tasks[task_id]
        row = {"workflow_id": workflow.workflow_id, "task_id": task_id, "state": "UNKNOWN",
               "cancel_requested": record.cancel_requested, "error": None}
        try:
            if scheduler.workflows_by_id.get(workflow.workflow_id) is not workflow:
                # It may have completed/been retired while canceling earlier
                # tasks. Consult only its own retained terminal record.
                history = load_history(scheduler, workflow.workflow_id, user)
                if history is None:
                    raise ValueError(NOT_FOUND)
                row["state"] = historical_task_status(scheduler, history, task_id)["state"]
                if row["state"] not in TERMINAL_TASK_STATES:
                    raise ValueError(NOT_FOUND)
                counts["skipped"] += 1
            else:
                row["state"] = scheduler.compute_task_status(workflow, task_id)["state"]
                if row["state"] in TERMINAL_TASK_STATES:
                    counts["skipped"] += 1
                else:
                    status = await scheduler.cancel_compute_task(workflow, task_id)
                    row.update(state=status["state"], cancel_requested=record.cancel_requested)
                    if row["cancel_requested"]:
                        counts["requested"] += 1
                    elif row["state"] in TERMINAL_TASK_STATES:
                        counts["skipped"] += 1
                    else:
                        counts["failed"] += 1
                        row["error"] = "cancellation not confirmed as requested"
        except READ_ERRORS:
            # Partial failure must not obscure other Tasks' results.
            counts["failed"] += 1
            row.update(cancel_requested=record.cancel_requested, error="task cancellation could not be confirmed")
        outcomes.append(row)
    for workflow_id, task_id, state in recovered:
        finished = state in TERMINAL_TASK_STATES
        counts["skipped" if finished else "failed"] += 1
        outcomes.append({"workflow_id": workflow_id, "task_id": task_id,
                         "state": state, "cancel_requested": False,
                         "error": None if finished else "recovered task control context unavailable"})
    return {"type": "cancel_user_tasks", "accepted": True, "user_id": user, "tasks": outcomes, "counts": counts}


def status_workflows(scheduler, pool, queue):
    reasons = {str(job["job_id"]): job.get("reason") for job in queue if job["state"] == "PENDING"}
    rows = []
    for workflow in scheduler.workflows_by_id.values():
        if workflow.workflow_phase == "FINISHED" or _workflow_pool(workflow) != pool:
            continue
        jobs = {scheduler.slurm_jobs_by_id[job_id].task["task_id"]: scheduler.slurm_jobs_by_id[job_id]
                for job_id in workflow.slurm_job_ids} if pool == "local" else {}
        tasks = []
        for task in workflow.tasks:
            task_id = task["task_id"]
            if workflow.source == "compute":
                snapshot = scheduler.compute_task_status(workflow, task_id)
            elif pool != "local":
                record = scheduler.native.Scheduler_Record(workflow.workflow_id, task_id)
                snapshot = (scheduler.native.Task_Snapshot(record) if record is not None else
                            {"task_id": task_id, "job_id": None, "state": "WAITING"})
            elif task_id in jobs:
                snapshot = jobs[task_id].snapshot()
            else:
                snapshot = {"task_id": task_id, "job_id": None, "state": "WAITING"}
            tasks.append({key: snapshot[key] for key in ("task_id", "job_id", "state", "gpu_committed",
                                                         "allocation", "allocation_started_at", "allocation_ended_at") if key in snapshot})
            if workflow.source == "compute":
                reason = reasons.get(str(snapshot["job_id"]))
                tasks[-1].update(queue_reason=reason, wait_reason=reason)
            if pool != "local":
                tasks[-1]["node"] = snapshot.get("node")
        rows.append({"workflow_id": workflow.workflow_id, "user": workflow.submitter,
                     "source": workflow.source, "task_list": tasks})
        if pool != "local":
            rows[-1]["pool"] = pool
    for record in scheduler.recovered_workflows.values():
        if record["workflow_id"] not in scheduler.workflows_by_id and record.get("pool", "local") == pool:
            rows.append({"workflow_id": record["workflow_id"], "user": record["user"], "source": record["source"],
                         "task_list": [{key: task[key] for key in ("task_id", "job_id", "state", "wait_reason", "gpu_committed",
                                                                      "allocation", "allocation_started_at", "allocation_ended_at") if key in task}
                                       for task in record["task_list"]]})
            if pool != "local":
                rows[-1]["pool"] = pool
    return rows


async def query_status(scheduler, permission_client, request):
    """Both Unix socket paths use the same independently authenticated handler."""
    try:
        action = validate_control_request(request)
    except ValueError:
        action = None
    if action != "status":
        return {"type": "status", "success": False, "error": "invalid status request"}
    if permission_client is None:
        return {"type": "status", "success": False, "error": "permission service unavailable"}
    try:
        await permission_client.query_status(request["login"], request["password"])
    except READ_ERRORS as exc:
        error = str(exc)
        if error not in {"invalid_credentials", "permission_denied", "invalid permission response",
                         "permission service unavailable"}:
            error = "permission service unavailable"
        return {"type": "status", "success": False, "error": error}
    try:
        pool = request.get("pool", "local")
        _pool_check(scheduler, pool)
        if pool == "local":
            admin = getattr(scheduler, "node_admin", None)
            snapshot = await collect_resource_status(
                scheduler.slurm, allow_missing=set(admin.reconfiguring) if admin is not None else set())
            snapshot["nodes"] = project_nodes(scheduler, snapshot["nodes"])
        else:
            snapshot = {"version": 1, **await scheduler.native.Pool_Status(pool)}
        snapshot["workflows"] = status_workflows(scheduler, pool, snapshot["jobs"])
    except READ_ERRORS:
        return {"type": "status", "success": False, "error": "Slurm resource status unavailable"}
    return {"type": "status", "success": True, "snapshot": snapshot}


def usage_scope(request):
    scope = request.get("scope", "self")
    if scope not in ("self", "user", "all") or ("user_id" in request) != (scope == "user"):
        raise ValueError("invalid usage scope or user_id")
    if scope == "user":
        path_component(request["user_id"])
    return scope


def utc_time(value):
    if not isinstance(value, str):
        raise ValueError("expected a timezone-aware ISO 8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        raise ValueError("expected a timezone-aware ISO 8601 timestamp") from None


def _record_time(record, name):
    value = record.get(name)
    return utc_time(value) if value is not None else None


class UsageTotals:
    """Accumulate integer resource-seconds; convert to hours at the boundary."""

    def __init__(self):
        self.cpu_seconds = Counter()
        self.gpu_seconds = Counter()
        self.model_seconds = Counter()
        self.device_seconds = Counter()

    def add(self, record, seconds):
        key = (record["user"], record["node"])
        if record.get("pool", "local") != "local":
            # Native allocations expose counts, not private per-card IDs.
            self.cpu_seconds[key] += record["cpus"] * seconds
            for model, count in record["gpu_model_counts"].items():
                self.gpu_seconds[key] += count * seconds
                self.model_seconds[(*key, model)] += count * seconds
            return
        self.cpu_seconds[key] += len(record["cpu_ids"]) * seconds
        self.gpu_seconds[key] += len(record["gpu_ids"]) * seconds
        models = record.get("gpu_models") or {}
        for device in record["gpu_ids"]:
            model = models.get(str(device), models.get(device))
            self.model_seconds[(*key, model)] += seconds
            self.device_seconds[(*key, model, device)] += seconds

    @staticmethod
    def _metrics(cpu_seconds=0, gpu_seconds=0):
        return {"cpu_resource_seconds": cpu_seconds, "gpu_resource_seconds": gpu_seconds,
                "cpu_hours": cpu_seconds / 3600, "gpu_hours": gpu_seconds / 3600}

    def result(self):
        by_user = defaultdict(Counter)
        by_node = defaultdict(Counter)
        details = []
        for user, node in sorted(self.cpu_seconds.keys() | self.gpu_seconds.keys()):
            cpu, gpu = self.cpu_seconds[user, node], self.gpu_seconds[user, node]
            by_user[user].update(cpu=cpu, gpu=gpu)
            by_node[node].update(cpu=cpu, gpu=gpu)
            details.append({"user": user, "node": node, **self._metrics(cpu, gpu)})
        return {**self._metrics(sum(self.cpu_seconds.values()), sum(self.gpu_seconds.values())),
                "by_user": [{"user": user, **self._metrics(value["cpu"], value["gpu"])}
                            for user, value in sorted(by_user.items())],
                "by_node": [{"node": node, **self._metrics(value["cpu"], value["gpu"])}
                            for node, value in sorted(by_node.items())],
                "by_user_node": details,
                "by_gpu_model": [
                    {"user": key[0], "node": key[1], "model": key[2], **self._metrics(gpu_seconds=seconds)}
                    for key, seconds in sorted(self.model_seconds.items(), key=lambda row: str(row[0]))],
                "by_gpu_device": [
                    {"user": key[0], "node": key[1], "model": key[2], "index": key[3],
                     **self._metrics(gpu_seconds=seconds)}
                    for key, seconds in sorted(self.device_seconds.items(), key=lambda row: str(row[0]))]}


def query_usage(scheduler, request, scope, user):
    """Clip persisted allocation intervals to the requested half-open UTC window."""
    pool = request.get("pool", "local")
    _pool_check(scheduler, pool)
    start = utc_time(request["start_time"])
    end = utc_time(request["end_time"])
    if start >= end:
        raise ValueError("invalid usage time range")
    now = datetime.now(timezone.utc)
    groups = {source: {kind: UsageTotals() for kind in ("confirmed", "provisional", "estimated")}
              for source in ("compute", "ci") if source == "compute" or scope == "all"}
    unknown = []
    coverage = defaultdict(list)
    records = scheduler.usage_records()
    known_keys = {(record["workflow_id"], record["task_id"]) for record in records}

    def is_selected(record):
        return (record.get("pool", "local") == pool and record["source"] in groups
                and (scope == "all" or record["user"] == user))

    def add_unknown(record, reason):
        unknown.append({key: record.get(key) for key in ("source", "user", "workflow_id", "task_id",
                                                        "job_id", "node", "started_at", "ended_at",
                                                        "observed_at", "end_observed_at")} | {"reason": reason})

    # Transitional legacy records may have no Stage 3 allocation facts.
    # Report possible unmeasurable allocations, not newly invented zero usage.
    for history in scheduler.iter_compute_records(user=None if scope == "all" else user):
        if not is_selected(history):
            continue
        for task in history["task_list"]:
            if ((history["workflow_id"], task["task_id"]) not in known_keys
                    and (task.get("job_id") is not None or task["state"] == "UNKNOWN")):
                add_unknown({**task, "workflow_id": history["workflow_id"], "user": history["user"],
                             "source": history["source"]}, "retained legacy allocation facts unavailable")

    for record in records:
        if not is_selected(record):
            continue
        if record.get("never_allocated") is True:
            continue
        actual_start = _record_time(record, "started_at")
        actual_end = _record_time(record, "ended_at")
        observed = _record_time(record, "observed_at")
        end_observed = _record_time(record, "end_observed_at")
        # Only known bounds can exclude incomplete records from a window.
        if ((actual_start is not None and actual_start >= end)
                or (actual_end is not None and actual_end <= start)
                or (end_observed is not None and end_observed <= start)):
            continue
        if pool != "local":
            # Native accounting provides confirmed elapsed time. Do not
            # invent physical indices or estimate an unavailable duration.
            counts = record.get("gpu_model_counts")
            elapsed = record.get("elapsed_seconds")
            if (type(record.get("cpus")) is not int or record["cpus"] < 0
                    or not isinstance(counts, dict) or any(type(value) is not int or value < 0 for value in counts.values())
                    or type(elapsed) is not int or elapsed < 0 or not record.get("node")
                    or not actual_start or not actual_end or not record.get("start_confirmed") or not record.get("end_confirmed")):
                add_unknown(record, "institutional allocation facts unavailable")
                continue
            duration = int((actual_end - actual_start).total_seconds())
            if duration < 0:
                add_unknown(record, "inconsistent allocation timestamps")
                continue
            if start <= actual_start and actual_end <= end:
                seconds = elapsed
            elif duration == elapsed:
                seconds = max(0, int((min(end, actual_end) - max(start, actual_start)).total_seconds()))
            else:
                # Suspended time cannot be distributed over a partial window
                # from one aggregate Slurm accounting record.
                add_unknown(record, "actual elapsed time cannot be clipped to this window")
                continue
            coverage[record["source"]].extend((actual_start, actual_end))
            if seconds:
                groups[record["source"]]["confirmed"].add(record, seconds)
            continue
        if (record.get("cpu_ids") is None or record.get("gpu_ids") is None or not record.get("node")):
            add_unknown(record, "actual allocation resources unavailable")
            continue
        interval_start = actual_start
        kind = "confirmed"
        if interval_start is None:
            interval_start = observed
            kind = "estimated"
            add_unknown(record, "actual allocation start unavailable")
        if interval_start is None:
            continue
        if record.get("start_confirmed") is not True:
            kind = "estimated"
        interval_end = actual_end
        if interval_end is None:
            if end_observed is not None:
                interval_end = end_observed
                kind = "estimated"
            else:
                job = scheduler.slurm_jobs_by_id.get(record.get("job_id"))
                if (job is None or job.workflow_id != record["workflow_id"]
                        or job.task["task_id"] != record["task_id"]
                        or job.state_unknown or job.allocation_released):
                    add_unknown(record, "allocation end or active state not confirmed")
                    continue
                interval_end = now
                if kind != "estimated":
                    kind = "provisional"
        elif record.get("end_confirmed") is not True:
            kind = "estimated"
        if interval_end < interval_start:
            add_unknown(record, "inconsistent allocation timestamps")
            continue
        coverage[record["source"]].extend((interval_start, interval_end))
        seconds = max(0, int((min(end, interval_end) - max(start, interval_start)).total_seconds()))
        if seconds:
            groups[record["source"]][kind].add(record, seconds)

    result = {"type": "usage", "scope": scope, "user": user,
            "start_time": start.isoformat(), "end_time": end.isoformat(), "observed_at": now.isoformat(),
            "sources": {source: {
                **{kind: totals.result() for kind, totals in states.items()},
                "coverage_from": min(coverage[source]).isoformat() if coverage[source] else None,
                "coverage_until": max(coverage[source]).isoformat() if coverage[source] else None,
            } for source, states in groups.items()},
            "unknown_records": unknown, "unknown_record_count": len(unknown)}
    if "pool" in request:
        result["pool"] = pool
    return result
