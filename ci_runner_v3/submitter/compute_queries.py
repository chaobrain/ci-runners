"""Read-only compute queries, scoped by the controller's authenticated identity."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import re
import time

from scheduler import (
    GPU_STATUS_TTL, collect_node_status, collect_queue_status, collect_resource_status,
    path_component, queue_positions,
)

READ_ERRORS = (OSError, RuntimeError, ValueError, TypeError, KeyError)
NOT_FOUND = "unknown compute workflow or task"
TASK_FIELDS = (
    "task_id", "job_id", "state", "executor_name", "requested_resources", "allocation",
    "queue_seconds", "elapsed_seconds", "progress", "exit_code", "error", "result_dir",
)
HISTORY_TASK_FIELDS = ("task_id", "job_id", "state", "exit_code", "error", "result_dir")


def observed_at():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def own_live(scheduler, user):
    return {workflow.workflow_id: workflow for workflow in scheduler.workflows_by_id.values()
            if workflow.source == "compute" and workflow.submitter == user}


def waiting_count(scheduler, user):
    return len(scheduler.waiting_by_submitter.get(user, ()))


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
    fields.setdefault("executor_name", "")
    fields.setdefault("error", None)
    fields.setdefault("exit_code", None)
    fields.setdefault("job_id", None)
    fields.setdefault("result_dir", None)
    for key in ("requested_resources", "allocation", "progress"):
        fields.setdefault(key, {})
    for key in ("queue_seconds", "elapsed_seconds"):
        fields.setdefault(key, None)
    return {**fields, "workflow_id": history["workflow_id"], "waiting": False,
            "submitter_waiting": waiting_count(scheduler, history["user"]), "queue_position": None}


async def positions_or_unknown(scheduler):
    try:
        return queue_positions(await collect_queue_status(scheduler.slurm))
    except READ_ERRORS:
        # A Task's known execution status is still useful if Slurm cannot
        # determine its place in the queue.
        return {}


def project_live_task(scheduler, workflow, task_id, positions):
    if path_component(task_id) not in workflow.compute_tasks:
        raise ValueError(NOT_FOUND)
    status = scheduler.compute_task_status(workflow, task_id)
    return {**status, "queue_position": positions.get(str(status["job_id"]))
            if status["state"] == "QUEUED" else None}


async def query_task_status(scheduler, workflow, task_id):
    # Do not issue even a read-only queue command for a missing task.
    if path_component(task_id) not in workflow.compute_tasks:
        raise ValueError(NOT_FOUND)
    status = scheduler.compute_task_status(workflow, task_id)
    positions = await positions_or_unknown(scheduler) if status["state"] == "QUEUED" else {}
    return project_live_task(scheduler, workflow, task_id, positions)


def workflow_tasks(scheduler, workflow, record, positions):
    if workflow is not None:
        return [project_live_task(scheduler, workflow, task["task_id"], positions)
                for task in workflow.tasks]
    return [historical_task_status(scheduler, record, task["task_id"])
            for task in record["task_list"]]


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
    return {"workflow_id": record["workflow_id"], "success": record["success"],
            "finished_at": record.get("finished_at"), "report_dir": record["report_dir"],
            "task_list": [{key: row.get(key) for key in HISTORY_TASK_FIELDS}
                          for row in record["task_list"]]}


def job_holds_resources(scheduler, job, workflow):
    """External Slurm release is not proof that a dispatched scope has stopped."""
    return (not job.allocation_released
            or (job.dispatched_to_executor and not job.finished)
            or (job.exclusive and job.dispatched_to_executor
                and (not workflow.exclusive_cleanup_confirmed
                     or job.slurm_job_id in scheduler.exclusive_node_owners.values())))


def live_usage(scheduler, user):
    """Current ordinary Task usage; no accumulated consumption or quota storage."""
    running = []
    gpu_used = 0
    unknown = (any(record["user"] == user and record["unreleased_task_ids"]
                   for record in scheduler.recovered_workflows.values())
               or any(owner == user for owner, _ in scheduler.legacy_unverified_tasks.values()))
    for workflow in own_live(scheduler, user).values():
        running_ids = []
        for task in workflow.tasks:
            task_id = task["task_id"]
            record = workflow.compute_tasks[task_id]
            job = scheduler.slurm_jobs_by_id.get(record.job_id)
            if job is None:
                if record.state in {"SUBMITTING", "RECONCILING", "UNKNOWN"} and task["resources"].get("gpus", 0):
                    unknown = True
                continue
            if (job.started or job.latest_progress) and not job.finished and not job.state_unknown:
                running_ids.append(task_id)
            if not job_holds_resources(scheduler, job, workflow):
                continue
            if job.slurm_allocation is not None:
                gpu_used += len(job.slurm_allocation["gpu_ids"])
            elif task["resources"].get("gpus", 0):
                # It may already have an allocation since our last poll.
                unknown = True
        if running_ids:
            running.append({"workflow_id": workflow.workflow_id, "task_count": len(running_ids),
                            "task_ids": running_ids})
    return running, None if unknown else gpu_used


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


async def query_user_status(scheduler, permission):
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

    node_users, card_users = allocated_users(scheduler, names)
    public_nodes = []
    now = time.monotonic()
    for node in nodes:
        name = node["node"]
        gpu = node["gpu"]
        models = gpu_models_for_node(scheduler, name, gpu)
        record = scheduler.gpu_status.get(name)
        fresh = (record is not None and name in scheduler.executor_channels_by_name
                 and now - record[0] < GPU_STATUS_TTL)
        states = record[1] if fresh else {}
        devices = []
        for index in range(gpu["total"] or 0):
            owners = card_users[name, index]
            devices.append({"index": index, "model": models.get(index),
                            "state": device_state(node, index, states.get(index), owners),
                            "user": next(iter(owners)) if len(owners) == 1 else None})
        public_nodes.append({key: node[key] for key in ("node", "state", "partitions", "cpu", "memory_mib")}
                            | {"users": sorted(node_users[name]), "gpu": {**gpu, "devices": devices}})
    running, gpu_used = live_usage(scheduler, user)
    task_count = scheduler.user_task_count(user)
    return {"type": "user_status", "user": user, "compute_enabled": permission.compute_enabled,
            "allowed_pools": list(permission.allowed_pools), "allowed_gpu_models": list(permission.allowed_gpu_models),
            "allowed_nodes": list(permission.allowed_nodes), "observed_at": observed_at(),
            "task_limit": permission.task_limit, "user_task_count": task_count,
            "task_remaining": max(0, permission.task_limit - task_count),
            "submitter_waiting": waiting_count(scheduler, user),
            "running_task_count": sum(row["task_count"] for row in running),
            "running_workflow_count": len(running), "running_workflows": running,
            "gpu_limit": permission.gpu_limit, "gpu_model_limits": permission.gpu_model_limits,
            "gpu_used": gpu_used, "gpu_remaining": max(0, permission.gpu_limit - gpu_used) if gpu_used is not None else None,
            "nodes": public_nodes}


async def query_compute(scheduler, permission, request):
    """Dispatch a strictly validated request after the permission server accepts it."""
    action = request["type"]
    user = permission.user
    workflow_id = request.get("workflow_id")
    if action == "query_user_status":
        return await query_user_status(scheduler, permission)
    if action == "query_history":
        if workflow_id is not None:
            record = load_history(scheduler, workflow_id, user)
            if record is None:
                raise ValueError(NOT_FOUND)
            records = [record]
        else:
            records = [record for record in scheduler.iter_compute_records(user=user)
                       if record.get("source") == "compute" and record.get("user") == user and record.get("finished")]
        return {"type": "history", "workflows": [history_projection(record) for record in records]}
    if action == "query_workflow":
        if workflow_id is not None:
            workflows = [find_workflow(scheduler, workflow_id, user)]
        else:
            workflows = list(active_workflows(scheduler, user))
        positions = await positions_or_unknown(scheduler) if any(workflow for workflow, _ in workflows) else {}
        return {"type": "workflows", "workflows": [
            {"workflow_id": workflow.workflow_id if workflow is not None else record["workflow_id"],
             "task_list": workflow_tasks(scheduler, workflow, record, positions)}
            for workflow, record in workflows
        ]}

    workflow, record = find_workflow(scheduler, workflow_id, user)
    if action == "query_task":
        task_id = request["task_id"]
        result = (await query_task_status(scheduler, workflow, task_id) if workflow is not None
                  else historical_task_status(scheduler, record, task_id))
        return {"type": "task", **result}
    if action == "query_queue":
        try:
            queue = await collect_queue_status(scheduler.slurm)
        except READ_ERRORS:
            raise ValueError("Slurm queue status unavailable") from None
        tasks = workflow_tasks(scheduler, workflow, record, queue_positions(queue))
        jobs = queue["jobs"]
        return {"type": "queue", "workflow_id": workflow_id, "observed_at": queue["observed_at"],
                "job_count": len(jobs), "pending_count": sum(job["state"] == "PENDING" for job in jobs),
                "running_count": sum(job["state"] == "RUNNING" for job in jobs), "task_count": len(tasks),
                "user_task_count": scheduler.user_task_count(user), "task_limit": permission.task_limit,
                "task_list": [{key: task[key] for key in ("task_id", "job_id", "state", "queue_position")}
                              for task in tasks]}
    raise ValueError("invalid compute query")


def status_workflows(scheduler):
    rows = []
    for workflow in scheduler.workflows_by_id.values():
        if workflow.workflow_phase == "FINISHED":
            continue
        jobs = {scheduler.slurm_jobs_by_id[job_id].task["task_id"]: scheduler.slurm_jobs_by_id[job_id]
                for job_id in workflow.slurm_job_ids}
        tasks = []
        for task in workflow.tasks:
            task_id = task["task_id"]
            if workflow.source == "compute":
                snapshot = scheduler.compute_task_status(workflow, task_id)
            elif task_id in jobs:
                snapshot = jobs[task_id].snapshot()
            else:
                snapshot = {"task_id": task_id, "job_id": None, "state": "WAITING"}
            tasks.append({key: snapshot[key] for key in ("task_id", "job_id", "state")})
        rows.append({"workflow_id": workflow.workflow_id, "user": workflow.submitter,
                     "source": workflow.source, "task_list": tasks})
    for record in scheduler.recovered_workflows.values():
        if record["workflow_id"] not in scheduler.workflows_by_id:
            rows.append({"workflow_id": record["workflow_id"], "user": record["user"], "source": record["source"],
                         "task_list": [{key: task[key] for key in ("task_id", "job_id", "state")}
                                       for task in record["task_list"]]})
    return rows


async def query_status(scheduler, permission_client, request):
    """Both Unix socket paths use the same independently authenticated handler."""
    if set(request) != {"type", "token"} or request["type"] != "status":
        return {"type": "status", "success": False, "error": "invalid status request"}
    if permission_client is None:
        return {"type": "status", "success": False, "error": "permission service unavailable"}
    try:
        await permission_client.query_status(request["token"])
    except READ_ERRORS as exc:
        error = str(exc)
        if error not in {"invalid_token", "permission_denied", "invalid permission response",
                         "permission service unavailable"}:
            error = "permission service unavailable"
        return {"type": "status", "success": False, "error": error}
    try:
        snapshot = await collect_resource_status(scheduler.slurm)
        snapshot["workflows"] = status_workflows(scheduler)
    except READ_ERRORS:
        return {"type": "status", "success": False, "error": "Slurm resource status unavailable"}
    return {"type": "status", "success": True, "snapshot": snapshot}
