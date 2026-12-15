"""Serve authenticated compute requests and relay terminal streams over TLS."""
from __future__ import annotations

import asyncio
import base64
from pathlib import Path

from scheduler import Scheduler, Workflow
from compute_queries import (
    cancel_user_tasks, historical_task_status, load_history, query_compute, query_status, query_task_status,
    query_usage, query_user_info, usage_scope,
)
from permission_client import (
    Compute_ParseNetwork, PermissionClient, PERMISSION_SERVER_URL, PERMISSION_SERVER_TIMEOUT,
)
from submission_protocol import (
    CONTROL_FIELDS, NODE_ADMIN_ACTIONS, OWN_QUERY_ACTIONS, path_component, read_message, send_message,
    validate_control_request,
)

from .submitter import ComputeSubmission, ComputeSubmitter, LIVE_QUEUE_SIZE, SLOW_TERMINAL


REQUEST_HEADER_TIMEOUT = 30
ADMIN_ACTIONS = NODE_ADMIN_ACTIONS | {"cancel_user_tasks", "query_service_logs", "set_pool_capacity"}


async def relay(submission: ComputeSubmission, writer) -> None:
    events = submission.events
    if events is None:
        await send_message(writer, SLOW_TERMINAL)
        return
    while True:
        message = await events.get()
        await send_message(writer, message)
        if message["type"] in {"result", "error"}:
            return


async def attach(scheduler: Scheduler, workflow: Workflow, writer):
    submission = workflow.adapter
    listener = asyncio.Queue(maxsize=LIVE_QUEUE_SIZE)
    submission.listeners.add(listener)
    try:
        # Queue concurrent chunks first. The node reports its actual file
        # length, which can be ahead of the controller's five-second batch.
        ended = submission.final_result
        boundaries = await scheduler.console_boundaries(workflow)
        await send_message(writer, {"type": "attached", "workflow_id": workflow.workflow_id})
        if ended is not None:
            await send_message(writer, ended)
            return
        while True:
            try:
                message = await asyncio.wait_for(listener.get(), 30)
            except TimeoutError:
                # Detect closed idle terminals without replaying any output.
                await send_message(writer, {"type": "heartbeat"})
                continue
            if message["type"] != "console":
                await send_message(writer, message)
                return
            offset = message["offset"]
            skip = max(0, boundaries.get(message["job_id"], 0) - offset)
            if skip:
                data = base64.b64decode(message["data"])[skip:]
                if not data:
                    continue
                message = {**message, "offset": offset + skip, "data": base64.b64encode(data).decode("ascii")}
            await send_message(writer, message)
    finally:
        submission.listeners.discard(listener)


class ComputeServer:
    def __init__(self, scheduler: Scheduler, config_path: Path, settings: dict):
        self.scheduler = scheduler
        self.network = Compute_ParseNetwork(settings, config_path)
        self.permission_client = PermissionClient(settings.get("permission_server_url", PERMISSION_SERVER_URL),
                                                  settings.get("permission_server_timeout", PERMISSION_SERVER_TIMEOUT))
        if "permission_report_token_file" in settings:
            token_file = Path(settings["permission_report_token_file"]).expanduser()
            scheduler.native.Scheduler_Reporter(self.permission_client,
                                                (config_path.parent / token_file).resolve())
        self.submitter = ComputeSubmitter(scheduler, {**settings, "max_package_bytes": self.network.max_package_bytes})
        self.connections = set()

    async def handle_control(self, request, writer):
        action = request["type"]
        if action == "status":
            await send_message(writer, await query_status(self.scheduler, self.permission_client, request))
            return
        validate_control_request(request)
        if "workflow_id" in request:
            path_component(request["workflow_id"])
        if "task_id" in request:
            path_component(request["task_id"])
        if "user_id" in request:
            path_component(request["user_id"])
        if action == "query_user_info":
            requester, permission = await self.permission_client.query_user_permission(
                request["login"], request["password"], request["user_id"], request.get("pool", "local"))
            await send_message(writer, await query_user_info(self.scheduler, requester, permission, request))
            return
        if action == "query_usage":
            scope = usage_scope(request)
            if scope == "self":
                permission = await self.permission_client.query_compute(request["login"], request["password"])
                if not permission.compute_enabled:
                    raise ValueError("permission_denied")
                user = permission.user
            else:
                await self.permission_client.query_status(request["login"], request["password"])
                user = request.get("user_id")
            await send_message(writer, query_usage(self.scheduler, request, scope, user))
            return
        permission = await self.permission_client.query_compute(
            request["login"], request["password"], request.get("pool", "local") if action == "query_user_status" else "local")
        if not permission.compute_enabled and (permission.role != "admin" or action not in ADMIN_ACTIONS | {"cancel_task"}):
            raise ValueError("permission_denied")
        if action in OWN_QUERY_ACTIONS:
            await send_message(writer, await query_compute(self.scheduler, permission, request))
            return
        if action in ADMIN_ACTIONS:
            if permission.role != "admin":
                raise ValueError("permission_denied")
            if action == "cancel_user_tasks":
                response = await cancel_user_tasks(self.scheduler, request["user_id"])
            elif action == "query_service_logs":
                service = getattr(self.scheduler, "service_logs", None)
                if service is None:
                    raise ValueError("service log query unavailable")
                response = {"type": "service_logs", **await asyncio.to_thread(
                    service.query, **{k: v for k, v in request.items() if k not in {"type", "login", "password"}})}
            elif action == "set_pool_capacity":
                response = self.scheduler.native.Pool_Capacity(
                    request["pool"], request["partition"], request["cpu_limit"],
                    request["memory_limit_mib"], request["gpu_limit"])
            else:
                if request.get("pool", "local") != "local":
                    raise ValueError("institutional pools do not support private node administration")
                service = getattr(self.scheduler, "node_admin", None)
                if service is None:
                    raise ValueError("node administration unavailable")
                response = await service.handle(action, {k: v for k, v in request.items()
                                                          if k not in {"login", "password", "pool"}}, permission.user)
            await send_message(writer, response)
            return
        owner = None if action == "cancel_task" and permission.role == "admin" else permission.user
        workflow_id = path_component(request["workflow_id"])
        task_id = path_component(request["task_id"]) if "task_id" in request else None
        workflow = self.scheduler.workflows_by_id.get(workflow_id)
        if workflow is None:
            # Completed workflows are read-only; historical cancellation is
            # idempotent and never targets an unverified stale Slurm Job ID.
            history = load_history(self.scheduler, workflow_id, owner)
            if history is None:
                raise ValueError("unknown compute workflow or task")
            if action == "attach":
                await send_message(writer, {"type": "attached", "workflow_id": workflow_id})
                await send_message(writer, {"type": "result", "workflow_id": workflow_id, "success": history["success"],
                                            "delivery": history.get("delivery")})
                return
            status = historical_task_status(self.scheduler, history, task_id)
        else:
            if workflow.source != "compute" or (owner is not None and workflow.submitter != owner):
                raise ValueError("unknown compute workflow or task")
            if action == "attach":
                await attach(self.scheduler, workflow, writer)
                return
            if task_id not in workflow.compute_tasks:
                raise ValueError("unknown compute workflow or task")
            await self.scheduler.cancel_compute_task(workflow, task_id)
            status = await query_task_status(self.scheduler, workflow, task_id)
        await send_message(writer, {"type": "task", **status})

    async def handle_connection(self, reader, writer):
        handler = asyncio.current_task()
        self.connections.add(handler)
        workflow = None
        try:
            try:
                try:
                    async with asyncio.timeout(REQUEST_HEADER_TIMEOUT):
                        request = await read_message(reader)
                except TimeoutError:
                    raise ValueError("compute request header timed out") from None
                except (ValueError, RecursionError):
                    raise ValueError("invalid compute request header") from None
                if isinstance(request, dict) and isinstance(request.get("type"), str) and request["type"] in CONTROL_FIELDS:
                    await self.handle_control(request, writer)
                    return
                workflow, package = await self.submitter.submit(request, self.permission_client)
                del request
            except (KeyError, ValueError, TypeError, OSError, RuntimeError) as exc:
                await send_message(writer, {"accepted": False, "error": str(exc)})
                return
            try:
                await send_message(writer, {
                    "accepted": True, "workflow_id": workflow.workflow_id,
                    "task_ids": [t["task_id"] for t in workflow.tasks], "report_dir": str(workflow.workflow_result_dir),
                })
                queued = await workflow.adapter.receive_source(workflow, reader, package)
            except (ValueError, OSError, RuntimeError) as exc:
                await workflow.adapter.abort_upload(workflow, str(exc))
            else:
                if queued:
                    await send_message(writer, {"type": "source_received", "workflow_id": workflow.workflow_id})
            await relay(workflow.adapter, writer)
        except OSError:
            pass
        finally:
            self.connections.discard(handler)
            try:
                if workflow is not None:
                    workflow.adapter.events = None
                    await workflow.adapter.abort_upload(workflow, "source upload interrupted")
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

    async def shutdown(self):
        handlers = tuple(self.connections)
        for handler in handlers:
            handler.cancel()
        await asyncio.gather(*handlers, return_exceptions=True)
