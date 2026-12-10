"""Controller-side compute admission and the installed compute CLI entry point."""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile
import tempfile

# Keep the controller installation's compute_submitter.py CLI and Python entry points.
from compute_client import CHUNK_SIZE, client_settings, control, main, pack_source, relative_path, submit
from submission_protocol import CONTROL_FIELDS, NODE_ADMIN_ACTIONS, OWN_QUERY_ACTIONS, socket_path, validate_control_request
from permission_client import PermissionClient, PERMISSION_SERVER_URL, PERMISSION_SERVER_TIMEOUT, read_local_compute_config
from compute_admission import constrain_tasks, validate_task_minutes
from compute_queries import (
    query_compute, query_status, load_history, historical_task_status, query_task_status,
    query_user_info, query_usage, cancel_user_tasks, usage_scope,
)
from scheduler import (
    Scheduler, Workflow, WorkflowContext,
    path_component, read_message, send_message, slurm_resource_args, collect_resource_status,
)

LIVE_QUEUE_SIZE = 256
SLOW_TERMINAL = {"type": "error", "error": "terminal could not keep up with live output"}


def enqueue_live(queue, message):
    if queue.full():
        while not queue.empty():
            queue.get_nowait()
        queue.put_nowait(SLOW_TERMINAL)
        return False
    queue.put_nowait(message)
    return True


@dataclass(frozen=True)
class ComputeUser:
    name: str
    waiting_limit: int
    result_roots: tuple[Path, ...]
    account: str | None


def waiting_limit(value) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("waiting limit must be a nonnegative integer")
    return value


def load_users(settings: dict) -> dict[str, ComputeUser]:
    default_limit = waiting_limit(settings["default_waiting_limit"])
    users = {}
    policies = settings.get("users", {})
    if not isinstance(policies, dict):
        raise ValueError("users must be a table of compute submitters")
    for name, policy in policies.items():
        path_component(name)
        if not isinstance(policy, dict):
            raise ValueError(f"expected a policy table for {name}")
        if set(policy) - {"waiting_limit", "result_roots", "account"}:
            raise ValueError("local compute user policies may only specify waiting_limit, result_roots and account; migrate credentials to the permission server")
        roots = policy.get("result_roots", [])
        if not isinstance(roots, list) or any(not isinstance(p, str) or not Path(p).is_absolute() for p in roots):
            raise ValueError("result_roots must be a list of absolute directories")
        account = path_component(policy["account"]) if "account" in policy else None
        users[name] = ComputeUser(name, waiting_limit(policy.get("waiting_limit", default_limit)),
                                    tuple(Path(p).resolve() for p in roots), account)
    return users


def allowed_result_dir(value: str, user: ComputeUser) -> Path:
    path = Path(value)
    if not path.is_absolute() or ".." in path.parts or not path.name:
        raise ValueError("result_dir must be an absolute path under an authorized result root")
    parent = path.parent.resolve(strict=True)
    if not any(parent.is_relative_to(root) for root in user.result_roots):
        raise ValueError("result_dir is outside the submitter's authorized result roots")
    return parent / path.name


def publish_source(stream, destination: Path) -> None:
    with stream:
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
            checkout = Path(staging) / "source"
            checkout.mkdir()

            def selected_member(member, target):
                relative_path(member.name)
                return tarfile.data_filter(member, target)

            try:
                with tarfile.open(fileobj=stream, mode="r:") as archive:
                    archive.extractall(checkout, filter=selected_member)
            except (tarfile.TarError, EOFError, KeyError, OverflowError) as exc:
                raise ValueError(f"invalid source archive: {exc}") from exc
            if os.path.lexists(destination):
                raise FileExistsError("workflow source already exists")
            checkout.rename(destination)


def validate_compute_tasks(tasks, scheduler: Scheduler, user: ComputeUser) -> list[dict]:
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("task_list must be a nonempty list")
    normalized = []
    for task in tasks:
        if not isinstance(task, dict) or set(task) - {"command", "resources", "env", "task_inputs"}:
            raise ValueError("invalid compute task fields")
        command = task["command"]
        if (not isinstance(command, list) or not command
                or not all(isinstance(arg, str) and "\0" not in arg for arg in command) or not command[0]):
            raise ValueError("command must contain a program and string arguments")
        env = task.get("env", {})
        if not isinstance(env, dict) or any(not key or "=" in key or "\0" in key
                                            or not isinstance(val, str) or "\0" in val for key, val in env.items()):
            raise ValueError("invalid task environment")
        inputs = task.get("task_inputs", {})
        if not isinstance(inputs, dict) or any(relative_path(name) == Path(".") for name in inputs):
            raise ValueError("task_inputs must name relative files")
        resources = task["resources"]
        if not isinstance(resources, dict) or set(resources) - {
            "cpus", "gpus", "memory", "minutes", "partition", "node", "device",
            "constraint", "gpu_group", "gpu_type", "exclusive",
        }:
            raise ValueError("invalid compute resources")
        for key in ("partition", "node", "device", "constraint", "gpu_group", "gpu_type"):
            if key in resources and (not isinstance(resources[key], str) or "\0" in resources[key]):
                raise ValueError(f"invalid {key} resource")
        resources = dict(resources)
        if user.account is not None:
            resources["account"] = user.account
        slurm_resource_args(scheduler.config, resources)
        if resources.get("exclusive") and len(tasks) != 1:
            raise ValueError("exclusive workflow must contain exactly one task")
        normalized.append({**task, "resources": resources})
    return normalized


class ComputeSubmission:
    """The archive and the outgoing status stream belong to a single submission."""

    def __init__(self, scheduler: Scheduler):
        self.scheduler = scheduler
        self.archive = None
        self.events: asyncio.Queue | None = asyncio.Queue(maxsize=LIVE_QUEUE_SIZE)
        self.listeners = set()
        self.final_result = None

    async def prepare_source(self, workflow: Workflow) -> None:
        stream, self.archive = self.archive, None
        await asyncio.to_thread(publish_source, stream, workflow.repository_source_dir)

    async def infrastructure_failure(self, workflow: Workflow, reason: str) -> None:
        await self.scheduler.cancel_workflow(workflow, reason)

    async def send_event(self, workflow: Workflow, message: dict) -> None:
        if message["type"] == "result":
            self.final_result = message
        if message["type"] in {"console", "result"}:
            for listener in tuple(self.listeners):
                if not enqueue_live(listener, message):
                    self.listeners.discard(listener)
        if self.events is not None:
            # Coalesce periodic summaries for a slow client, keeping every
            # transition of its admitted tasks and the final result in order.
            if message.get("event") == "workflow_status" and not self.events.empty():
                return
            if not enqueue_live(self.events, message):
                self.events = None

    async def finalize_reports(self, workflow: Workflow, index: list[dict]) -> None:
        by_task = {row["task_id"]: row for row in index}
        for task_id, record in workflow.compute_tasks.items():
            if task_id not in by_task:
                by_task[task_id] = {
                    "task_id": task_id, "job_id": None, "executor_name": "", "result_dir": None,
                    "state": record.state if record.state in {"FAILED", "CANCELLED", "TIMEOUT", "INFRA_ERROR"} else "UNKNOWN",
                    "exit_code": None, "error": record.error,
                }
        index[:] = [by_task[t["task_id"]] for t in workflow.tasks]
        temporary = None
        try:
            path = workflow.workflow_result_dir / "job_index.json"
            with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(json.dumps(index, indent=2, ensure_ascii=False) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(path)
            self.scheduler.sync_directory(path.parent)
        except OSError as exc:
            workflow.add_error("report", f"cannot write compute job index: {exc}")
        finally:
            if temporary is not None:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError as exc:
                    workflow.add_error("report", f"cannot clean temporary compute job index: {exc}")

    async def relay(self, writer) -> None:
        events = self.events
        if events is None:
            await send_message(writer, SLOW_TERMINAL)
            return
        while True:
            message = await events.get()
            await send_message(writer, message)
            if message["type"] in {"result", "error"}:
                return

    async def attach(self, workflow, writer):
        listener = asyncio.Queue(maxsize=LIVE_QUEUE_SIZE)
        self.listeners.add(listener)
        try:
            # Queue concurrent chunks first. The node reports its actual file
            # length, which can be ahead of the controller's five-second batch.
            ended = self.final_result
            boundaries = await self.scheduler.console_boundaries(workflow)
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
            self.listeners.discard(listener)


class ComputeSubmitter:
    def __init__(self, scheduler: Scheduler, config_path: Path):
        settings = read_local_compute_config(config_path.read_bytes())
        self.scheduler = scheduler
        self.socket_path = socket_path(settings, config_path)
        self.default_waiting_limit = waiting_limit(settings["default_waiting_limit"])
        self.users = load_users(settings)
        self.permission_client = PermissionClient(settings.get("permission_server_url", PERMISSION_SERVER_URL),
                                                  settings.get("permission_server_timeout", PERMISSION_SERVER_TIMEOUT))
        self.connections = set()
        self._policy_lock = asyncio.Lock()

    async def authenticate(self, token):
        return await self.permission_client.query_compute(token)

    async def control(self, request, writer):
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
            requester, permission = await self.permission_client.query_user_permission(request["token"], request["user_id"])
            await send_message(writer, await query_user_info(self.scheduler, requester, permission, request))
            return
        if action == "query_usage":
            scope = usage_scope(request)
            if scope == "self":
                permission = await self.authenticate(request["token"])
                user = permission.user
            else:
                await self.permission_client.query_status(request["token"])
                user = request.get("user_id")
            await send_message(writer, query_usage(self.scheduler, request, scope, user))
            return
        permission = await self.authenticate(request["token"])
        if action in OWN_QUERY_ACTIONS:
            await send_message(writer, await query_compute(self.scheduler, permission, request))
            return
        if action in NODE_ADMIN_ACTIONS | {"cancel_user_tasks", "query_service_logs"}:
            if permission.role != "admin":
                raise ValueError("permission_denied")
            if action == "cancel_user_tasks":
                response = await cancel_user_tasks(self.scheduler, request["user_id"])
            elif action == "query_service_logs":
                service = getattr(self.scheduler, "service_logs", None)
                if service is None:
                    raise ValueError("service log query unavailable")
                response = {"type": "service_logs", **await asyncio.to_thread(
                    service.query, **{k: v for k, v in request.items() if k not in {"type", "token"}})}
            else:
                service = getattr(self.scheduler, "node_admin", None)
                if service is None:
                    raise ValueError("node administration unavailable")
                response = await service.handle(action, {k: v for k, v in request.items() if k != "token"}, permission.user)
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
                await send_message(writer, {"type": "result", "workflow_id": workflow_id, "success": history["success"]})
                return
            status = historical_task_status(self.scheduler, history, task_id)
        else:
            if workflow.source != "compute" or (owner is not None and workflow.submitter != owner):
                raise ValueError("unknown compute workflow or task")
            if action == "attach":
                await workflow.adapter.attach(workflow, writer)
                return
            if task_id not in workflow.compute_tasks:
                raise ValueError("unknown compute workflow or task")
            await self.scheduler.cancel_compute_task(workflow, task_id)
            status = await query_task_status(self.scheduler, workflow, task_id)
        await send_message(writer, {"type": "task", **status})

    async def admit(self, request, submission) -> tuple[Workflow, dict]:
        if not isinstance(request, dict) or set(request) != {"type", "token", "workflow_context", "task_list"}:
            raise ValueError("expected a compute submission")
        if request["type"] != "submit_compute":
            raise ValueError("expected a compute submission")
        # Serialize authorization with policy publication so a slower, older
        # response cannot replace newer shared admission constraints.
        async with self._policy_lock:
            permission = await self.authenticate(request["token"])
            self.scheduler.update_gpu_policy(permission.user, permission.gpu_limit, permission.gpu_model_limits)
        if not permission.compute_enabled or "local" not in permission.allowed_pools or not permission.allowed_nodes:
            raise ValueError("compute permission denied")
        user = self.users.get(permission.user, ComputeUser(permission.user, self.default_waiting_limit, (), None))
        context = request["workflow_context"]
        if not isinstance(context, dict) or set(context) - {"package", "environment", "result_dir"}:
            raise ValueError("invalid compute workflow_context")
        environment = context["environment"]
        if not isinstance(environment, dict) or set(environment) != {"python_path"}:
            raise ValueError("environment must specify python_path")
        python = environment["python_path"]
        if not isinstance(python, str) or not Path(python).is_absolute() or "\0" in python:
            raise ValueError("environment.python_path must be an absolute interpreter path")
        package = context["package"]
        if (not isinstance(package, dict) or type(package.get("size")) is not int or package["size"] <= 0
                or not isinstance(package.get("sha256"), str) or not re.fullmatch("[a-f0-9]{64}", package["sha256"])):
            raise ValueError("invalid package size or SHA-256")
        result_dir = allowed_result_dir(context["result_dir"], user) if "result_dir" in context else None
        tasks = validate_compute_tasks(request["task_list"], self.scheduler, user)
        validate_task_minutes(tasks, permission)
        try:
            snapshot = await collect_resource_status(self.scheduler.slurm, admission=True)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError):
            # Submission admission consults a global snapshot internally.
            # Ordinary users must not receive its private node diagnostics.
            raise ValueError("Slurm resource status unavailable") from None
        tasks = constrain_tasks(tasks, self.scheduler.config, permission, snapshot)
        prefix = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-compute")
        workflow = self.scheduler.register_workflow(
            source="compute", submitter=user.name, context=WorkflowContext(prefix, "", python_path=python),
            tasks=tasks, adapter=submission, waiting_limit=user.waiting_limit, task_limit=permission.task_limit,
            result_dir=result_dir,
        )
        return workflow, package

    async def receive_archive(self, reader, package, submission):
        remaining = package["size"]
        digest = hashlib.sha256()
        stream = tempfile.TemporaryFile()
        try:
            while remaining:
                chunk = await reader.read(min(CHUNK_SIZE, remaining))
                if not chunk:
                    raise ValueError("source upload ended before the declared size")
                digest.update(chunk)
                writing = asyncio.create_task(asyncio.to_thread(stream.write, chunk))
                try:
                    await asyncio.shield(writing)
                except asyncio.CancelledError:
                    await writing  # Wait for the writer before closing its file.
                    raise
                remaining -= len(chunk)
            if digest.hexdigest() != package["sha256"]:
                raise ValueError("source package SHA-256 mismatch")
            stream.seek(0)
            submission.archive = stream
        except BaseException:
            stream.close()
            raise

    async def handle_connection(self, reader, writer):
        handler = asyncio.current_task()
        self.connections.add(handler)
        submission = ComputeSubmission(self.scheduler)
        workflow = None
        try:
            try:
                request = await read_message(reader)
                if isinstance(request, dict) and isinstance(request.get("type"), str) and request["type"] in CONTROL_FIELDS:
                    await self.control(request, writer)
                    return
                workflow, package = await self.admit(request, submission)
                del request
            except (KeyError, ValueError, TypeError, OSError, RuntimeError) as exc:
                await send_message(writer, {"accepted": False, "error": str(exc)})
                return
            try:
                await send_message(writer, {
                    "accepted": True, "workflow_id": workflow.workflow_id,
                    "task_ids": [t["task_id"] for t in workflow.tasks], "report_dir": str(workflow.workflow_result_dir),
                })
                await self.receive_archive(reader, package, submission)
            except (ValueError, OSError, RuntimeError) as exc:
                await self.scheduler.fail_upload(workflow, str(exc))
            else:
                # The scheduler owns the complete package, including after client EOF.
                workflow.workflow_phase = "QUEUED"
                self.scheduler.pending_workflow_queue.append(workflow.workflow_id)
                await send_message(writer, {"type": "source_received", "workflow_id": workflow.workflow_id})
            await submission.relay(writer)
        except OSError:
            pass
        finally:
            submission.events = None
            self.connections.discard(handler)
            try:
                if workflow is not None and workflow.workflow_phase == "UPLOADING":
                    await self.scheduler.fail_upload(workflow, "source upload interrupted")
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

    def close_pending_packages(self):
        for workflow in self.scheduler.workflows_by_id.values():
            if workflow.source == "compute" and workflow.adapter.archive is not None:
                workflow.adapter.archive.close()
                workflow.adapter.archive = None


if __name__ == "__main__":
    raise SystemExit(main())
