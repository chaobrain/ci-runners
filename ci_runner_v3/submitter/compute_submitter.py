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
import tomllib

# Keep the controller installation's compute_submitter.py CLI and Python entry points.
from compute_client import CHUNK_SIZE, client_settings, control, main, pack_source, relative_path, submit
from submission_protocol import socket_path
from scheduler import (
    Scheduler, Workflow, WorkflowContext,
    path_component, read_message, send_message, slurm_resource_args,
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
    policies = settings["users"]
    if not isinstance(policies, dict):
        raise ValueError("users must be a table of compute submitters")
    for name, policy in policies.items():
        path_component(name)
        if not isinstance(policy, dict):
            raise ValueError(f"expected a policy table for {name}")
        digest = policy["token_sha256"]
        if not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest) or digest in users:
            raise ValueError("expected a unique SHA-256 token digest for each compute user")
        roots = policy.get("result_roots", [])
        if not isinstance(roots, list) or any(not isinstance(p, str) or not Path(p).is_absolute() for p in roots):
            raise ValueError("result_roots must be a list of absolute directories")
        account = path_component(policy["account"]) if "account" in policy else None
        users[digest] = ComputeUser(name, waiting_limit(policy.get("waiting_limit", default_limit)),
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
                    "state": "CANCELLED" if record.state == "CANCELLED" or
                             (workflow.cancelled and record.state != "FAILED") else "FAILED",
                    "exit_code": None, "error": record.error,
                }
        index[:] = [by_task[t["task_id"]] for t in workflow.tasks]
        try:
            path = workflow.workflow_result_dir / "job_index.json"
            path.write_text(json.dumps(index, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        except OSError as exc:
            workflow.add_error("report", f"cannot write compute job index: {exc}")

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
        with config_path.open("rb") as stream:
            settings = tomllib.load(stream)
        self.scheduler = scheduler
        self.socket_path = socket_path(settings, config_path)
        self.users = load_users(settings)
        self.connections = set()

    def authenticate(self, token):
        if not isinstance(token, str) or not token:
            raise ValueError("invalid compute credential")
        user = self.users.get(hashlib.sha256(token.encode()).hexdigest())
        if user is None:
            raise ValueError("invalid compute credential")
        return user

    async def control(self, request, writer):
        action = request["type"]
        expected = {"type", "token", "workflow_id"}
        if action in {"query_task", "cancel_task"}:
            expected.add("task_id")
        if action not in {"query_task", "cancel_task", "attach"} or set(request) != expected:
            raise ValueError("invalid compute control request")
        user = self.authenticate(request["token"])
        workflow_id = path_component(request["workflow_id"])
        task_id = path_component(request["task_id"]) if "task_id" in request else None
        workflow = self.scheduler.workflows_by_id.get(workflow_id)
        if workflow is None:
            # Completed workflows from an earlier controller remain queryable.
            directory = self.scheduler.config.workflow_result_root / workflow_id
            try:
                with (directory / "scheduler.jsonl").open(encoding="utf-8") as journal:
                    registration = json.loads(journal.readline())
                    if (registration.get("source"), registration.get("submitter")) != ("compute", user.name):
                        raise ValueError("unknown compute workflow or task")
                    final = next((event for line in journal if (event := json.loads(line))["event"] == "finished"), None)
                if final is None:
                    raise ValueError("workflow has no confirmed final result")
                report = Path(registration.get("result_dir", directory))
                rows = json.loads((report / "job_index.json").read_text(encoding="utf-8"))
            except FileNotFoundError:
                raise ValueError("unknown compute workflow or task") from None
            if action == "attach":
                await send_message(writer, {"type": "attached", "workflow_id": workflow_id})
                await send_message(writer, {"type": "result", "workflow_id": workflow_id, "success": final["success"]})
                return
            status = next((row for row in rows if row["task_id"] == task_id), None)
            if status is None:
                raise ValueError("unknown compute workflow or task")
            status = {**status, "workflow_id": workflow_id, "waiting": False,
                      "submitter_waiting": len(self.scheduler.waiting_by_submitter.get(user.name, ()))}
        else:
            if workflow.source != "compute" or workflow.submitter != user.name:
                raise ValueError("unknown compute workflow or task")
            if action == "attach":
                await workflow.adapter.attach(workflow, writer)
                return
            if task_id not in workflow.compute_tasks:
                raise ValueError("unknown compute workflow or task")
            if action == "cancel_task":
                status = await self.scheduler.cancel_compute_task(workflow, task_id)
            else:
                status = self.scheduler.compute_task_status(workflow, task_id)
        await send_message(writer, {"type": "task", **status})

    def admit(self, request, submission) -> tuple[Workflow, dict]:
        if not isinstance(request, dict) or set(request) != {"type", "token", "workflow_context", "task_list"}:
            raise ValueError("expected a compute submission")
        if request["type"] != "submit_compute":
            raise ValueError("expected a compute submission")
        user = self.authenticate(request["token"])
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
        prefix = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-compute")
        workflow = self.scheduler.register_workflow(
            source="compute", submitter=user.name, context=WorkflowContext(prefix, "", python_path=python),
            tasks=tasks, adapter=submission, waiting_limit=user.waiting_limit, result_dir=result_dir,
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
                if isinstance(request, dict) and request.get("type") in {"query_task", "cancel_task", "attach"}:
                    await self.control(request, writer)
                    return
                workflow, package = self.admit(request, submission)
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
