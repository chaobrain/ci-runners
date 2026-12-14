"""Register compute workflows and publish verified source before scheduling them."""
from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
import tarfile
import tempfile

from scheduler import Scheduler, Workflow
from permission_client import PermissionClient
from submission_protocol import CHUNK_SIZE, relative_path
from archive_transfer import Archive_Extract

from .admission import ComputeAdmission
from .report import write_job_index


LIVE_QUEUE_SIZE = 256
SLOW_TERMINAL = {"type": "error", "error": "terminal could not keep up with live output"}
UPLOAD_IDLE_TIMEOUT = 60


class ComputeSubmitter:
    def __init__(self, scheduler: Scheduler, settings: dict):
        self.scheduler = scheduler
        self.admission = ComputeAdmission(scheduler, settings)
        self.scheduler.compute_users = self.admission.users

    async def submit(self, request: dict, permissions: PermissionClient) -> tuple[Workflow, dict]:
        plan = await self.admission.check(request, permissions)
        workflow = self.scheduler.register_workflow(
            source="compute", submitter=plan.user.name, context=plan.context, tasks=plan.tasks,
            adapter=ComputeSubmission(self.scheduler),
            task_limit=plan.task_limit, delivery=plan.delivery, execution_identity=plan.identity,
        )
        return workflow, plan.package

    def close_pending_packages(self) -> None:
        for workflow in self.scheduler.workflows_by_id.values():
            if workflow.source == "compute":
                workflow.adapter.close_archive()


def enqueue_live(queue, message):
    if queue.full():
        while not queue.empty():
            queue.get_nowait()
        queue.put_nowait(SLOW_TERMINAL)
        return False
    queue.put_nowait(message)
    return True


def publish_source(stream, destination: Path, preserve_links=False) -> None:
    with stream:
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
            checkout = Path(staging) / "source"
            checkout.mkdir()

            def selected_member(member, target):
                relative_path(member.name)
                return tarfile.data_filter(member, target)

            try:
                if preserve_links:
                    Archive_Extract(stream, checkout)
                else:
                    with tarfile.open(fileobj=stream, mode="r:") as archive:
                        archive.extractall(checkout, filter=selected_member)
            except (tarfile.TarError, EOFError, KeyError, OverflowError) as exc:
                raise ValueError(f"invalid source archive: {exc}") from exc
            if os.path.lexists(destination):
                raise FileExistsError("workflow source already exists")
            checkout.rename(destination)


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
        if workflow.context.pool == "local":
            await asyncio.to_thread(publish_source, stream, workflow.repository_source_dir)
        else:
            await asyncio.to_thread(publish_source, stream, workflow.repository_source_dir, True)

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

    def close_archive(self) -> None:
        if self.archive is not None:
            self.archive.close()
            self.archive = None

    async def finalize_reports(self, workflow: Workflow, index: list[dict]) -> None:
        # A workflow can be cancelled after upload and before source preparation.
        self.close_archive()
        write_job_index(workflow, index)

    async def abort_upload(self, workflow: Workflow, reason: str) -> None:
        if workflow.workflow_phase == "UPLOADING":
            await self.scheduler.fail_upload(workflow, reason)

    async def receive_source(self, workflow: Workflow, reader: asyncio.StreamReader, package: dict) -> bool:
        remaining = package["size"]
        digest = hashlib.sha256()
        stream = tempfile.TemporaryFile()
        try:
            while remaining:
                try:
                    async with asyncio.timeout(UPLOAD_IDLE_TIMEOUT):
                        chunk = await reader.read(min(CHUNK_SIZE, remaining))
                except TimeoutError:
                    raise ValueError("source upload idle timeout") from None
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
            if not self.scheduler.enqueue_workflow(workflow):
                stream.close()
                return False
            self.archive = stream
            return True
        except BaseException:
            stream.close()
            raise
