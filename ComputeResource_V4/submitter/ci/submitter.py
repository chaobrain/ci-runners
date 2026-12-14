"""Register CI shards and bind their checkout, return stream and reports to a Workflow."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import tempfile

from scheduler import Scheduler, Workflow
from submission_protocol import send_message

from .admission import CIPlan, admit_ci_tasks
from .report import CIReport


class CISubmitter:
    def __init__(self, scheduler: Scheduler):
        self.scheduler = scheduler
        self.reports = CIReport(scheduler)

    async def submit(self, tasks: list[dict], context: dict, writer: asyncio.StreamWriter) -> Workflow:
        plan = admit_ci_tasks(self.scheduler.config, tasks, context)
        submission = CISubmission(self.scheduler, plan, self.reports, writer)
        workflow = self.scheduler.register_workflow(
            source="ci", submitter="ci", context=plan.context, tasks=plan.tasks, adapter=submission,
        )
        self.scheduler.enqueue_workflow(workflow)
        await submission.send_event(workflow, {
            "type": "submitted", "workflow_id": workflow.workflow_id, "report_dir": str(workflow.workflow_result_dir),
        })
        return workflow


@dataclass
class CISubmission:
    scheduler: Scheduler
    plan: CIPlan
    reports: CIReport
    writer: asyncio.StreamWriter | None

    async def prepare_source(self, workflow: Workflow) -> None:
        await asyncio.to_thread(prepare_ci_checkout, self.plan.checkout, workflow.repository_source_dir)

    async def infrastructure_failure(self, workflow: Workflow, reason: str) -> None:
        await self.scheduler.cancel_workflow(workflow, reason)

    async def finalize_reports(self, workflow: Workflow, index: list[dict]) -> None:
        await self.reports.finalize(workflow, index, self.plan)

    async def send_event(self, workflow: Workflow, message: dict) -> None:
        writer = self.writer
        if writer is None:
            return
        try:
            await send_message(writer, message)
        except (OSError, RuntimeError):
            self.writer = None
            writer.close()
        else:
            if message["type"] == "result":
                self.writer = None
                writer.close()


def prepare_ci_checkout(ci_checkout_dir: Path, repository_source_dir: Path) -> None:
    if repository_source_dir.resolve().is_relative_to(ci_checkout_dir):
        raise ValueError("the staged source directory must not be inside its checkout")
    if os.path.lexists(repository_source_dir):
        raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
    repository_source_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=repository_source_dir.parent) as staging_dir:
        checkout = Path(staging_dir) / "checkout"
        # Collection on the controller can generate pytest-rewritten bytecode
        # retaining the controller's absolute source paths. Rebuild all Python
        # caches on the executor rather than transferring controller artifacts.
        shutil.copytree(ci_checkout_dir, checkout, symlinks=True,
                        ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache", "*.pyc", "*.pyo"))
        # The submitter starts preparation once for each reserved workflow ID.
        # Never remove an existing snapshot, even if a copy was interrupted.
        if os.path.lexists(repository_source_dir):
            raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
        checkout.rename(repository_source_dir)
