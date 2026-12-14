"""Publish the complete ordinary compute task index in submission order."""
from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile

from scheduler import Scheduler, Workflow


def write_job_index(workflow: Workflow, index: list[dict]) -> None:
    by_task = {row["task_id"]: row for row in index}
    for task_id, record in workflow.compute_tasks.items():
        if task_id not in by_task:
            by_task[task_id] = {
                "task_id": task_id, "job_id": None, "executor_name": "", "result_dir": None,
                "state": record.state if record.state in {"FAILED", "CANCELLED", "TIMEOUT", "INFRA_ERROR"} else "UNKNOWN",
                "exit_code": None, "error": record.error,
            }
            if workflow.context.pool != "local":
                by_task[task_id]["pool"] = workflow.context.pool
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
        Scheduler.sync_directory(path.parent)
    except OSError as exc:
        workflow.add_error("report", f"cannot write compute job index: {exc}")
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError as exc:
                workflow.add_error("report", f"cannot clean temporary compute job index: {exc}")
