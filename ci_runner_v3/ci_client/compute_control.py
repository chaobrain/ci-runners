"""Query and cancel your ComputeResource jobs over the Compute TLS API."""

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys

if __package__ == "ComputeResource":
    from ._client import _compute_control_reply
else:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compute_client"))
    from compute_client import _compute_control_reply


_TERMINAL_TASK_STATES = {"PASSED", "FAILED", "TIMEOUT", "INFRA_ERROR", "CANCELLED"}


def user_queue(*, config=None) -> dict:
    """Return this user's pending Slurm tasks across pools and queue limits."""
    response = _compute_control_reply(config, "query_workflow", "workflows")
    tasks = []
    for workflow in response["workflows"]:
        for task in workflow["task_list"]:
            if "queued" in task:
                pending = task["queued"] is True
            else:
                pending = task["state"] == "QUEUED" and task.get("job_id") is not None
            if pending:
                tasks.append({**task, "workflow_id": workflow["workflow_id"], "pool": workflow.get("pool", "local")})
    return {
        "user_pending_count": response.get("user_pending_count", len(tasks)),
        "task_limit": response.get("task_limit"),
        "task_remaining": response.get("task_remaining"),
        "task_list": tasks,
    }


def user_device_status(*, pool=None, config=None) -> dict:
    """Return the authenticated user's device visibility, usage, and limits for a pool."""
    fields = {"pool": pool} if pool is not None else {}
    return _compute_control_reply(config, "query_user_status", "user_status", **fields)


def history(days: int = 7, *, config=None) -> list[dict]:
    """Return this user's completed workflows from the last given number of days, newest first."""
    if type(days) is not int or days < 1:
        raise ValueError("days must be a positive integer")
    response = _compute_control_reply(config, "query_history", "history")
    now = datetime.now(timezone.utc)
    window_seconds = days * 86_400
    records = []
    for workflow in response["workflows"]:
        try:
            finished = datetime.fromisoformat(workflow.get("finished_at"))
        except (TypeError, ValueError):
            continue
        if finished.tzinfo is None:
            finished = finished.replace(tzinfo=timezone.utc)
        if 0 <= (now - finished).total_seconds() <= window_seconds:
            records.append((finished, workflow))
    records.sort(key=lambda record: record[0], reverse=True)
    return [workflow for _, workflow in records]


def cancel_task(workflow_id, task_id, *, config=None) -> dict:
    """Request cancellation of one task and return the controller's task status."""
    return _compute_control_reply(config, "cancel_task", "task", workflow_id=workflow_id, task_id=task_id)


def cancel_workflow(workflow_id, *, config=None) -> dict:
    """Request cancellation of all unfinished tasks in one owned workflow."""
    response = _compute_control_reply(config, "query_workflow", "workflows", workflow_id=workflow_id)
    workflows = response["workflows"]
    if len(workflows) != 1 or workflows[0]["workflow_id"] != workflow_id:
        raise ValueError("compute response does not match the requested workflow")

    results = []
    for task in workflows[0]["task_list"]:
        task_id = task["task_id"]
        if task["state"] in _TERMINAL_TASK_STATES:
            results.append(task)
            continue
        try:
            results.append(cancel_task(workflow_id, task_id, config=config))
        except (OSError, RuntimeError, ValueError) as error:
            results.append({**task, "accepted": False, "error": str(error)})
    return {"workflow_id": workflow_id, "accepted": all(task.get("accepted") is not False for task in results),
            "task_results": results}


def _control_display_task(task) -> None:
    job_id = task.get("job_id")
    text = f"{task['task_id']}  {task['state']}"
    if job_id is not None:
        text += f"  Slurm Job ID {job_id}"
    if reason := task.get("queue_reason"):
        text += f"  {reason}"
    if error := task.get("error"):
        text += f"  {error}"
    print(text)


def _control_display_value(value) -> str:
    return "未知" if value is None else str(value)


def Control_Main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("queue", help="show your Slurm queue")
    device = commands.add_parser("device-status", help="show your device status and resource limits")
    device.add_argument("--pool")
    workflow = commands.add_parser("cancel-workflow", help="cancel all unfinished tasks in a workflow")
    workflow.add_argument("workflow_id")
    task = commands.add_parser("cancel-task", help="cancel one task")
    task.add_argument("workflow_id")
    task.add_argument("task_id")
    args = parser.parse_args()

    try:
        if args.command == "queue":
            queue = user_queue(config=args.config)
            print(f"排队任务数  {_control_display_value(queue['user_pending_count'])}")
            for row in queue["task_list"]:
                print(f"────────── {row['workflow_id']} · {row['pool']} ──────────")
                _control_display_task(row)
        elif args.command == "device-status":
            status = user_device_status(pool=args.pool, config=args.config)
            print(f"用户  {status['user']}  算例池  {status.get('pool', 'local')}")
            print(f"GPU 已分配  {_control_display_value(status.get('gpu_used'))} / "
                  f"{_control_display_value(status.get('gpu_limit'))}")
            for node in status.get("nodes", []):
                print(f"{node['node']}  {node['state']}")
        elif args.command == "cancel-task":
            _control_display_task(cancel_task(args.workflow_id, args.task_id, config=args.config))
        else:
            result = cancel_workflow(args.workflow_id, config=args.config)
            print(f"Workflow  {result['workflow_id']}")
            for row in result["task_results"]:
                _control_display_task(row)
            return 0 if result["accepted"] else 1
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
        print(f"compute_control: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(Control_Main())
