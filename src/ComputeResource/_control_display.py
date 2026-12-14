"""Print user-facing summaries of the public ComputeResource control APIs."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path

import ComputeResource as CS


_TASK_STATES = {
    "QUEUED": "排队中", "RUNNING": "运行中", "CANCELLING": "取消中", "CANCELLED": "已取消",
    "PASSED": "通过", "FAILED": "失败", "TIMEOUT": "超时", "INFRA_ERROR": "基础设施错误",
}


def _display_section(title, *lines, stream):
    print(f"────────── {title} ──────────", *lines, sep="\n", file=stream)


def _display_value(value):
    return "未知" if value is None else str(value)


def _display_time(stamp):
    if not stamp:
        return "未知"
    moment = datetime.fromisoformat(stamp)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone().isoformat(sep=" ", timespec="seconds")


def _display_state(state):
    return f"{_TASK_STATES[state]}（{state}）" if state in _TASK_STATES else state


def _display_task(task):
    parts = [task["task_id"], _display_state(task["state"])]
    if task.get("job_id") is not None:
        parts.append(f"Slurm Job ID {task['job_id']}")
    if task.get("accepted") is False:
        parts.append("取消请求未受理")
    if task.get("error"):
        parts.append(task["error"])
    return " · ".join(parts)


def Queue_Display(*, config=None, stream=None) -> dict:
    """Print pending tasks with optional local submission details and return the queue."""
    def _queue_identity(workflow_id, task_id):
        root = os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state"
        try:
            if Path(workflow_id).name != workflow_id:
                raise ValueError("invalid workflow ID")
            path = Path(root) / "ComputeResource" / "submissions" / f"{workflow_id}.json"
            record = json.loads(path.read_text(encoding="utf-8"))
            return record["entrypoints"][task_id], "调用时间     " + _display_time(record["called_at"])
        except (OSError, KeyError, TypeError, ValueError):
            try:
                stamp, _ = workflow_id.split("-compute-", 1)
                accepted = datetime.strptime(stamp, "%Y%m%d-%H%M%S").replace(tzinfo=timezone.utc)
            except ValueError:
                return "未记录", "调用时间     未记录"
            return "未记录", "受理时间     " + accepted.astimezone().isoformat(sep=" ", timespec="seconds")

    queue = CS.user_queue(config=config)
    count = queue["user_pending_count"]
    if count is None:
        print("当前无法获取完整的 Slurm 队列，请稍后查询。", file=stream)
        return queue
    print(f"当前排队任务 {count} 个 · 剩余排队名额 {_display_value(queue.get('task_remaining'))}", file=stream)
    reasons = {"Resources": "等待可用资源", "ReqNodeNotAvail": "所需节点暂不可用",
               "Priority": "等待更高优先级的作业", "JobHeldUser": "作业暂缓派发"}
    for index, task in enumerate(queue["task_list"], 1):
        wid, tid = task["workflow_id"], task["task_id"]
        entrypoint, time_line = _queue_identity(wid, tid)
        reason = task.get("queue_reason") or "未提供"
        if reason in reasons:
            reason = f"{reasons[reason]}（{reason}）"
        _display_section(f"任务 {index}", f"入口程序     {entrypoint}", time_line,
                         f"Workflow ID  {wid}", f"Task ID      {tid}", f"算例池       {task['pool']}",
                         f"Slurm Job ID {_display_value(task.get('job_id'))}", f"状态         {_display_state(task['state'])}",
                         f"排队位置     {_display_value(task.get('queue_position'))}",
                         f"排队原因     {reason}", stream=stream)
    return queue


def Task_CancelAndDisplay(workflow_id, task_id, *, config=None, stream=None) -> dict:
    """Request cancellation, including for a running task, and show its current state."""
    task = CS.cancel_task(workflow_id, task_id, config=config)
    _display_section("单任务取消回执", f"Workflow ID  {workflow_id}", _display_task(task), stream=stream)
    return task


def Workflow_CancelAndDisplay(workflow_id, *, config=None, stream=None) -> dict:
    """Cancel unfinished tasks and show each receipt, including partial failures."""
    reply = CS.cancel_workflow(workflow_id, config=config)
    title = "工作流取消回执" if reply["accepted"] else "工作流取消回执 · 有请求未受理"
    _display_section(title, f"Workflow ID  {workflow_id}",
                     *map(_display_task, reply["task_results"]), stream=stream)
    return reply


def Device_Display(*, pool=None, config=None, stream=None) -> dict:
    """Show private node status or institutional partition quotas and return the status."""
    def _device_capacity(values):
        memory = values.get("memory_mib")
        size = "未知" if memory is None else f"{memory / 1024:g} GiB"
        return f"CPU {_display_value(values.get('cpus'))} 核 · 内存 {size} · GPU {_display_value(values.get('gpus'))} 张"

    status = CS.user_device_status(pool=pool, config=config)
    name = status.get("pool", pool or "local")
    _display_section(f"设备与额度 · {name}", f"用户  {status['user']}", stream=stream)
    if name != "local":
        print("执行器已连接" if status.get("executor_connected") else "执行器未连接", file=stream)
        for partition, capacity in status["partitions"].items():
            _display_section(f"分区 {partition}", "总额度  " + _device_capacity(capacity["limit"]),
                             "剩余量  " + _device_capacity(capacity["remaining"]), stream=stream)
        return status

    print(f"个人 GPU 上限 {_display_value(status.get('gpu_limit'))} · 使用中 {_display_value(status.get('gpu_used'))}"
          f" · 已占额度 {_display_value(status.get('gpu_committed'))}"
          f" · 可再派发 {_display_value(status.get('gpu_dispatch_remaining'))}", file=stream)
    for model, limit in status.get("gpu_model_limits", {}).items():
        committed = status["gpu_model_committed"].get(model.casefold(), 0)
        print(f"{model} · 已占额度 {committed}/{limit}", file=stream)
    for node in status["nodes"]:
        gpu = node["gpu"]
        free = len(gpu["free_indices"]) if gpu["total"] is not None else None
        connection = "已连接" if node["executor_connected"] else "未连接"
        print(f"{node['node']} · {connection} · {node['state']}"
              f" · 未分配 CPU {_display_value(node['cpu']['unallocated'])} 核"
              f" · Slurm 空闲 GPU {_display_value(free)}/{_display_value(gpu['total'])}", file=stream)
    return status


def History_Display(days=7, *, config=None, stream=None) -> list[dict]:
    """Print completed workflows, separating computation from report delivery."""
    records = CS.history(days=days, config=config)
    print(f"最近 {days} 天已结束的工作流 {len(records)} 个", file=stream)
    labels = {"delivered": "已交付", "skipped": "仅保存在 Core", "failed": "交付失败", "unconfirmed": "交付未确认"}
    for row in records:
        delivery = row.get("delivery") or {}
        status = delivery.get("status")
        summary = labels.get(status, "无交付记录")
        if status == "delivered" and delivery.get("path"):
            summary += "  " + delivery["path"]
        elif delivery.get("error"):
            summary += "  " + delivery["error"]
        outcome = "计算成功" if row["success"] else "计算未成功"
        _display_section(row["workflow_id"], f"{row.get('pool', 'local')} · {_display_time(row['finished_at'])}",
                         f"{outcome} · {summary}", *map(_display_task, row["task_list"]), stream=stream)
    return records
