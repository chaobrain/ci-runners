"""按 Workflow ID 和 Task ID 取消一个排队任务。"""

import argparse
import sys

import ComputeResource as CS

from query_queue import Workspace_ComputeConfig


def Task_Cancel():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow_id")
    parser.add_argument("task_id")
    args = parser.parse_args()

    config = Workspace_ComputeConfig()
    try:
        queue = CS.user_queue(config=config)
        if queue["user_pending_count"] is None:
            print("当前无法获取完整的 Slurm 队列，请稍后查询。", file=sys.stderr)
            return 1
        if not any(task["workflow_id"] == args.workflow_id and task["task_id"] == args.task_id
                   for task in queue["task_list"]):
            print("未在本人 Slurm 队列中找到指定任务。", file=sys.stderr)
            return 1
        result = CS.Task_CancelAndDisplay(args.workflow_id, args.task_id, config=config)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"取消任务失败：{error}", file=sys.stderr)
        return 1

    return 0 if result["state"] in {"CANCELLING", "CANCELLED"} else 1


if __name__ == "__main__":
    raise SystemExit(Task_Cancel())
