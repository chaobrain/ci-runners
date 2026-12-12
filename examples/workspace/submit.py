"""把 cluster_job 目录中的矩阵算例提交给算例专用 CLI。"""

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile


DEMO_DIR = Path(__file__).resolve().parent
RUNNER_CLI = DEMO_DIR.parent / "local_server/compute_submitter.py"


def Task_Plan(python_path, scales):
    return {
        "workflow_context": {
            "source": {"root": str(DEMO_DIR / "cluster_job")},
            "environment": {"python_path": str(python_path)},
        },
        "task_list": [
            {
                "command": ["python", "run.py"],
                "resources": {"cpus": 1, "gpus": 0, "memory": "512M", "minutes": 5},
                "task_inputs": {"parameters.json": {"scale": scale}},
            }
            for scale in scales
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-path", required=True, help="计算节点上 Python 解释器的绝对路径")
    parser.add_argument("--scales", type=int, nargs="+", default=[1, 2], help="每个倍率提交一个 Task，默认 1 和 2")
    parser.add_argument("--print-json", action="store_true", help="打印请求后退出")
    args = parser.parse_args()
    if not Path(args.python_path).is_absolute():
        parser.error("--python-path 必须是计算节点上的绝对路径")

    plan = Task_Plan(args.python_path, args.scales)
    if args.print_json:
        print(json.dumps(plan, indent=2, ensure_ascii=False))
        return

    cli = Path(os.environ.get("COMPUTE_SUBMITTER_PATH", RUNNER_CLI))
    if not cli.is_file():
        parser.error(f"找不到算例 CLI {cli}，请设置 COMPUTE_SUBMITTER_PATH")
    # CLI 接管当前进程，终端信号、JSONL 输出和退出码直接来自实际提交器。
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as request:
        json.dump(plan, request)
        request.seek(0)
        os.dup2(request.fileno(), 0)
        os.execv(sys.executable, [sys.executable, str(cli), "submit", "--output-format", "jsonl"])


if __name__ == "__main__":
    main()
