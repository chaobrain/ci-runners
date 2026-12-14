"""通过 ComputeResource SDK 提交矩阵算例，实时显示任务进度和输出。"""

import argparse
from pathlib import Path
import sys
import tarfile

import ComputeResource as CS

from submit import Task_Plan


def Task_Submit():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-path", type=Path, required=True, help="计算节点上的 Python 绝对路径")
    parser.add_argument("--config", type=Path, help="客户端 TLS 连接配置")
    parser.add_argument("--result-dir", type=Path, help="私有池获准的最终交付目录")
    parser.add_argument("--result-mode", choices=("direct", "ssh"), help="直接写入或 SSH 回传")
    args = parser.parse_args()
    if not args.python_path.is_absolute():
        parser.error("--python-path 必须是计算节点上的绝对路径")

    plan = Task_Plan(args.python_path, scales=[1, 2])
    try:
        result = CS.Compute_Submit(
            plan, config=args.config, on_event=CS.Compute_Display(), result_dir=args.result_dir,
            result_mode=args.result_mode,
        )
    except (OSError, ValueError, RuntimeError, tarfile.TarError) as exc:
        print(f"[提交失败] {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0 if result.get("success") is True else 1


if __name__ == "__main__":
    raise SystemExit(Task_Submit())
