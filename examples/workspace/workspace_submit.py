"""工作区 CLI 和 Python 提交函数共用的打包、预览和提交逻辑。"""

from datetime import datetime, timezone
import json
from pathlib import Path


WORKSPACE_ROOT = Path(__file__).resolve().parent


def Workspace_Arguments(parser):
    parser.add_argument("--python-path", required=True, help="计算节点上 Python 解释器的绝对路径")
    parser.add_argument("--config", type=Path, help="ComputeResource 客户端配置")
    parser.add_argument("--result-dir", type=Path, help="由 Core 写入的已授权新目录，默认只在 Core 保存")
    parser.add_argument("--print-json", action="store_true", help="仅输出提交计划，不连接调度器")
    return parser.parse_args()


def Workspace_Run(submit, args, **options):
    try:
        result = submit(python_path=args.python_path, config=args.config, result_dir=args.result_dir,
                        preview=args.print_json, **options)
    except (OSError, RuntimeError, ValueError) as error:
        raise SystemExit(f"提交失败：{error}") from None
    if args.print_json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    return 0 if result.get("success") is True else 1


def Workspace_Submit(folder, entrypoint, *, pool, python_path, resources, config=None, result_dir=None,
                     matrix=False, preview=False):
    if not Path(python_path).is_absolute():
        raise ValueError("--python-path 必须是计算节点上的绝对路径")
    folder = (WORKSPACE_ROOT / Path(folder).expanduser()).resolve()
    entry = folder / entrypoint
    if not entry.is_file():
        raise FileNotFoundError(f"找不到入口程序 {entry}")
    if matrix:
        if not (folder / "local_data.npz").is_file():
            raise FileNotFoundError("缺少矩阵输入，请先运行 python3 generate_inputs.py")
        source = {"root": str(WORKSPACE_ROOT),
                  "include": ["task_support.py", f"{folder.name}/{entrypoint}", f"{folder.name}/local_data.npz"]}
        command = ["python", "-u", "-m", f"{folder.name}.{entry.stem}"]
    else:
        source = {"root": str(folder)}
        if folder in (WORKSPACE_ROOT / "GPU_task_D", WORKSPACE_ROOT / "CPU_task_E_Slurm"):
            source["include"] = [entrypoint]
        command = ["python", "-u", entrypoint]

    context = {"source": source, "environment": {"python_path": str(python_path)}, "pool": pool}
    if result_dir is not None:
        if not Path(result_dir).is_absolute():
            raise ValueError("--result-dir 必须是绝对路径")
        context["result_dir"] = str(result_dir)
    plan = {"workflow_context": context, "task_list": [{"command": command, "resources": resources}]}
    if preview:
        return plan

    import ComputeResource as CS
    from query_queue import Queue_Record, Workspace_ComputeConfig

    display = CS.Compute_Display()
    called_at = datetime.now(timezone.utc)

    def _workspace_event(event):
        if event.get("accepted") is True:
            Queue_Record(event["workflow_id"], event["task_ids"], entry, called_at)
        display(event)

    return CS.Compute_Submit(plan, config=Workspace_ComputeConfig() if config is None else config,
                             on_event=_workspace_event)
