"""通过 ComputeResource 提交机构 Slurm 算例。"""

import argparse
from pathlib import Path

from workspace_submit import WORKSPACE_ROOT, Workspace_Arguments, Workspace_Run, Workspace_Submit


_SLURM_DEFAULT_FOLDER = WORKSPACE_ROOT / "CPU_task_E_Slurm"


def TaskSlurm_Submit(pool, python_path, *, folder=_SLURM_DEFAULT_FOLDER, entrypoint="run.py",
                     resources=None, config=None, result_dir=None, preview=False):
    if pool == "local":
        raise ValueError("--pool 请填写机构池名称")
    return Workspace_Submit(
        folder,
        entrypoint,
        pool=pool,
        python_path=python_path,
        resources={"cpus": 1, "gpus": 0, "memory": "512M", "minutes": 5, **(resources or {})},
        config=config,
        result_dir=result_dir,
        preview=preview,
    )


def Main_Submit():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", required=True, help="已开通的机构池名称")
    parser.add_argument("--folder", type=Path, default=_SLURM_DEFAULT_FOLDER, help="本机待打包的算例目录")
    parser.add_argument("--entrypoint", default="run.py", help="入口在算例目录内的相对路径")
    parser.add_argument("--partition", help="机构 Slurm 分区")
    parser.add_argument("--cpus", type=int)
    parser.add_argument("--gpus", type=int)
    parser.add_argument("--gpu-type", help="机构池配置中的 GPU 型号")
    parser.add_argument("--memory")
    parser.add_argument("--minutes", type=int)
    args = Workspace_Arguments(parser)
    resources = {name: value for name in ("cpus", "gpus", "memory", "minutes", "partition", "gpu_type")
                 if (value := getattr(args, name)) is not None}
    return Workspace_Run(TaskSlurm_Submit, args, pool=args.pool, folder=args.folder.expanduser().resolve(),
                         entrypoint=args.entrypoint, resources=resources)


if __name__ == "__main__":
    raise SystemExit(Main_Submit())
