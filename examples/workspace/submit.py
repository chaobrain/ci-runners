"""通过 ComputeResource 提交私有池的 JAX 算例。"""

import argparse

from workspace_submit import Workspace_Arguments, Workspace_Run, Workspace_Submit


def _local_submit(folder, python_path, cpus, gpus, memory, *, matrix=True, node=None, partition=None, **options):
    resources = {"minutes": 10, "cpus": cpus, "gpus": gpus, "memory": memory}
    if node:
        resources["node"] = node
    if partition:
        resources["partition"] = partition
    return Workspace_Submit(folder, "run.py", pool="local", python_path=python_path,
                            resources=resources, matrix=matrix, **options)


def TaskA_Submit(python_path, **options):
    return _local_submit("GPU_task_A", python_path, 2, 1, "2G", **options)


def TaskB_Submit(python_path, **options):
    return _local_submit("GPU_task_B", python_path, 6, 3, "8G", **options)


def TaskC_Submit(python_path, **options):
    return _local_submit("CPU_task_C", python_path, 10, 0, "16G", **options)


def TaskD_Submit(python_path, **options):
    return _local_submit("GPU_task_D", python_path, 2, 1, "2G", matrix=False, **options)


def Main_Submit():
    tasks = {"A": TaskA_Submit, "B": TaskB_Submit, "C": TaskC_Submit, "D": TaskD_Submit}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=tasks, help="A 单卡矩阵，B 三卡稀疏矩阵，C CPU 矩阵，D 单卡日志")
    parser.add_argument("--node", help="指定私有池节点，默认由调度器选择")
    parser.add_argument("--partition", help="指定私有池分区")
    args = Workspace_Arguments(parser)
    return Workspace_Run(tasks[args.task], args, node=args.node, partition=args.partition)


if __name__ == "__main__":
    raise SystemExit(Main_Submit())
