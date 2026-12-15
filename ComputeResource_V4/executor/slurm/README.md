# 机构原生 Slurm 执行器

执行器安装在机构普通用户的登录节点，工作目录位于登录节点及计算节点都能访问的 Lustre 文件系统。独立于 `../local/` 的私有集群执行进程，不启动自己的 Slurm 控制服务。实际连接及站点参数由部署时提供。

## 任务流程

1. 中心通过 SSH `receive-source <repository> <workflow_id>` 传入源码 tar。解包在私有临时目录完成后再发布源码。
2. `rpc` 读取 stdin 中的一条任务 JSON，记录提交意图、调用站点的 `sbatch`，返回 Slurm Job ID。
3. 批脚本在已分配的节点中执行 `run-task`，保留 Slurm 配置的资源可见性，向 `CI_JOB_RESULT_DIR` 及 console.log 写入结果。
4. 中心使用 `rpc` 查询 Slurm 排队原因、任务状态、控制台、取消任务和可见资源。排队任务来自 `squeue`。运行资源和终态用量来自 `sacct` 的实际分配；用量未返回时继续查询。
5. 结束后 `send-report <workflow_id> <task_id>` 通过 stdout 输出结果 tar（一个 Job ID 目录）。中心确认收到后调用 `cleanup`；整个 Workflow 完成后调用 `cleanup-source <workflow_id>`。

任务的工作区、CI 环境和小型回执分别保存：

```text
<executor_root>/
├── source/<workflow_id>/
├── envs/<workflow_id>/              # 仅 CI
└── jobs/<workflow_id>/<task_id>/
    ├── task.json                    # 提交意图；数据回收后仅保留必要元数据
    ├── job.json
    ├── terminal.json
    └── result/
```

丢失提交回执时按工作流与任务标识恢复已提交的 Job，绝不重复提交已有意图。不能证明提交结果时保留 UNKNOWN。

## 执行环境

普通 Compute 使用任务指定的计算节点 Python 解释器；CPU CI 使用部署配置的基础 Python 在共享目录创建 Workflow venv 和 pip 锁，保留现有报告及 pytest 事件约定。Slurm 自身负责资源限制及取消。

普通 GPU 算例使用 `[pools.<pool>.compute_accounts]` 按平台 `user_id` 配置的专属 Slurm Account。每个卡型对应一个 Slurm GRES 类型。站点管理员应启用 SlurmDBD 和 Accounting 限额，按权限服务给出的 GPU 总数与卡型额度配置账户的 `GrpTRES`。执行器校验这些设置后投递任务。账户额度暂满时，用户可按 Slurm Job ID 看到排队状态和原因。CPU CI 仍使用池的默认账户和原有提交规则。

源码中的符号链接保留链接本身，不检查目标存在性；解包不会沿符号链接写入包外。任务访问不可见的外部路径时正常报错。结果仅回收指定结果目录中的产物，不自动扫描任务访问过的其他路径。

## 离线验证

从仓库根目录执行：

```bash
python3 -m unittest discover -s ComputeResource_V4/executor/slurm/test -p '*_test.py' -v
```

测试模拟 Slurm 命令，无需真实集群。独立调试控制协议时可使用：

```bash
python3 slurm_executor.py serve --root /path/to/shared-root --name institution
```

部署后的正式控制入口使用 `executor/run.sh`，从同目录的 `executor.toml` 加载站点参数。
