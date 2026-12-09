# 执行器安装目录

此文件也随执行器安装到 `<executor_root>/source/README.md`。实际安装由 `deployment/deploy.py executor` 完成。

使用导出的 `server/executor/` 时，在节点上复制 `nodes/executor.toml.example` 为 `nodes/<节点名>.toml`。填写本机节点名、解释器和资源映射，在本目录执行

```bash
python3 deploy.py --node node-a --root /path/to/ci_runner --python /path/to/python3.13
```

```text
ci_runner/
├── source/                    # 执行器源码快照和本机节点配置
├── executor/
│   ├── executor.py
│   ├── job_worker.py
│   ├── ci_pytest_progress.py
│   ├── executor.toml
│   └── run.sh
├── pip.lock                   # 控制端报告依赖安装锁
└── ci_task/
    ├── source/<workflow_id>/  # 发布锁位于 source/.locks/
    ├── envs/<workflow_id>/    # 按 workflow 划分，运行时创建
    │   ├── .venv/
    │   ├── .venv-ready
    │   └── pip.lock
    ├── <job_id>/
    └── result/<workflow_id>/
```

执行器不持有 SSH 私钥，也不运行 Slurm。将控制器对应公钥授权到执行器普通用户的 `authorized_keys`；由提交器通过 SSH 调用 `executor/run.sh serve`，不需要手动启动进程。

重复部署保留任务目录、pip 锁及 `executor/pip.env` 等本地设置，重新生成 `executor.toml`。在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --node <node-name> --root <executor_root>`。

Workflow venv 和安装锁由执行器按需创建，不需要增加节点配置；该 workflow 的全部任务退出并确认报告回传成功后，独立清理其工作数据，不影响其他 workflow。报告失败的数据保留。`receive-source` 增加 `workflow_id` 参数，更新前等待现有任务和报告处理结束，并同步更新提交器及所有执行器。不迁移或自动删除旧的设备级、仓库级工作目录。
