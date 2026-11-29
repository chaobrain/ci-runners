# 执行器安装目录

此文件也随执行器安装到 `<executor_root>/source/README.md`。实际安装由 `deployment/deploy.py executor` 完成。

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
    ├── source/<库名>/
    ├── envs/<库名>/           # 按仓库划分，运行时创建
    │   ├── .venv/
    │   ├── .venv-ready
    │   └── pip.lock
    ├── <job_id>/
    └── result/<workflow_id>/
```

执行器不持有 SSH 私钥，也不运行 Slurm。将控制器对应公钥授权到执行器普通用户的 `authorized_keys`；由提交器通过 SSH 调用 `executor/run.sh serve`，不需要手动启动进程。

重复部署保留任务目录、pip 锁及 `executor/pip.env` 等本地设置，重新生成 `executor.toml`。在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --node <node-name> --root <executor_root>`。

仓库 venv 和仓库级 pip 锁由执行器按需创建，不需要增加节点配置；全部 workflow 完成且报告回传成功后随 `ci_task/` 统一清理。更新执行器前等待当前任务和报告处理结束；不迁移旧的设备级 `ci_task/.venv/`，后续按新路径创建独立仓库环境。
