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
├── pip.lock
└── ci_task/                   # 测试源码、虚拟环境、Job 及报告
```

执行器不持有 SSH 私钥，也不运行 Slurm。将控制器对应公钥授权到执行器普通用户的 `authorized_keys`；由提交器通过 SSH 调用 `executor/run.sh serve`，不需要手动启动进程。

重复部署保留任务目录、pip 锁及 `executor/pip.env` 等本地设置，重新生成 `executor.toml`。在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --node <node-name> --root <executor_root>`。
