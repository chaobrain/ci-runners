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
│   ├── compute_launcher.py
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

## 私有池用户身份执行

普通算例要求 Linux systemd 系统管理器、CPU 和内存控制器、`/usr/bin/python3`、`/usr/bin/setfacl` 和支持 POSIX ACL 的任务文件系统。用户必须有到达 `<executor_root>` 的目录遍历权限。执行器给指定用户开放源码的读取和遍历、当前任务 `output/` 的读写。管理文件和日志留在上层目录。

以下安装由节点管理员完成，普通部署程序不会修改主机授权。

1. 将审核过的 `compute_launcher.py` 独立安装为 `/usr/local/bin/compute-launcher`，保留首行，属主为 root，权限 0755。该文件及其父目录只允许管理员修改。禁止把服务账号可改写的源码路径作为 sudo 目标。
2. 管理员建立 `/usr/local/bin/compute-launcher.accounts.json`，属主 root，权限 0600。内容形如 `{"example-user":{"uid":12001,"gid":12001,"groups":[13001]}}`。仅列入允许执行任务的个人账号。各项与权限服务的可信清单和节点账号库一致。主组不必列入附加组。
3. 仅允许执行器服务账号以 root 无交互运行上述无参数命令。sudoers 中以 `<服务账号> ALL=(root) NOPASSWD: /usr/local/bin/compute-launcher ""` 表示该授权。保持系统命令路径可信，禁止授予通用 Python、shell 或 systemd 管理命令的 sudo 权限。
4. 新连接会探测 `compute_identity_v1`。缺失能力的节点不能运行私有算例。每个任务的系统服务为 `ci-job-<job_id>-<worker_pid>.service`。任务用户在命令停止后补充产物 ACL，服务账号确认停止后收包。禁止链接、非本人的产物和特殊文件进入私有任务归档。交接失败保留节点现场。

机构 Slurm 执行器使用原共享账号，不安装该启动程序。仅普通算例的 `outputs/<workflow_id>/<task_id>/` 为 0777，控制文件和服务日志与其分离。共享身份无法隔离同账号的其他任务。

Workflow venv 和安装锁由执行器按需创建，不需要增加节点配置；该 workflow 的全部任务退出并确认报告回传成功后，独立清理其工作数据，不影响其他 workflow。报告失败的数据保留。`receive-source` 增加 `workflow_id` 参数，更新前等待现有任务和报告处理结束，并同步更新提交器及所有执行器。不迁移或自动删除旧的设备级、仓库级工作目录。
