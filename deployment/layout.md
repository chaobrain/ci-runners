# 调度服务器与用户工作区

```text
server/
├── controller/        控制机安装文件、两个提交入口、调度核心和 Slurm 工具
├── executor/          计算节点安装文件、Executor、Job Worker 和节点策略模板
└── permission_server/ 权限表和注册账号清单模板（不含权限服务程序）
user/
├── local_server/      可单独复制的用户算例 CLI 和 TLS/TCP 配置模板（沿用旧目录名）
└── workspace/         用户维护的项目，含 A–E 算例、提交脚本、输入生成脚本和测试
```

## 服务器

控制机管理员使用 `controller/`，各计算节点使用 `executor/`。两者可分别复制到对应主机。控制机的两个入口共享同一调度核心，按原生 Slurm 分配执行任务。[控制器安装](server/controller/README.md) · [执行器安装](server/executor/README.md)

`permission_server/` 只提供 `permissions.json.example` 和 `permissions.accounts.json.example`。实际权限表与注册账号清单由独立权限服务维护，不会随控制器或执行器安装。

## 用户

在 `user/workspace/` 下，用 `submit.py` 提交私有池算例 A–D，用 `submit_slurm.py` 提交机构 Slurm 算例 E。两个脚本都通过 ComputeResource Python SDK 打包并提交作业，也可单独使用 `user/local_server/compute_submitter.py` 命令行客户端。两种客户端都通过 TLS/TCP 直连算例控制器（默认 8766 端口）。NFS 共享输入和业务输出仍可直接访问。

CI Runner 使用 `ci_client.py`，通过本机 `submitter.sock` 连接控制器的 `ci/server.py`。[用户客户端配置](user/local_server/README.md) · [工作区示例](user/workspace/README.md)

## 从开发源码重新导出

在包含 `compute_test/` 的项目根目录运行

```bash
cd compute_test/compute_demo/ComputeResource
python3 deployment/deploy.py layout --root ../../working_dir
```

重复导出会更新程序和配置模板，并移除旧版用户转发程序 `user/local_server/local_server.py`。已有 `user/workspace/` 的全部内容和各端实际使用的 TOML 和 JSON 配置会保留；升级后须按新模板手动迁移算例服务和用户端的连接配置。
