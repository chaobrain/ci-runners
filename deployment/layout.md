# 调度服务器与用户工作区

```text
server/
├── controller/        控制机安装文件、两个提交入口、调度核心和 Slurm 工具
└── executor/          计算节点安装文件、Executor 和 Job Worker
user/
├── local_server/      可单独复制的用户本地服务、算例 CLI 和配置模板
└── workspace/         用户维护的项目，含提交脚本、算例源码、输入和测试
```

## 服务器

控制机管理员使用 `controller/`，各计算节点使用 `executor/`。两者可分别复制到对应主机。控制机的两个入口共享同一调度核心，按原生 Slurm 分配执行任务。[控制器安装](server/controller/README.md) · [执行器安装](server/executor/README.md)

## 用户

从 `user/workspace/submit.py` 提交矩阵算例时，CLI 将 `cluster_job/` 打包交给本地服务。本地服务把请求和返回流转发给控制器 `compute/server.py` 监听的 `compute_submitter.sock`。CI Runner 使用 `ci_client.py`，通过 `submitter.sock` 直接连接控制器的 `ci/server.py`。[本地服务的配置与启动](user/local_server/README.md) · [工作区示例](user/workspace/README.md)

## 从开发源码重新导出

在包含 `compute_test/` 的项目根目录运行

```bash
cd compute_test/compute_demo/ci-runners-version_3.1
python3 deployment/deploy.py layout --root ../../working_dir
```

重复导出会更新程序和配置模板。已有 `user/workspace/` 的全部内容和各端实际使用的 TOML 配置会保留。
