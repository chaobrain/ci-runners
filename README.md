# ComputeResource

V3 使用 External Slurm 分配私有集群资源，由普通用户运行的提交器协调各设备执行器。另可配置独立的机构原生 Slurm 算力池，由机构执行器调用 `sbatch`。提交器统一管理 Workflow、权限、日志及报告。

## 目录

```text
ComputeResource_V4/
├── ci_client/     # CI Runner 提交分片、显示结果及管理测试映射
├── compute_client/ # 算例用户 TLS/TCP CLI
├── protocol/      # 共享提交协议、控制机查询与节点管理
├── persistent_logs/ # 算力分配账本
├── submitter/     # 控制器与共享 Scheduler
│   ├── ci/        # CI 的 server、admission、submitter、report
│   ├── compute/   # 算例的 server、admission、submitter、report
│   └── test/      # 提交器测试
└── executor/      # 执行器
    ├── local/     # 自有设备执行器、Job worker、pytest 进度及测试
    └── slurm/     # 机构原生 Slurm 执行器及测试
SLURM/             # 用户态 Slurm 构建及配置
runner/            # GitHub 控制 Runner 管理
permission_server/ # 平台账号与模块授权服务
file_sys/          # 文件系统核心、数据提交和 NFS 权限管理
deployment/       # 唯一部署入口及安装实现
templates/        # 按角色划分的配置模板
├── client/       # 算例客户端
├── controller/   # 调度器、Slurm、Runner 和代理
├── executor/     # 执行器、启动器及 GPU 占用规则
└── permission_server/ # 用户表与模块授权表
examples/workspace/ # 用户工作区模板，包含 A–E 算例、输入生成脚本和测试
docs/             # V3 架构文档
src/ComputeResource/ # 用户端 Python SDK
config/           # 本地实际配置（Git 忽略）
vendor/           # 上游固定版本分发材料（Git 忽略）
```

## 用户端 Python SDK

在用户环境中安装本仓库的 Python 包。

```bash
python3 -m pip install .
```

用户的提交脚本按原有的 `workflow_context` 和 `task_list` 格式构造 Python 字典。`Compute_Submit` 打包源码并同步提交，通过 `on_event` 回调传入结构化事件，返回终止回执。`Compute_Display` 在框架消息与程序输出之间显示分割线。

```python
import ComputeResource as CS

result = CS.Compute_Submit(plan, on_event=CS.Compute_Display())
raise SystemExit(0 if result.get("success") is True else 1)
```

私有池和机构池的报告都先归集到 Core。省略交付参数时，报告只保留在 Core。使用 `CS.Compute_Submit(plan, result_dir="/shared/results/run-1")` 时，Core 将完整报告直接写入获准目录。若要交付到已配置的 SSH 接收端，请同时指定 `result_mode="ssh"` 和接收端的 `result_dir`。

`success` 表示计算结果，`delivery.status` 表示交付结果。SDK 仅在交付成功时返回 `result_dir`。程序写入 `CI_JOB_RESULT_DIR` 的产物随报告交付，直接向其他 NFS 目录写入由程序自行处理。参见[提交与结果说明](docs/compute-client-usage.md)。

SDK 和 CLI 默认读取 `~/.config/compute/compute_client.toml`（权限 `0600`），在[客户端配置](templates/client/compute_client.toml.example)中填写连接参数和 CA 路径。按 [netrc 模板](templates/client/netrc.example) 在 `~/.netrc` 中填写主机、登录名和密码（权限 `0600`）。可通过 `config=`、`--config` 或 `COMPUTE_CLIENT_CONFIG` 指定路径。调度器与算例入口共用 [controller.toml](templates/controller/controller.toml.example)。旧部署参见[手动迁移](deployment/README.md#手动迁移)。

[工作区示例](examples/workspace/README.md)通过 SDK 提交[私有池算例 A–D](examples/workspace/submit.py)和[机构 Slurm 算例 E](examples/workspace/submit_slurm.py)。

查看队列和取消任务的操作见 [客户端使用指南](docs/compute-client-usage.md)。

## 一键部署

按[部署说明](deployment/README.md)从 `templates/controller/` 和 `templates/executor/` 选取部署模板，在 `config/` 填写设备参数；提交器还需在 `vendor/` 准备指定版本的 Slurm 和官方 Runner 分发物。从仓库根目录执行：

```bash
python3 deployment/deploy.py core --root /path/to/ci_runner_core --python /path/to/python3.13
python3 deployment/deploy.py executor --node node-a --root /path/to/ci_runner --python /path/to/python3.13
```

每台设备执行其对应的部署命令；控制设备也可以部署执行器。源码只维护一份，安装过程自动组装临时文件并直接生成目标运行目录，不需要仓库中的 `deploy/`。

详细步骤见 [部署说明](deployment/README.md)、[计算模块说明](ComputeResource_V4/README.md) 和 [V3 架构](docs/ci-runners_v3.md)。

被测仓库升级 CI 客户端路径、提交脚本和覆盖率导入时，参阅[被测仓库适配指南](docs/ci-consumer-migration.md)。

## 本地验证

从开发源码根目录导出调度器、执行器、权限服务模板、客户端和用户工作区。从本工作区的源码检出位置，以下命令将它们放到 `compute_test/working_dir/`。

```bash
python3 deployment/deploy.py layout --root ../../working_dir
```

控制器和执行器各自带有独立的安装入口。用户算例 CLI 通过 TLS/TCP 直连控制器固定地址（默认 8766），工作区可单独编辑，不需要启动本地转发进程。重复导出保留已有工作区和实际配置。

第四阶段可以在当前目录独立验收。下面的命令启动两个本地 Executor 进程、CI 的 Unix Socket 与算例的 TLS/TCP 监听，并在临时目录里运行真实 Worker 和测试命令。测试使用 OpenSSL 生成临时证书，按原生 Slurm 的提交、查询和取消接口模拟分配，结束时清理临时数据。

```bash
PYTHONPATH=ComputeResource_V4/submitter python3 -B ComputeResource_V4/submitter/test/stage4_test.py -v
```

在已运行用户级 systemd 的 Linux 主机，可复验同节点 A、B 的进程隔离。此项会为测试 Job 创建临时 scope，并检查 B 的子进程所属 cgroup。

```bash
RUNNER_TEST_REAL_SCOPES=1 PYTHONPATH=ComputeResource_V4/submitter python3 -B ComputeResource_V4/submitter/test/stage4_test.py \
  TaskControlTest.test_running_cancel_stops_only_b_and_its_child -v
```

算例 CLI 的单 Task 查询、取消、终端接回和结果文件见[使用说明](docs/ci-runners_v3.md#算例的查询取消与实时终端)。

仓库自身的 GitHub Actions `test` 工作流在 GitHub 托管的 Linux Runner 上使用 Python 3.13 和 3.14 并行运行提交器和执行器的离线单元测试，不需要真实 Slurm、GPU 或设备配置。为兼容 `main` 的现有必需检查，汇总 Job 暂时保留 `unit (3.12)` 名称；只有两种 Python 版本的提交器和执行器测试全部通过，该检查才通过。

```bash
(cd ComputeResource_V4/submitter && python3 -m unittest discover -s test -p '*_test.py' -v)
(cd ComputeResource_V4/executor/local && python3 -m unittest discover -s test -p '*_test.py' -v)
(cd ComputeResource_V4/executor/slurm && python3 -m unittest discover -s test -p '*_test.py' -v)
python3 -m unittest discover -s deployment -p '*_test.py'
```

也可在已安装 pytest 的环境中，从仓库根目录运行：

```bash
python3 -m pytest ComputeResource_V4/submitter/test ComputeResource_V4/executor/local/test ComputeResource_V4/executor/slurm/test
```

实际设备配置、注册凭据、官方二进制、独立消费者仓库及运行数据不进入 Git 历史。
