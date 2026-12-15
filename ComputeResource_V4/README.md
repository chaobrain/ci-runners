# BrainCell CI External Slurm

CI Runner 只运行在提交器设备。普通算例有[三类执行器](../docs/workflow-user-execution.md)。私有池用 External Slurm 分配资源，节点按配置切换到个人 UID 或用公共账号直接启动 Python。机构池用公共账号向机构 Slurm 投递。提交器通过 SSH 传输源码与报告，无需跨集群共享文件系统。

完整设计见 [External Slurm CI 集群方案](../docs/ci-runners_v3.md)。提交器、执行器、worker、仓库 CI 转接及 [用户态 Slurm 部署](../SLURM/README.md) 已采用新架构。实际集群将部署到后续的新用户和环境。

统一部署入口位于 [deployment/](../deployment/README.md)。提交器在控制设备上部署，执行器在各计算设备分别部署；部署入口和节点配置保持兼容，不复制实际密钥或 Runner 凭据。

保留全部现有测试内容、CI 类型和覆盖面；GitHub Hosted 后续单独规划。V3 的历史测试依赖映射由控制器统一持久化，仓库仍负责生成映射、校验及影响分析。

## 调用流程

1. CI 选测并生成 `ci_task_list`，`.github/submit_slurm.py` 启动 `ci_client.py submit`。客户端的 `submit_ci_task_list()` 通过 `submitter.sock` 发送任务，控制机的 `CIServer` 调用 `CISubmitter.submit()` 登记分片，随后由共享调度器入队。
2. 提交器为每个 workflow 准备独立源码快照，允许同仓库不同 workflow 同时提交 `sbatch --external`。资源分配后，从 Slurm 取得执行节点、CPU/GPU 编号和内存。
3. 提交器主动建立到各已配置设备的 SSH 长连接，通过远端 `executor/run.sh serve` 启动执行器，并在该通道下发任务。
4. 任务到达时，执行器在 `ci_task/` 中创建所需目录，经控制通道请求源码；提交器主动 SSH 到该设备发送该 workflow 的完整 checkout。执行器使用 `workflow_id` 选择源码，并在 `ci_task/envs/<workflow_id>/` 中按需创建共享 venv 及 pip 安装锁。
5. 执行器为每个 Job 启动独立 Python 程序 `job_worker.py`，经 stdin 传入任务、本机资源、对应 workflow 的共享 venv 和安装锁、各 Job 独立结果路径，worker 执行 `.github/ci_linux.sh <stage>`。同一设备上同一 workflow 的普通任务共享 `.venv/`；同 workflow pip 安装串行，不同 workflow 的安装和测试可以并行。`CI_VENV_SCOPE=workflow` 声明该隔离契约，仓库可直接在 `VIRTUAL_ENV` 中通过 `CI_PIP_LOCK` 一次准备自身依赖；未声明作用域的旧执行器不会被标记为 workflow 隔离。
6. `job_worker.py` 每 5 秒通过 stdout JSON 向执行器报告；执行器每 5 秒经 SSH 汇报给提交器，提交器转发给 CI Runner。
7. 子进程结束后写本地结果目录。提交器释放 Slurm 分配；本次 CI 全部测试结束后，各执行器整理报告并通知提交器。提交器主动 SSH 获取报告，保存后确认，执行器只清理该 workflow 的本地数据。提交器在本机串行运行各 workflow 的原有 coverage/test-map 整理命令，兼容共享控制 Python 环境，不阻塞其他 workflow 的计算任务，最后返回 CI 结果。

## 代码组织

| 入口 | 职责 |
|---|---|
| [ci_client/ci_client.py](ci_client/ci_client.py) | CI Runner 的 CLI。通过 `submitter.sock` 提交分片、接收进度和结果，也支持管理员查询资源状态。 |
| [ci_client/ci_slurm_output.py](ci_client/ci_slurm_output.py) | 将 CI 事件渲染为 GitHub Actions 分组、实时状态、任务日志、错误注释和最终 Summary。 |
| [ci_client/test_map_store.py](ci_client/test_map_store.py) | 供 CI 发布、获取历史测试映射，以及保存本次选测记录。 |
| [compute_client/compute_client.py](compute_client/compute_client.py) | 算力客户端 CLI，通过 TLS/TCP 直接连接控制器，打包源码并发送提交、查询、取消或接回请求。用户交付目录中的文件名为 `compute_submitter.py`。 |
| [protocol/submission_protocol.py](protocol/submission_protocol.py) | 客户端和控制机共用的消息读写、连接配置及算例请求格式校验。 |
| [protocol/compute_queries.py](protocol/compute_queries.py) | 控制端查询与统计接口，由 CI 或 Compute 服务端认证后调用，读取调度器、Slurm 和历史账本。 |
| [protocol/node_admin.py](protocol/node_admin.py) | 控制端节点管理接口，执行已授权的节点和 GPU 管理请求，并由调度器协调运行时状态。 |
| [protocol/node_inventory.py](protocol/node_inventory.py) | 节点配置接口，供节点管理和部署脚本读取、校验及持久化容量配置。 |
| [submitter/controller.py](submitter/controller.py) | 常驻进程入口，启动 CI 服务、已配置的算例服务和一个共享调度器。 |
| [submitter/ci/server.py](submitter/ci/server.py) | 监听 `submitter.sock` 上的 CI 请求，处理状态查询、连接关闭和整批取消。 |
| [submitter/ci/admission.py](submitter/ci/admission.py) | 校验分片 ID、命令、资源、checkout 与报告声明。 |
| [submitter/ci/submitter.py](submitter/ci/submitter.py) | 登记分片并请求入队，为该 Workflow 绑定 checkout、事件通道及报告。 |
| [submitter/ci/report.py](submitter/ci/report.py) | 写分片索引，汇总 JUnit、Coverage 和产物，串行执行仓库声明的报告命令。 |
| [submitter/compute/server.py](submitter/compute/server.py) | 处理算例 TLS/TCP 入口上的提交、状态查询、取消和接回，传回任务 ID、上传确认及实时输出。 |
| [submitter/compute/admission.py](submitter/compute/admission.py) | 根据平台账号和密码、节点资源、时限和本地策略确定允许提交的 Task。 |
| [submitter/compute/submitter.py](submitter/compute/submitter.py) | 登记算例，校验上传的源码包，成功后请求入队，失败时结束上传并释放额度。 |
| [submitter/compute/report.py](submitter/compute/report.py) | 按输入顺序补齐每个 Task 的状态，原子写入 `job_index.json`。 |
| [submitter/scheduler.py](submitter/scheduler.py) | 统一登记和入队，管理 Slurm Job、执行器通道、源码分发与报告回收。 |
| [submitter/permission_client.py](submitter/permission_client.py) | 访问外部权限服务，获取算例用户授权和管理员查询权限。 |
| [persistent_logs/allocation_ledger.py](persistent_logs/allocation_ledger.py) | 持久化 GPU 配额、预占及资源分配账本；运行时数据仍保存于 `<core_root>/persistent/allocation_ledger.jsonl`。 |
| `.github/submit_slurm.py` | `send_ci_task_list_to_submitter()` 将完整任务列表接入提交器并显示进度，不直接调用 Slurm |
| [executor/local/ci_pytest_progress.py](executor/local/ci_pytest_progress.py) | 执行器、CI 客户端和报告端共用的 pytest 事件聚合实现，保留原生 session 统计和历史 subtest 兼容。 |
| `.github/ci_linux.sh` | 统一测试入口，使用共享环境和 pip 锁，保留原有阶段依赖及执行顺序 |
| `.github/ci_stages.sh` | 具体测试与报告整理命令 |
| `.github/ci_install.py` | 当前 Python 环境中的阶段依赖准备，由 `ci_linux.sh` 加锁调用 |
| `.github/ci_workflow_report.py` | 提交器本机合并整个 workflow 的报告及覆盖率、发布校验后的 test-map |
| [executor/local/executor.py](executor/local/executor.py) | 每设备一个父进程，按 workflow 接收源码、创建共享 venv 及 pip 安装锁、启动 `job_worker.py`、汇报和整理结果；`serve`、`receive-source`、`send-report` 为远端入口 |
| [executor/local/job_worker.py](executor/local/job_worker.py) | 每个 Job 一个独立 Python 程序，通过 stdin 接收 Job 描述，通过 stdout JSON 汇报进度和结果 |
| [executor/slurm/](executor/slurm/README.md) | 机构原生 Slurm 执行器：SSH 接收及回收文件、提交、状态查询、取消和用量采集 |
| `config/controller.toml`、`config/nodes/*.toml` | 本地提交器设置及每设备的资源配置，不入库 |
| `../runner/` | 通用 CI Runner 管理脚本；部署后从 `ci_runner_core/source/runner/` 使用 |

已移除 `.github/run_ci_task.py`，将环境管理交给执行器，仓库专属依赖安装交给 `ci_linux.sh`。保留 `.github` 的测试选择、分片、所有测试阶段和原有报告判定。现有 wheel-only 纯净安装验证仍作为测试自身的临时隔离环境保留，不为普通 Job 单独创建 venv。

控制设备也可运行一个执行器。节点列表、资源映射及 SSH 连接信息由本地 `config/` 决定，其他计算设备不部署 Slurmd 或控制 Runner。

## 部署后的文件结构

```text
ci_runner/                       # 每个计算节点
├── source/                      # 部署源码
├── executor/                    # 执行器程序及节点配置
├── pip.lock                     # 控制端报告依赖安装锁
└── ci_task/
    ├── source/<workflow_id>/    # 同 workflow 的源码；发布锁位于 source/.locks/
    ├── envs/<workflow_id>/      # 同 workflow 在本节点的测试环境
    │   ├── .venv/
    │   ├── .venv-ready
    │   └── pip.lock
    ├── <job_id>/                # 每个 Job 的独立结果
    └── result/<workflow_id>/    # 设备级汇总报告

ci_runner_core/                  # 提交器设备，ROOT 为已部署的 Core 根目录
├── source/                      # 部署源码
├── ssh/<设备名>/id_ed25519{,.pub} # 按设备集中存放 SSH 密钥对
├── slurm/
├── runner/
│   ├── submitter/              # controller.py、两个服务端、ci_client.py、test_map_store.py 及启动脚本
│   └── source/<workflow_id>/    # 待分发的测试源码
├── gitrunner/
├── persistent/test_maps/        # 跨运行的历史依赖映射
└── result/<workflow_id>/<设备名>/
```

`workflow_id` 格式为 `YYYYMMDD-HHMMSS-库名-workflow名-UUID`，随机 UUID 由提交器生成并通过独占创建结果目录保留 ID；客户端协议不变。提交器的报告保留 10 天，workflow 结束后清理相应的待分发源码，未完成的源码传输保留其快照。`persistent/test_maps/` 独立于单次报告，不参与自动清理。每台设备为每个 workflow 按需维护一份共享虚拟环境，不因 Job 或 CPU/GPU 不同而分开。单个 workflow 的所有任务退出、报告回传成功后只清理其本地源码、venv、锁及报告；失败数据保留，不影响其他 workflow。部署代码、`ci_task/` 根目录及根目录的控制端 `pip.lock` 不删除。

源码传输入口为 `receive-source <repository> <workflow_id>`；更新时必须在现有任务及报告完成后同步更新提交器和所有执行器。旧的仓库级或设备级任务目录不自动迁移或删除。

CPU/GPU 真实编号及 NUMA、NVLink 绑定关系以每台设备的本地配置表为准。

## 程序入口

完成后续 Slurm 部署、SSH 授权及源码安装后，按以下方式启动程序（配置路径可按各设备调整）：

```bash
# 提交器设备，ROOT 为已部署的 Core 根目录
python3 submitter/controller.py --config "$ROOT/runner/submitter/controller.toml"

# 不需要在执行器端手动启动常驻服务；提交器经 SSH 调用远端 executor/run.sh serve。
```

提交器采用 `controller.toml` 指定的 Slurm 命令及 `SLURM_CONF`，继承当前普通用户的认证环境；启动前加载 `../SLURM/deploy.py --prefix <安装前缀> env` 输出的环境，其中包含私有 `SLURM_SACK_SOCKET`。GPU External 节点通过动态创建及明确的 `gres.conf` 声明得到设备级 GRES `IDX`，提交器不自行猜测 GPU。参见 [用户态 Slurm 部署](../SLURM/README.md)。

`controller.py` 初始化 `ci_runner_core/ssh/<设备名>/`，权限 0700，不自动生成密钥。每台设备的私钥仅保存在提交器 `ssh/<设备名>/id_ed25519`（0600），将公钥加入该设备执行用户的 `~/.ssh/authorized_keys`。在提交器 `controller.toml` 的 `[executors.<设备名>]` 中设置 `ssh_target` 和远端 `executor_root`；尚未接入的节点可以留空。控制、源码和报告连接共用该私钥。执行器不保存私钥，也不发起 SSH。

部署的 Runner 默认将 `CI_SUBMITTER_PATH` 指向 `<core_root>/runner/submitter/ci_client.py`。可用 `CI_SUBMITTER_CONFIG` 指定配置。被测仓库的脚本和覆盖率导入迁移见[被测仓库适配指南](../docs/ci-consumer-migration.md)。V3 使用同目录的 `test_map_store.py` 发布全量映射、获取兼容且为当前 HEAD 祖先的历史映射；没有适用记录时按仓库既有规则运行全量测试。GitHub Hosted 仍使用其自身的 artifact 路径。

`ci_client.py [--config <配置>] status` 通过 CI 服务端请求只读资源快照。管理员凭据从 `~/.netrc` 中按 `compute_client.toml` 的 `controller_host` 读取，也可用 `COMPUTE_CLIENT_CONFIG` 指定个人配置路径。这里的 `--config` 仍用于选择 CI Socket 配置。控制器先向独立权限服务查询 `query_status_permission`，成功后才使用自己的 Slurm 认证环境查询固定节点、分区、队列和 GPU drain 状态。CLI 输出一个 JSON 对象（`version: 1`、`observed_at`、`partitions`、`nodes`、`jobs`、`workflows`）；Workflow 记录包含来源、提交者及 Task/Job/状态对应关系。节点记录包含调度资源、当前分配与独占 owner 标志，不返回 SSH 目标、认证配置、owner 文件内容或原始 Slurm 输出。普通用户、缺少凭据 或授权服务异常时拒绝，不回退为直接访问 Slurm。`status` 不提交任务、不修改资源、不占用计算节点，结果只是调度快照，不构成资源预留。

此接口需要同时更新控制端的 Submitter 服务及 CLI；在现有 workflow 排空后重启 Submitter 即可，不需要重启 Slurm、注册 Runner 或升级 Executor。

已有控制器可通过 `../deployment/deploy.py core --root <core_root> --map-store-only` 更新已部署的控制器程序、客户端和测试映射工具。正在运行的控制器在下次启动时加载新代码。

未指定 `partition` 时，从本地提交器配置的 `cpu_partitions` 或 `gpu_partitions` 选择默认分区；显式 `partition` 优先。未配置分区时应显式指定。

本机自测：分别在 `submitter/`、`executor/local/` 和 `executor/slurm/` 下运行 `python3 -m unittest discover -s test -p '*_test.py' -v`。也可在仓库根目录运行 `python3 -m pytest ComputeResource_V4/submitter/test ComputeResource_V4/executor/local/test ComputeResource_V4/executor/slurm/test`（需安装 pytest）。无需连接真实 Slurm 或计算设备。

### Stage 3 ordinary compute and administration

Stage 3 requires the controller and all Executors to be upgraded together
(the Executor ready frame includes `compute_deadline_v3`). The permission
service must return `max_task_minutes`; all GPU limits still originate in
its existing JSON. Ordinary compute uses a fixed deadline, pre-submission
GPU reservations and the persistent allocation ledger. CI retains its own
submission protocol and is accounted separately.

The compute CLI adds `query-user-info USER`, `query-usage --scope self
--start-time TIME --end-time TIME`, `cancel-user-tasks USER`,
`query-service-logs`, the node/GPU drain/resume commands and
`set-node-capacity NODE CPU RAM_MIB` / `apply-node-capacity NODE`.
Administrative calls use the platform account in `~/.netrc`. Account changes go through the permission service. Stage 3 implementation details and acceptance criteria are in
the platform specification. Capacity application is conservative: it waits
for a safe service-owned drain and rejects native configuration changes it
cannot prove safe.
