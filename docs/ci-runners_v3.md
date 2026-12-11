# External Slurm CI 集群方案

本文件是 `ci_runner_v3` 的 External Slurm 架构。提交器、执行器、独立 Job worker、仓库 CI 转接及[非 root Slurm 部署](../SLURM/README.md)已采用新方案。实际集群通过本地配置部署，不沿用旧的 workspace、NFS 和 Slurmd 执行方式。所有现有测试内容、CI 类型、选测规则及覆盖面均保留；GitHub Hosted 保留，后续单独规划。V3 的历史测试映射由控制器统一持久化；仓库保留映射生成及影响分析规则。

## 1. 总体结构

```text
                          控制设备
GitHub CI → CI Runner → submit_slurm.py → 提交器 → Slurm External
                                            ↕ SSH（提交器主动发起）
                  ┌────────────┬────────────┼────────────┐
               node-a        node-b       node-c        node-d
               执行器         执行器        执行器         执行器
               └─ 子进程…    └─ 子进程…   └─ 子进程…    └─ 子进程…
```

| 部件 | 职责 |
|---|---|
| CI Runner | 只在提交器所在设备注册，运行 CI 选测、提交及显示结果 |
| `submit_slurm.py` | 将 CI 的测试任务列表交给提交器，显示提交器返回的进度和结果 |
| CI 提交器 | 校验 CI 计划，准备 checkout 快照，维护 CI 连接并整理报告 |
| 共用调度核心 | 在提交器进程中登记 Workflow 和 Task，逐项提交 Slurm，持有每台设备的 SSH 控制连接，负责下发、传输及资源释放 |
| Slurm | 只负责排队和资源分配，不启动计算进程 |
| 执行器 | 每台设备由提交器经 SSH 启动一个普通用户进程，接收任务和源码、准备环境、启动多个测试子进程、整理报告 |

Slurm 控制服务运行在提交器设备上，计算设备以 `State=EXTERNAL` 加入集群，无需运行 slurmd。所有跨设备 SSH 连接均由提交器主动发起，私钥只保存在提交器，执行器端只需授权公钥。

### 机构原生 Slurm 算力池

上述 External Slurm 路径保持不变。可在独立的 `slurm.toml` 中配置机构算力池。Compute 的 `workflow_context.pool` 或 CI 的 `ci_workflow_context.pool` 选择一个池，缺省仍为 `local`。机构执行器位于 `ci_runner_v3/executor/slurm/`，按机构用户账号部署。它在机构共享文件系统准备工作目录，以普通 `sbatch` 提交任务，并查询终态、回传日志和打包结果。中心对机构任务独立入队和维护分区 CPU、内存及 GPU 总额度，已提交的排队、运行任务均占用额度。

机构 Compute 在 Workflow 准入时检查一次正余额，CI 仅允许 CPU 且不查询余额。两个来源的机构任务均在 Slurm 终态后上报真实资源及耗时；控制器不估算或扣减费用。权限和管理协议见 [协议说明](../ci_runner_v3/protocol/README.md)，安装参数见 [部署说明](../deployment/README.md)。

## 2. CI 提交与调度

### 3.1 通用报告接口（向后兼容）

3.1 仍一次提交 `ci_task_list` 和必要的 workflow 身份上下文。新消费者在 `ci_workflow_context.reporting` 声明 `{"version": 1}`，启用通用报告处理，不再同时声明 `workflow_report_steps`。旧消费者未声明 `reporting` 时保持原有报告回调及 JSONL 接口。

每个新任务除了原有 `task_id/command/resources/env/task_inputs` 之外，声明非空 `group`（测试环境、阶段归属）及 `reports`：可选的 `junit`（任务结果目录内 XML 路径或 glob 列表）、`pytest_events`（事件 JSONL 相对路径）、`coverage`（覆盖率数据文件相对路径）、`artifacts`（产物名到相对文件路径的映射）。Runner 由任务声明确定预期任务及报告，不依赖仓库的 stage 名称。可选 `reporting.coverage` 包含 `version`（coverage 工具版本）、`config`（checkout 内配置文件相对路径）与 `minimum`（覆盖率阈值）。

所有计算任务完成并回传结果后，通用报告处理校验实际任务及声明的报告，整理 JUnit，按 `group` 与 pytest nodeid 汇总耗时，按需合并 Coverage，生成 `summary.json`、`item_durations.json`（group → nodeid → 秒）、`artifacts.json`（task_id → 产物名 → 相对于 workflow 报告目录的路径）及可选 `coverage.txt`。原始产物不作框架专有内容合并。`submit --output-format actions` 统一显示日志、进度、失败和 Summary，并提供 `report_dir`、`summary_report`、`item_durations`、`artifacts_manifest` 及可选 `coverage_report` 的 GitHub 输出；默认 `jsonl` 保持兼容。任务失败或所声明的必要报告处理失败均不能返回成功。

历史基准存储额外提供 `publish-bundle` / `fetch-bundle`，保存原始 ZIP 包（根 `manifest.json` 声明正整数 `version` 与完整 `sha`），按仓库、分支、格式版本和祖先 commit 查找。ZIP 内容由仓库生成、校验和解释；现有 JSON map 存储不变。仓库在提交调用返回后处理专有基准内容并发布，Runner 不依赖具体测试框架的数据库格式。

#### 设备定向与 Workflow 准入筛选

任务资源可选字段 `resources.device` 为单个稳定的 Slurm 节点 Feature；
未声明时，任务为普通任务，提交器默认要求保留的 `ci_general` Feature。
声明设备时，要求该设备 Feature。两种情况均与任务原有的
`resources.constraint` 取交集，不改变分区、CPU、GPU 或内存资源请求。
CI 不需要提供节点名称。实际设备 Feature 仍来自本地 inventory，
新节点自动添加 `ci_general`，该名称仅供提交器管理。

Workflow 上下文可选字段 `ci_workflow_context.device_filter` 为 Feature 名称
列表（默认空列表），与任务设备声明独立。提交器在首个任务提交之前，
根据 Slurm 当前 AvailableFeatures 将筛选范围解析为实际节点集合，每个
节点持有申请筛选的 workflow ID 集合。首个令牌取得时移除该节点
`ci_general`，最后一个令牌释放时恢复。其它硬件 Feature 不变，
所有 workflow 的带匹配设备 Feature 的任务仍可调度；普通 workflow
不取得或释放令牌。筛选不抢占已经分配的任务，由 Slurm 为新任务及 Pending
任务应用当前 Feature。无匹配测试不影响筛选，不生成空任务或补充任务。

取得、释放及对应 Feature 更新由提交器串行管理；成功、失败、取消等
收尾流程在返回结果前释放本 workflow 的令牌。Feature 更新失败计为
基础设施错误，按已取得的令牌清理；失败的恢复操作单独重试，不扫描
其它 workflow。完整 Runner 停机后不恢复旧 workflow，
新提交器启动并开放 socket 前同步普通 Feature；单独的 Slurm 节点
bootstrap 不重置已存在节点的运行时筛选状态。首次升级需在无旧任务的
维护窗口先升级 Runner：旧任务没有普通 Feature 约束，不受新规则约束。

以上是通用设备准入能力，与仓库的 CPU 独占及 benchmark 策略无关。
固定拓扑的 CPU 独占任务可在本地配置无 CPU 上限的分区，并通过既有
`cpus`、`gpus` 和 `partition` 字段申请节点的全部可调度 CPU，
无需额外任务接口或 Slurm 整机独占参数。

#### 单 Job 整节点独占

资源请求可通过 `resources.exclusive: true` 声明整节点、全生命周期独占；仅接受一个 task 的 workflow，仍使用单节点 External Job。CPU/GPU 数量按实际部署拓扑申请，独占任务可用 `memory: "0"` 申请节点全部可调度内存。它不同于仅申请满额 CPU 的普通任务。inventory 分区可选 `priority_tier` 和 `exclusive = "NODE"`，前者提高等待队列的调度优先级，后者要求整节点分配。保持非抢占，正在执行的普通任务不被取消。

Slurm 的未来预约只允许高优先级整节点分区（`priority_tier > 1` 且 `exclusive = "NODE"`）。部署器为该类分区设置 `PriorityJobFactor=1`，其余分区显式设置为 0，通过 `PriorityWeightPartition=10000` 和 `bf_min_prio_reserve=5000` 控制预约资格。普通 CPU/GPU 任务仍根据实际可用资源由 Slurm 调度，但不会因自身排队而建立未来整节点预约；高优先级整节点任务仍可预约以等待完整节点释放。保留已有分区优先级、资源限制、GPU drain、设备准入和非抢占行为，不引入额外调度器或修改 inventory 接口。部署操作见 [Pool 预约策略升级操作](pool-reservation-operations.md)。

独占分配从实际分配开始，持续到任务进程、设备报告和清理全部完成。Executor 等待本机已开始的其他准备或报告完成，再运行独占任务；其间延迟其他 workflow 的准备和报告，独占任务自己的报告优先处理。`done` 只表示命令结束，独占任务继续持有分配。报告成功或失败均须等待 `workflow_cleanup_done`，Controller 确认释放后发送 `exclusive_released`；实际进程或清理未确认结束时不下发其它节点任务。正常任务继续采用既有释放与报告流程。

独占任务下发前写入本地 `<core-root>/persistent/exclusive_owners/<node>.json`（含 workflow/job ID），仅在确认清理及资源释放后删除。若 Submitter 或 Executor 失联、重启导致旧任务状态无法确认，保留标记并拒绝该节点的新任务下发；管理员须停止提交器、核实旧 Slurm allocation 与 Executor systemd scope 均已结束，再删除该节点对应标记并重启提交器。其他节点和普通任务不依赖此标记。

独占任务以 Slurm 实际 StartTime 计算请求时长的命令截止时间，额外申请 2 分钟用于停止进程和清理；若硬截止仍缺少清理确认，提交器终止该节点的控制/传输通道并返回失败，保留节点独占标记。调度优先级只作用于 Slurm，不能改变 GitHub Actions 控制 Job 本身的排队顺序。设备名称、专用分区成员及资源容量由本地部署配置提供；提交器不包含仓库专用 Benchmark 或 Pool 策略。

CI 继续决定测试范围和分片。将现有 `TaskBuilder` 中的测试计划生成逻辑与旧调度器解耦，CI 生成完整任务列表后，由 `submit_slurm.py` 接入提交器的队列。每个任务包含阶段命令、环境变量（含测试列表/分片参数）、选测输入、资源请求。例如：

```json
[
  {
    "task_id": "coverage-0",
    "command": ["bash", ".github/ci_linux.sh", "coverage_shard"],
    "env": {"TESTS": "braincell/a_test.py", "SHARD": "0"},
    "resources": {"cpus": 8, "gpus": 0, "memory": "16G", "minutes": 390}
  },
  {
    "task_id": "coverage-gpu",
    "command": ["bash", ".github/ci_linux.sh", "coverage_gpu"],
    "env": {},
    "resources": {"cpus": 2, "gpus": 1, "memory": "16G", "minutes": 390}
  }
]
```

以上为 `ci_task_list` 的结构示意，实际测试命令和列表由 CI 生成。`skip.json`、CPU 排除列表、GPU 精确选测等输入随任务交付，不从旧 workspace 读取。提交参数还包括 `ci_workflow_context`（workflow 名称和开始时间、仓库名、checkout 路径及原有报告整理阶段的声明）；常驻提交器据此生成统一的 `workflow_id`。

CI 的任务列表通过明确的函数入口提交：

```text
.github/submit_slurm.py
└── send_ci_task_list_to_submitter(ci_task_list, ci_workflow_context)
    │  本机调用 python3 <ci_client.py 路径> submit，stdin 传入整份 JSON
    ▼
ci_client.py（CI 客户端）
└── submit_ci_task_list(ci_task_list, ci_workflow_context)
    │  通过 submitter.sock 向 CI 服务端发 submit 请求，维持 CI 返回通道
    ▼
ci/server.py（控制器常驻进程中的 CIServer）
└── CISubmitter.submit(tasks, context, writer)
    ├── admit_ci_tasks() 校验 CI 分片、checkout 和报告声明
    ├── Scheduler.register_workflow() 创建结果目录，持久化整批分片
    └── Scheduler.enqueue_workflow() 将 Workflow ID 入队，CI 返回 submitted
```

`CISubmitter.submit()` 在校验通过后，把有序的分片和共用 `WorkflowContext` 交给 `scheduler.py` 的 `register_workflow()`。CI 入口确定来源与提交者均为 `ci`。调度核心发放 Workflow ID，保留仓库定义的分片 ID。源码准备队列只负责启动各 Workflow 的快照准备，任务的排队和资源分配由 Slurm 负责。

在 `<core_root>/result/<workflow_id>/scheduler.jsonl` 中，首行 `registered` 记录 Workflow ID、来源、提交者及按输入顺序排列的全部 `task_ids`，落盘成功后才返回 `submitted`。后续 `task_state` 记录分片对应的 Slurm Job ID、状态、已知节点和退出码。`finished` 记录整批结果及尚未投递的分片。CI 最终报告仍使用 `job_index.json`。

首次登记写入失败时整批拒绝。已取得 Job ID 后写入失败时，核心保留该 ID，按 CI 的 Workflow 取消流程处理。待下发的 Job 申请释放，已下发的普通 Job 在 Worker 确认退出后释放。普通分配的释放请求发生临时错误时，核心在后续 Slurm 轮询中核实状态，仍在队列中则重试。

CLI 的 stdin JSON 外层只包含 `ci_task_list` 和 `ci_workflow_context` 两个字段；stdout 持续输出该 workflow 的进度及最终结果，进程退出码返回 CI 成败。

控制机的 `runner/run-instance.sh` 将 `CI_SUBMITTER_PATH` 默认设为 `<core_root>/runner/submitter/ci_client.py`。BrainSpike 用当前 Python 启动这个脚本，可通过 `CI_SUBMITTER_CONFIG` 指定配置。CI 计划中的 `ci_checkout_dir` 是控制机的源码目录，执行节点的解释器由 Executor 按 Workflow 准备。CI 按任务及资源参数校验后逐 Job 投递，提交准入不设任务数量配额。

提交器为本次 workflow 生成统一标识，将完整 checkout 复制到临时目录，成功后发布到 `ci_runner_core/runner/source/<workflow_id>/`，不覆盖已有源码。不同 workflow 独立准备和提交，即使属于同一仓库也不再等待前一个 workflow 结束。每个任务单独调用一次 `sbatch --external --parsable`，不向 Slurm 提交脚本。

提交器查询 Slurm 作业状态。当某个 External Job 进入 RUNNING（表示已分配资源），读取分配节点、CPU 编号、GPU GRES 编号和内存，然后通过 SSH 通道将任务交给该节点执行器。Slurm 决定执行节点和资源，提交器不重新调度。原有覆盖率和测试映射整理阶段在结果回传后执行，不再另外占用 Slurm 作业。

被测仓库的提交入口、退出码和覆盖率助手见[适配指南](ci-consumer-migration.md)。

### CI 与算例的两个专用提交器

使用按角色导出的目录时，CI Runner 直接连接控制器的本机 CI Socket。算例用户的 `workspace/submit.py` 调用 `user/local_server/compute_submitter.py`（沿用旧交付目录名），通过 TLS/TCP 直接连接控制器固定地址和端口（默认 8766），不再需要本地转发进程。用户凭据保存在个人文件中；任务状态由控制器持有，身份和算力授权由独立权限服务管理。

| 提交约定 | CI 提交器 | 算例提交器 |
|---|---|---|
| 调用程序 | `CI_SUBMITTER_PATH` → `ci_client.py` | `COMPUTE_SUBMITTER_PATH` → 用户交付目录中的 `compute_submitter.py` |
| 服务端 | `ci/server.py` 中的 `CIServer.handle_connection()` | `compute/server.py` 中的 `ComputeServer.handle_connection()` |
| 控制机配置及监听 | `submitter.toml`、受信 CI 使用的 `submitter.sock` | `compute_submitter.toml`、独立 TLS/TCP 监听 |
| 服务端验证 | `ci_task_list`、`ci_workflow_context`、分片 ID、checkout 和可选报告。CI 免填解释器路径。 | `task_list`、`workflow_context`、凭据、包描述及结果目录。`workflow_context.environment.python_path` 必须是绝对路径，实际节点检查文件可执行。 |

两个入口由同一个 `controller.py` 进程监听。CI 服务端调用 `CISubmitter.submit()`，算例服务端调用 `ComputeSubmitter.submit()`。两者都由 `Scheduler.register_workflow()` 登记，再由 `Scheduler.enqueue_workflow()` 入队。CI 登记后立即入队。算例先收到 `accepted` 和 Task ID，完整源码包通过大小及 SHA-256 校验后才入队并收到 `source_received`。每个 Workflow 的源码快照就绪后，核心逐 Task 调用 `sbatch --external --parsable`。Slurm 原生队列和 Backfill 决定执行顺序与资源分配。两条入口共用 Slurm 轮询、节点独占状态和 Executor 控制连接；CI 的本机访问权限不能替代普通算例的 Token 认证。

### 用户端 Token 读取需求（待实现）

普通算例客户端应统一使用个人 `~/.netrc` 保存权限服务发放的用户 Token，而不是要求用户另外配置独立的 Token 文件。示例（不包含实际凭据）：

```netrc
machine 127.0.0.1
login user1
password <权限服务发放的Token>
```

- `machine` 与客户端配置的控制器地址匹配，`login` 为用户名，`password` 为个人 Token；实际 `.netrc` 保存在用户本地，文件权限为 `0600`。
- 每次提交、查询、取消、接回终端或其他需要认证的算例客户端操作时，重新读取 `.netrc` 中对应的 Token，并随请求发送至控制器。
- 控制器仍通过本地权限服务接口校验 Token。权限服务比较 Token 的 SHA-256 摘要与权限表，返回实际用户身份和资源权限；不能以客户端填写的用户名替代权限服务认证。
- 当前版本的 Token 传输及权限服务校验已实现，但客户端仍从 `COMPUTE_SUBMITTER_TOKEN_FILE` 指定的独立文件读取凭据，尚未实现 `.netrc` 读取。此次记录不改变现有 CI 提交、权限服务、NFS 和任务协议。

TLS 是独立的跨设备通信安全机制，不属于用户 Token 权限认证。当前实现使用单向 TLS：控制器持有服务端证书及私钥，客户端信任公开 CA 证书，用户无需个人证书。是否调整 TLS 及证书配置方式另行确认。

### 提交一个算例

控制机从 `compute_submitter.toml.example` 创建 `runner/submitter/compute_submitter.toml`。`controller.py` 自动读取与 `submitter.toml` 同目录的算例配置，也可用 `--compute-config <文件>` 指定。填写固定本机 IP `listen_host`、`listen_port`（默认 8766）、TLS 证书和私钥绝对路径 `tls_cert_file`、`tls_key_file`；私钥不分发给客户端。用户从交付目录的 `user/local_server/compute_submitter.toml.example` 创建个人配置，填写 `controller_host`、`controller_port`、`tls_ca_file`（相对配置目录或绝对路径），用 `COMPUTE_SUBMITTER_CONFIG` 指定该文件。客户端验证控制器证书和固定地址，不支持明文 TCP。迁移旧版本时必须手动移除算例侧旧 Socket 路径设置。CI 仍监听权限为 `0600` 的本机 Unix Socket。

每位提交者持有一个令牌文件，保存在上传目录之外。以下命令创建新令牌并输出服务端所需的摘要。

```bash
export COMPUTE_SUBMITTER_TOKEN_FILE="$HOME/.config/compute/token"
python3 - <<'PY'
import hashlib, os, secrets
from pathlib import Path
path = Path(os.environ["COMPUTE_SUBMITTER_TOKEN_FILE"])
path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
token = secrets.token_hex(32)
with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
    print(token, file=f)
print(hashlib.sha256(token.encode()).hexdigest())
PY
```

管理员将摘要存入**独立权限服务**的私有 JSON 权限表（不是控制器配置）。本地联调使用同级 `permission_server` 目录的 `server.py`，按照该目录的说明准备测试权限表并启动服务。控制器默认向 `http://127.0.0.1:8765/compute/permission` 发送 `{"type":"query_compute_permission","token":"..."}`；可用 `permission_server_url`、`permission_server_timeout` 调整地址和超时（秒）。每次提交或控制请求都远程认证，服务不可用时拒绝，不使用本地凭据回退。

从旧版本升级时，先在权限服务中配置用户身份和授权，再从控制器 `compute_submitter.toml` 手动移除旧的 `token_sha256` 项。保留非凭据设置：`default_waiting_limit` 按认证后的用户名生效，`users.<提交者>.waiting_limit` 可覆盖默认值。可选的 `account` 由服务端传给 Slurm。`result_roots` 指定提交者可使用的结果父目录。没有本地用户名配置时使用默认等待上限及默认结果目录，不代表认证失败。部署不会覆盖已有配置。

完成用户侧固定地址及可信证书配置后，在含 `run.py` 的项目目录中执行下面的命令（无需启动本地服务）。将 CLI 路径换成用户侧安装位置，将解释器路径换成计算节点上已备好依赖的可执行文件。

```bash
export COMPUTE_SUBMITTER_PATH=/path/to/user/local_server/compute_submitter.py
python3 "$COMPUTE_SUBMITTER_PATH" submit --output-format jsonl <<'JSON'
{
  "workflow_context": {
    "source": {"root": "."},
    "environment": {"python_path": "/usr/bin/python3"}
  },
  "task_list": [
    {"command": ["python", "run.py"], "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}}
  ]
}
JSON
```

- **源码**　CLI 把 `source.root` 的完整目录打成一份 tar，包括子目录和隐藏文件。提交者负责包内内容。指定 `"include": ["run.py", "data/input.json"]` 可只上传所选相对路径。共享环境和大数据可直接使用节点可见的 NFS 绝对路径，业务输出也可直接写入该共享路径，不需要经 TCP 上传或下载其文件内容。
- **准入**　CLI 先发送任务、包大小和 SHA-256。控制器向权限服务认证个人 Token，校验资源授权及 Slurm 实际规格，跨 Workflow 原子检查用户未完成 Task 总量和独立等待上限。整批登记落盘后返回 `accepted`、`workflow_id`、按输入顺序发放的 `task_ids` 及 `report_dir`，任何一项不符则整批拒绝。Slurm 在获准候选节点内选择资源；设备暂时繁忙不拒绝合规请求。Task 获得资源后释放等待名额，确认任务终止并完成必要资源清理才释放总 Task 名额。CI 不经过普通算例权限和 Task 配额检查。
- **上传与断连**　CLI 收到准入回执后上传包体；完整接收并核对长度和摘要后返回 `source_received` 和 `workflow_id`。包未收全或摘要错误时不发送成功回执。接收或解包失败时，整批 Task 记为失败，归还名额，Slurm Job 数为零。收到 `source_received` 后断开终端不影响执行。
- **执行与结果**　节点检查指定解释器的可执行权限。命令首项为 `python` 或 `python3` 时使用所填路径，其他命令按参数执行，解释器所在目录排在 `PATH` 首位。Worker 在实际启动命令后报告 `RUNNING`，静默程序也会报告。标准输出与标准错误合并到 `<report_dir>/<节点>/<job_id>/console.log`。程序可向 `CI_JOB_RESULT_DIR` 写入产物。CLI 输出状态和最终结果，进程退出码 0 表示整批成功。
- **结果目录**　默认使用 `<core_root>/result/<workflow_id>/`。自选 `workflow_context.result_dir` 时，父目录须已存在且位于授权范围内，最终目录由本次登记独占创建。`job_index.json` 按提交顺序记录各 Task 的状态、退出码及结果位置。登记和状态日志始终位于 `<core_root>/result/<workflow_id>/scheduler.jsonl`。

### 算例的查询、取消与实时终端

沿用提交时的 `COMPUTE_SUBMITTER_CONFIG` 和 `COMPUTE_SUBMITTER_TOKEN_FILE`。从准入回执取 `workflow_id` 和 `task_ids`，例如第二个 Task 的 ID 为 `task-1`。以下命令可从另一个终端独立调用。

```bash
python3 "$COMPUTE_SUBMITTER_PATH" query  "$workflow_id" task-1
python3 "$COMPUTE_SUBMITTER_PATH" query-workflow            # 本人活动 Workflow
python3 "$COMPUTE_SUBMITTER_PATH" query-workflow "$workflow_id"
python3 "$COMPUTE_SUBMITTER_PATH" query-queue "$workflow_id"
python3 "$COMPUTE_SUBMITTER_PATH" user-status
python3 "$COMPUTE_SUBMITTER_PATH" history                   # 本人已结束 Workflow
python3 "$COMPUTE_SUBMITTER_PATH" cancel "$workflow_id" task-1
python3 "$COMPUTE_SUBMITTER_PATH" attach "$workflow_id"
python3 "$COMPUTE_SUBMITTER_PATH" status                    # 管理员
```

查询和取消返回一行 JSON。本人任务查询和接回终端以权限服务返回的 `user` 校验归属；仅 `cancel_task` 允许已认证管理员取消其他人的普通算例。`state` 区分排队、运行、取消、失败、超时和未知，`job_id` 在拿到 Slurm 回执前为空。`waiting` / `submitter_waiting` 表示等待名额，`user_task_count` / `task_remaining` 表示未完成 Task 总量及余量。`queue_position` 为当前全局 PENDING 队列按优先级排列的一基序号，非排队或未知时为空；它不保证执行顺序。`user-status` 仅查询授权节点并汇总本人并行数量、额度及设备使用状况。`history` 可选 Workflow ID，复用保留的调度日志及结果索引。

管理 `status` 通过独立 `query_status_permission` 校验管理员 Token；原 CI Socket 上的 `status` 也需要该认证，CLI 使用同一 `COMPUTE_SUBMITTER_TOKEN_FILE`。普通算例查询不返回他人 Task 详情。有效 Token 但撤销新算例使用权的用户仍可查看本人既有任务。GPU 额度用于单 Task 规格检查及实际占用展示，本阶段未实现 Slurm GPU 并发硬额度。

投递前可直接取消。等待 `sbatch` 回执时记录取消意图，回执丢失时按原提交标识核实。排队中的 Task 只撤销自己的 Job。已经发给节点的 Task 由对应 Worker 停止进程和子进程。节点完成原因及 Slurm 释放都确认后，查询才从 `CANCELLING` 转为终态。若程序先自然退出，保留原退出结果。重复取消返回当前状态。同批其他 Task 继续执行，其中一个取消会使整批结果为未通过。

取消期间如果节点控制连接断开，调度器通过独立连接核对该 Job 的完成回执。回执缺失或标识不符时，查询仍显示 `CANCELLING`。普通非独占算例可在核实完成后回收该节点的日志和产物。这条异常回收路径保留节点上的原件。

`attach` 向每个正在运行的 Task 所在节点取得日志末尾，再把新产生的 stdout 和 stderr 原样写到当前终端。接入边界可以落在同一个 5 秒日志批次中间。接回已结束的 Workflow 时，终端直接按整批结果返回退出码。提交命令的 JSONL 输出保留偏移量和 Base64 编码的原始字节，适合程序读取。

完整日志位于 `<report_dir>/<节点>/<job_id>/console.log`。收尾时以节点原件覆盖流式副本，并按登记顺序汇总到 `<report_dir>/console.log`。投递前取消的 Task 也列入 `job_index.json`，其 `job_id` 和 `result_dir` 为 `null`。

普通算例的结果回收失败由控制器自动重试（`submitter.toml` 的 `report_retry_attempts`、`report_retry_interval`，默认共三次、间隔五秒）。不会重新执行 Task；重试最终失败不改变已确认的执行成功状态。控制器重启后旧活动任务不自动重派，未确认终止和清理的任务仍保守占用额度；已结束 Workflow 可从保留记录查询。

## 3. SSH 通信与任务触发

提交器读取运行时 `submitter.toml` 的 `[executors.<设备名>]`（`ssh_target`、`executor_root`），主动为各已配置设备建立 SSH 长连接，并启动其执行器。例如：

```bash
ssh -T -i ci_runner_core/ssh/node-a/id_ed25519 user@node-a.example.invalid \
    /path/ci_runner/executor/run.sh serve
```

远端执行器直接通过 stdin/stdout 传递逐行 JSON，不主动发起 SSH。启动时返回设备名 `ready`，随后接收任务。CI 转接仍通过提交器本机 Unix socket，不额外开网络服务。源码和报告由提交器另行发起 SSH 传输 tar 数据，不混入 JSON 控制流。

提交器向执行器发送一条任务消息即可触发执行：

```json
{
  "type": "task",
  "workflow_id": "20261127-164000-braincell-Main-CI-0123456789abcdef0123456789abcdef",
  "repository": "braincell",
  "task_id": "coverage-gpu",
  "job_id": 123,
  "command": ["bash", ".github/ci_linux.sh", "coverage_gpu"],
  "env": {},
  "task_inputs": {"temp/gpu-selected.json": ["braincell/b_test.py"]},
  "allocation": {
    "cpu_ids": [0, 1],
    "gpu_ids": [1],
    "memory": 16384
  }
}
```

执行器在其 SSH 输入流读取到消息后，开始准备和执行任务。CPU、GPU 编号是 Slurm 返回的实际分配编号，由节点本地表转换成对应的真实资源；实际分配的内存以 MiB 整数表示。`task_inputs` 是以 Job 结果目录为根的相对路径与 JSON 内容，避免跨设备本地路径依赖。

控制通道的消息：

| 消息 | 方向 | 内容 |
|---|---|---|
| `ready` | 执行器 → 提交器 | 执行器已启动，确认设备名 |
| `task` | 提交器 → 执行器 | 任务内容和实际资源分配 |
| `source_request` | 执行器 → 提交器 | 已收到任务，请求对应 workflow/仓库源码 |
| `source_ready` | 提交器 → 执行器 | 源码发送完成（含错误状态） |
| `progress` | 执行器 → 提交器 | 本次 CI 各任务的 pytest 进度 |
| `done` | 执行器 → 提交器 | 任务 ID 和退出结果 |
| `finish` | 提交器 → 执行器 | 本次 CI 测试结束，开始整理报告 |
| `report_ready` | 执行器 → 提交器 | 本机 workflow 报告已整理，请获取；本地整理失败时携带 `error` |
| `report_received` | 提交器 → 执行器 | 提交器已保存报告（含错误状态） |
| `cancel` | 提交器 → 执行器 | 按 `workflow_id` 停止该 Workflow 在本节点上尚未结束的 Job，逐 Job 回报退出结果 |

执行器远端 `run.sh receive-source <库名> <workflow_id>` 从 stdin 接收源码 tar，`run.sh send-report <workflow_id>` 将本机报告 tar 写到 stdout。这两个独立 SSH 命令也由提交器发起。提交器成功保存报告后发送确认，执行器据此清理该 workflow 的资源。源码传输接口需要提交器与所有执行器同步升级，不与旧的单参数版本混用。

### 普通 External Job 的释放与 Workflow 取消

每个 Task 单独取得 Slurm 分配，实际命令由计算节点的 Worker 启动。引入 V3 External 架构的提交 `67de434` 已将一个未结束 Job 意外失去分配的情况接到整批 CI 取消。对照《CI Runner V3.1 现有架构与流程》第 1.2 节，控制节点的共用调度核心负责检测 Job 状态，CI 提交器决定整批取消，核心负责执行。

| 图中的入口 | Submitter 的处理 | 同一 Workflow 中其他 Job 的结果 |
|---|---|---|
| Slurm → Slurm 客户端与任务下发 → Workflow / SlurmJob 管理 | `poll_slurm_allocations()` 成功查询 `squeue` 后，再次检查 Job 是否仍待执行结果。此时状态在 `PENDING`、`CONFIGURING`、`RUNNING` 以外（包括 `CANCELLED`、`TIMEOUT` 或查不到该 Job）就将该 Job 记为 `INFRA_ERROR`，由 CI 的 `infrastructure_failure()` 调用 `Scheduler.cancel_workflow()`。 | 停止该 Workflow 所有其余未结束的 Job。 |
| B. CLI → Unix Socket → C. CI 服务端 | 提交连接在 Workflow 结束前收到 `cancel` 或 EOF，`CIServer.handle_connection()` 直接调用同一个整批取消函数。 | 本次 CI 提交的所有未结束 Job 一并停止。 |
| Worker → Executor → 控制连接 → Workflow / SlurmJob 管理 | 收到某个 Job 的 `done` 时，`record_executor_job_done()` 先保存退出码，再用 `scancel` 释放该 Job 的分配。已收到退出码的普通 Job 只在释放失败时继续核实分配。 | 其他 Job 继续。命令以非零退出码正常回报时，失败计入最终 CI 结果。 |

`Scheduler.cancel_workflow()` 设置 `workflow.cancelled` 并停止后续投递。已经投递但尚未下发的 Job 逐个释放分配。对于已经下发的 Job，提交器通过长期 SSH 向每个相关节点发一条 `{"type":"cancel","workflow_id":"…"}`。节点的 `stop_cancelled_workflow_jobs()` 遍历该 Workflow 的未结束 Job，阻止待启动的任务，向运行中的 Worker 发终止信号。Worker 停止自己的命令并回报 `done`，提交器随后释放仍持有的普通分配，再按 Workflow 回收报告。同一节点上属于其他 Workflow 的 Job 继续运行。

## 4. 部署后的文件结构

不再使用 `workspace.py`，不预先创建共享或计算节点工作区。

下方以每台设备可写的部署根目录名表示路径。`ci_runner_core` 仅部署在提交器设备；每台计算设备有自己的 `ci_runner`。控制设备若同时承担执行器角色，则同时有这两个目录。

### 执行器：ci_runner

```text
ci_runner/
├── source/                      # 部署源码，不是测试仓库
├── executor/                    # 部署后的执行器程序及本机设置表
├── pip.lock                     # 控制端报告依赖安装锁
└── ci_task/
    ├── source/
    │   ├── .locks/<workflow_id>.lock  # 源码发布锁
    │   └── <workflow_id>/             # 当前 workflow 的完整 checkout
    ├── envs/<workflow_id>/           # 按 workflow 划分，按需创建
    │   ├── .venv/
    │   ├── .venv-ready
    │   └── pip.lock
    ├── 123/                     # Slurm Job ID 123 的独立结果
    ├── 124/                     # Slurm Job ID 124 的独立结果
    └── result/
        └── 20261127-164000-braincell-Main-CI-0123456789abcdef0123456789abcdef/
                                 # 本设备归属于该 workflow 的完整整理结果
```

所有 Job 使用 `ci_task/source/<workflow_id>/` 中所属 workflow 的源码及 `ci_task/envs/<workflow_id>/.venv/`。各 Job 运行时及最终的独立结果写入 `ci_task/<job_id>/`；执行器父进程按 workflow 汇总写入 `ci_task/result/<workflow_id>/`。

执行器收到任务后才建立所需本地目录。如果该 workflow 的仓库源码尚未就绪，通过控制通道发送 `source_request`；提交器打包该 workflow 的快照，并主动 SSH 到 `receive-source` 入口。接收方在 workflow 级传输锁下完整解包到临时目录后发布 `ci_task/source/<workflow_id>/`，拒绝覆盖已有目录。收到成功的 `source_ready` 后记录该 workflow 的源码就绪状态；后续分片共享此目录，就绪的源码缺失时报告错误而不重新替换。

执行器使用 `workflow_id` 作为环境标识，`repository_name` 仍用于校验仓库归属。同一节点首次收到某个 workflow 的测试任务时，使用本机 `base_python_path` 执行 `python -m venv ci_task/envs/<workflow_id>/.venv`，同时创建该 workflow 的 `pip.lock`。venv 创建成功后在其同级记录 `.venv-ready`，并记录内存中的就绪状态；初始化失败的未就绪环境不交给 worker，后续任务可重新创建。已就绪的环境若缺少可执行的解释器、`pyvenv.cfg`、安装锁或就绪标记则报告基础设施错误，不在可能还有 Job 使用时重建。同一 workflow 在该节点的不同 Job、分片及 CPU/GPU 任务复用其环境；不同 workflow 即使属于同一仓库也使用独立环境和安装锁。

依赖准备及更新仍由仓库的测试入口负责，执行器只选择、创建和复用 venv。`.venv-ready` 仅表示虚拟环境已创建，不表示仓库依赖已安装；共享同一依赖集的仓库可在 `CI_PIP_LOCK` 内一次安装并原子记录自己的依赖就绪状态。各 workflow 独立运行，实际资源并发由 Slurm 控制，不预先分配每个 Job 的 venv。

### 提交器：ci_runner_core

```text
ci_runner_core/
├── source/                      # 部署源码
├── ssh/                         # 集中保存执行器 SSH 密钥对，不随任务清理
│   ├── node-a/id_ed25519{,.pub}
│   ├── node-b/id_ed25519{,.pub}
│   ├── node-c/id_ed25519{,.pub}
│   └── node-d/                  # 空目录，等待密钥
├── slurm/                       # 部署后的用户态 Slurm
├── runner/
│   ├── submitter/               # 部署后的提交器程序及配置
│   └── source/<workflow_id>/    # 准备通过 SSH 发给执行器的完整 checkout
├── gitrunner/                   # GitHub Actions Runner 实例
└── result/
    └── 20261127-164000-braincell-Main-CI-0123456789abcdef0123456789abcdef/
        ├── scheduler.jsonl      # 调度登记和状态记录
        ├── node-a/              # 该设备回传的完整报告
        ├── node-b/
        ├── node-c/
        └── node-d/
```

两个 `source/` 含义不同：根目录的 `source/` 存放部署源码，`runner/source/` 存放 CI 待分发的测试源码。

`ssh/` 与任务和部署源码分离，目录权限为 0700。部署时为每台设备准备独立密钥对，私钥仅保存在提交器 `ci_runner_core/ssh/<设备名>/id_ed25519`（0600），将对应公钥加入该远端执行用户的 `~/.ssh/authorized_keys`。控制、源码和报告 SSH 操作共用该设备身份。执行器不持有私钥，源代码目录不保存实际密钥；部署不自动生成、授权或分发密钥。

统一的 `workflow_id` 采用 `YYYYMMDD-HHMMSS-库名-workflow名-UUID`，时间取 workflow 开始提交的时间，最后一段为提交器生成的随机 UUID（32 位十六进制）。提交器以独占创建结果目录的方式保留该 ID，已有 ID 或结果目录不复用；同一秒提交的两个 workflow 也获得不同的 ID。执行器整理结果和提交器保存结果均使用该标识，不要求客户端提供新字段。旧格式结果目录仍按原有时间前缀清理。

GitHub Actions 公开日志不得直接暴露控制 Runner 的安装路径、实际 workspace、作业临时目录、控制 Python 安装位置等内部绝对路径。控制 Runner 在每个 Job 的普通步骤之前运行一个仅用于日志路径掩码的 job-start hook；它通过 GitHub Actions 的 `add-mask` 注册本次 Job 和本机部署的已知路径（包括解析后的路径），不改变工作目录、命令、JSON 协议、报告文件或退出码。Hook 自身也从不含部署根/机器名称的中性运行时路径启动，避免官方 Runner 在执行 hook 前打印其真实安装路径。旧的计划/执行 hook 不复用、不恢复；本地私有诊断日志和 Job 原始报告仍保留原始数据。官方 Runner 在 hook 之前已输出的 setup 元数据、以及不属于已知路径的任意文本，不由该掩码保证脱敏。

### 目录清理

- 执行器：确认单个 workflow 的所有 Job 退出、报告整理并回传成功后，只清理该 ID 的源码、源码发布锁、venv、安装锁、本地报告及相关状态；其他 workflow 不必等待。报告整理或回传失败时保留该 workflow 的本地数据；清理错误不终止其他任务。已结束的 ID 不接受新任务。不清空 `ci_task/` 根目录、不删除部署源码、`executor/` 或根目录的控制端 `pip.lock`。
- 提交器：workflow 结束后只清理其对应的待分发源码；仍有未完成传输时保留源码。部署源码 `source/` 不清理。升级前确认现有任务和报告均已结束，按实际状态归档或处理旧设备级、仓库级任务目录，不自动迁移或删除遗留诊断数据。
- 提交器的 `result/<workflow_id>/` 保留 10 天。
- `persistent/test_maps/` 独立于单次运行结果，不参与上述自动清理。
- 保存 SSH 密钥的 `ssh/` 与部署代码均不参与任务清理。

## 5. 子进程及 pip

收到任务后，执行器父进程启动独立的 `job_worker.py` Python 子进程，每个 Slurm Job 对应一个子进程。子进程使用 `ci_task/envs/<workflow_id>/.venv/` 和 `ci_task/source/<workflow_id>/`，按照任务给定的测试列表和参数运行。每台设备可以同时运行多个由 Slurm 分配的任务。`job_worker.py` 将对应 workflow 共享 venv 的 `bin/` 放到 PATH 前面，设置 `VIRTUAL_ENV`、指向该 workflow `pip.lock` 的 `CI_PIP_LOCK`、`CI_VENV_SCOPE=workflow`，以及每个 Job 独立的 `RUNNER_TEMP`、`CI_RESULTS_DIR`、`CI_TASK_TMP` 和 `COVERAGE_FILE`，再调用仓库统一入口 `.github/ci_linux.sh <stage>`。环境作用域由执行器声明，worker 的设置覆盖任务环境；旧执行器未声明作用域时为 `repository`，需要 workflow 隔离的仓库应拒绝使用该环境，以避免滚动升级期间误用仓库级 venv。

执行器不识别 BrainCell 的具体测试类型。各仓库根据自己的 CI 配置和依赖声明决定各阶段需要安装什么；普通安装使用该 workflow 共享环境的 Python，并通过执行器提供的 workflow 级锁运行 pip：

```python
with open(pip_lock, "a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    subprocess.run([venv_python, "-m", "pip", "install", *requirements], check=True)
```

退出锁之后，子进程正常运行 pytest。锁只包围 pip 安装行为：同一设备、同一 workflow 的子进程共用 `ci_task/envs/<workflow_id>/pip.lock`，其 pip 操作串行，不同 workflow 的安装和测试可以并行。其他 pytest 子进程继续运行；同一 workflow 各阶段仍须使用彼此兼容的依赖。控制端报告流程使用根目录的 `pip.lock`，与计算任务的 workflow 级锁独立。

每项任务将自己的 pytest 事件、JUnit、覆盖率、footprints 等结果写入 `ci_task/<job_id>/`，执行器不为普通任务创建私有源码副本或虚拟环境。现有 checks 中的 wheel-only 纯净安装验证属于测试自身的临时隔离环境：仍只安装构建出的 wheel，验证 BrainPy 未安装、未导入；不能因为普通任务共用 venv 而取消该测试。其安装行为也使用对应仓库的 pip 锁。

## 6. 节点本地资源设置

每个执行器有一份本地设置表，包含本机工作根目录、Python 路径、Slurm CPU/GPU 编号与实际设备的映射，以及本节点的 CPU/GPU 分组。所有 SSH 地址和远程部署根目录统一保存在提交器配置中。

- CPU 编号：将 Slurm 抽象 CPU 编号映射到操作系统逻辑 CPU 编号，子进程使用 CPU affinity（如 taskset）绑定。
- 内存：按 Slurm 返回的内存额度启动子进程，可用用户级 `systemd-run --user --scope -p MemoryMax=...` 约束该任务。
- GPU：根据实际 GRES 编号及本地 GPU 映射设置 `CUDA_VISIBLE_DEVICES`。

设备的 NUMA、NVLink 分组和 CPU/GPU 编号对应关系由本地 `config/nodes/<node>.toml` 描述。Slurm 的 CPU/GPU 资源声明、分区及限制由 `config/inventory.toml` 定义。通用模板见 `templates/`，不在源码中存放真实节点资源表。

固定 CPU 范围和 GPU 同组信息须与提交器的 Slurm 资源声明一致，避免执行器另选未分配的资源。硬件表与业务测试列表分离，执行器不负责决定哪个测试应该申请哪些资源。

PCI/CUDA GPU 序号不一定等于 Linux 字符设备 minor 顺序；必须按实际设备核对并填入映射。GPU 节点的 External Slurm 配置通过动态创建节点及明确的 GRES File 记录提供设备级 `IDX`，提交器不会在缺少实际分配编号时自行猜测 GPU。

## 7. 运行期间的汇报和最终报告

```text
pytest 子进程 ── 每 5 秒 ──> 执行器父进程
                                     │
                              每 5 秒经 SSH
                                     ↓
                                  提交器
                                     ↓
                                  CI Runner
```

`job_worker.py` 子进程通过自身 stdout 管道以逐行 JSON 向父进程汇报 pytest 运行事件和结果，实际测试命令的 stdout/stderr 写入 Job 日志文件，不混入控制消息。父进程每 5 秒将各任务进度汇总后经原有 SSH 连接发送给提交器；提交器转发给 CI Runner。

GitHub 展示由 Runner 的 `ci_runner_v3/ci_client/ci_slurm_output.py` 统一渲染。准备和任务资源申请使用可折叠分组，排队、资源分配、开始、失败与结束即时输出。每个任务的普通进度最多每 30 秒显示一次，60 秒无变化输出心跳。提交器保留面向仓库的逐行 JSON 协议，包含节点、资源、任务状态、实际退出码和耗时。内部源码传输接口须与执行器版本匹配。

执行器每 5 秒传回每个 Task 新增的 console 字节，Worker 退出时先送出尾部，再发送 `done`。Actions 的 `SlurmOutput` 实时打印完整行，按 Job 记录已显示的字节数。报告回传后，从该位置打印剩余内容，包括末尾没有换行的输出。失败测试通过 Actions 错误注释定位，`GITHUB_STEP_SUMMARY` 显示逐任务结果、失败明细及报告状态。

CI 使用通用报告声明时，Worker 只为声明 `reports.pytest_events` 的 Task 启用 pytest 统计，并读取所填的相对路径。旧 CI 提交沿用原事件文件。执行器与报告端共用 `ci_pytest_progress.py` 的事件聚合逻辑。普通算例只执行提交命令并回传 console。JUnit、Coverage 与 test-map 按 CI 报告配置处理。

每个子进程结束后将完整测试结果写到自身固定结果目录，并向父进程报告退出状态；执行器将该任务的结束状态通知提交器，提交器释放对应的 Slurm 资源分配。

提交器在本次 CI 的全部测试任务结束后，向参与该次 CI 的执行器发送结束消息。各执行器父进程调用本地报告整理程序，将属于该 workflow 的所有 Job 结果整理到 `ci_task/result/<workflow_id>/`，发送 `report_ready` 通知。提交器主动 SSH 获取报告并保存到 `ci_runner_core/result/<workflow_id>/<设备名>/`，成功后发送 `report_received`。若本机整理失败，`report_ready` 携带错误，提交器记录该 workflow 报告失败并返回错误确认，不获取不完整的报告。

设备级报告不替代整个 workflow 的覆盖率报告。提交器收齐各设备的报告后，按 CI 提供的整理阶段声明，在本机调用仓库原有的 `coverage_report`、`test_map` 等整理命令，使用已有 checkout 和 CI Runner 控制环境，不再创建 External Job。为兼容在共享控制环境中安装报告依赖的客户端，提交器以独立的异步锁串行执行每个 workflow 的完整报告命令序列；等待该锁不阻塞 Slurm 调度、源码传输、任务执行或报告回传。保留 CPU/GPU 分片的全量合并、JUnit/footprints 校验、全量/增量覆盖率判定以及 PR 的 diff-cover 门槛；合并时以仓库相对路径统一不同设备的源码路径。保持原有的报告生成条件；V3 的历史映射迁入独立的控制器存储。仓库负责定义这些命令及其所需的报告、成功条件和依赖，提交器只负责汇集数据、执行命令和返回结果。最终整理产物存放在同一个 `result/<workflow_id>/` 下。

### V3 跨运行 test map 存储

控制器本地文件结构如下（与单次报告分离）：

```text
ci_runner_core/
├── persistent/test_maps/
│   └── <owner>/<repo>/<branch>/<完整 commit SHA>.json
├── runner/submitter/
│   ├── ci_client.py
│   ├── controller.py
│   ├── ci/
│   ├── compute/
│   ├── scheduler.py
│   └── test_map_store.py
└── result/<workflow_id>/
    ├── scheduler.jsonl             # 整批登记、Job 关联及状态
    ├── selection.json              # 可选：提交时保存的选测声明
    ├── job_index.json
    ├── summary.json
    ├── test_map.json              # 全量 CI 的校验后产物
    └── junit/ ...
```

仓库仍负责生成、校验和解释自己的依赖映射。V3 只按照仓库、分支及提交保存原始 JSON（需含 `version` 和 `sha`），通过原子替换发布完整文件。映射不参与 result 的 10 天清理。同一提交重新完成全量记录时可原子更新；不会以普通 PR 的部分测试结果覆盖全量映射。仓库可在 `ci_workflow_context.selection` 中提供本次 base/head/map SHA、测试列表、跳过的 node ID、选测原因及分片，V3 的 submit CLI 在收到 `submitted` 确认时保存到本次 `selection.json`。

控制器提供以下接口；原有 GitHub Runner 启动环境中的 `CI_RUNNER_CORE_ROOT` 即可定位存储：

```bash
store="$CI_RUNNER_CORE_ROOT/runner/submitter/test_map_store.py"
# 仅全量 main run 产出通过校验的映射时发布；也可用于导入已验证的历史映射
python3 "$store" publish --repository "$GITHUB_REPOSITORY" --branch main \
    --sha "$GITHUB_SHA" --source "$report_dir/test_map.json"
# PR：选择最近发布且与当前 checkout Git 历史、格式版本兼容的映射
python3 "$store" fetch --repository "$GITHUB_REPOSITORY" --branch main \
    --checkout "$GITHUB_WORKSPACE" --version 3 --destination "$RUNNER_TEMP/test-map/test_map.json"
```

版本值由仓库选择；当前 BrainCell map 使用版本 3。找不到适用映射时不输出 map，仓库按既有规则跑全量。损坏或不兼容的记录不会被使用。存储路径不可用的错误由调用方处理，不能假装成功完成增量选测。V3 不再将自身生成的 map 上传旧私有 artifact 后端。独立 GitHub-hosted 路径仍使用该路径自身的 artifacts，不访问控制器磁盘。

部署已运行的控制器时，可使用 `deployment/deploy.py core --root <core_root> --map-store-only`，或在已安装目录使用 `source/deploy.py --root <core_root> --map-store-only` 更新控制器程序、客户端和测试映射工具。正在运行的控制器在下次启动时加载新版本。


提交器把测试退出状态与整理阶段结果返回 CI Runner，后者保持原有 CI 成功/失败判定和 `ci-ok`。目录按第 4 节的规则清理。

## 8. 提交器与执行器的程序结构

CI 客户端与算力客户端各有独立源码目录。控制机的两个服务端及共享调度核心位于 `submitter/`，节点执行器单独部署。

```text
ci-runners/
├── ci_runner_v3/
│   ├── ci_client/
│   │   ├── ci_client.py
│   │   ├── ci_slurm_output.py
│   │   └── test_map_store.py
│   ├── compute_client/
│   │   └── compute_client.py
│   ├── protocol/submission_protocol.py
│   ├── persistent_logs/allocation_ledger.py
│   ├── submitter/
│   │   ├── controller.py
│   │   ├── ci/                    # server.py、admission.py、submitter.py、report.py
│   │   ├── compute/               # 同名四个模块，处理普通算例
│   │   ├── scheduler.py
│   │   ├── permission_client.py
│   │   └── test/
│   │       ├── *_test.py
│   │       └── permission_test_support.py
│   └── executor/
│       ├── executor.py
│       ├── job_worker.py
│       ├── ci_pytest_progress.py
│       └── test/
│           └── executor_test.py
├── SLURM/              # 用户态 External Slurm 实现
├── runner/             # 控制设备的 GitHub Runner 管理
├── deployment/         # 唯一部署入口，按需生成运行目录
├── templates/          # 通用配置示例
├── docs/
├── config/             # 本地实际配置，Git 忽略
└── vendor/             # 本地上游分发物，Git 忽略
```

部署后的目录仍按第 4 节组织。`deployment/deploy.py` 根据对应角色临时组装安装内容；仓库不再保存独立 `deploy/` 副本。消费者仓库的 `.github/` CI 转接与选测逻辑由各消费者维护。

### CI 提交器和共用调度核心

`controller.py` 创建一个 `Scheduler` 实例供两个服务端使用。`CISubmission` 持有本次 CI 提交的返回连接和报告配置，共用核心持有 Workflow、Slurm Job 和 Executor 控制连接。

| CLI 命令 | 职责 |
|---|---|
| `controller.py --config <文件>` | 监听 CI 本机 Socket，配置算例时同时监听独立 TLS/TCP 入口，在同一进程运行调度循环 |
| `ci_client.py submit` | 提交完整 CI 任务列表，返回进度及最终结果 |
| `ci_client.py status` | 使用管理员 Token 从 CI 服务端读取 Slurm 集群资源及 Workflow 归属快照 |

#### 提交、执行与结果回收的调用关系

```text
controller.py
├── CIServer.handle_connection()
│   ├── CISubmitter.submit() → register_workflow() → enqueue_workflow() → submitted
│   └── CI 取消或连接关闭 → Scheduler.cancel_workflow(workflow)
├── ComputeServer.handle_connection()
│   ├── ComputeSubmitter.submit() → register_workflow() → accepted
│   └── ComputeSubmission.receive_source() → 校验完整包 → enqueue_workflow() → source_received
└── Scheduler.run()
    ├── submit_queued_workflows() → prepare_and_submit_workflow()
    │   ├── CISubmission.prepare_source() → prepare_ci_checkout()   # CI 源码准备
    │   └── Slurm.submit_slurm_external_job()          # 每个 Task 一次
    ├── poll_slurm_allocations()
    │   └── read_slurm_job_allocation() → send_job_to_executor()
    └── start_executor_channels() → connect_executor_channel()
        └── accept_executor_channel() → handle_executor_message()
            ├── source_request → send_repository_source()
            ├── progress → forward_executor_progress() → workflow.adapter.send_event()
            ├── done → record_executor_job_done() → request_workflow_reports()
            └── report_ready → receive_executor_report() → register_executor_report()
                └── finalize_workflow() → workflow.adapter.finalize_reports() → workflow.adapter.send_event(result)
```

源码和节点报告由核心通过单独的 SSH 传输。CI 提交器向 `job_index.json` 写入分片结果，根据计划选择通用报告或原有报告命令。Worker 回报的退出码决定分片结果，单个测试失败后同批其余分片继续执行。活动 Job 意外离开 Slurm 队列时，CI 提交器按所属 Workflow 取消。

#### 常驻进程状态

```text
ControllerConfig
├── ci_socket_path                        # CI 本地通信地址
├── slurm_bin_dir                          # Slurm 命令目录
├── slurm_conf_path                        # 现有 External Slurm 配置文件
├── repository_source_root                # ci_runner_core/runner/source/
├── workflow_result_root                  # ci_runner_core/result/
└── executors[executor_name]                # ssh_target、executor_root；私钥路径由 SSH 根目录与设备名推导

CISubmitter
└── reports.command_lock                  # 同一控制器的 CI 报告命令串行执行

CISubmission（每个 CI Workflow 的 adapter）
├── plan                                  # CI checkout、分片及报告声明
└── writer                                # 该 Workflow 的客户端返回通道

Scheduler
├── pending_workflow_queue                # 等待准备源码的 Workflow ID
├── workflows_by_id[workflow_id]
│   ├── source / submitter / context       # 入口授予的身份及共用配置
│   ├── tasks                             # 保持输入次序和原分片 ID
│   ├── repository_source_dir / workflow_result_dir
│   ├── slurm_job_ids
│   ├── participating_executor_names / received_report_executor_names
│   ├── source_transfers_in_flight
│   └── workflow_phase                    # REGISTERED 或 UPLOADING → QUEUED → EXECUTING → COLLECTING_REPORTS → FINISHED
├── slurm_jobs_by_id[slurm_job_id]
│   ├── workflow_id / task                 # Task 含 task_id、command、env、task_inputs、resources
│   ├── slurm_allocation                   # 实际节点、CPU、GPU 和内存
│   ├── dispatched_to_executor
│   └── execution_exit_code
├── exclusive_node_owners / device_filter_tokens
└── executor_channels_by_name[executor_name]   # 每节点一条长连接用于 JSON 控制消息
```

`task_id` 是 CI 定义的测试任务名，`slurm_job_id` 是 Slurm 分配的 Job ID，`workflow_id` 是整次 CI 的标识，不能交叉使用。`task.resources` 与 `slurm_allocation` 分别表示请求值与实际分配；Slurm 的 RUNNING 仅表示分配成功，测试结束由 `execution_exit_code` 判定。

代码按人阅读的顺序摆放：先入口与常驻流程，再 CI 接入、Slurm 提交/分配、执行器消息、源码与报告处理，最后 CLI 转接。每个函数只承担一个明确的业务动作，函数名采用“动词 + 功能域”，不引入独立的通用调度框架。取消流程沿用原有 CI 取消行为，已下发的测试应先停止，再释放其分配；不将释放 Slurm 资源等同于进程停止。

### 执行器：executor.py

每台设备由提交器主动 SSH 到 `executor/run.sh serve` 启动一个父进程。执行器不持有私钥，也不调用 SSH 客户端。独立文件传输入口由提交器另行发起 SSH 调用：`receive-source` 接收 tar，`send-report` 输出 tar。

#### 执行器函数表与调用树

```text
main()
├── load_executor_config()
├── receive_repository_source()               # receive-source：stdin tar → workflow 源码
├── send_device_workflow_report()             # send-report：本机报告 → stdout tar
└── run_executor()                           # serve：控制通道中的父进程
    ├── open_controller_channel()             # 读取当前 stdin/stdout，不建立 SSH
    ├── send_to_submitter()                   # ready
    ├── receive_submitter_messages()
    │   ├── accept_assigned_job()
    │   ├── stop_cancelled_workflow_jobs()
    │   ├── queue_workflow_report()          # finish，不再接受该 workflow 的新 Job
    │   └── 登记 source_ready / report_received
    ├── prepare_queued_jobs()
    │   ├── create_job_result_dir()
    │   ├── workflow_environment()           # 按 workflow_id 取得环境及安装锁路径
    │   ├── ensure_local_repository_source() # 发送 source_request，等待 source_ready
    │   ├── ensure_shared_venv()
    │   ├── resolve_local_job_resources()
    │   │   ├── map_slurm_cpu_ids()
    │   │   └── map_slurm_gpu_ids()
    │   ├── build_job_spec()
    │   └── launch_job_worker()
    │       └── send_job_spec_to_worker()
    ├── receive_job_worker_messages()
    │   ├── record_job_progress()
    │   └── record_job_completion()
    │       ├── flush_console()             # 先补传尾部
    │       └── send_to_submitter()         # done，算例附带停止原因
    ├── report_executor_progress()           # 每 5 秒汇报
    └── finish_queued_workflows()
        └── finish_device_workflow()
            ├── collect_device_workflow_report()
            ├── send_to_submitter()            # report_ready，等待 report_received
            └── clear_workflow_resources()
```

各 workflow 的共享源码和 venv 由父进程串行准备，真实测试由 worker 并行运行。报告整理流程等待提交器确认，不阻塞其他 workflow 的进度接收；单个 workflow 收到成功确认后独立清理自己的数据，整理或回传失败时保留数据。控制通道 EOF 后停止父进程和其测试子进程，不另行发起连接。

#### Job 子进程：job_worker.py

```text
job_worker.py
└── main()
    ├── read_job_spec_from_parent()               # stdin 读取该 Job 的完整 JSON
    └── run_job_worker()                          # 只执行这一个 Job
        ├── write_job_test_inputs()               # 选测输入写入独立 Job 目录
        ├── build_job_environment()               # workflow 共享 venv、pip.lock、结果路径、GPU
        ├── build_resource_limited_command()      # CPU affinity、用户态内存限制
        ├── start_job_test_process()              # 执行仓库给定的 ci_linux.sh 命令
        ├── monitor_job_test_process()            # 测试执行期间持续监控
        │   ├── read_job_pytest_events()          # 每 5 秒读取新增 pytest 事件
        │   └── send_job_progress_to_parent()     # stdout JSON progress
        └── send_job_done_to_parent()            # stdout JSON done，包含实际退出码
```

父进程独占执行器状态。`launch_job_worker()` 使用本机基础 Python 启动独立程序 `job_worker.py`（无需为 worker 创建额外 venv），通过 stdin 传入 `job_spec`，之后读取子进程 stdout 的逐行 JSON。Job 子进程只接收自己的命令、路径和本机实际资源，通过 stdout 返回 `progress` 和 `done`，不直接连接提交器。实际测试进程由 worker 启动，工作目录为对应 workflow 的源码，stdout/stderr 写入独立 Job 日志；运行环境使用该 workflow 的共享 venv，`ci_linux.sh` 使用 `CI_PIP_LOCK` 完成该 workflow 内 pip 串行安装。worker 不参与源码拉取、虚拟环境选择或创建、整个 workflow 的管理。

`job_spec` 包含 `slurm_job_id`、`workflow_id`、`repository_source_dir`、`job_result_dir`、`shared_venv_python`、`pip_lock_path`、`venv_scope`、`task_command`、`task_environment`、`task_inputs`、`local_job_resources`。`repository_source_dir`、`shared_venv_python` 和 `pip_lock_path` 由父进程按当前 Job 的 workflow 选择；新版父进程声明 `venv_scope=workflow`，兼容旧字段集合时 worker 不声明 workflow 隔离。父进程与子进程无需共享内存或 `multiprocessing.Queue`。

关键业务函数接口（下表只列业务参数，公共配置及父进程状态在各自作用域传递）：

| 函数 | 业务参数 | 输出或状态变化 |
|---|---|---|
| `accept_assigned_job` | `assigned_job`（提交器的 task 消息） | 登记 `slurm_job_id` 与 workflow，任务入队 |
| `create_job_result_dir` | `slurm_job_id` | `job_result_dir` |
| `ensure_local_repository_source` | `job` | 本机 `repository_source_dir` |
| `workflow_environment` | `workflow_id` | 对应 workflow 的 `WorkflowEnvironmentPaths` |
| `ensure_shared_venv` | `base_python_path`, `WorkflowEnvironmentPaths`, `already_ready` | 创建或复用 workflow venv 及安装锁，返回 `venv_python` |
| `resolve_local_job_resources` | `slurm_allocation` | `local_job_resources`（OS CPU、CUDA 设备、内存限制） |
| `build_job_spec` | `assigned_job`, `repository_source_dir`, `job_result_dir`, `local_job_resources`, `WorkflowEnvironmentPaths` | 单个 worker 的完整 JSON 输入 `job_spec` |
| `launch_job_worker` | `job_spec` | 启动 `job_worker.py`，得到 `job_worker_process` 及消息管道 |
| `send_job_spec_to_worker` | `job_worker_process`, `job_spec` | 通过 stdin 将该 Job 的 JSON 发送给独立 worker |
| `read_job_spec_from_parent`（worker） | stdin | `job_spec` |
| `build_job_environment` | `task_environment`, `job_result_dir`, `local_job_resources`, `shared_venv_python`, `pip_lock_path`, `venv_scope` | `job_environment`（包含 workflow 共享 venv、pip 锁、环境作用域及各结果路径） |
| `read_job_pytest_events` | `pytest_event_file`, `pytest_event_read_offset` | 新增测试事件及读取位置 |
| `record_job_completion` | `slurm_job_id`, `execution_exit_code` | 记录真实结果、通知提交器 |
| `collect_device_workflow_report` | `workflow_id` | `device_workflow_result_dir` |
| `send_device_workflow_report` | `workflow_id`, stdout | 将本机报告 tar 输出到提交器主动发起的 SSH 连接 |
| `clear_workflow_resources` | `workflow_id`, `workflow` | 报告成功确认后只清理该 workflow 的目录和锁 |

#### 执行器变量表

本机设置、目录路径、父进程状态和子进程状态各自命名，不将 Slurm 请求值、实际分配、本机资源和测试退出状态混在同一字段中。

```text
executor_config
├── executor_name                       # 与提交器使用同一设备名称
├── executor_root_dir                    # ci_runner/
├── base_python_path                     # 用于 python -m venv 的本机 Python
├── slurm_cpu_to_os_cpu                  # Slurm CPU 到 OS 逻辑 CPU 的映射
├── slurm_gpu_to_cuda_device             # Slurm GPU 到真实 CUDA 设备的映射
└── local_resource_groups                # 本设备 NUMA / NVLink 分组

executor_paths                           # 从 executor_root_dir 推导，不重复填写配置
├── job_worker_program_path              # ci_runner/executor/job_worker.py
├── ci_task_root                         # ci_runner/ci_task/
├── workflow_source_root                 # ci_task/source/
├── workflow_env_root                    # ci_task/envs/
├── controller_pip_lock_path             # ci_runner/pip.lock
└── device_workflow_result_root           # ci_task/result/

workflow_environment_paths               # 按 workflow_id 推导，仅用于当前 Job
├── venv_dir                             # ci_task/envs/<workflow_id>/.venv/
├── venv_python                          # ci_task/envs/<workflow_id>/.venv/bin/python
├── pip_lock_path                         # ci_task/envs/<workflow_id>/pip.lock
└── ready_marker                          # ci_task/envs/<workflow_id>/.venv-ready

executor_state
├── controller_input_transport          # 当前 SSH 会话的 stdin
├── source_requests                     # 等待源码接收确认
├── report_requests                     # 等待报告保存确认
├── submitter_read_stream                # 提交器下行 JSON
├── pending_job_queue                    # 等待父进程准备的 slurm_job_id
├── pending_workflow_report_queue         # 等待整理上传报告的 workflow_id
├── finished_workflow_ids                # 已成功回传并处理完清理的 ID
│
├── device_workflows_by_id[workflow_id]
│   ├── repository_name
│   ├── slurm_job_ids
│   ├── device_workflow_result_dir
│   ├── source_ready                     # 已收到完整源码
│   ├── environment_ready                # venv 曾成功创建，不允许重建
│   ├── closed                           # 已收到 finish，不再接受 Job
│   └── device_report_uploaded           # 该设备完整报告是否已上传
│
└── executor_jobs_by_slurm_id[slurm_job_id]
    ├── workflow_id
    ├── ci_task_id
    ├── repository_name
    ├── task_command
    ├── task_environment
    ├── task_inputs
    ├── slurm_allocation                 # 提交器返回的抽象资源编号
    ├── local_job_resources              # 本机映射后的实际资源
    │   ├── os_cpu_ids
    │   ├── cuda_device_ids
    │   └── memory_limit
    ├── repository_source_dir
    ├── job_result_dir
    ├── job_worker_process
    ├── job_worker_read_stream           # 独立 worker 的 stdout JSON 管道
    ├── latest_pytest_progress
    └── execution_exit_code              # 未完成 None，完成后实际退出码

job_worker.py 的 run_job_worker() 局部变量（每个 Job 各自独立）
├── job_spec                             # stdin 收到的本 Job 描述
├── job_environment                      # 传给实际测试命令的环境变量
├── resource_limited_command             # 带本机 CPU / 内存限制的命令
├── job_test_process                     # ci_linux.sh 及其测试进程
├── job_log_file
├── pytest_event_file
├── pytest_event_read_offset
├── pytest_progress
└── execution_exit_code
```

`slurm_job_id` 用于 Job 独立结果目录与消息关联；`workflow_id` 用于源码、共享 venv、锁和设备级报告；`local_job_resources` 只能由 `slurm_allocation` 和节点本地映射得出，不能独立选择资源。Job 结果中的 JUnit、覆盖率数据、footprints、pytest 事件等原始文件均保留到设备级报告中，供提交器按整个 workflow 合并。

`executor.py` 按入口 → 父进程流程 → SSH 消息 → 源码/环境准备 → 本机资源与 worker 启动 → 进度/结束消息 → 报告及清理组织；`job_worker.py` 按读取 Job → 准备执行环境与命令 → 运行测试 → 监控进度 → 返回退出码组织。共享源码及 venv 只由父进程准备；仓库命令和测试执行只在独立 worker 中处理。不新增独立调度器、workspace 或 NFS 服务。

## 9. Git 仓库 `.github` 精简范围

本次只改 External 路径的架构和共用测试入口；不减少现有 CI 测试内容，历史映射的生成和选测逻辑归仓库、持久化归 V3，不重新设计 GitHub Hosted 的 job、平台矩阵或触发条件。

| 文件 | 目标调整 |
|---|---|
| `submit_slurm.py` | 只将 CI 计划接入提交器队列、显示进度和退出状态；保留现有任务生成规则，去掉对旧 scheduler/workspace、Slurm、日志读取及报告整理的直接依赖 |
| `ci_linux.sh` | 保留统一入口，使用调用方提供的 Python、pip 锁和 Job 结果目录；读取阶段依赖，调用 `ci_stages.sh` |
| `run_ci_task.py` | 移除；通用环境职责转入执行器，仓库专属依赖及阶段调用转入 `ci_linux.sh` |
| `ci_stages.sh` | 保留既有测试内容和阶段顺序，调整运行路径与 pip 调用以适配共享源码、共享环境 |
| `ci-runners.toml` | 保留 Python 版本、阶段依赖、CPU/GPU 资源、分片配置 |
| `ci_changes.py`、`ci_shards.py`、`footprints.py`、其他测试脚本 | 保留业务选测/分片/测试逻辑 |
| `ci_download_map.py`、仓库存储适配层 | V3 使用控制器的持久化 map CLI；Hosted 保留其原有 artifact 路径，映射格式仍归仓库 |
| `workflows/CI.yml` | External 路径只负责选测、提交和显示结果；现有 Hosted Jobs 保留，仅随 `run_ci_task.py` 移除而改用等价的 `ci_linux.sh` 入口，沿用原 Hosted Python 环境 |

保留 `checks`（构建、pre-commit、wheel-only、doctest、工具测试）、`docs`、`validation`、`equivalence`、`examples`、`slow_tests`、`slow_tests_neuron`、`test_linux`、CPU/GPU coverage 分片，以及原有 coverage-report/test-map 整理和判定。`checks` 的阶段安装顺序、Python 版本验证、docs 的 pandoc 依赖以及各阶段指定的 JAX/CUDA 依赖仍由仓库定义。其他 CI 类型、macOS/Windows、发布和定时触发保持原样。旧入口相关自测随被替换的实现调整，原有业务测试逻辑保留。
