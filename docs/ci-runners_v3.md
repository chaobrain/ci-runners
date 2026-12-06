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
| 提交器 | 管理本次 CI 源码位置；主动建立各设备 SSH 长连接，逐个向 Slurm 提交 External Job；下发任务、发送源码、获取报告 |
| Slurm | 只负责排队和资源分配，不启动计算进程 |
| 执行器 | 每台设备由提交器经 SSH 启动一个普通用户进程，接收任务和源码、准备环境、启动多个测试子进程、整理报告 |

Slurm 控制服务运行在提交器设备上，计算设备以 `State=EXTERNAL` 加入集群，无需运行 slurmd。所有跨设备 SSH 连接均由提交器主动发起，私钥只保存在提交器，执行器端只需授权公钥。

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
    │  本机调用 python3 <submitter.py 路径> submit，stdin 传入整份 JSON
    ▼
submitter.py（submit CLI 进程）
└── submit_ci_task_list(ci_task_list, ci_workflow_context)
    │  Unix socket 向常驻提交器发 submit 请求，维持 CI 返回通道
    ▼
submitter.py（serve 常驻进程）
└── enqueue_ci_task_list(ci_task_list, ci_workflow_context, ci_return_stream)
    └── pending_workflow_queue.put(workflow_id)
```

`submit_ci_task_list()` 是 CI 提交列表的公开入口，`enqueue_ci_task_list()` 是常驻提交器实际登记和入队的函数。整个 `ci_task_list` 一次提交，由常驻提交器消费队列并逐项提交 Slurm；Git 仓库不查询 Slurm，也不直接操作常驻进程内的队列。

CLI 的 stdin JSON 外层只包含 `ci_task_list` 和 `ci_workflow_context` 两个字段；stdout 持续输出该 workflow 的进度及最终结果，进程退出码返回 CI 成败。

提交器为本次 workflow 生成统一标识，将完整 checkout 复制到临时目录，成功后发布到 `ci_runner_core/runner/source/<workflow_id>/`，不覆盖已有源码。不同 workflow 独立准备和提交，即使属于同一仓库也不再等待前一个 workflow 结束。每个任务单独调用一次 `sbatch --external --parsable`，不向 Slurm 提交脚本。

提交器查询 Slurm 作业状态。当某个 External Job 进入 RUNNING（表示已分配资源），读取分配节点、CPU 编号、GPU GRES 编号和内存，然后通过 SSH 通道将任务交给该节点执行器。Slurm 决定执行节点和资源，提交器不重新调度。原有覆盖率和测试映射整理阶段在结果回传后执行，不再另外占用 Slurm 作业。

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
| `cancel` | 提交器 → 执行器 | 停止对应 workflow 的测试，返回实际退出状态 |

执行器远端 `run.sh receive-source <库名> <workflow_id>` 从 stdin 接收源码 tar，`run.sh send-report <workflow_id>` 将本机报告 tar 写到 stdout。这两个独立 SSH 命令也由提交器发起。提交器成功保存报告后发送确认，执行器据此清理该 workflow 的资源。源码传输接口需要提交器与所有执行器同步升级，不与旧的单参数版本混用。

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

GitHub 展示层由仓库 `.github/ci_slurm_output.py` 统一渲染：准备和任务资源申请使用可折叠分组，排队、资源分配、开始、失败与结束即时输出；每个任务的普通进度最多每 30 秒显示一次，60 秒无变化输出心跳。提交器保留面向仓库的逐行 JSON 协议，包含节点、资源、任务状态、实际退出码和耗时；内部源码传输接口须与执行器版本匹配。报告回传后按任务顺序分别回放 `console.log`，失败测试通过原生 Actions 错误注释定位，`GITHUB_STEP_SUMMARY` 显示逐任务结果、失败明细及报告状态，不将并行任务伪造为独立的 GitHub Jobs。内部 5 秒汇报频率、资源释放和 CI 成功判定保持不变。

执行器及仓库共用 `ci_pytest_progress.py` 的事件聚合逻辑。pytest 事件增加原生结果分类和 session 结束时的最终统计，避免同一 nodeid 的失败 subtest 被之后的成功 call 覆盖；历史事件仍可读取。JUnit 保留完整失败信息，无 pytest 记录的任务不报告虚构的测试数量。Coverage 与 test-map 根据原有条件执行，输出明确区分生成成功、跳过和整理错误。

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
│   ├── submitter.py
│   └── test_map_store.py
└── result/<workflow_id>/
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

部署已运行的控制器时，可使用 `deployment/deploy.py core --root <core_root> --map-store-only`，或在已安装目录使用 `source/deploy.py --root <core_root> --map-store-only` 仅更新 map store 和提交 CLI，不重启常驻服务，也不修改 Slurm 配置。


提交器把测试退出状态与整理阶段结果返回 CI Runner，后者保持原有 CI 成功/失败判定和 `ci-ok`。目录按第 4 节的规则清理。

## 8. 提交器与执行器的程序结构

通用源码按提交器与执行器分离，不再建立旧 scheduler/workspace 框架：

```text
ci-runners/
├── ci_runner_v3/
│   ├── submitter/
│   │   ├── submitter.py
│   │   ├── test_map_store.py
│   │   └── *_test.py
│   └── executor/
│       ├── executor.py
│       ├── job_worker.py
│       ├── ci_pytest_progress.py
│       └── executor_test.py
├── SLURM/              # 用户态 External Slurm 实现
├── runner/             # 控制设备的 GitHub Runner 管理
├── deployment/         # 唯一部署入口，按需生成运行目录
├── templates/          # 通用配置示例
├── docs/
├── config/             # 本地实际配置，Git 忽略
└── vendor/             # 本地上游分发物，Git 忽略
```

部署后的目录仍按第 4 节组织。`deployment/deploy.py` 根据对应角色临时组装安装内容；仓库不再保存独立 `deploy/` 副本。消费者仓库的 `.github/` CI 转接与选测逻辑由各消费者维护。

### 提交器：submitter.py

唯一常驻提交器维护 workflow、Slurm Job 和执行器连接三张表。外部 CLI 只剩 `serve` 和 `submit`；不再接受执行器主动发起的 channel、source、receive。

| 入口 | 职责 |
|---|---|
| `serve` | 启动常驻提交器、主动连接设备、处理本机 CI 队列和 Slurm 分配 |
| `submit` | 将完整 CI 任务列表转接给常驻提交器，返回进度及最终结果 |

#### 提交器函数表与调用树

```text
main()
├── load_submitter_config()
├── submit_ci_task_list()                         # CI 列表转接入口
└── serve_submitter()
    ├── asyncio.start_unix_server()               # 本机 CI socket
    │   └── handle_submitter_connection()
    │       ├── enqueue_ci_task_list()
    │       └── cancel_ci_workflow()
    ├── start_executor_channels()                # 提交器主动建立 SSH
    │   └── connect_executor_channel()
    │       ├── executor_ssh_command()           # 使用提交器本机私钥
    │       └── accept_executor_channel()        # 校验 ready，接入远端 stdin/stdout
    │           └── handle_executor_message()
    │               ├── forward_executor_progress()
    │               ├── record_executor_job_done()
    │               │   ├── release_slurm_job()
    │               │   └── request_workflow_reports()
    │               ├── send_repository_source() # source_request 后主动推送
    │               │   ├── archive_repository()
    │               │   └── transfer_ssh()       # 远端 receive-source
    │               └── receive_executor_report() # report_ready 后主动获取
    │                   ├── transfer_ssh()      # 远端 send-report
    │                   ├── extract_executor_report()
    │                   └── register_executor_report()
    │                       └── maybe_finalize_workflow()
    │                           └── finalize_workflow()
    │                               ├── write_job_index()
    │                               ├── run_workflow_report_steps() # 独立报告命令锁
    │                               │   └── run_report_commands()
    │                               └── send_ci_message()
    ├── submit_queued_ci_workflows()
    │   └── prepare_and_submit_workflow()
    │       ├── prepare_repository_source()
    │       └── submit_slurm_external_job()
    ├── poll_slurm_allocations()
    │   ├── query_slurm_jobs()
    │   ├── read_slurm_job_allocation()
    │   └── send_job_to_executor()
    └── remove_expired_workflow_results()
```

重点接口：`submit_ci_task_list()` 接入 CI 列表；`enqueue_ci_task_list()` 登记 workflow 并入队；`connect_executor_channel(executor_name)` 主动建立指定设备的控制通道；`send_repository_source(workflow, executor_name)`、`receive_executor_report(workflow, executor_name)` 分别在后台发起源码与报告 SSH 传输，不中断进度消息。报告成功保存后发送 `report_received`，并登记到齐情况；原有全 workflow 报告整理和最终 CI 判定不变。Slurm 状态只代表资源调度，测试退出码仍由 Job worker 返回。

#### 提交器变量表

常驻进程使用 `submitter_state` 统一持有三张表和 CI 接入队列。表以明确的业务标识索引，函数参数和局部变量沿用同一命名，不使用含义不明确的 `id`、`data`、`info`、`result`。

```text
submitter_config
├── submitter_socket_path                 # 本地通信地址
├── slurm_bin_dir                          # Slurm 命令目录
├── slurm_conf_path                        # 现有 External Slurm 配置文件
├── repository_source_root                # ci_runner_core/runner/source/
├── workflow_result_root                  # ci_runner_core/result/
└── executors[executor_name]                # ssh_target、executor_root；私钥路径由 SSH 根目录与设备名推导

submitter_state
├── pending_workflow_queue                 # 等待提交的 workflow_id 队列
├── connecting_executor_names             # 正在建立 SSH 控制连接的设备
├── report_command_lock                    # 仅串行执行控制端报告命令
├── workflows_by_id[workflow_id]
│   ├── repository_name
│   ├── ci_checkout_dir                    # CI Runner 的原始 checkout
│   ├── repository_source_dir              # 准备发送给执行器的源码
│   ├── ci_task_list                       # 仓库声明的完整任务列表
│   ├── slurm_job_ids                       # 该 workflow 包含的 Slurm Job
│   ├── participating_executor_names      # 已接收任务的设备集合
│   ├── source_transfers_in_flight         # 尚在传输该 workflow 源码的设备
│   ├── received_report_executor_names    # 已回传完整报告的设备集合
│   ├── workflow_report_steps              # 仓库声明的原有整理步骤
│   ├── workflow_result_dir
│   ├── ci_return_stream                   # 对应 CI Runner 的返回通道
│   └── workflow_phase                     # QUEUED / EXECUTING / COLLECTING_REPORTS / FINISHED
│
├── slurm_jobs_by_id[slurm_job_id]
│   ├── workflow_id
│   ├── ci_task_id
│   ├── task_command                       # 仓库提供的执行命令
│   ├── task_environment
│   ├── task_inputs
│   ├── requested_resources                # CI 请求的资源
│   ├── slurm_allocation                   # Slurm 实际分配；未分配时为 None
│   │   ├── executor_name
│   │   ├── cpu_ids
│   │   ├── gpu_ids
│   │   └── memory
│   ├── dispatched_to_executor             # 是否已经下发，布尔值
│   └── execution_exit_code                # 执行器返回的退出码；未结束时为 None
│
└── executor_channels_by_name[executor_name]
    ├── executor_read_stream               # 执行器上行 JSON
    └── executor_write_stream              # 提交器下行 JSON
```

`ci_task_id` 是 CI 定义的测试任务名，`slurm_job_id` 是 Slurm 分配的 Job ID，`workflow_id` 是整次 CI 的标识，不能交叉使用。`requested_resources` 与 `slurm_allocation` 分别表示请求值与实际分配；Slurm 的 RUNNING 仅表示分配成功，测试结束由 `execution_exit_code` 判定。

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
    │       └── send_job_done_to_submitter()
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
