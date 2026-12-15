# CI Runner V3.1 接口协议

本文以当前目录下的实现为准，记录 Compute（普通算例）与 CI 提交服务对外可用的操作、请求参数、权限要求及 JSON 返回格式，供 CLI 及其他客户端对接参考。

示例中的登录名、密码、用户、节点、路径、ID、资源数量及时间均为虚构示例，不代表实际集群配置。JSON 示例为便于阅读而换行，在线路上传输时应编码成单行。

### 机构 Slurm 算力池（可选）

配置独立的 `slurm.toml` 后，Compute 的 `workflow_context.pool` 与 CI 的 `ci_workflow_context.pool` 可指定其中一个算力池。未指定时为原私有算力池 `local`。同一个 Workflow 不跨池，机构 CI 只支持 CPU 分区；含 GPU Task 的整批机构 CI 请求被拒绝。

- 机构任务沿用原有用户任务数、等待名额和最长时长检查。机构 Compute 仅在 Workflow 准入时检查余额，无预计费用或预扣；机构 CI 不检查余额。GPU、CPU 和内存的总额度来自池配置，已提交给机构 Slurm 的排队及运行 Task 都占用分区额度。
- 机构资源由 `partition` 或 `gpu_type`/`gpu_group` 选择；未指定时按配置顺序选满足规格的分区。机构不接受私有节点钉扎、设备 Feature、constraint 或独占请求。
- Compute/CI 的 `status`、Compute 的 `query_user_status`、`query_usage` 可以通过可选字段 `pool` 指定资源视图，缺省为 `local`；相应 CLI 支持 `--pool`。机构状态中的 `partitions` 包含 `limit`、`committed`、`remaining`（字段为 cpus、memory_mib、gpus）及 `gpu_model`、`ci`。节点是机构 Slurm 的只读观测结果，`executor_connected` 表示本次资源查询成功。机构没有私有 GPU 设备编号；实际使用未知时返回 null，统计不会伪造设备编号。
- `query_workflow`、`query_history`、`query_user_info` 可选 `pool` 筛选；缺省保留跨池的任务和历史视图。`query_task`、`query_queue`、`attach`、`cancel_task` 仍按 Workflow/Task 标识定位，无须额外指定池。机构任务和 Workflow 结果带 `pool`；未获取可靠机构 Slurm 优先级时 `queue_position` 为 null。
- 六项私有节点及 GPU 管理操作允许指定 `pool`，仅接受 local；不会在机构服务器上调用节点管理命令。

管理员可通过 Compute TLS/TCP 入口在线调整机构平台分区额度：

```json
{"type":"set_pool_capacity","login": "example-admin", "password": "<PASSWORD>","pool":"example","partition":"gpu","cpu_limit":12,"memory_limit_mib":24576,"gpu_limit":3}
```

响应为 `{"type":"pool_capacity","pool":"example","partition":"gpu","cpu_limit":12,"memory_limit_mib":24576,"gpu_limit":3}`；CLI 为 `set-pool-capacity example gpu 12 24576 3`。该操作保存到控制器的 `slurm.toml`，不修改机构 Slurm 配置，也不取消已提交任务。

独立权限服务沿用 `query_compute_permission` / `query_user_permission`，可选 `pool` 字段用于返回对应的有效 `max_task_minutes` 和机构 `balance`。省略 pool 时保留旧协议。机构任务终止后由控制器使用专用上报凭据发送 `report_compute_usage`（用户、来源、池、Workflow/Task/Job ID、实际 `resources`、`elapsed_seconds`）；Compute 和 CI 都上报。权限服务负责统计及计费，本地调度器不计算费用。

## 1. 连接方式与通用约定

### 1.1 服务入口

| 服务 | 访问方式 | 用途 |
| --- | --- | --- |
| Compute 控制端 | TLS 加密的 TCP，监听 Compute 配置的固定本机 IP（`listen_host`）和端口（`listen_port`，默认 8766） | 算例提交、任务与资源查询、取消、接回终端及管理员操作 |
| Compute 用户端 | [compute_client.py](../compute_client/compute_client.py) 直接连接个人配置中的 `controller_host`、`controller_port`，使用 `tls_ca_file` 验证控制器 | 所有用户算例操作，无需本地转发进程 |
| CI 控制端 | `<core_root>/runner/submitter/submitter.sock` | CI workflow 提交、取消，以及经过管理员认证的 `status` |
| 权限服务 | 独立服务，由控制端的 [permission_client.py](../submitter/permission_client.py) 调用 | 校验平台账号和密码，返回有效权限。权限修改由权限服务的 `/user/permission` 入口处理 |

两个控制端由 [controller.py](../submitter/controller.py) 启动，共享一个调度器；Compute 的 TLS/TCP 入口仅在配置启用时存在；CI 仍使用权限为 `0600` 的本机 Unix Socket。连接到任一入口不等于获得管理员权限。Compute 的 TCP 入口必须验证 TLS 服务器证书及主机名，不提供明文连接。

### 1.2 消息格式

- 使用 UTF-8 JSON Lines（JSONL / NDJSON）：每条消息为一个 JSON object，末尾必须有一个 LF（`\n`）。不使用 HTTP 路径、HTTP 状态码或 JSON-RPC。
- 控制端读取 JSON 行的限制为 64 MiB（`JSON_LINE_LIMIT`）。
- Compute 连接的 TLS 握手超时为 10 秒，首条 JSON 请求须在 30 秒内收到；源码包大小上限 `max_package_bytes` 默认 1 GiB，上传空闲超过 60 秒失败。这些限制不等同于任务运行时长限制。
- Compute 的控制请求统一包含 `type`（操作名）、`login` 和 `password`（个人凭据字符串），其余字段由 `CONTROL_FIELDS` 定义。必须提供必填字段，不允许额外的未知顶层字段。
- 每个连接发送一条操作请求；普通查询或控制操作返回一个 JSON object，随后关闭连接。提交和 `attach` 使用持续事件流；提交源码时还有原始二进制数据阶段，具体见下文。
- `workflow_id`、`task_id`、`user_id` 等标识需满足 `[A-Za-z0-9_.-]+`，且不能是 `.` 或 `..`；须使用服务端返回或合法配置中的实际值。
- 内存字段名带 `_mib` 时单位为 MiB；任务时长上限以分钟计，统计时长以秒或资源小时计。时间戳字段视接口而定：ISO 8601 时间包含时区，`*_epoch` 为 Unix 时间戳。应保留 JSON 的 `null`，不要一律转换成 `0`：`null` 通常表示未分配、未知或不适用。
- 除非具体操作定义，否则不存在统一的 `success` 或 `accepted` 字段。请按返回的 `type` 和相应字段解析。

### 1.3 认证及失败消息

Compute CLI 按 `compute_client.toml` 的 `controller_host` 从 `~/.netrc` 读取 `login` 和 `password`，在请求中传递。控制端从独立权限服务确认用户、角色和计算权限，不接受客户端自行声明角色来获得授权。个人查询只针对已认证用户；全局管理操作要求管理员授权。是否允许提交新任务还取决于计算权限及配额，查询权限与提交准入并不等同。

普通 Compute 请求在格式、身份认证、权限、查找对象或执行前检查失败时，通常返回：

```json
{
  "accepted": false,
  "error": "permission_denied"
}
```

其他常见 `error` 值包括 `invalid_credentials`、`invalid compute control request`、`permission service unavailable`、`unknown compute workflow or task`。错误字符串不保证是固定枚举。调用方还应处理连接断开、EOF、JSON 解析失败等传输异常。

特别注意：

- `status` 使用独立的 `{"type":"status","success":false,"error":"..."}` 失败格式。
- 节点管理、批量取消等接口可能返回结构化的操作失败或部分成功结果，而不是上述通用错误。
- 已接受的提交在上传、执行或报告阶段失败时，通过之后的事件或最终 `result` 反映；`accepted: true` 并不意味着任务执行成功。
- CLI 并不总是原样打印线路返回。Compute 普通控制命令通常输出单个 JSON object；`submit` 输出 JSONL，`attach` 将 console 的 Base64 数据解码并输出为原始终端内容。通用错误通常打印到 stderr 并返回非零退出码；具体结果仍需读取 JSON 字段（不能仅凭退出码判断所有管理操作是否成功）。CI CLI 的 `status` 只输出成功响应中的 `snapshot`，CI 提交还支持 Actions 日志渲染。

### 1.4 CLI 入口

源码目录中入口为 [compute_client.py](../compute_client/compute_client.py)，用户交付目录中的入口名为 `compute_submitter.py`；CI 入口为 [ci_client.py](../ci_client/ci_client.py)。Compute 客户端依次使用 `--config`、`COMPUTE_CLIENT_CONFIG`、`~/.config/compute/compute_client.toml`。配置包含控制器地址、端口、可信 CA 证书路径。个人凭据放在 `~/.netrc`。

在本目录下运行只读查询前，先把 `CONFIG` 设置为用户端配置文件路径，并确保该文件仅本人可读写（`0600`）。

```bash
python3 ../compute_client/compute_client.py --config "$CONFIG" user-status
python3 ../compute_client/compute_client.py --config "$CONFIG" query-workflow
python3 ../compute_client/compute_client.py --config "$CONFIG" history
```

其他客户端可通过经过证书及主机名验证的 TLS/TCP 连接发送下文的请求 JSON。

## 2. 操作总览

下列为 Compute TLS/TCP 入口支持的全部操作（以 [submission_protocol.py](submission_protocol.py) 中的 `CONTROL_FIELDS` 和 `submit_compute` 为准）。表中省略每个请求均需提供的 `type`、`login` 和 `password`。`?` 表示可选字段，其余为必填。

| `type` | 主要请求字段 | CLI 子命令 | 权限与用途 | 成功或业务结果标识 |
| --- | --- | --- | --- | --- |
| `submit_compute` | `workflow_context`, `task_list` | `submit` | 已认证且满足计算准入；提交工作流 | `accepted: true`，随后事件流 |
| `query_task` | `workflow_id`, `task_id` | `query` | 本人；单任务详情 | `task` |
| `query_workflow` | `workflow_id?`, `pool?` | `query-workflow` | 本人；单个或全部活动 workflow | `workflows` |
| `query_queue` | `workflow_id` | `query-queue` | 本人；任务队列信息及全局计数 | `queue` |
| `query_user_status` | `pool?` | `user-status` | 本人；任务及资源使用、权限 | `user_status` |
| `query_history` | `workflow_id?`, `pool?` | `history` | 本人；已结束 workflow | `history` |
| `query_user_info` | `user_id`, `cursor?`, `limit?`, `pool?` | `query-user-info` | 管理员；查询指定用户详情（权限服务授权） | `user_info` |
| `query_usage` | `start_time`, `end_time`, `scope?`, `user_id?`, `pool?` | `query-usage` | 个人统计；管理员可统计指定用户或全局 | `usage` |
| `status` | `pool?` | `status` | 管理员；集群全局资源与活动任务快照 | `status` |
| `cancel_task` | `workflow_id`, `task_id` | `cancel` | 本人或管理员；取消单个算例任务 | `task` |
| `attach` | `workflow_id` | `attach` | 本人；接收后续实时终端输出 | `attached`，随后事件流 |
| `cancel_user_tasks` | `user_id` | `cancel-user-tasks` | 管理员；批量取消指定用户任务 | `cancel_user_tasks` |
| `query_service_logs` | `start_time?`, `end_time?`, `cursor?`, `limit?` | `query-service-logs` | 管理员；分页读取服务日志 | `service_logs` |
| `drain_node` | `node`, `reason`, `pool?` | `drain-node` | 管理员；停止私有节点接收新任务 | `resource_state` |
| `resume_node` | `node`, `pool?` | `resume-node` | 管理员；解除受管理的节点 drain | `resource_state` |
| `drain_gpu` | `node`, `gpu_index`, `reason`, `pool?` | `drain-gpu` | 管理员；停止目标 GPU 的新分配 | `resource_state` |
| `resume_gpu` | `node`, `gpu_index`, `pool?` | `resume-gpu` | 管理员；解除受管理的 GPU drain | `resource_state` |
| `set_node_capacity` | `node`, `cpu_limit`, `memory_limit_mib`, `pool?` | `set-node-capacity` | 管理员；保存私有节点期望容量 | `node_capacity` |
| `apply_node_capacity` | `node`, `pool?` | `apply-node-capacity` | 管理员；安全地应用已保存容量 | `node_capacity` |
| `set_pool_capacity` | `pool`, `partition`, `cpu_limit`, `memory_limit_mib`, `gpu_limit` | `set-pool-capacity` | 管理员；在线保存机构分区平台额度 | `pool_capacity` |

CI socket 仅支持 `submit`、同一提交连接中的 `cancel` 和 `status`，不直接处理普通 Compute 的其他操作。

## 3. 算例提交与控制

### `submit_compute` — 提交普通计算任务

提交需要有效平台账号和密码、`compute_enabled=true` 和所选计算池的授权。任务须满足时长限制，整批投递前检查本人跨池排队数。

- 私有池要求有可用的授权节点。单任务 GPU 需求超过个人总量或分型号上限时拒绝提交。若仅剩余额度不足，任务仍获取 Slurm Job ID 并计入排队数。CS Core 在额度足够时自动放行。
- 机构池在 Workflow 准入时检查余额，资源受平台分区额度限制。普通 GPU 算例由机构 SlurmDBD 按用户专属 Slurm Account 执行限额。

TCP 请求的 JSON 头：

```json
{
  "type": "submit_compute",
  "login": "example-user", "password": "<PASSWORD>",
  "workflow_context": {
    "package": {
      "size": 10240,
      "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    },
    "environment": {"python_path": "/example/env/bin/python"},
    "result_dir": "/example/results/run-001"
  },
  "task_list": [
    {
      "command": ["python", "run.py"],
      "resources": {
        "cpus": 2,
        "gpus": 0,
        "memory": "2G",
        "minutes": 10
      },
      "env": {"MODE": "demo"},
      "task_inputs": {"params.json": {"batch": 16}}
    }
  ]
}
```

顶层字段必须恰好为 `type`、`login`、`password`、`workflow_context`、`task_list`。上例的包大小和摘要仅示意字段格式，实际必须由待上传 tar 包计算。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `workflow_context.package.size` | integer | tar 文件的字节数，必须大于零。 |
| `workflow_context.package.sha256` | string | tar 文件的实际 SHA-256，64 位小写十六进制字符串。 |
| `workflow_context.environment.python_path` | string | 计算节点上可执行的 Python 解释器绝对路径；命令首项为 `python` 或 `python3` 时替换为该路径。 |
| `workflow_context.pool` | string（可选） | 所选算力池，缺省 local。 |
| `workflow_context.result_dir` | string（可选） | 两池均由 Core 归集报告。省略时只保留在 Core。指定时须为获准根目录下尚不存在的绝对路径，父目录须已存在。 |
| `workflow_context.result_mode` | string（可选） | 须与 `result_dir` 一起使用。默认 `direct` 由 Core 直接写入，`ssh` 由 Core 回传至预设接收端。 |
| `task_list` | array | 非空任务列表；普通算例的 Task ID 由服务端按顺序生成 `task-0`、`task-1` 等。 |
| `task_list[].command` | string[] | 非空的程序及参数数组。 |
| `task_list[].resources` | object | 任务资源请求（见下表）。 |
| `task_list[].env` | object（可选） | 环境变量名称与字符串值的映射。 |
| `task_list[].task_inputs` | object（可选） | 相对文件路径与 JSON 值的映射；执行器将每个值序列化为 JSON 并写入 Job 结果目录中的文件。不能使用绝对路径或 `..`。 |

`resources` 允许以下字段（客户端不可自行指定内部准入字段或本地 Slurm account）：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `cpus` | integer | 必填，至少 1。 |
| `gpus` | integer | 必填，至少 0，受用户 GPU 配额约束。 |
| `memory` | string | 必填，例如 `"2048"`、`"2G"`；支持整数及 K/M/G/T/P 后缀，独占任务才允许 `"0"`。 |
| `minutes` | integer | 必填，严格大于 0 且小于个人 `max_task_minutes`。 |
| `partition` | string（可选） | 分区选择，支持逗号分隔的候选分区；未指定使用 CPU/GPU 默认配置。 |
| `node` | string（可选） | 节点选择；`"auto"` 或省略表示自动选择授权候选节点。 |
| `device` | string（可选） | 单个设备 feature。 |
| `constraint` | string（可选） | 资源 feature 约束表达式。 |
| `gpu_group` / `gpu_type` | string（可选） | GPU 型号选择，两者同时填写时须一致（忽略大小写）；CPU-only 任务不得指定 GPU 型号。 |
| `exclusive` | boolean（可选） | 独占节点，默认 false；启用时整个 workflow 只能包含一个 Task，节点的全部 GPU 资源也需在权限范围内。 |

交互协议：

1. 客户端发送以 LF 结束的 JSON 请求头，不要提前发送二进制包。
2. 服务端验证账号、密码及任务准入条件后，返回接收确认或拒绝。
3. 若收到 `accepted: true`，客户端在同一连接上继续发送恰好 `package.size` 字节的原始 tar 包（不是 Base64 或 JSON），服务端核对 SHA-256。
4. 上传校验成功后收到 `source_received`，随后持续读取 JSON Lines 事件直至 `result` 或 `error`。源码就绪后检查本人跨池 Slurm `PENDING` 数量，合规任务向 Slurm 投递。排队上限超出时在终态说明原因，Slurm Job ID 确认任务已投递。
5. 完成上传后，断开客户端连接不会取消算例；上传中断则会使未提交任务失败。后续可通过 `query_workflow`、`query_task` 或 `attach` 重新查询/查看输出。

接收确认：

```json
{
  "accepted": true,
  "workflow_id": "20261210-080000-compute-11111111111111111111111111111111",
  "task_ids": ["task-0"],
  "report_dir": "/example/core/result/20261210-080000-compute-11111111111111111111111111111111"
}
```

准入拒绝示例（不应继续上传）：

```json
{
  "accepted": false,
  "error": "compute permission denied"
}
```

CLI 的本地输入与上述 TCP 请求不同：CLI 从 stdin 读取 `{"workflow_context": {...}, "task_list": [...]}`，其中 `workflow_context.source` 为 `{"root": "/example/project", "include": ["."]}`（`include` 可省略，默认整个目录）。CLI 自动打包源码、生成 `package` 元数据、加入 `type` 和平台账号和密码。调用入口为 `../compute_client/compute_client.py submit`，部署后的文件名为 `compute_submitter.py`，输出为 JSON Lines。NFS 共享输入和业务结果通过实际共享路径直接读写；如需避免重复上传，应将共享数据存于源码包选择范围之外。

### 提交后的事件流（普通 Compute 与 CI 共用部分）

除 Compute 首次接收确认及 CI 的 `submitted` 消息外，主要事件由同一个调度器产生。每个事件各占一行；下列是独立的 JSON 示例，实际可能重复或交错出现。

源码上传确认（仅 Compute）：

```json
{"type":"source_received","workflow_id":"20261210-080000-compute-11111111111111111111111111111111"}
```

任务状态变化（`type=log`、`event=job_state`），其中 `job` 是已提交 Slurm Job 的完整状态快照；与 `query_task` 返回相比，它没有 query 所附加的等待队列等字段。示例：

```json
{
  "type": "log",
  "message": "task-0: allocated on demo-node",
  "event": "job_state",
  "job": {
    "task_id": "task-0",
    "job_id": 101,
    "executor_name": "demo-node",
    "state": "ALLOCATED",
    "requested_resources": {"cpus": 2, "gpus": 0, "memory": "2G", "minutes": 10},
    "allocation": {"cpus": 2, "gpus": 0, "memory_mib": 2048},
    "queue_seconds": 1.2,
    "elapsed_seconds": null,
    "progress": {},
    "exit_code": null,
    "error": null,
    "allocation_started_at": "2026-12-10T08:00:10+00:00",
    "allocation_ended_at": null,
    "allocation_end_observed_at": null,
    "worker_started_at": null,
    "deadline_epoch": 1796890210,
    "hard_deadline_epoch": 1796890330,
    "gpu_committed": {}
  }
}
```

`progress` 消息为同一个 workflow 中被更新的 Job 快照列表，列表元素结构与上面的 `job` 相同；主要用于 CI 测试进度（普通计算任务不保证收到该类消息）。例如：

```json
{
  "type": "progress",
  "workflow_id": "20261210-080000-demo-project-Unit-tests-22222222222222222222222222222222",
  "jobs": [
    {
      "task_id": "unit-0",
      "job_id": 102,
      "executor_name": "demo-node",
      "state": "RUNNING",
      "requested_resources": {"cpus": 2, "gpus": 0, "memory": "2G", "minutes": 10},
      "allocation": {"cpus": 2, "gpus": 0, "memory_mib": 2048},
      "queue_seconds": 1.2,
      "elapsed_seconds": 5.3,
      "progress": {
        "passed": 5, "failed": 0, "skipped": 0, "errors": 0, "xfailed": 0, "xpassed": 0,
        "has_pytest": true, "last_nodeid": "test_demo.py::test_example", "last_failed": "",
        "elapsed_seconds": 5.3
      },
      "exit_code": null, "error": null,
      "allocation_started_at": "2026-12-10T08:00:10+00:00",
      "allocation_ended_at": null, "allocation_end_observed_at": null,
      "worker_started_at": "2026-12-10T08:00:11+00:00",
      "deadline_epoch": null, "hard_deadline_epoch": 1796890210,
      "gpu_committed": {}
    }
  ]
}
```

日志事件还包括（部分简单日志没有 `event` 字段）：

| `event` | 其他字段（除 `type`、`message`、`event`） |
| --- | --- |
| `workflow_status` | `phase`、`job_count`（任务总数）、`submitted`、`finished`；约每 60 秒生成，普通算例可能合并周期性状态。 |
| `collecting_reports` | `nodes`，参与报告收集的节点列表。 |
| `report_state` | `node`、`state`，节点报告处理状态。 |
| `workflow_issue` | `kind`，问题类型。 |
| `report_step`（CI） | `state`，完成时可能包含 `exit_code`。 |
| `report_output`（CI） | 无额外字段，`message` 为报告命令输出。 |

```json
{"type":"log","message":"EXECUTING: 0/1 jobs finished","event":"workflow_status","phase":"EXECUTING","job_count":1,"submitted":1,"finished":0}
```

控制台增量：

```json
{
  "type": "console",
  "workflow_id": "20261210-080000-compute-11111111111111111111111111111111",
  "task_id": "task-0",
  "job_id": 101,
  "offset": 0,
  "data": "aGVsbG8K"
}
```

其中 `offset` 为该 Job 控制台流的字节偏移量，`data` 为原始输出字节的 Base64 编码，上例解码为 `hello\n`。

正常终止的 `result`（不仅成功任务才有此消息）：

```json
{
  "type": "result",
  "workflow_id": "20261210-080000-compute-11111111111111111111111111111111",
  "success": true,
  "report_dir": "/example/core/result/20261210-080000-compute-11111111111111111111111111111111",
  "delivery": {"mode": "direct", "status": "delivered", "path": "/example/results/run-001"},
  "job_count": 1,
  "errors": [],
  "issues": [],
  "job_results": [
    {
      "task_id": "task-0",
      "job_id": 101,
      "executor_name": "demo-node",
      "state": "PASSED",
      "requested_resources": {"cpus": 2, "gpus": 0, "memory": "2G", "minutes": 10},
      "allocation": {"cpus": 2, "gpus": 0, "memory_mib": 2048},
      "queue_seconds": 1.2,
      "elapsed_seconds": null,
      "progress": {},
      "exit_code": 0,
      "error": null,
      "allocation_started_at": "2026-12-10T08:00:10+00:00",
      "allocation_ended_at": "2026-12-10T08:00:20+00:00",
      "allocation_end_observed_at": "2026-12-10T08:00:20+00:00",
      "worker_started_at": "2026-12-10T08:00:11+00:00",
      "deadline_epoch": 1796890210,
      "hard_deadline_epoch": 1796890330,
      "gpu_committed": {},
      "result_dir": "/example/core/result/20261210-080000-compute-11111111111111111111111111111111/demo-node/101"
    }
  ],
  "report_states": {"demo-node": "COLLECTED"},
  "elapsed_seconds": 20.3,
  "cancelled": false
}
```

- `success` 表示计算结果。任务失败、取消或报告处理错误等均可能使其为 false。
- 普通算例的 `report_dir` 和 `job_results[].result_dir` 指向 Core 内部目录。`delivery.status` 单独表示[交付结果](../../docs/workflow-result-delivery.md)，仅 `delivered` 带目标路径 `delivery.path`。SDK 隐藏内部目录，仅在交付成功时返回顶层 `result_dir`。
- `job_count` 为实际获得 Slurm Job ID 的数量，不一定等于任务总数。Compute 的 `job_results` 包含所有任务（包括未提交 Job 的任务），并写入控制端 `job_index.json`；采用通用报告协议的 CI 则会为其中的记录增加 `group`。
- `errors` 为错误字符串数组；`issues` 是含 `kind`、`message` 以及视问题类型而异的 `task_id`、`state`、`executor` 等附加字段的对象数组。某个任务的 `error`、`exit_code`、`result_dir` 均可能为 null。
- 未提交的 Compute 任务只有基础结果字段。例如源码校验失败时，服务端会返回 `success: false` 的最终结果，以下为其示例：

```json
{
  "type": "result",
  "workflow_id": "20261210-080000-compute-11111111111111111111111111111111",
  "success": false,
  "report_dir": "/example/core/result/20261210-080000-compute-11111111111111111111111111111111",
  "delivery": {"mode": "direct", "status": "delivered", "path": "/example/results/run-001"},
  "job_count": 0,
  "errors": ["source package SHA-256 mismatch"],
  "issues": [
    {"kind": "infrastructure", "message": "source package SHA-256 mismatch", "task_ids": ["task-0"]}
  ],
  "job_results": [
    {
      "task_id": "task-0",
      "job_id": null,
      "executor_name": "",
      "state": "FAILED",
      "result_dir": null,
      "exit_code": null,
      "error": "source package SHA-256 mismatch"
    }
  ],
  "report_states": {},
  "elapsed_seconds": 0.2,
  "cancelled": false
}
```

Compute 的事件消费者过慢导致实时输出队列溢出时，可能以如下错误结束订阅；这不是工作流执行结果，应重新查询任务状态：

```json
{"type":"error","error":"terminal could not keep up with live output"}
```

### `cancel_task` — 取消单个计算任务

请求：

```json
{"type":"cancel_task","login": "example-user", "password": "<PASSWORD>","workflow_id":"20261210-080000-compute-11111111111111111111111111111111","task_id":"task-0"}
```

普通用户只能取消自己的 Compute Task，管理员可以取消其他用户的 Compute Task；该接口不适用于 CI。还在准备源码的任务可直接取消。已提交或正在核实回执的任务可能先显示 CANCELLING，须继续查询以确认实际停止和资源释放。重复取消和取消已完成的历史任务都是幂等操作。控制器只对已确认的 Slurm Job ID 发出取消命令。

返回 `type: "task"`，其余字段与 `query_task` 的 Task 状态响应一致。取消尚未提交的任务示例：

```json
{
  "type": "task",
  "task_id": "task-0",
  "job_id": null,
  "state": "CANCELLED",
  "executor_name": "",
  "exit_code": null,
  "error": null,
  "result_dir": null,
  "requested_resources": {"cpus": 2, "gpus": 0, "memory": "2G", "minutes": 10},
  "allocation": {},
  "queue_seconds": null,
  "elapsed_seconds": null,
  "progress": {},
  "allocation_started_at": null,
  "allocation_ended_at": null,
  "allocation_end_observed_at": null,
  "worker_started_at": null,
  "deadline_epoch": null,
  "hard_deadline_epoch": null,
  "workflow_id": "20261210-080000-compute-11111111111111111111111111111111",
  "wait_reason": null,
  "gpu_committed": {},
  "waiting": false,
  "submitter_waiting": 0,
  "queue_position": null
}
```

无法找到任务或普通用户试图取消其他用户任务时：

```json
{"accepted":false,"error":"unknown compute workflow or task"}
```

### `attach` — 接回实时控制台

请求：

```json
{"type":"attach","login": "example-user", "password": "<PASSWORD>","workflow_id":"20261210-080000-compute-11111111111111111111111111111111"}
```

只能接回本人 Compute workflow（管理员身份不会扩大 attach 的访问范围）。服务端先返回：

```json
{"type":"attached","workflow_id":"20261210-080000-compute-11111111111111111111111111111111"}
```

随后订阅建立时刻之后的新 `console` 数据，不重放此前的输出，不发送提交阶段的 `log`、`progress` 消息。空闲约 30 秒时发送：

```json
{"type":"heartbeat"}
```

正常收到当前内存中的完整 `result` 后结束；若 workflow 已完成且只剩历史记录，返回的终止结果仅有以下字段：

```json
{"type":"result","workflow_id":"20261210-080000-compute-11111111111111111111111111111111","success":true}
```

若接收端过慢，可能收到上述 `type: "error"` 后结束。CLI `attach WORKFLOW_ID` 会将 Base64 内容解码为原始控制台输出，不直接打印整个 JSON 事件流。

## 4. 查询接口

以下请求均发送到 Compute TLS/TCP 入口；其中 `status` 也可发送到 CI Socket。所有请求都需要 `login` 和 `password`。
`query_task`、`query_workflow`、`query_queue`、`query_user_status`、`query_history`
只查询当前登录用户的算例，不接受额外的 `user_id`。管理员查询其他用户时使用 `query_user_info`。
Compute 授权撤销或过期后，新请求（含查询、取消、接回）会被拒绝。已接收的任务继续执行。所有 ID 和路径示例都是虚构值。
查询接口通常返回一个 JSON 对象后结束连接，而不是持续事件流。

### `query_task` — 查询单个任务

必填：`workflow_id`、`task_id`（均为字符串）。支持自身正在运行、等待、已结束以及可读取的恢复记录。
不存在或不属于自己的任务统一返回错误 `unknown compute workflow or task`。

请求：

```json
{
  "type": "query_task",
  "login": "example-user", "password": "<PASSWORD>",
  "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
  "task_id": "task-0"
}
```

返回示例：

```json
{
  "type": "task",
  "task_id": "task-0",
  "job_id": 101,
  "executor_name": "",
  "state": "QUEUED",
  "requested_resources": {"cpus": 4, "memory": "8G", "gpus": 1, "minutes": 60},
  "allocation": {},
  "queue_seconds": null,
  "elapsed_seconds": null,
  "progress": {},
  "exit_code": null,
  "error": null,
  "allocation_started_at": null,
  "allocation_ended_at": null,
  "allocation_end_observed_at": null,
  "worker_started_at": null,
  "deadline_epoch": null,
  "hard_deadline_epoch": null,
  "gpu_committed": {},
  "result_dir": null,
  "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
  "queue_reason": "JobHeldUser",
  "queued": true,
  "wait_reason": "JobHeldUser",
  "waiting": true,
  "submitter_waiting": 1,
  "queue_position": 2
}
```

任务对象字段说明（也用于 `query_workflow`、`cancel_task`）：

| 字段 | 含义 |
| --- | --- |
| `workflow_id`, `task_id` | 工作流和任务标识。 |
| `job_id`, `executor_name` | Slurm Job ID（整数，未提交时为 `null`）；执行节点名称，未知为空字符串。 |
| `state` | `PREPARING`（源码准备）、`SUBMITTING`（提交中）、`RECONCILING`（提交结果确认中）、`QUEUED`（Slurm 排队）、`ALLOCATED`（已分配）、`RUNNING`、`CANCELLING`、`UNKNOWN` 或终态 `PASSED`、`FAILED`、`TIMEOUT`、`INFRA_ERROR`、`CANCELLED`。 |
| `requested_resources` | 实际任务记录中的 `cpus`、`memory`、`gpus`、`minutes`、`exclusive` 等已有字段。 |
| `allocation` | 已确认分配的资源数量，含 `cpus`、`gpus`、`memory_mib`；尚无分配信息时为 `{}`。 |
| `queue_seconds`, `elapsed_seconds` | Slurm 排队时长、执行进度中的耗时（秒）；未知为 `null`。 |
| `progress` | 执行器最近一次上报的进度对象，尚未上报为 `{}`，其中具体字段随任务类型变化。 |
| `exit_code`, `error`, `result_dir` | 退出码、错误描述、任务结果目录；未确定或不存在时为 `null`。 |
| `allocation_started_at`, `allocation_ended_at`, `allocation_end_observed_at`, `worker_started_at` | Slurm 分配开始、结束、观察确认结束、执行器启动时间（ISO 8601 时间字符串或 `null`）；其中 `allocation_end_observed_at` 为实时任务字段，历史查询不包含该字段。 |
| `deadline_epoch`, `hard_deadline_epoch` | 任务期限与硬期限（Unix 秒时间戳）；未知为 `null`。 |
| `queued`, `queue_reason` | 是否观测到该任务在 Slurm `PENDING`，以及 Slurm 报告的原因代码，例如 `JobHeldUser` 或 `Resources`。未知为 `null`。 |
| `gpu_committed` | 私有池任务按型号预占的 GPU 额度。等待额度或额度已释放时为 `{}`。已放行但仍在排队等待资源的任务也有预占。 |
| `waiting`, `wait_reason`, `submitter_waiting` | 兼容字段，分别对应 `queued`、`queue_reason` 和本人跨池的 `user_pending_count`。 |
| `queue_position` | Slurm Pending 队列中的位置（从 1 开始，按优先级降序和 Job ID 排序）。队列信息不足时为 `null`。位置仅反映队列快照。 |

### `query_workflow` — 查询工作流

可选：`workflow_id`（字符串）。指定时查询单个自身工作流（包含可读取的历史记录），省略时列出自身未完成工作流，包括控制器重启后恢复的未知任务。
返回 `workflows` 数组，即使查询单个也使用数组；无活动工作流时为空数组。
每个 `task_list` 元素与 `query_task` 返回的任务对象结构相同，但不含最外层的 `type: "task"`。
`user_pending_count` 统计本人跨池的 Slurm `PENDING` 任务数。`task_limit` 为权限限额，`task_remaining` 为排队余量。队列不可用时，数量和余量为 `null`。

请求：

```json
{
  "type": "query_workflow",
  "login": "example-user", "password": "<PASSWORD>"
}
```

返回示例：

```json
{
  "type": "workflows",
  "user_pending_count": 1,
  "submitter_waiting": 1,
  "task_limit": 8,
  "task_remaining": 7,
  "workflows": [
    {
      "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
      "task_list": [
        {
          "task_id": "task-0",
          "job_id": 101,
          "executor_name": "",
          "state": "QUEUED",
          "requested_resources": {"cpus": 4, "memory": "8G", "gpus": 1, "minutes": 60},
          "allocation": {},
          "queue_seconds": null,
          "elapsed_seconds": null,
          "progress": {},
          "exit_code": null,
          "error": null,
          "allocation_started_at": null,
          "allocation_ended_at": null,
          "allocation_end_observed_at": null,
          "worker_started_at": null,
          "deadline_epoch": null,
          "hard_deadline_epoch": null,
          "gpu_committed": {},
          "result_dir": null,
          "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
          "queue_reason": "JobHeldUser",
          "queued": true,
          "wait_reason": "JobHeldUser",
          "waiting": true,
          "submitter_waiting": 1,
          "queue_position": 2
        }
      ]
    }
  ]
}
```

### `query_queue` — 查询工作流任务的队列位置

必填：`workflow_id`（字符串）。返回目标工作流的全部已登记任务（包括尚未提交 Slurm 的任务）。
`job_count`、`pending_count`、`running_count` 为全局 Slurm 队列的汇总数量，不包含其他用户的任务详情；
`task_count` 为此工作流任务数，`user_task_count` 为本人未完成的任务数，`user_pending_count` 为本人跨池已入队且仍为 `PENDING` 的任务数。`task_limit` 和 `task_remaining` 使用 `user_pending_count` 口径。
Slurm 队列查询失败时可能返回 `Slurm queue status unavailable`，队列计数不可确认时为 `null`。

请求：

```json
{
  "type": "query_queue",
  "login": "example-user", "password": "<PASSWORD>",
  "workflow_id": "20261210-080000-compute-00000000000000000000000000000001"
}
```

返回示例：

```json
{
  "type": "queue",
  "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
  "observed_at": "2026-12-10T08:00:00+00:00",
  "job_count": 3,
  "pending_count": 2,
  "running_count": 1,
  "task_count": 1,
  "user_task_count": 1,
  "user_pending_count": 1,
  "submitter_waiting": 1,
  "task_limit": 8,
  "task_remaining": 7,
  "task_list": [
    {"task_id": "task-0", "job_id": 101, "state": "QUEUED", "queued": true, "queue_reason": "JobHeldUser", "queue_position": 2}
  ]
}
```

### `query_user_status` — 查询本人权限、配额、资源和活动任务统计

可通过 `pool` 选择资源视图，缺省 local。仅显示权限允许的资源；不允许所选资源池时不查询节点，`nodes` 为空数组。

请求：

```json
{
  "type": "query_user_status",
  "login": "example-user", "password": "<PASSWORD>"
}
```

返回示例：

```json
{
  "type": "user_status",
  "user": "demo-user",
  "compute_enabled": true,
  "allowed_pools": ["local"],
  "allowed_gpu_models": ["example_gpu"],
  "allowed_nodes": ["demo-node"],
  "gpu_limit": 2,
  "gpu_model_limits": {"example_gpu": 2},
  "task_limit": 8,
  "max_task_minutes": 1440,
  "observed_at": "2026-12-10T08:00:00+00:00",
  "user_task_count": 1,
  "user_pending_count": 1,
  "task_remaining": 7,
  "submitter_waiting": 1,
  "running_task_count": 0,
  "running_workflow_count": 0,
  "running_workflows": [],
  "cpu_used": 0,
  "memory_used_mib": 0,
  "gpu_used": 0,
  "gpu_model_used": {},
  "gpu_committed": 0,
  "gpu_model_committed": {},
  "gpu_dispatch_remaining": 2,
  "gpu_model_dispatch_remaining": {"example_gpu": 2},
  "effective_gpu_limit": 2,
  "effective_gpu_model_limits": {"example_gpu": 2},
  "gpu_policy_observed_at": "2026-12-10T07:59:50+00:00",
  "gpu_policy_source": "last_authenticated_submission",
  "gpu_model_remaining": {"example_gpu": 2},
  "gpu_remaining": 2,
  "nodes": [
    {
      "node": "demo-node",
      "state": "IDLE",
      "partitions": ["gpu"],
      "cpu": {"total": 32, "allocated": 0, "unallocated": 32},
      "memory_mib": {"total": 65536, "allocated": 0, "unallocated": 65536},
      "users": [],
      "executor_connected": true,
      "gpu": {
        "models": {"example_gpu": 1},
        "total": 1,
        "allocated_indices": [],
        "drained_indices": [],
        "free_indices": [0],
        "automatic_drained_indices": [],
        "devices": [
          {
            "index": 0,
            "model": "example_gpu",
            "state": "free",
            "user": null,
            "executor_state": "free",
            "slurm_allocated": false,
            "slurm_drained": false,
            "automatic_drained": false
          }
        ],
        "observation_fresh": true,
        "observation_age_seconds": 1.0
      }
    }
  ]
}
```

主要字段：

- `compute_enabled`、`allowed_pools`、`allowed_gpu_models`、`allowed_nodes`、`gpu_limit`、`gpu_model_limits`、`task_limit`、`max_task_minutes` 是本次认证返回的有效权限。
- `task_remaining = max(0, task_limit - user_pending_count)`。`running_workflows` 每项为 `{"workflow_id":"…","task_count":1,"task_ids":["task-0"]}`，仅含已开始执行或收到进度、尚未结束且状态非未知的任务。
- `cpu_used`、`memory_used_mib`、`gpu_used`、`gpu_model_used` 统计实际分配且尚不能确认释放的资源；`gpu_remaining`、`gpu_model_remaining` 按本次认证限额和实际用量计算；无法确认的统计以 `null` 表示，不以请求量或 0 代替。
- 私有池的 `gpu_committed`、`gpu_model_committed` 表示 CS Core 为本人预占的 GPU 总量和各型号数量。独占任务有多个候选节点时，预占总量和各型号数量分别取最大值，实际分配后按选中节点调整。
- `effective_gpu_limit`、`effective_gpu_model_limits` 和 `gpu_policy_observed_at` 记录私有池最近一次认证提交的额度和时间。`gpu_dispatch_remaining` 和 `gpu_model_dispatch_remaining` 是扣除预占后的可用额度。尚无提交记录时，这些字段为 `null`。
- 机构池的 `gpu_committed`、`gpu_model_committed` 使用实际分配量，`gpu_dispatch_remaining` 和 `gpu_model_dispatch_remaining` 使用本次认证额度扣除实际用量后的余量。
- `nodes` 中 CPU 和内存分别以 CPU 数量、MiB 统计，`unallocated` 是总量减已分配量（不小于 0）。
  `gpu` 包括型号数量、已分配/Drain/未分配且未 Drain 的索引、自动 Drain 索引、各卡状态以及执行器观测新鲜度。
  每卡 `state` 为 `busy`、`failed`、`drained`、`free` 或 `unknown`；`free_indices` 不保证执行器已确认空闲。
  `user` 只在能够确认唯一占用用户时给出；`executor_state` 是执行器最近观测，可能已过期。观测需要执行器在线且距最近采样小于 9 秒才算新鲜。
  节点状态不可读时仍输出该授权节点的 `UNKNOWN` 行，CPU/内存/GPU 总量为 `null`，索引与设备数组为空；不能把未知视为可用。

### `query_history` — 查询本人已完成工作流的持久化记录

可选：`workflow_id`（字符串）。省略则返回本人所有已完成工作流，不分页；指定则返回一个元素的数组。
未完成、未确认完成、其他用户的工作流不会作为历史结果返回；指定此类 ID 会返回未找到错误。
历史记录可在控制器重启后继续查询。历史任务字段为固定投影，
不包含实时任务的 `queued`、`waiting`、`submitter_waiting`、`queue_position`、`workflow_id` 或 `allocation_end_observed_at`；
历史字段缺失时以 `null` 表示。

请求：

```json
{
  "type": "query_history",
  "login": "example-user", "password": "<PASSWORD>",
  "workflow_id": "20261210-055950-compute-00000000000000000000000000000002"
}
```

返回示例：

```json
{
  "type": "history",
  "workflows": [
    {
      "workflow_id": "20261210-055950-compute-00000000000000000000000000000002",
      "success": true,
      "finished_at": "2026-12-10T07:00:05+00:00",
      "report_dir": "/example/core/result/20261210-055950-compute-00000000000000000000000000000002",
      "delivery": {"status": "skipped"},
      "task_list": [
        {
          "task_id": "task-0",
          "job_id": 100,
          "executor_name": "demo-node",
          "state": "PASSED",
          "requested_resources": {"cpus": 4, "memory": "8G", "gpus": 1, "minutes": 60},
          "allocation": {"cpus": 4, "gpus": 1, "memory_mib": 8192},
          "queue_seconds": 10.0,
          "elapsed_seconds": 3580.0,
          "progress": {},
          "exit_code": 0,
          "error": null,
          "allocation_started_at": "2026-12-10T06:00:00+00:00",
          "allocation_ended_at": "2026-12-10T07:00:00+00:00",
          "worker_started_at": "2026-12-10T06:00:10+00:00",
          "deadline_epoch": null,
          "hard_deadline_epoch": null,
          "gpu_committed": {},
          "result_dir": "/example/core/result/20261210-055950-compute-00000000000000000000000000000002/demo-node/100",
          "wait_reason": null
        }
      ]
    }
  ]
}
```

### `query_user_info` — 管理员查询指定用户的聚合信息

必填：`user_id`（字符串）。可选：`cursor`（上一页的 `next_cursor`，首次省略）、`limit`（整数，默认 100，范围 1～1000）。
由独立权限服务的 `query_user_permission` 授权；普通用户无权调用。不存在的目标用户返回 `user_not_found`。
返回目标用户的有效权限（`permission`）、个人状态（`status`，结构与 `query_user_status` 一致）、未完成工作流（`active_workflows`，元素与 `query_workflow.workflows` 一致）以及分页历史记录（`history.workflows`，元素与 `query_history.workflows` 一致）。
分页按 `workflow_id` 字符串升序，返回严格大于 `cursor` 的记录；`next_cursor` 为本页最后一条记录的 `workflow_id`，没有后续记录时为 `null`。

请求：

```json
{
  "type": "query_user_info",
  "login": "example-admin", "password": "<PASSWORD>",
  "user_id": "demo-user",
  "limit": 100
}
```

返回示例：

```json
{
  "type": "user_info",
  "requester": "demo-admin",
  "user": "demo-user",
  "permission": {
    "user": "demo-user",
    "role": "user",
    "compute_enabled": true,
    "allowed_pools": ["local"],
    "allowed_gpu_models": ["example_gpu"],
    "allowed_nodes": [],
    "gpu_limit": 2,
    "gpu_model_limits": {"example_gpu": 2},
    "task_limit": 8,
    "max_task_minutes": 1440
  },
  "status": {
    "type": "user_status",
    "user": "demo-user",
    "compute_enabled": true,
    "allowed_pools": ["local"],
    "allowed_gpu_models": ["example_gpu"],
    "allowed_nodes": [],
    "gpu_limit": 2,
    "gpu_model_limits": {"example_gpu": 2},
    "task_limit": 8,
    "max_task_minutes": 1440,
    "observed_at": "2026-12-10T08:00:00+00:00",
    "user_task_count": 0,
    "task_remaining": 8,
    "submitter_waiting": 0,
    "running_task_count": 0,
    "running_workflow_count": 0,
    "running_workflows": [],
    "cpu_used": 0,
    "memory_used_mib": 0,
    "gpu_used": 0,
    "gpu_model_used": {},
    "gpu_committed": 0,
    "gpu_model_committed": {},
    "gpu_dispatch_remaining": null,
    "gpu_model_dispatch_remaining": null,
    "effective_gpu_limit": null,
    "effective_gpu_model_limits": null,
    "gpu_policy_observed_at": null,
    "gpu_policy_source": "last_authenticated_submission",
    "gpu_model_remaining": {"example_gpu": 2},
    "gpu_remaining": 2,
    "nodes": []
  },
  "active_workflows": [],
  "history": {
    "workflows": [],
    "next_cursor": null
  }
}
```

### `query_usage` — CPU/GPU 资源时长统计

必填：`start_time`、`end_time`，必须是带时区的 ISO 8601 时间字符串（例如 `2026-12-10T08:00:00+08:00` 或 `2026-12-10T00:00:00Z`），且开始时间小于结束时间。
统计时将分配时间与请求的半开区间 `[start_time, end_time)` 求交集，并以 UTC 返回时间。
可选：`scope` 和 `user_id`。

| `scope` | 权限 | `user_id` | 统计范围 |
| --- | --- | --- | --- |
| `self`（默认） | 普通认证用户 | 不允许 | 当前用户 Compute 用量 |
| `user` | 管理权限 | 必填 | 指定用户 Compute 用量 |
| `all` | 管理权限 | 不允许 | 所有用户 Compute + CI 用量（按来源分开，不能混为同一份） |

资源秒数是实际已分配的资源数量乘以时间（秒），小时数除以 3600，不是 GPU 利用率、CPU 时间或账单金额。
统计以持久化分配记录为依据，不用任务申请资源或等待时间替代实际用量。

- `confirmed`：已确认开始和结束的分配。
- `provisional`：开始已确认、仍能确认活动的分配，暂以上报统计的当前时间为结束。
- `estimated`：使用不完整、未确认或观测到的起止时间进行估计。
- `unknown_records`：分配事实不完整、无法确认或历史记录缺失的任务及原因（可能包含部分已估计记录）；`unknown_record_count` 为列表长度，不能将其视作零消耗。
- 每种可信度都返回总计和五种分组：`by_user`、`by_node`、`by_user_node`、`by_gpu_model`、`by_gpu_device`。GPU 模型和设备维度中的 CPU 统计为 0。
  `coverage_from`、`coverage_until` 表示该来源可统计分配记录的时间覆盖范围（未必等于请求窗口），无记录时为 `null`。

请求：

```json
{
  "type": "query_usage",
  "login": "example-user", "password": "<PASSWORD>",
  "start_time": "2026-12-10T06:00:00Z",
  "end_time": "2026-12-10T07:00:00Z",
  "scope": "self"
}
```

返回示例：

```json
{
  "type": "usage",
  "scope": "self",
  "user": "demo-user",
  "start_time": "2026-12-10T06:00:00+00:00",
  "end_time": "2026-12-10T07:00:00+00:00",
  "observed_at": "2026-12-10T08:00:00+00:00",
  "sources": {
    "compute": {
      "confirmed": {
        "cpu_resource_seconds": 14400,
        "gpu_resource_seconds": 3600,
        "cpu_hours": 4.0,
        "gpu_hours": 1.0,
        "by_user": [
          {
            "user": "demo-user",
            "cpu_resource_seconds": 14400,
            "gpu_resource_seconds": 3600,
            "cpu_hours": 4.0,
            "gpu_hours": 1.0
          }
        ],
        "by_node": [
          {
            "node": "demo-node",
            "cpu_resource_seconds": 14400,
            "gpu_resource_seconds": 3600,
            "cpu_hours": 4.0,
            "gpu_hours": 1.0
          }
        ],
        "by_user_node": [
          {
            "user": "demo-user",
            "node": "demo-node",
            "cpu_resource_seconds": 14400,
            "gpu_resource_seconds": 3600,
            "cpu_hours": 4.0,
            "gpu_hours": 1.0
          }
        ],
        "by_gpu_model": [
          {
            "user": "demo-user",
            "node": "demo-node",
            "model": "example_gpu",
            "cpu_resource_seconds": 0,
            "gpu_resource_seconds": 3600,
            "cpu_hours": 0.0,
            "gpu_hours": 1.0
          }
        ],
        "by_gpu_device": [
          {
            "user": "demo-user",
            "node": "demo-node",
            "model": "example_gpu",
            "index": 0,
            "cpu_resource_seconds": 0,
            "gpu_resource_seconds": 3600,
            "cpu_hours": 0.0,
            "gpu_hours": 1.0
          }
        ]
      },
      "provisional": {
        "cpu_resource_seconds": 0,
        "gpu_resource_seconds": 0,
        "cpu_hours": 0.0,
        "gpu_hours": 0.0,
        "by_user": [],
        "by_node": [],
        "by_user_node": [],
        "by_gpu_model": [],
        "by_gpu_device": []
      },
      "estimated": {
        "cpu_resource_seconds": 0,
        "gpu_resource_seconds": 0,
        "cpu_hours": 0.0,
        "gpu_hours": 0.0,
        "by_user": [],
        "by_node": [],
        "by_user_node": [],
        "by_gpu_model": [],
        "by_gpu_device": []
      },
      "coverage_from": "2026-12-10T06:00:00+00:00",
      "coverage_until": "2026-12-10T07:00:00+00:00"
    }
  },
  "unknown_records": [],
  "unknown_record_count": 0
}
```

`scope: "all"` 时，最外层 `user` 为 `null`，`sources` 另含 `ci`，结构与 `compute` 相同。
`unknown_records` 非空时单条记录的格式如下（未确认信息为 `null`）：

```json
{
  "source": "compute",
  "user": "demo-user",
  "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
  "task_id": "task-0",
  "job_id": 101,
  "node": null,
  "started_at": null,
  "ended_at": null,
  "observed_at": null,
  "end_observed_at": null,
  "reason": "actual allocation resources unavailable"
}
```

### `status` — 管理员全局资源和工作流快照

可通过 `pool` 选择资源池，缺省 local。Compute TLS/TCP 入口和 CI Socket 使用同一处理逻辑，并通过独立权限服务的 `query_status_permission` 验证管理权限；拥有 CI Socket 并不表示拥有管理员权限。

请求：

```json
{
  "type": "status",
  "login": "example-admin", "password": "<PASSWORD>"
}
```

返回示例：

```json
{
  "type": "status",
  "success": true,
  "snapshot": {
    "version": 1,
    "observed_at": "2026-12-10T08:00:00+00:00",
    "partitions": {
      "gpu": {"state": "UP", "priority_tier": "1", "exclusive": "NO"}
    },
    "nodes": [
      {
        "node": "demo-node",
        "state": "IDLE",
        "partitions": ["gpu"],
        "cpu": {"total": 32, "allocated": 0, "unallocated": 32},
        "memory_mib": {"total": 65536, "allocated": 0, "unallocated": 65536},
        "users": [],
        "executor_connected": true,
        "gpu": {
          "models": {"example_gpu": 1},
          "total": 1,
          "allocated_indices": [],
          "drained_indices": [],
          "free_indices": [0],
          "automatic_drained_indices": [],
          "devices": [
            {
              "index": 0,
              "model": "example_gpu",
              "state": "free",
              "user": null,
              "executor_state": "free",
              "slurm_allocated": false,
              "slurm_drained": false,
              "automatic_drained": false,
              "manual_drained": false,
              "resume_pending": false
            }
          ],
          "observation_fresh": true,
          "observation_age_seconds": 1.0
        },
        "features": [],
        "exclusive_owner": false,
        "ci_general": false,
        "drain": {"manual_drained": false, "manual_reason": null, "native_drained": false},
        "capacity": {
          "cpu_limit": 32,
          "memory_limit_mib": 65536,
          "actual_cpu": 32,
          "actual_memory_mib": 65536,
          "applied": true,
          "apply_state": "applied"
        }
      }
    ],
    "jobs": [
      {
        "job_id": "101",
        "partitions": ["gpu"],
        "state": "PENDING",
        "nodes": null,
        "reason": "Resources"
      }
    ],
    "workflows": [
      {
        "workflow_id": "20261210-080000-compute-00000000000000000000000000000001",
        "user": "demo-user",
        "source": "compute",
        "task_list": [
          {
            "task_id": "task-0",
            "job_id": 101,
            "state": "QUEUED",
            "wait_reason": null,
            "gpu_committed": {"example_gpu": 1},
            "allocation": {},
            "allocation_started_at": null,
            "allocation_ended_at": null
          }
        ]
      }
    ]
  }
}
```

- `snapshot.partitions` 是分区名称到分区状态的映射，`priority_tier` 与 `exclusive` 来自 Slurm 字符串（没有值时为 `null`）。
- `snapshot.nodes` 包含已登记节点的全量资源信息，除个人节点投影字段以外，还包括 `features`、`exclusive_owner`、`ci_general`；启用节点管理模块时还含 `drain`、`capacity`，及每卡的 `manual_drained`、`resume_pending`。
  `capacity` 记录配置的 CPU/内存上限、实际容量、是否应用成功、应用阶段以及可选的 `error`。
  `apply_state` 可能为 `waiting_drain`、`draining`、`blocked`、`applying`、`failed`、`applied` 或 `unknown`。
- `snapshot.jobs` 为全局 Slurm 队列（`job_id` 在此为字符串；不是查询任务返回的整数 ID），`reason` 只保留调度原因代码或 `Other`，不返回自由格式原因或优先级。
- `snapshot.workflows` 同时包含未完成的 Compute 和 CI 工作流以及恢复的工作流，其 `source` 为 `compute` 或 `ci`；任务可能尚未分配 Slurm Job，`job_id` 为 `null`，并且任务投影中的部分字段可能不存在。
- `status` 使用独立的错误格式，而不是一般控制接口的 `accepted: false`：

```json
{
  "type": "status",
  "success": false,
  "error": "permission_denied"
}
```

其他可能的错误包括 `invalid status request`、`invalid_credentials`、`invalid permission response`、`permission service unavailable`、`Slurm resource status unavailable`。

## 5. 节点与 GPU 管理（管理员）

以下六项操作仅在 Compute TLS/TCP 入口上提供。每次请求都必须携带有效的管理员 `login` 和 `password`（权限服务返回 `role: "admin"`）；普通用户会收到 `{"accepted": false, "error": "permission_denied"}`。控制器必须启用节点管理服务，否则返回 `node administration unavailable`。

| `type` | 必填业务字段 | 返回 `type` | 用途 |
| --- | --- | --- | --- |
| `drain_node` | `node`, `reason` | `resource_state` | 暂停整节点的新资源分配 |
| `resume_node` | `node` | `resource_state` | 解除本服务的手动节点维护限制 |
| `drain_gpu` | `node`, `gpu_index`, `reason` | `resource_state` | 暂停指定节点上单张 GPU 的新资源分配 |
| `resume_gpu` | `node`, `gpu_index` | `resource_state` | 解除单张 GPU 的手动维护意图 |
| `set_node_capacity` | `node`, `cpu_limit`, `memory_limit_mib` | `node_capacity` | 保存节点可分配 CPU 和内存上限 |
| `apply_node_capacity` | `node` | `node_capacity` | 启动已保存上限的应用流程 |

所有操作均针对控制器配置中已知的单个执行节点。`gpu_index` 是 Slurm 的 GPU 整数索引，不是 GPU 型号或设备路径。`reason` 必须是非空（去除首尾空白后）、不超过 1024 字符且不含 ASCII 32 以下控制字符的字符串。这里的节点名、容量、用户和密码均为虚构示例。

### `drain_node` — 暂停节点分配

请求：

```json
{"type":"drain_node","login": "example-admin", "password": "<PASSWORD>","node":"demo-node","reason":"Scheduled maintenance"}
```

返回示例（仍有 CPU 分配，节点进入排空状态）：

```json
{
  "type": "resource_state",
  "accepted": true,
  "node": "demo-node",
  "manual_drained": true,
  "effective_state": "draining",
  "allocation_blocked": true,
  "block_reasons": ["node_drained", "manual"],
  "observed_at": "2026-01-01T12:00:00+00:00"
}
```

该操作持久化维护意图，阻止新调度，但不会主动取消现有任务。没有已分配 CPU 时，已进入 DRAIN 的节点可显示为 `"drained"`。

### `resume_node` — 恢复节点分配

请求：

```json
{"type":"resume_node","login": "example-admin", "password": "<PASSWORD>","node":"demo-node"}
```

返回示例：

```json
{
  "type": "resource_state",
  "accepted": true,
  "node": "demo-node",
  "manual_drained": false,
  "effective_state": "available",
  "allocation_blocked": false,
  "block_reasons": [],
  "observed_at": "2026-01-01T12:30:00+00:00"
}
```

仅解除本服务管理的节点维护状态（以及已经具备解除条件的超时保护）。容量应用未完成、任务超时释放未确认、其他故障或维护保护仍然有效时，不会强制解封。解除节点的手动维护意图并不保证节点或其 GPU 均可重新分配。

### `drain_gpu` — 暂停单张 GPU 分配

请求：

```json
{"type":"drain_gpu","login": "example-admin", "password": "<PASSWORD>","node":"demo-node","gpu_index":0,"reason":"GPU maintenance"}
```

返回示例（GPU 观测正常，仅有人工维护阻塞）：

```json
{
  "type": "resource_state",
  "accepted": true,
  "node": "demo-node",
  "gpu_index": 0,
  "manual_drained": true,
  "effective_state": "drained",
  "allocation_blocked": true,
  "block_reasons": ["manual"],
  "observed_at": "2026-01-01T12:00:00+00:00"
}
```

只对指定 GPU 保存手动维护意图，确认 Slurm 的 GPU drain 状态，不主动结束正在该卡上执行的任务。

### `resume_gpu` — 恢复单张 GPU 分配

请求：

```json
{"type":"resume_gpu","login": "example-admin", "password": "<PASSWORD>","node":"demo-node","gpu_index":0}
```

返回示例（节点与 GPU 均允许重新分配）：

```json
{
  "type": "resource_state",
  "accepted": true,
  "node": "demo-node",
  "gpu_index": 0,
  "manual_drained": false,
  "effective_state": "available",
  "allocation_blocked": false,
  "block_reasons": [],
  "observed_at": "2026-01-01T12:30:00+00:00"
}
```

如果 GPU 忙碌或缺少新鲜的空闲观测，服务可能先解除手动维护意图，但保留实际 drain 等待后台检查。例如：

```json
{
  "type": "resource_state",
  "accepted": true,
  "node": "demo-node",
  "gpu_index": 0,
  "manual_drained": false,
  "effective_state": "drained",
  "allocation_blocked": true,
  "block_reasons": ["automatic_or_unknown", "manual_native_drain_pending"],
  "observed_at": "2026-01-01T12:30:00+00:00"
}
```

外部设置的 GPU drain、节点故障或维护状态等也可能阻止该卡继续分配。

#### `resource_state` 字段

| 字段 | 含义 |
| --- | --- |
| `accepted` | 本次管理操作已处理成功，不代表资源已经空闲可用。 |
| `node` | 目标节点。 |
| `gpu_index` | 目标 GPU 索引；仅 GPU 操作返回。 |
| `manual_drained` | 本服务的手动维护意图是否仍有效。 |
| `effective_state` | 节点：`draining`、`drained`、`failed`、`available`；GPU：`drained`、`unknown`、`available`。 |
| `allocation_blocked` | 当前是否存在阻止分配的维护或保护条件。应优先检查此字段，而不能仅检查 `manual_drained`。 |
| `block_reasons` | 阻塞原因列表，可能包含 `manual`（人工维护）、`node_drained`（节点已 drain）、`node_fault_or_maintenance`（节点故障/维护）、`automatic_or_unknown`（GPU 自动限制或观测不足）、`external_gpu_drain`（外部 GPU drain）、`manual_native_drain_pending`（手动意图已解除，实际 drain 待恢复）。 |
| `observed_at` | UTC ISO 8601 观测时间。 |

### `set_node_capacity` — 保存节点资源上限

请求：

```json
{"type":"set_node_capacity","login": "example-admin", "password": "<PASSWORD>","node":"demo-node","cpu_limit":8,"memory_limit_mib":16384}
```

返回示例（已保存配置，当前仍为原容量）：

```json
{
  "type": "node_capacity",
  "accepted": true,
  "node": "demo-node",
  "configured": true,
  "applied": false,
  "apply_state": "waiting_drain",
  "cpu_limit": 8,
  "memory_limit_mib": 16384,
  "actual_cpu": 16,
  "actual_memory_mib": 32768
}
```

`cpu_limit` 是正整数逻辑 CPU 数，不能超过扣除基础预留后的 CPU 数，且必须是每物理核心的线程数的整数倍。`memory_limit_mib` 是 MiB 单位的正整数，不能超过扣除基础内存预留后的容量。

该操作修改目标节点的本地 inventory 配置并记录应用状态，不修改 GPU 数量或原有硬件拓扑，也不会直接执行节点 drain。若实际容量已经与配置一致，可能立即返回 `"applied": true`；若节点已经处于本服务管理的安全 drain 状态，后台调和流程可以继续应用新配置。配置内容、硬件拓扑不一致或存在未完成的容量事务时，操作可能被拒绝。

### `apply_node_capacity` — 应用已保存的资源上限

请求：

```json
{"type":"apply_node_capacity","login": "example-admin", "password": "<PASSWORD>","node":"demo-node"}
```

返回示例（实际容量与目标不符，已启动 drain）：

```json
{
  "type": "node_capacity",
  "accepted": true,
  "node": "demo-node",
  "configured": true,
  "applied": false,
  "apply_state": "draining",
  "cpu_limit": 8,
  "memory_limit_mib": 16384,
  "actual_cpu": 16,
  "actual_memory_mib": 32768
}
```

操作使用 inventory 中已保存的容量上限，不接受新的 CPU/内存参数。服务会在确认资源已释放且满足安全条件时后台应用配置，并验证 Slurm 实际容量。配置成功后节点仍保持 drain，需要由管理员执行 `resume_node` 恢复分配。目标与实际容量一致时，该接口可直接返回：

```json
{
  "type": "node_capacity",
  "accepted": true,
  "node": "demo-node",
  "configured": true,
  "applied": true,
  "apply_state": "applied",
  "cpu_limit": 8,
  "memory_limit_mib": 16384,
  "actual_cpu": 8,
  "actual_memory_mib": 16384
}
```

#### `node_capacity` 字段

- `configured`：期望容量已记录。
- `applied`：实际容量与期望值一致，且没有未完成的容量应用事务。
- `cpu_limit` / `memory_limit_mib`：期望 CPU 数和内存上限。
- `actual_cpu` / `actual_memory_mib`：Slurm 实际有效 CPU 数和可分配内存（MiB）。
- `apply_state`：`waiting_drain`（等待 drain）、`draining`（等待排空）、`applying`（应用中）、`applied`（已应用）、`blocked`（安全条件不满足）、`failed`（应用失败）。中间状态应通过管理员 `status` 查询节点的 `capacity` 对象追踪；没有容量配置/观测时，`status` 中也可能显示 `unknown`。
- `error`：可选字段，记录未应用时的错误原因。

`accepted: true` 或 `configured: true` 不能替代 `applied: true` 作为容量应用完成的判断依据。

### `cancel_user_tasks` — 批量取消指定用户的 Compute 任务（管理员）

请求（必填 `type`、`login`、`password`、`user_id`）：

```json
{"type":"cancel_user_tasks","login": "example-admin", "password": "<PASSWORD>","user_id":"demo-user"}
```

该接口仅允许有效管理员凭据。服务在调用开始时确定指定用户的当前 Compute 任务和相关恢复记录，不涉及其他用户、CI 任务、调用后新提交的任务；对已经终止的任务跳过，对无法确认控制上下文的恢复任务报告失败，不使用未验证的历史 Slurm Job ID 执行取消。

返回示例（包含一次成功请求、一次跳过和一次失败）：

```json
{
  "type": "cancel_user_tasks",
  "accepted": true,
  "user_id": "demo-user",
  "tasks": [
    {
      "workflow_id": "demo-workflow",
      "task_id": "task-0",
      "state": "CANCELLED",
      "cancel_requested": true,
      "error": null
    },
    {
      "workflow_id": "demo-workflow",
      "task_id": "task-1",
      "state": "PASSED",
      "cancel_requested": false,
      "error": null
    },
    {
      "workflow_id": "demo-recovered-workflow",
      "task_id": "task-0",
      "state": "UNKNOWN",
      "cancel_requested": false,
      "error": "recovered task control context unavailable"
    }
  ],
  "counts": {
    "requested": 1,
    "skipped": 1,
    "failed": 1
  }
}
```

- `tasks` 按任务记录取消处理结果；没有目标任务时是空数组。
- `state` 是处理后的任务状态（无法确认时可为 `UNKNOWN`），`cancel_requested` 表示是否已经标记取消请求，并不保证任务立即结束。
- `counts.requested` 是确认已请求取消的任务数，`counts.skipped` 是跳过的终态任务数，`counts.failed` 是无法确认取消请求或控制上下文的任务数。
- 单个任务失败不影响其他任务处理。即使 `accepted: true`，也需要检查 `counts` 和各任务的 `error`。

## 6. 服务日志查询

### `query_service_logs` — 查询 Scheduler / Executor 服务日志

仅限管理员，返回服务自身的运行日志，而不是 Task 控制台或 workflow 的持久化事件日志。对应 CLI：`query-service-logs` / `service-logs`。

请求（除 `type`、`login` 和 `password` 外均可选）：

```json
{
  "type": "query_service_logs",
  "login": "example-user", "password": "<PASSWORD>",
  "start_time": "2026-12-10T00:00:00Z",
  "end_time": "2026-12-11T00:00:00Z",
  "limit": 100
}
```

| 参数 | 限制及含义 |
| --- | --- |
| `start_time` | ISO 8601 含时区的时间，包含该时间；省略则从保留范围开始。 |
| `end_time` | ISO 8601 含时区的时间，不包含该时间；如两者均指定，结束必须晚于开始。 |
| `limit` | 整数 1–1000，默认 100。 |
| `cursor` | 上一页返回的非空 `next_cursor` 字符串，原样传回，同一查询应保持时间筛选条件一致；第一页面省略该字段。 |

返回：

```json
{
  "type": "service_logs",
  "logs": [
    {
      "seq": 15,
      "time": "2026-12-10T08:00:10.000000Z",
      "source": "scheduler",
      "node": "controller",
      "level": "INFO",
      "message": "Job 101 state ALLOCATED"
    },
    {
      "seq": 16,
      "time": "2026-12-10T08:00:20.000000Z",
      "source": "scheduler",
      "node": "controller",
      "level": "INFO",
      "message": "Job 101 state PASSED"
    }
  ],
  "next_cursor": null,
  "available_from": "2026-12-10T08:00:10.000000Z",
  "available_until": "2026-12-10T08:00:20.000000Z",
  "collected_at": null,
  "gaps": [
    {
      "node": "demo-node",
      "collected_at": null,
      "gap": null,
      "error": "collection unavailable",
      "pending": 0
    }
  ]
}
```

- `logs` 按 `(time, seq)` 升序；`source` 为 `scheduler` 或 `executor`，`level` 为 DEBUG / INFO / WARNING / ERROR / CRITICAL，`message` 最长 2048 字符。
- `next_cursor=null` 表示当前查询已无下一页；分页固定首次查询的记录上界，排除新写入的记录。游标可能因日志保留策略而失效。
- `available_from` / `available_until` 是全局当前保留日志的最早/最晚时间，而非本页或时间筛选范围；无记录时为 null。
- `collected_at` 为各节点中最新一次日志收集时间，无成功收集为 null。`gaps` 是收集失败、重启/历史缺失、仍有待收集日志或从未成功收集的节点；`pending` 为 0 或 1。结果为空不等于集群没有发生事件。
- 失败示例：`{"accepted":false,"error":"invalid log query limit"}`、`{"accepted":false,"error":"permission_denied"}`。

## 7. CI Socket 接口

`../submitter/ci/server.py` 实现 CI Runner 内部入口，与普通 Compute TLS/TCP 入口分开，仅识别 `submit`、`status` 两种首条请求，以及已提交连接上的 `cancel` 控制消息。CI 提交使用服务部署时的本地 Socket 访问权限，不使用普通算例的平台账号和密码；管理查询 `status` 仍须个人管理员凭据。

### `submit` — 提交 CI workflow

请求：

```json
{
  "type": "submit",
  "ci_workflow_context": {
    "workflow_started_at": "20261210-080000",
    "repository_name": "demo-project",
    "workflow_name": "Unit tests",
    "ci_checkout_dir": "/example/checkout",
    "device_filter": [],
    "reporting": {"version": 1}
  },
  "ci_task_list": [
    {
      "task_id": "unit-0",
      "command": ["python", "-m", "pytest", "--junitxml=results/junit.xml"],
      "resources": {"cpus": 2, "gpus": 0, "memory": "2G", "minutes": 10},
      "env": {},
      "group": "unit",
      "reports": {"junit": ["results/junit.xml"]}
    }
  ]
}
```

- `ci_workflow_context` 必须包含 `workflow_started_at`（格式 YYYYMMDD-HHMMSS）、`repository_name`、`workflow_name`、`ci_checkout_dir`（控制端存在的 checkout 目录）。
- 可选 `device_filter` 为 device feature 字符串数组；支持 `reporting` 通用报告协议（version 必须为 1），或旧式 `workflow_report_steps`（命令及环境变量对象数组），二者不能同时使用。
- `ci_task_list` 必须非空；每项必填 `task_id`、非空字符串数组 `command`、`resources`；Task ID 必须合法且互不重复，独占任务所在 workflow 只能包含一个 Task。可选 `env`、`task_inputs`。
- CI `resources` 的 CPU/GPU/memory/minutes 等基本字段与 Compute 相同，但 CI 由部署端控制分区、account/qos 等选项，并不使用普通用户的计算授权准入。
- 使用通用报告时，每项必须声明非空 `group` 和 `reports`（对象允许 `junit`、`pytest_events`、`coverage`、`artifacts`）；指定 `junit` 时须为非空相对路径/通配模式数组，其他报告文件为相对路径，artifacts 为名称到相对路径的映射。若任务声明 coverage 文件，则 `reporting.coverage` 需提供工具 `version`、已存在的相对配置路径 `config`、百分比阈值 `minimum`（0–100）。
- CI 由控制器自行从 checkout 制作源码快照，无需客户端追加 tar 包。客户端还可在上下文中提供 `selection`，收到 `submitted` 时由 CI CLI 保存选测记录。

成功接收后第一条响应：

```json
{
  "type": "submitted",
  "workflow_id": "20261210-080000-demo-project-Unit-tests-22222222222222222222222222222222",
  "report_dir": "/example/results/ci-run-001"
}
```

之后在同一连接上持续接收前述 `log`、`progress`、`console`、`result`。最终结果的外层结构同前述 Compute 的 `result`；通用报告协议的 `job_results` 元素多出 `group` 字段。

提交校验失败等 CI Socket 异常的响应格式：

```json
{
  "type": "result",
  "workflow_id": "",
  "success": false,
  "report_dir": "",
  "job_count": 0,
  "errors": ["CI task list is empty"]
}
```

### `cancel` — 取消当前 CI workflow

仅用于同一次 `submit` 的已建立 Socket 连接：

```json
{"type":"cancel"}
```

不需要填写 workflow ID；它只关联此连接所提交的 workflow。CI 的连接必须保持到最终结果：连接 EOF 或 cancel 请求都会触发未结束 workflow 的取消处理。没有独立的 `cancel` 接收确认；服务端关闭该连接，客户端不应假定必定从这条连接收到最终结果。不同于 Compute，CI 的断线本身就是取消条件。

### `status` — 管理员资源快照（CI Socket）

```json
{"type":"status","login": "example-user", "password": "<PASSWORD>"}
```

与 Compute 的 `status` 使用同一处理函数，返回同样的 `{"type":"status","success":true,"snapshot":{...}}` 结构（详见 `status` 查询定义）。无需提交 CI workflow。CI 本地 Socket 访问权限本身不等于管理员授权。

```json
{"type":"status","success":false,"error":"permission_denied"}
```

## 8. 节点 inventory 内部接口

[node_inventory.py](node_inventory.py) 是部署脚本、节点管理逻辑共用的 Python/TOML 内部接口，而不是新增 socket `type`。对外容量调整应通过 `set_node_capacity` 和 `apply_node_capacity`；不存在直接上传或读取完整 inventory 的公开 JSON 请求。

| Python 函数 | 输入 | 返回值 / 作用 |
| --- | --- | --- |
| `read_inventory(path)` | inventory TOML 路径 | 解析后的 Python dict |
| `capacity_config(node)` | 单节点硬件拓扑、基础资源保留及可选目标容量 | 容量配置 dict（见下例） |
| `render_capacity(original, node, cpu, memory)` | TOML 文本、节点名、目标 CPU / 内存 | `(更新后的 TOML 文本, 容量配置 dict)`，不写文件 |
| `set_capacity(path, node, cpu, memory)` | inventory 路径、节点名、目标 CPU / 内存 | 容量配置 dict，原子写回目标节点表 |
| `install_inventory(source, target)` | 新 inventory 路径、安装目标路径 | `None`；校验并写入，保留仍存在的节点已保存的运行期容量限制 |
| `node_arguments(name, node, features=None)` | 节点名、配置、可选特征 | Slurm 动态节点创建所需参数字符串列表 |
| `cpu_indices(value, total)` | CPU 保留编号字符串、逻辑 CPU 总数 | CPU 编号集合（Python set） |
| `durable_write(path, data)` | 文件路径、bytes | `None`；临时文件写入、fsync、原子替换 |

`capacity_config()` 和 `set_capacity()` 返回的 dict 可序列化为如下 JSON。例如虚构节点拥有 8 个逻辑 CPU、8192 MiB 内存，配置 6 个 CPU、6144 MiB 可调度容量，无基础保留且每核心一个线程：

```json
{
  "cpu_limit": 6,
  "memory_limit_mib": 6144,
  "cpu_spec_list": "6,7",
  "mem_spec_limit_mb": 2048
}
```

容量必须是正整数，CPU 限制需符合整核心单位（`threads_per_core` 的整数倍），并且不能超过扣除基础保留后的硬件可用容量；内存上限也不能超过扣除基础内存保留后的可用容量。原有硬件拓扑、基础保留以及其他节点的 TOML 配置保持不变。上述内部接口失败时抛出 Python 异常，而不是返回 socket 错误 JSON。

## 9. 实现与维护索引

| 源码 | 协议职责 |
| --- | --- |
| [submission_protocol.py](submission_protocol.py) | 请求字段、JSONL 编解码、校验、CI Socket 路径及 Compute TLS/TCP 连接 |
| [compute_queries.py](compute_queries.py) | 普通查询、集群快照、用户信息、批量取消与用量统计 |
| [node_admin.py](node_admin.py) | 节点/GPU 管理、容量应用及操作结果 |
| [node_inventory.py](node_inventory.py) | inventory 容量计算、校验与持久化 |
| [compute/server.py](../submitter/compute/server.py) | Compute 请求分发，调用算例提交器处理准入和源码包，转发事件流 |
| [ci/server.py](../submitter/ci/server.py) | CI 请求分发，调用 CI 提交器，处理连接取消和状态查询 |
| [scheduler.py](../submitter/scheduler.py) | 共享调度器、任务状态、事件、资源分配及历史记录 |
| [permission_client.py](../submitter/permission_client.py) | 控制端调用独立权限服务 |
| [submitter/test/](../submitter/test/) | 请求、响应、授权边界、查询以及管理行为的离线测试 |

变更接口时应同步更新请求字段声明、客户端、服务端、相关测试以及本文；不要把实际节点 inventory、平台账号和密码或环境中的绝对路径写入文档。
