# ComputeResource 客户端使用指南

## 配置客户端

CLI 使用交付目录 `user/local_server/compute_submitter.py`，开发仓库中的入口为 `ComputeResource_V4/compute_client/compute_client.py`。在仓库根目录安装或更新本地 Python SDK，即可使用下文的格式化接口。

```bash
python3 -m pip install .
```

从[客户端模板](../templates/client/compute_client.toml.example)创建 `~/.config/compute/compute_client.toml`，文件权限设为 `0600`。控制器地址须与 TLS 证书中的地址一致。`tls_ca_file` 可以是绝对路径，也可以相对于配置文件所在目录。

```toml
controller_host = "server.example.invalid"
controller_port = 8766
tls_ca_file = "controller-ca.pem"
```

在 `~/.netrc` 中添加与 `controller_host` 完全匹配的条目。主机名不带端口。使用权限服务登记的用户名和签发的密码，PyPI 使用同一主机名时共用此条目。将 TOML 和 `.netrc` 的权限都设为 `0600`。TOML 不再接受 `token`。

```text
machine server.example.invalid
login example-user
password REPLACE_WITH_ISSUED_PASSWORD
```

SDK、源码版和交付版 CLI 共用默认路径。显式传入的 SDK `config=` 或 CLI `--config` 优先于 `COMPUTE_CLIENT_CONFIG` 环境变量，二者都未设置时使用默认路径。个人配置放在任务源码目录之外。

下面的 CLI 命令使用这两个变量，按本机安装位置修改即可。

```bash
compute_client=/path/to/user/local_server/compute_submitter.py
compute_config="$HOME/.config/compute/compute_client.toml"
```

## 提交前查看自己的队列

**建议在提交新任务前先查看自己的队列**，确认是否已有相同算例在等待或运行。

```bash
python3 "$compute_client" --config "$compute_config" query-workflow
```

工作区提供 `query_queue.py` 时，可用 `python3 query_queue.py` 查看本人在各池 Slurm 排队的任务。列表包含 Slurm Job ID 和排队原因。从列表中复制 `workflow_id` 和 `task_id` 即可操作指定任务。

`user_pending_count` 是本人跨算例池的 Slurm `PENDING` 任务数。`task_limit` 限制这一数量，任务获得分配后即释放排队名额。

私有池按用户限制同时使用的 GPU 总数和各型号数量。单个任务超限会被拒绝。若只是其他任务占满额度，新任务仍取得 Slurm Job ID，Core 会在额度释放后自动放行。已放行的任务等待空闲设备时也会预占额度。查看 `queue_reason` 可了解排队原因。

`CS.Queue_Display()` 从工作区 `submit.py` 已有的本机记录读取入口路径和调用时间。记录目录为 `$XDG_STATE_HOME/ComputeResource/submissions`，缺省使用 `~/.local/state/ComputeResource/submissions`。缺少记录时，入口显示 `未记录`，并尝试从 `workflow_id` 提取控制器受理时间。

| CLI 命令 | 用途 |
| --- | --- |
| `query-workflow [workflow_id]` | 查询本人的活动工作流，也可指定一个工作流 |
| `query <workflow_id> <task_id>` | 查询一个任务的状态、Slurm 排队原因和队列位置 |
| `query-queue <workflow_id>` | 查看指定工作流中各任务的队列位置，其中 `pending_count` 是整个算力池的 Slurm 排队数 |
| `user-status` | 查看本人排队数量、排队余量和资源额度 |
| `history [workflow_id]` | 查询本人的已结束工作流 |

## 查询与取消的 CLI 和 Python API

在仓库根目录运行控制程序，继续使用同一份个人配置。

```bash
compute_control=ComputeResource_V4/ci_client/compute_control.py
python3 "$compute_control" --config "$compute_config" queue
python3 "$compute_control" --config "$compute_config" device-status
```

| 子命令 | Python API | 用途 |
| --- | --- | --- |
| `queue` | `CS.user_queue()` | 查询本人在各算例池的 Slurm 排队任务 |
| `device-status [--pool POOL]` | `CS.user_device_status(pool=...)` | 查看授权设备、资源使用量及额度 |
| `cancel-task WORKFLOW_ID TASK_ID` | `CS.cancel_task(workflow_id, task_id)` | 取消一个指定任务 |
| `cancel-workflow WORKFLOW_ID` | `CS.cancel_workflow(workflow_id)` | 取消指定工作流中所有尚未结束的任务，包括运行中的任务 |

上表的 Python API 返回字典，支持用 `config=` 指定个人配置。设备查询省略 `pool` 时使用默认算例池。

需要在终端查看结果时，可直接调用[格式化接口](compute-quickstart.md#6-python-api-列表)。它们默认向标准输出打印中文摘要，也可用 `stream=` 指定输出流。返回值和异常与原接口一致。

```python
import ComputeResource as CS

queue = CS.Queue_Display()
status = CS.Device_Display()
records = CS.History_Display(days=7)
```

`user_queue()` 返回 `user_pending_count`、`task_limit`、`task_remaining` 和 `task_list`。列表中的每个条目包含工作流和任务 ID。读取不到完整排队快照时，`user_pending_count` 为 `None`。

`CS.history()` 返回最近 7 天结束的本人工作流列表，按结束时间从新到旧排列。每条记录包含 `workflow_id`、`finished_at`、`success` 和 `task_list`。可用 `days=` 修改查询范围。

```python
import json
import ComputeResource as CS

print(json.dumps(CS.history(days=7), ensure_ascii=False, indent=2))
```

**以下两个接口都会实际发起取消，运行中的任务也会受影响。** `CS.Task_CancelAndDisplay(workflow_id, task_id)` 取消单个任务并显示回执。`CS.Workflow_CancelAndDisplay(workflow_id)` 取消该工作流中所有未结束的任务并逐项显示回执。

工作流取消保留历史记录，返回的 `task_results` 列出逐任务回执。个别任务的取消请求可能失败，可逐条查看原因。`accepted` 表示各项取消请求均已受理或相应任务已结束，`CANCELLING` 表示仍在处理，`CANCELLED` 表示已取消。单任务取消直接返回该任务的回执。

## 提交任务

CLI 和 SDK 使用相同的计划结构。`source.root` 是本地待打包目录，命令在计算节点解包后的目录中运行。`environment.python_path` 填计算节点上的解释器绝对路径。省略 `source.include` 时会打包整个目录，填写后只打包列出的相对路径。

源码就绪后，控制器检查排队总量并向对应 Slurm 投递。`accepted` 表示控制器登记了此次提交。收到 Slurm Job ID 才能确认该任务已投递。如果超过排队上限，终态会给出原因。

以下 `plan.json` 假定 `/path/to/job` 目录内有 `run.py`。

```json
{
  "workflow_context": {
    "source": {"root": "/path/to/job"},
    "environment": {"python_path": "/path/to/compute-env/bin/python"}
  },
  "task_list": [{
    "command": ["python", "-u", "run.py"],
    "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}
  }]
}
```

在私有池运行 GPU 任务时，将上例中 `resources` 的值替换为下表中的一项。用 `gpus` 指定卡数即可。Core 根据权限和任务需求选择分区与 GPU 型号，Slurm 在同一节点上分配所需的卡。

| 任务 | `resources` |
| --- | --- |
| 单卡 | `{"cpus": 2, "gpus": 1, "memory": "2G", "minutes": 10}` |
| 三卡 | `{"cpus": 6, "gpus": 3, "memory": "8G", "minutes": 10}` |

### CLI

`submit` 从标准输入读取计划，提交事件逐行输出为 JSON。

```bash
python3 "$compute_client" --config "$compute_config" submit < plan.json
```

### Python API

`Compute_Submit` 提交并等待终态。`on_event` 接收结构化事件，可用 `Compute_Display()` 在终端分区显示运行状态和程序日志。

```python
import json
from pathlib import Path

import ComputeResource as CS

plan = json.loads(Path("plan.json").read_text(encoding="utf-8"))
result = CS.Compute_Submit(plan, on_event=CS.Compute_Display())
raise SystemExit(0 if result.get("success") is True else 1)
```

私有池 `pool="local"` 按实际分配节点选择个人 UID 或公共账号直连。机构池使用公共账号。两个公共账号执行器均没有个人身份隔离。客户端不传执行模式或 UID。程序按节点实际挂载和进程权限访问 NFS，访问失败由程序处理。

需要随报告取回的文件应写入 `os.environ["CI_JOB_RESULT_DIR"]`。该任务目录是临时目录，顶层 `console.log` 留给服务日志，`scratch/` 不参与归集。

私有池和机构池共用以下规则。Core 在 `<core_root>/result/<workflow_id>/` 归集报告，写完 `scheduler.jsonl` 后按需交付整个目录。SDK 关键字参数优先于计划内的 `workflow_context.result_dir` 和 `workflow_context.result_mode`。

| 参数 | 报告位置 |
| --- | --- |
| 省略两个参数 | 仅保存在 Core |
| `result_dir="/shared/results/run-1"` | 默认 `direct`，Core 直接写入该用户 `result_roots` 允许的目录 |
| `result_mode="ssh", result_dir="/receiver/results/run-1"` | Core 通过 SSH 写入该用户接收端的 `ssh_result_root` 下的指定目录 |

指定 `result_mode` 时必须同时指定 `result_dir`。请填写最终目录的绝对路径，父目录须已存在，目标不能与已有文件或目录重名。只有 SSH 交付需要为用户配置接收端、远端根目录和密钥。客户端不能指定接收主机、账号、密钥或执行 UID。

回执中 `success` 表示计算是否成功。`delivery.status` 为 `skipped`、`delivered`、`failed` 或 `unconfirmed`。只有 `delivered` 会在 SDK 终止回执中显示 `result_dir`。计算失败或取消也会交付已完成的报告。交付失败仍保留 Core 原件，历史查询可查看独立的交付状态。报告中的 `job_index.json` 原样保留 Core 绝对路径，用户可按节点名和 Job ID 在交付目录中查找产物。

## Ctrl+C 后如何终止一个任务

**收到 `source_received` 后，Ctrl+C 只结束当前客户端等待，已提交的任务会继续排队或运行。** SDK 的终端提示是 `[上传] 源码包已收到`。如果中断时源码仍未上传完毕，先查询任务状态。

要真正终止一个任务，通过 CLI 发送取消请求。先从队列复制两个 ID，再执行取消和状态查询。

```bash
python3 "$compute_client" --config "$compute_config" query-workflow

workflow_id='替换为工作流 ID'
task_id='替换为任务 ID'
python3 "$compute_client" --config "$compute_config" cancel "$workflow_id" "$task_id"
python3 "$compute_client" --config "$compute_config" query "$workflow_id" "$task_id"
```

`cancel` 只作用于指定任务。`CANCELLING` 表示控制器仍在处理，可继续查询，`CANCELLED` 表示取消已完成。工作区的 `python3 cancel_task.py "$workflow_id" "$task_id"` 会先查询本人的队列，仅对查询时仍在排队的任务发起取消。

如果希望继续查看输出，在新终端运行 `python3 "$compute_client" --config "$compute_config" attach "$workflow_id"`，客户端会接收连接后新增的日志。

完整命令和字段见 [Compute 协议说明](../ComputeResource_V4/protocol/README.md)。
