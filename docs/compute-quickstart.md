# ComputeResource 作业速查

请各位先在 NFS 的 `chaobrain_compute/share_space/workspace/` 下**创建以自己用户名命名的目录**。该路径相对于 NFS 挂载点。之后请在个人目录中准备代码和数据、提交作业、整理结果。

一次提交生成一个工作流（`workflow_id`），其中每个任务有自己的 `task_id`。**撤销单个任务要用这两个 ID**。Slurm 的 `job_id` 用来核对调度记录。

## 1. 准备客户端

使用 Python 3.13 或更高版本。首次使用先按[客户端配置说明](compute-client-usage.md#配置客户端)准备连接配置、CA 证书和个人 `~/.netrc`，并将凭据文件权限设为 `600`。

下方示例中的相对路径以仓库根目录为基准。在个人目录中运行时，请将 `client`、`control` 和 `source.root` 改为实际路径。

```bash
export COMPUTE_SUBMITTER_CONFIG="$HOME/.config/compute/compute_submitter.toml"
client=ComputeResource_V4/compute_client/compute_client.py
control=ComputeResource_V4/ci_client/compute_control.py
python3 "$client" user-status
python3 "$client" query-workflow
```

`user-status` 显示本人可用的设备与额度，`query-workflow` 列出本人正在排队或运行的工作流。

## 2. 提交作业

**提交前先确定 Python 解释器路径**

- **使用设备上的环境**。建议先让 AI 逐台检查目标设备上的 Python 解释器，确认作业账号能执行该解释器并导入所需依赖。提交时将对应设备上的解释器绝对路径填入 `workflow_context.environment.python_path`。
- **使用 NFS 共享环境**。也可以将 Python 解释器和依赖安装在 NFS 上。各设备挂载路径一致时可共用同一个 `python_path`，但启动 Python 和导入依赖可能比使用本地磁盘慢很多。

下面用仅依赖 Python 标准库的[算例 E](../examples/workspace/CPU_task_E_Slurm/run.py)在私有池验证 CPU 计算和节点主机名。程序未读到环境变量 `SLURM_JOB_ID` 时会显示“未知”。要验证机构 Slurm，请将 `pool` 改为 `"institution"`，并在 `resources` 中用 `partition` 指定获准的 CPU 分区。

将下面的计划保存为 `plan.json`。把 `result_dir` 改为已获授权的新目录，或删除这一行将报告仅保存在 Core。

```json
{
  "workflow_context": {
    "source": {"root": "examples/workspace/CPU_task_E_Slurm"},
    "environment": {"python_path": "/usr/bin/python3"},
    "result_dir": "/shared/results/run-001",
    "pool": "local"
  },
  "task_list": [{
    "command": ["python", "-u", "run.py"],
    "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5}
  }]
}
```

提交自己的程序时，修改本地源码目录 `source.root` 和启动命令 `command`。命令行和 Python **任选一种**，都会等待作业结束。

```bash
python3 "$client" submit < plan.json
```

使用 Python SDK 时，在仓库根目录执行 `python3 -m pip install .` 安装或更新本地版本。

```python
import json
from pathlib import Path
import ComputeResource as CS

plan = json.loads(Path("plan.json").read_text(encoding="utf-8"))
reply = CS.Compute_Submit(plan, on_event=CS.Compute_Display())
print(reply)
```

## 3. 查看和撤销作业

从提交回执或 `query-workflow` 复制 ID。在另一个终端操作时，先重新设置第 1 节的三个变量。

```bash
wid='替换为工作流 ID'
tid='替换为任务 ID'
python3 "$client" query "$wid" "$tid"   # 查看状态与排队原因
python3 "$client" query-queue "$wid"    # 查看工作流内各任务的排队位置
python3 "$client" attach "$wid"         # 查看连接后新增的日志
```

| 需要撤销的范围 | 命令 |
| --- | --- |
| 一个任务 | `python3 "$client" cancel "$wid" "$tid"` |
| 整个工作流中所有未结束的任务，包括运行中的任务 | `python3 "$control" cancel-workflow "$wid"` |

收到 `source_received`（源码包已收到）后，按 **Ctrl+C 只停止本地等待**。撤销后用 `query` 复查，`CANCELLING` 表示仍在处理，`CANCELLED` 表示已取消。整批撤销时逐项检查回执。

## 4. 取回结果

**提交时选好交付目录。** 私有池和机构池都先将报告归集到 Core。省略 `result_dir` 时只在 Core 保存，客户端没有事后下载命令。

- 默认由 Core 直写。目标须是授权范围内尚不存在的绝对路径，父目录须已存在。每次重提换用新目录。
- 使用 SSH 时在 `workflow_context` 中同时指定 `"result_mode": "ssh"` 和 `result_dir`。接收端与密钥须已在 Core 配置。
- 算例 E 只打印输出，交付后在 `<结果目录>/<节点名或池名>/<job_id>/console.log` 查看主机名和 CPU 平方和。自己的程序可将产物写入 `os.environ["CI_JOB_RESULT_DIR"]`，交付后在同一任务目录查找。

用 `python3 "$client" history "$wid"` 查结束回执。计算是否成功看 `success`，文件是否已送达看 `delivery.status`，值为 `delivered` 时查看 `delivery.path`。详见[结果交付说明](workflow-result-delivery.md)。

## 5. 注意事项

- 默认上传整个源码目录，可用 `source.include` 只列出所需文件，避免上传凭据。
- `pool` 默认为私有池 `local`，获授权后可选机构池 `institution`。CPU 任务用 `"gpus": 0`，单卡用 `"gpus": 1`，三卡用 `"gpus": 3`。多卡须在同一节点分配。
- `accepted` 表示 Core 已受理。拿到 `job_id` 表示已投递到 Slurm。私有池单任务超额度会被拒绝，临时额度不足或空闲卡不够时会排队。断线后先查状态，避免重复提交。

## 6. Python API 列表

以下为 `import ComputeResource as CS` 后的全部公开接口。除 `Compute_Display` 外均支持关键字参数 `config=` 指定配置文件。

| 接口 | 用途 |
| --- | --- |
| `CS.Compute_Submit(plan, on_event=None, result_dir=None, result_mode=None)` | 提交并等待终态。显式提供的交付参数优先于计划内的设置 |
| `CS.Compute_Display(stream=None)` | 创建用于 `on_event` 的进度和日志显示器 |
| `CS.user_device_status(pool=None)` | 查询设备、用量和额度，默认查私有池 |
| `CS.user_queue()` | 查询本人跨池排队的任务和剩余排队名额 |
| `CS.history(days=7)` | 查询本人最近 7 天结束的工作流，可调整天数 |
| `CS.cancel_task(wid, tid)` | 撤销指定任务 |
| `CS.cancel_workflow(wid)` | 撤销整个工作流中未结束的任务，返回逐项回执 |

以下五个接口调用对应的原接口，默认向标准输出打印中文摘要，返回原数据。原接口抛出的异常仍会传给调用者。`*` 后的参数需按名称传入，例如 `CS.Queue_Display(stream=log_file)`。

| 格式化接口 | 对应的原接口 |
| --- | --- |
| `CS.Queue_Display(*, config=None, stream=None)` | `user_queue` |
| `CS.Device_Display(*, pool=None, config=None, stream=None)` | `user_device_status` |
| `CS.History_Display(days=7, *, config=None, stream=None)` | `history` |
| `CS.Task_CancelAndDisplay(workflow_id, task_id, *, config=None, stream=None)` | `cancel_task` |
| `CS.Workflow_CancelAndDisplay(workflow_id, *, config=None, stream=None)` | `cancel_workflow` |

**两个 `CancelAndDisplay` 接口都会实际发起撤销，运行中的任务也会受影响。**
