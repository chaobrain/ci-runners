# ComputeResource 作业速查

从刚拉取的仓库开始，下面用私有池的 1 核 CPU 作业跑通首次提交。请先确认管理员已开通你的 CS 账号和私有池额度，并提供个人 `.netrc`、客户端 `compute_submitter.toml` 和公共 CA 证书 `controller-ca.pem`。**仓库不包含个人凭据和实际部署的证书。**

## 1. 准备客户端

### 1.1 在仓库根目录安装 SDK

进入包含 `pyproject.toml` 和 `ComputeResource_V4/` 的仓库根目录。下面的命令在同一个 Bash 终端按顺序执行。提交机需要 Python 3.13 或更高版本。

```bash
repo="$PWD"
python3 --version
python3 -m venv "$HOME/.venvs/compute"
source "$HOME/.venvs/compute/bin/activate"
python3 -m pip install .
python3 -c 'import ComputeResource as CS; print(CS.__file__)'
```

最后一行打印 SDK 的安装路径即表示导入成功。拉取新版源码后，在该环境中回到仓库根目录重新执行 `python3 -m pip install .`。

**关于可编辑安装**：正确语法是 `python3 -m pip install -e .`。当前版本在 Python 3.14 的干净环境中安装成功后，导入时仍会报 `No module named 'ComputeResource._client'`。若已这样安装，请在仓库根目录执行 `python3 -m pip install --force-reinstall .`，再验证导入。

### 1.2 初始化连接和个人凭据

把管理员发放的三个文件放在个人目录中，以下假设放在 `~/Downloads/compute/`。将 `bundle` 改为实际目录。首次配置后文件位置如下。

```text
~/
├── .netrc
└── .config/compute/
    ├── compute_submitter.toml
    └── controller-ca.pem
```

```bash
bundle="$HOME/Downloads/compute"
cfg="$HOME/.config/compute"
mkdir -p "$cfg"
install -m 600 "$bundle/compute_submitter.toml" "$cfg/compute_submitter.toml"
install -m 644 "$bundle/controller-ca.pem" "$cfg/controller-ca.pem"
if [ -f "$HOME/.netrc" ]; then
    echo '已有 ~/.netrc，请按下文合并 Compute 条目'
else
    install -m 600 "$bundle/.netrc" "$HOME/.netrc"
fi
chmod 600 "$HOME/.netrc"
```

若已有 `~/.netrc`，用编辑器将发放文件中 Compute 对应的 `machine`、`login`、`password` 条目合入，已有同名主机时更新原条目，保留 PyPI 等其他配置。`machine` 填与 `controller_host` 一致的主机名或 IP，不带端口。凭据不要放入源码目录。

只有地址和证书时，可在仓库根目录用 [客户端模板](../templates/local_server.toml.example) 创建 `~/.config/compute/compute_submitter.toml`。已收到客户端配置的用户跳过此步。将示例地址替换为管理员提供的、与证书匹配的地址。

```toml
controller_host = "CONTROLLER_HOST"
controller_port = 8766
tls_ca_file = "controller-ca.pem"
```

相对证书路径以 TOML 所在目录为准。`127.0.0.1` 指提交机自身，只有该机本地端口能访问 Core 时才可使用。仓库中的 `templates/compute_submitter.toml.example` 是服务端监听配置，不能用作客户端配置。

### 1.3 验证连接和额度

SDK 默认读取上述个人配置。下面同时设置环境变量，让源码版 CLI 也读取同一份文件。新开终端时，回到仓库根目录执行本段命令即可恢复环境。

```bash
repo="$PWD"
source "$HOME/.venvs/compute/bin/activate"
export COMPUTE_SUBMITTER_CONFIG="$HOME/.config/compute/compute_submitter.toml"
client="$repo/ComputeResource_V4/compute_client/compute_client.py"
control="$repo/ComputeResource_V4/ci_client/compute_control.py"
python3 -c 'import ComputeResource as CS; CS.Device_Display(); CS.Queue_Display()'
```

确认能看到本人获准的设备和额度。首次使用时队列为空是正常的。用 CLI 也可执行 `python3 "$client" user-status` 查额度，或 `python3 "$client" query-workflow` 查本人排队及运行中的工作流。

### 1.4 创建个人 NFS 工作区

请各位先在 NFS 挂载点下的 `chaobrain_compute/share_space/workspace/` 创建以自己用户名命名的目录，之后在个人目录中准备代码和数据、提交作业、整理结果。将下方 `nfs` 改为实际挂载点。以下命令只在首次准备时复制示例，已有同名目录时保留原文件。

```bash
nfs=/实际的/NFS挂载点
work="$nfs/chaobrain_compute/share_space/workspace/$(id -un)"
mkdir -p "$work"
cd "$work" || exit 1
if [ ! -e CPU_task_E_Slurm ]; then
    cp -R "$repo/examples/workspace/CPU_task_E_Slurm" .
fi
ls CPU_task_E_Slurm/run.py
```

更多 GPU 和机构 Slurm 示例见[工作区模板](../examples/workspace/README.md)。

## 2. 提交作业

**提交前先确定 Python 解释器路径**

- **使用设备上的环境**。建议先让 AI 逐台检查目标设备上的 Python 解释器，确认作业账号能执行该解释器并导入所需依赖。提交时将对应设备上的解释器绝对路径填入 `workflow_context.environment.python_path`。
- **使用 NFS 共享环境**。也可以将 Python 解释器和依赖安装在 NFS 上。各设备挂载路径一致时可共用同一个 `python_path`，但启动 Python 和导入依赖可能比使用本地磁盘慢很多。

下面用仅依赖 Python 标准库的[算例 E](../examples/workspace/CPU_task_E_Slurm/run.py)在私有池验证 CPU 计算和节点主机名。程序未读到环境变量 `SLURM_JOB_ID` 时会显示“未知”。要验证机构 Slurm，请将 `pool` 改为 `"institution"`，并在 `resources` 中用 `partition` 指定获准的 CPU 分区。

在上一步的个人工作区保存以下内容为 `plan.json`。先确认目标节点可用 `/usr/bin/python3`。首次提交默认只在 Core 保留报告。**若需要取回文件，请在提交前按第 4 节配置结果目录。**

```json
{
  "workflow_context": {
    "source": {"root": "CPU_task_E_Slurm"},
    "environment": {"python_path": "/usr/bin/python3"},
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

也可以将以下代码保存为个人工作区中的 `submit_cpu.py`，执行 `python3 submit_cpu.py`。已用 CLI 提交时不要重复执行。

```python
import json
from pathlib import Path
import ComputeResource as CS

plan = json.loads(Path("plan.json").read_text(encoding="utf-8"))
reply = CS.Compute_Submit(plan, on_event=CS.Compute_Display())
print(reply)
```

算例 E 正常结束时会输出计算节点和 CPU 平方和 `333383335000`。一次提交生成一个 `workflow_id`，其中每个任务有自己的 `task_id`。撤销单个任务需要这两个 ID。Slurm 的 `job_id` 用来核对调度记录。

## 3. 查看和撤销作业

从提交回执或 `query-workflow` 复制 ID。在另一个终端操作时，先按第 1.3 节恢复环境。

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

**提交时选好交付目录。** 若管理员已授权你的 NFS 个人目录直写，可在该目录运行 `pwd` 获取绝对路径，在第 2 节 `plan.json` 的 `"pool": "local"` 上一行加入 `"result_dir": "/个人目录的绝对路径/run-001",`，将路径替换成 Core 上可见的实际路径。JSON 不会展开 `$HOME` 或 `~`。

私有池和机构池都先将报告归集到 Core。省略 `result_dir` 时只在 Core 保存，客户端没有事后下载命令。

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
