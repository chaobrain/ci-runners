# Workflow 结果交付

## 1. 报告归集

私有池和机构池共用同一个 Core。Core 主动通过 SSH 收取任务报告，私有执行器按 Workflow 打包，机构执行器按任务打包。无论[任务以何种身份执行](workflow-user-execution.md)，最终都由 Core 向用户交付。

Core 登记 Workflow 时创建结果目录，收齐报告后写出任务索引和汇总日志，最后在 `scheduler.jsonl` 写入并同步 [`finished` 事件](../ComputeResource_V4/submitter/scheduler.py)。

```text
<core_root>/result/<workflow_id>/
├── scheduler.jsonl       # Core 写入的登记、任务状态和最终 finished 事件
├── job_index.json        # Core 生成的任务索引
├── console.log           # Core 汇总的 Workflow 控制台日志
└── <节点名或算力池名>/
    └── <job_id>/
        ├── console.log   # 执行节点记录的单个 Job 日志
        └── ...           # 从该 Job 的 CI_JOB_RESULT_DIR 回收的文件
```

## 2. 交付方式

两池都在 Core 写完报告后按同一规则处理。未指定交付参数时，报告只保留在 Core，无需配置用户 SSH 接收端或专用密钥。

| 提交参数 | Core 的操作 |
| --- | --- |
| 指定 `result_dir`，省略 `result_mode` 或设为 `"direct"` | 在 Core 可访问的 `result_roots` 下复制完整目录，按提交者 UID 授予读取权限 |
| 指定 `result_dir` 和 `result_mode="ssh"` | 将完整目录打包，经 SSH 发给该用户预设的 `ssh_target`，由接收端解包到 `ssh_result_root` 下的指定目录 |

指定 `result_mode` 时必须提供 `result_dir`。`result_dir` 是最终目录的绝对路径，父目录须已存在且位于获准根目录内。两种方式都在目标父目录暂存完整报告，完成后一次发布，不覆盖已有文件或目录。具体权限和 SSH 配置见 [Core 部署](../deployment/core.md)。

交付保留 Core 报告中的相对路径与文件内容，包括 `scheduler.jsonl` 中的 `finished` 事件。`job_index.json` 中的 Core 绝对路径保持原样，可按节点名或算力池名和 Job ID 在交付目录中查找产物。

## 3. 回执和历史记录

计算成功、失败或取消后，Core 都会按请求交付完整报告并保留原件。回执中的 `success` 独立表示计算结果。交付状态单独保存在报告目录之外，见[收尾](../ComputeResource_V4/submitter/compute/delivery.py)和[接收端](../ComputeResource_V4/protocol/result_receiver.py)。

| `delivery.status` | 含义 |
| --- | --- |
| `skipped` | 未指定交付目标 |
| `delivered` | 交付成功，回执包含目标路径 |
| `failed` | 交付失败，可在 Core 核对原件 |
| `unconfirmed` | 有交付计划，但无法读取独立状态文件 |

新记录用 `delivery` 保存交付计划。直写计划记录提交时确认的 UID。Core 重启后按该 UID 授予读取权限，若原先授权的根目录已被撤销，则保留原件并标记交付失败。旧记录里的 `result_dir` 仍指原报告位置，历史查询沿用该路径，已有文件不迁移。
