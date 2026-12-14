# Workflow 结果交付方案

## 1. 交付对象

普通算例在 Core 完成归集后，交付对象是现有的整个 `<core_root>/result/<workflow_id>/` 目录。SSH 回传和直接写入都使用这份已完成的目录，保留其中的相对路径和文件内容。

私有池可混用个人身份节点与公共账号直连节点，整个 Workflow 仍按私有池规则交付。机构池用共享账号运行和收包。Core 统一由服务账号写入、打包和发起最终 SSH。 [用户身份执行方案](workflow-user-execution.md)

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

交付保留 `scheduler.jsonl`、`job_index.json` 及各任务子目录。`job_index.json` 中已有的 Core 绝对路径随文件原样交付，用户侧可以按树中的相对位置找到对应产物。

## 2. 旧 Workflow 兼容

旧版提交时若提供 `result_dir`，Core 会提前创建该目录，并将任务报告、实时日志、索引和汇总日志写到那里。`scheduler.jsonl` 仍保存在 Core。读取旧记录时沿用登记事件中的 `result_dir`，不搬迁历史文件。

新版登记记录使用独立的 `delivery` 字段。节点到 Core 的 SSH tar 只包含执行节点的报告。用户交付的来源是 Core 汇总完成的目录。

## 3. Core 写入及交付顺序

1. Core 登记 Workflow 时创建 `<core_root>/result/<workflow_id>/`，并将其设为新 Workflow 的报告写入位置。节点回收的任务文件、实时日志和调度日志统一写入这个目录。
2. Core 完成报告归集，写出 `job_index.json` 和汇总 `console.log`，再向 `scheduler.jsonl` 写入并同步最终的 `finished` 事件。以此时目录中已落盘的全部文件为交付内容。 [最终状态写入](../ComputeResource_V4/submitter/scheduler.py)
3. 在同一个 Workflow 的收尾流程中判断是否交付。私有池省略目标时结果留在 Core，指定目标时按 direct 或 ssh 交付。机构池强制 SSH，拒绝指定 result_dir 或 direct，提交前检查接收端与预设根目录配置。
4. Core 保留原结果目录。交付结果在目录之外记录，回执明确区分算例结果和交付结果。目标写入失败时，Core 目录仍可用于核对和重新交付。

私有池的 `result_dir` 表示最终目录。`result_mode` 默认为 `direct`，在 Core 可见的 `result_roots` 内选定路径。`ssh` 使用独立的 `ssh_target` 和 `ssh_result_root`，远端路径不要求挂载到 Core。具体配置见 [Core 部署](../deployment/core.md)。

## 4. 交付方式

| 方式 | 目标位置 | 交付过程 |
| --- | --- | --- |
| SSH 回传 | 提交程序所在机器上，本次指定且获准的目录 | Core 将已落盘的整个 Workflow 目录打包，经 SSH 发送到获准的接收端。接收端解包完整后发布目录，再确认交付 |
| 直接写入 | Core 可访问的文件系统上，本次指定且位于获准结果根下的目录 | Core 在目标父目录暂存整份目录，完整复制后发布。用户从共享路径读取最终结果 |

两种方式都以本次 Workflow 的 Core 目录为源，都在目标发布一份完整目录。目标已存在时返回冲突，避免覆盖其他结果。直接写入时，实际写入身份须能访问目标并创建目录，用户须能读取交付文件。SSH 模式需确认接收主机、账号和获准的目录，并用受控凭据访问该目标。远程路径按接收端的授权范围校验，直接写入路径按 Core 可见的文件系统校验。

## 5. 修改范围与兼容处理

| 位置 | 调整 |
| --- | --- |
| Workflow 登记 | 新 Workflow 固定使用 Core 结果目录。将请求中的目标位置保存为交付信息，移除提前创建外部报告目录及对应的同步、回滚分支 |
| 报告写入 | 沿用当前实时日志、节点报告解包、任务索引和日志汇总代码，统一使用 Core 结果目录 |
| 最终回执 | Core 完成落盘后执行所选交付，并明确返回交付是否成功。客户端按交付结果展示目标路径 |
| 历史查询和恢复 | 旧记录里的 `result_dir` 继续按原报告位置解释。新交付目标使用独立字段，历史查询仍可定位已有结果 |

回执中 `success` 独立表示算例结果。`delivery.status` 取值为 `skipped`、`delivered`、`failed` 或 `unconfirmed`。只有成功交付才带目标路径。带有交付计划但缺少独立状态文件的记录显示为未确认。见[收尾](../ComputeResource_V4/submitter/compute/delivery.py)和[接收端](../ComputeResource_V4/protocol/result_receiver.py)。

## 6. 验收要点

| 场景 | 预期结果 |
| --- | --- |
| 私有池未指定交付目标 | Core 默认目录包含完整报告和已结束的调度日志，用户目标侧没有新建目录 |
| 直接写入成功 | 目标目录与 Core 已完成目录的相对路径和文件内容一致，可以逐文件比较摘要 |
| SSH 回传成功 | 提交程序所在机器的目标目录包含完整结果，包括带 `finished` 事件的 `scheduler.jsonl` |
| 目标冲突、越界或交付失败 | 回执反映交付失败，已有目标保留，Core 保留完整结果 |
| 查询旧 Workflow | 仍从旧记录保存的位置找到报告 |

机构池使用预设 SSH 根目录下的 `<workflow_id>/`。每位用户仅配置一个 SSH 接收端。成功、失败及取消的计算均在完整报告落盘后尝试交付，已存在的目标不会被覆盖。交付失败保留 Core 结果与独立状态。程序自行指定的路径始终取决于执行时的实际权限。
