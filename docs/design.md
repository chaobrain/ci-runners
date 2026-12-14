# 普通算例的 Slurm 排队与 GPU 配额

- 当前算例池和机构池的源码就绪后直接向对应 Slurm 投递。源码上传、校验和回执核实是提交过程状态。Slurm 分配资源前，使用 Job ID 和 Slurm 原因展示排队状态。
- 私有池按 GPU 型号汇总同一节点上的卡数和用户额度。同型号的卡可以分属多个物理拓扑组。任务只需申请卡数，Slurm 保留每张卡的设备映射与 CPU 亲和信息，执行器只开放实际分配的卡。
- 权限服务继续提供每个用户的 `task_limit`。它覆盖该用户通过 ComputeResource 提交到各池且目前为 Slurm `PENDING` 的普通算例。在向 Slurm 投递前按提交者串行检查整批任务。运行与报告归集阶段释放排队名额。回执不明时，先核实先前的提交结果，再接受同用户可能超限的新投递。
- 私有池由 CS Core 按用户合并计算各工作流的 GPU 总量和各型号用量。单任务超限时拒绝提交。独占任务按整机 GPU 校验。并发额度暂满时，Core 用 `--hold` 提交任务，保留 Job ID 和排队名额。额度足够时自动放行。已放行的任务即使仍在等待硬件，也预占额度，直到确认任务结束及资源释放。详见[私有池配额](../SLURM/README.md#普通算例的-gpu-并发额度)。
- 机构池继续通过 SlurmDBD 和专属 Account 的 `GrpTRES` 控制 GPU 并发。CI 使用现有提交策略，不占用个人额度。

验收覆盖本地和机构投递、GPU 额度未释放时仍收到 Job ID、CPU 入队、排队总量与并发提交、取消与回执核实、Slurm 排队原因和私有 Slurm 的 `sbatch --external` 模式。

## 用户工作区模板

首次导出时，`user/workspace` 包含 A–E 五个独立算例、输入生成器、提交和查询工具。模板不指定用户、解释器、节点或共享目录。A、B、C 从本地生成的输入中只打包本任务所需的文件。产物写入 `CI_JOB_RESULT_DIR`，由 Core 按统一规则归集。再次导出时保留整个已有工作区。

## Python SDK 的中文输出

- `Queue_Display`、`Device_Display`、`History_Display` 分别调用 `user_queue`、`user_device_status`、`history`。`Task_CancelAndDisplay` 和 `Workflow_CancelAndDisplay` 分别调用 `cancel_task` 和 `cancel_workflow`，会发起真实取消请求。
- 每个接口将中文摘要写入 `stream`（默认标准输出），原样返回底层接口的结果并沿用其异常。入口和调用时间只从本机已有的提交记录补充，缺失时单独标注。取消回执区分请求受理、正在取消和最终状态。

## 普通算例的身份与结果交付契约

- Core 继续向权限服务查询提交者的身份和额度。私有池按实际分配节点的 `compute_mode` 派发普通算例。默认 `user_uid` 使用个人身份，显式配置 `shared_direct` 的节点用公共账号直接运行。Core 与节点能力必须一致，客户端不能选择执行身份。机构池仍由共享账号走机构 Slurm。CI 保留原入口及执行方式。
- 私有池两种节点共用 Core 的 Slurm 分配。公共账号直连节点按分配绑核，优先用用户级 systemd 限制内存，无法实施时在任务日志提示内存仅参与调度。取消与超时清理该任务进程组。
- 程序按进程实际权限访问路径，调度不判断 NFS 可用性。用户身份执行器使用 ACL 交接产物。两个公共账号执行器只将任务输出目录设为 `0777`，同账号任务没有 UID 隔离。
- 私有池和机构池的普通 Workflow 都先在 Core 归集报告。Core 写入 `finished` 后，未指定 `result_dir` 的报告只保留在 Core。指定目录时默认由 Core 直写，显式选择 `result_mode="ssh"` 时也须指定目录。两池共用目录授权和防覆盖检查。回执分开表示计算与交付结果。
- 升级前核对节点身份、启动程序及交付配置，先完成旧任务。历史 Workflow 的 result_dir 仍是原报告位置。

详见[用户执行](workflow-user-execution.md)和[结果交付](workflow-result-delivery.md)。
