# 普通算例的 Slurm 排队与 GPU 配额

- 当前算例池和机构池的源码就绪后直接向对应 Slurm 投递。源码上传、校验和回执核实是提交过程状态。Slurm 分配资源前，使用 Job ID 和 Slurm 原因展示排队状态。
- 权限服务继续提供每个用户的 `task_limit`。它覆盖该用户通过 ComputeResource 提交到各池且目前为 Slurm `PENDING` 的普通算例。在向 Slurm 投递前按提交者串行检查整批任务。运行与报告归集阶段释放排队名额。回执不明时，先核实先前的提交结果，再接受同用户可能超限的新投递。
- 投递前校验静态资源规格与节点授权。Slurm 通过认证用户专属 Account 的 `GrpTRES` 执行 GPU 总额度和各 GRES 型号的额度。每个 Slurm 实例独立执行 GPU 额度。暂时用满额度的作业保留 Job ID，在 Slurm 等待分配。独占任务计入实际分配的整机 GPU。
- 升级前先完成或取消旧账户的在途任务，避免新旧账户并行占用同一用户的 GPU。历史结果可以继续查询。CI 使用现有提交策略。

验收覆盖本地和机构投递、GPU 额度未释放时仍收到 Job ID、CPU 入队、排队总量与并发提交、取消与回执核实、Slurm 排队原因和私有 Slurm 的 `sbatch --external` 模式。部署到各 Slurm 实例需要已有的 Accounting 与用户 Account 配置。
