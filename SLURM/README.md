# External Slurm 26.11.0（非 root）

Slurm 仅部署在提交器设备。`sackd` 和 `slurmctld` 由普通用户运行，各计算节点均为 External Node，不安装 Slurmd 或分发 Slurm 认证密钥。

## 文件

- `build.sh`：校验固定版本官方源码、编译安装到用户指定前缀。
- `deploy.py`：生成配置并运行私有认证服务及控制器，按 inventory 动态创建节点和分区。
- `gpu_topology.py`：本机只读 GPU 拓扑和 Linux 设备编号核对工具。
- `SHA256SUMS`：固定版本源码的校验值；归档来自本地 `vendor/`，安装后位于 `source/SLURM/`。

实际设备参数保存在本地 `config/inventory.toml`，示例见 `templates/controller/inventory.toml.example`。安装后的 `source/SLURM/inventory.toml` 是部署时使用的快照。

## 构建和运行

通常使用 [统一部署入口](../deployment/README.md)。构建需要编译工具、libjwt 和 json-c 开发文件；可通过 `--deps-prefix` 使用普通用户的私有依赖目录，不需要 sudo 或系统级服务。

也可以在仓库的 `SLURM/` 或控制器已部署的 `source/SLURM/` 中单独运行：

```bash
bash build.sh --prefix /path/to/slurm --jobs 8
python3 deploy.py --prefix /path/to/slurm configure
python3 deploy.py --prefix /path/to/slurm run
```

独立构建使用同目录或仓库 `vendor/` 的 Slurm 归档；`--inventory` 可指定替代资源清单。

`run` 前台管理认证服务及控制器。启动后动态登记 External 节点与分区，按 Ctrl-C 或 SIGTERM 停止。提交器运行前可加载 `deploy.py --prefix /path/to/slurm env` 输出的 `SLURM_CONF` 与私有 sack socket 环境。认证密钥位于运行前缀，由控制器本地生成且不纳入 Git。

默认分区由提交器配置决定；Slurm 只负责资源分配，各节点实际 CPU/GPU 映射和 worker 执行由执行器负责。

## 普通算例的 GPU 并发额度

**私有池由 CS Core 管理个人 GPU 额度，无需 SlurmDBD 或个人 Slurm Account。** 权限服务提供 `gpu_limit` 和 `gpu_model_limits`，Core 按同一用户最近一次认证提交的额度，在私有池各节点和工作流之间合并计算。CI 不占用个人额度。

- 单个任务申请超过总量或对应型号上限时，Core 拒绝提交。独占任务按整机核算。若有多个候选节点，Core 分别按总卡数的最大值和各型号卡数的最大值预占，Slurm 选定节点后按实际分配调整。
- 任务本身合规但用户剩余额度不足时，Core 用 `sbatch --external --hold` 提交。任务保留 Job ID，计入 `task_limit` 的排队数，等待额度期间不预占 GPU 额度。`queue_reason` 保留 Slurm 报告的原因，例如 `JobHeldUser`。
- 额度足够时，Core 预占相应额度，自动用 `scontrol release` 放行被挂起的任务。已放行的任务等待物理资源时仍占额度。Core 确认任务退出和资源释放后归还额度。不要手工放行等待额度的作业。
- Core 重启时会从账本恢复额度。若任务日志已有明确的清理完成记录，Core 会补记额度释放。状态仍为 `UNKNOWN` 的旧任务保留已有预占，需人工核实。Core 不会重新投递或自动接管重启前的挂起作业。

**部署与迁移**　升级前让私有池旧 GPU 作业结束，保留 `persistent/allocation_ledger.jsonl`。升级后用同一用户提交两个合计超过额度的任务，确认后者取得 Job ID，在前者释放额度后自动获得调度资格。

私有池管理员可按需在 `controller.toml` 的 `[compute.users.<user_id>]` 指定 `account`，Core 将其作为 `--account` 传给 Slurm。已配置的 Slurm 限制仍会生效。

### 可选的私有 Slurm 记账

如需连接已有 SlurmDBD，在私有 Slurm 运行前缀下配置 `etc/accounting.toml`。统一安装时，前缀是控制器根目录下的 `slurm/`。

```toml
host = "accounting.example.invalid"
port = 6819
```

配置记账后，启动脚本启用 `AccountingStorageEnforce=limits`，并从 inventory 生成 GPU 总量和各 GRES 型号的 `AccountingStorageTRES`。SlurmDBD 版本和 `auth/slurm` 密钥须与私有控制器兼容。注册 inventory 中的 `cluster_name`，保留提交账号的有效关联和 CI 默认账户。

[机构池](../ComputeResource_V4/executor/slurm/README.md)仍要求机构 SlurmDBD 和用户专属 Account。机构执行器按权限服务的总量和型号额度校验 `GrpTRES`。

## 专用独占分区

使用 inventory 的可选 `priority_tier`（默认 1）和 `exclusive = "NODE"`
配置高优先级整节点分区。分区可以与普通分区引用相同物理节点，仍按
同一个 Slurm 资源池分配，不另开调度器。高优先级影响等待任务顺序和预约资格，
不启用抢占。整节点独占任务可使用 `memory = "0"` 申请节点全部可调度内存。
只有同时设置 `priority_tier > 1` 和 `exclusive = "NODE"` 的分区可建立
backfill 未来预约。普通 CPU、GPU 和仅申请满额 CPU 的任务不建立未来预约，
满足实际资源要求且不妨碍 Pool 预约时仍可立即分配。部署器为所有分区生成 `PriorityJobFactor`
（高优先级整节点分区为 1，其余为 0），以 `PriorityWeightPartition=10000`
和 `bf_min_prio_reserve=5000` 区分预约资格，不新增 inventory 字段。
这一策略不改变实际 CPU、内存、GPU 分配、设备 drain 或独占生命周期，
也不启用抢占。已有控制器的更新及验证步骤见
[Pool 预约策略升级操作](../docs/pool-reservation-operations.md)。
实际节点名单、CPU/GPU 和内存数保持在本地 inventory 中。
