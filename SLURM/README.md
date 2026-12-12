# External Slurm 26.11.0（非 root）

Slurm 仅部署在提交器设备。`sackd` 和 `slurmctld` 由普通用户运行，各计算节点均为 External Node，不安装 Slurmd 或分发 Slurm 认证密钥。

## 文件

- `build.sh`：校验固定版本官方源码、编译安装到用户指定前缀。
- `deploy.py`：生成配置并运行私有认证服务及控制器，按 inventory 动态创建节点和分区。
- `gpu_topology.py`：本机只读 GPU 拓扑和 Linux 设备编号核对工具。
- `SHA256SUMS`：固定版本源码的校验值；归档来自本地 `vendor/`，安装后位于 `source/SLURM/`。

实际设备参数保存在本地 `config/inventory.toml`，示例见 `templates/inventory.toml.example`。安装后的 `source/SLURM/inventory.toml` 是部署时使用的快照。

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

在私有 Slurm 的运行前缀下创建 `etc/accounting.toml`。统一安装时，运行前缀是控制器根目录下的 `slurm/`。该文件由部署者维护。

```toml
host = "accounting.example.invalid"
port = 6819
```

启动脚本用这份配置接入已有的 SlurmDBD，启用 `AccountingStorageEnforce=limits`，并从 inventory 生成 GPU 总量和各 GRES 型号的 `AccountingStorageTRES`。SlurmDBD 需使用兼容的 Slurm 版本、支持 MariaDB 的构建，以及和私有控制器匹配的 `auth/slurm` 密钥。现有普通用户构建脚本提供连接 SlurmDBD 的客户端组件，数据库服务由部署者另外提供。未配置 Accounting 时，CI 仍可启动，普通 GPU 算例的额度检查会报告缺少 Accounting。

在 SlurmDBD 注册 inventory 中的 `cluster_name`，并给 CI 提交账号保留其默认 Slurm Account。为每位普通算例用户创建独立 Slurm Account，将运行提交器的 Unix 账号加入这些 Account，并在 `compute_submitter.toml` 的 `[users.<用户名>]` 下填写对应 `account`。在各 Account 的关联上设置 `GrpTRES`，例如 `gres/gpu=2,gres/gpu:example-gpu=2`。总量和分型号限额需与权限服务一致，型号使用实际 GRES 名称。提交器账号需要能够用 `sacctmgr show association` 读取该 Account 的关联。权限服务额度调整时，同步更新 Slurm 的 Accounting 限额。

升级前先暂停普通算例投递，处理仍使用旧 Account 的排队和运行作业，再启用新的 Account 归属，以便所有在运行的普通 GPU 作业都纳入正确的用户额度。升级后，从同一 Slurm 实例检查 `scontrol show config` 的记账与限额配置、Account 的 `GrpTRES`，以及 `squeue` 中 GPU 超出并发额度的作业是否仍持有 Job ID 并等待分配。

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
