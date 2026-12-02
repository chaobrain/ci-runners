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

## 专用独占分区

使用 inventory 的可选 `priority_tier`（默认 1）和 `exclusive = "NODE"`
配置高优先级整节点分区。分区可以与普通分区引用相同物理节点，仍按
同一个 Slurm 资源池分配，不另开调度器。高优先级只影响等待任务顺序，
不启用抢占。整节点独占任务可使用 `memory = "0"` 申请节点全部可调度内存。
实际节点名单、CPU/GPU 和内存数保持在本地 inventory 中。
