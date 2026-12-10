# V3 一键部署

`deploy.py` 是仓库的统一部署入口。该入口读取通用源码、本地配置和第三方依赖，临时组装安装所需文件，再直接生成目标设备上的运行目录。不会在仓库中生成或维护 `deploy/`。

## 本地配置和依赖

要分发独立目录，可先执行 `python3 deployment/deploy.py layout --root <交付目录>`。它从本仓库导出 `server/controller/`、`server/executor/`、`user/local_server/`，并在首次导出时初始化 `user/workspace/` 矩阵示例。各端的安装、配置与启动说明附在对应目录。

- `config/submitter.toml`：控制器根路径、执行器 SSH 连接及默认分区。使用 `templates/submitter.toml.example` 作为起点。
- `config/compute_submitter.toml` 可选。完整部署安装算例配置模板，首次安装可随附权限服务地址、超时、等待名额及结果目录配置。用户令牌和授权表由独立权限服务管理，不随控制器部署。再次部署保留运行目录已有的算例配置；旧版配置须将 `token_sha256` 手动迁移至权限服务并移除本地摘要。算例的客户端调用和节点解释器要求见 [CI 与算例的两个专用提交器](../docs/ci-runners_v3.md#ci-与算例的两个专用提交器)。
- `config/inventory.toml`：Slurm 节点及分区资源。使用 `templates/inventory.toml.example` 作为起点。
- `config/nodes/<node>.toml`：该执行器的本地拓扑、Python 路径及部署根目录。使用 `templates/executor.toml.example` 作为起点。
- `config/runner.conf`、`config/proxy.toml`：可选控制 Runner 和代理设置，模板位于 `templates/`。已有运行配置不覆盖。
- 控制器需要 `vendor/slurm-26.11.0.tar.bz2` 和干净的 `vendor/runner-template-2.338.2/`。Slurm 编译脚本使用 `SLURM/SHA256SUMS` 校验归档。

`config/` 与 `vendor/` 均不纳入 Git。如果实际文件位于其他目录，用 `--config-dir`、`--vendor-dir` 指定。

## 控制器

在控制设备普通用户环境，从仓库根目录运行：

```bash
python3 deployment/deploy.py core --root /path/to/ci_runner_core --python /path/to/python3.13
```

默认构建并配置 Slurm。`--deps-prefix` 指定私有编译依赖；`--jobs` 指定编译并行数，`--port` 指定 Slurm 私有端口。`--layout-only` 仅生成源码和配置，不编译 Slurm。详见 [Slurm 说明](../SLURM/README.md)。

从旧的平铺目录迁移时，先执行上面的控制器安装以更新 `run-submitter.sh` 和 Runner 启动脚本。已有 Slurm 安装可以使用 `--layout-only`。

后续可以单独刷新程序文件和测试映射工具。

```bash
python3 deployment/deploy.py core --root /path/to/ci_runner_core --map-store-only
```

这个模式从源码安装两个服务包、调度器和客户端。正在运行的控制器在下次启动时加载新版本。

## 执行器

每台计算设备各执行一次，`--node` 对应 `config/nodes/` 中实际配置文件名：

```bash
python3 deployment/deploy.py executor --node node-a --root /path/to/ci_runner --python /path/to/python3.13
```

`--root` 和 `--python` 可按本机配置省略。执行器只需本节点配置及执行器源码，不需要 Slurm 或 Runner 分发物。目标目录兼容之前的生产布置，可保留既有任务目录、pip 配置和报告。

从仓库级环境升级到 workflow 级隔离时，先等待现有 workflow 和报告回传结束，再同步更新提交器和所有执行器的源码与运行副本，最后启动提交器。新 `receive-source <repository> <workflow_id>` 接口与旧执行器不混用。保留节点配置、Slurm 配置、控制端安装锁、已保存报告以及持久化 test map；旧任务目录按确认的结束状态单独归档或清理，不会自动迁移，也不需要重新注册 GitHub Runner。

## 启动

部署不会自动启动常驻服务、注册 Runner 或安装 SSH 密钥。按实际设备配置完成 SSH 授权后：

1. 启动控制器 `runner/submitter/run-slurm.sh`，等待 `READY`。
2. 启动控制器 `runner/submitter/run-submitter.sh`，由提交器经 SSH 启动执行器。
3. 按 [Runner 管理说明](../runner/README.md) 注册和启动控制 Runner。

安装后的源码快照保存在目标的 `source/`，保留之前的独立安装方式。实际运行目录见 [控制端](core.md) 和 [执行端](executor.md) 的说明。
