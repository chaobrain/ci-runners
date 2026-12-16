# V3 一键部署

`deploy.py` 是仓库的统一部署入口。该入口读取通用源码、本地配置和第三方依赖，临时组装安装所需文件，再直接生成目标设备上的运行目录。不会在仓库中生成或维护 `deploy/`。

## 本地配置和依赖

要分发独立目录，可先执行 `python3 deployment/deploy.py layout --root <交付目录>`。它从本仓库导出 `server/controller/`、`server/executor/`、`server/permission_server/` 和 `user/local_server/`，并在首次导出时用 [A–E 算例模板](../examples/workspace/README.md)初始化 `user/workspace/`。模板通过 Python SDK 提交，`user/local_server/` 提供独立 CLI。权限服务目录仅含两个公开模板，不含服务程序、实际权限表或凭据。

开发源码目录中的 `config/` 存放服务端部署配置，客户端配置放在个人目录。各组件只读取其负责的配置；`.example` 文件是示例，不会被自动启用。安装前检查控制器、执行器和 Runner 配置。Runner 和代理共用同一份 TOML，不执行配置内容。

- `config/controller.toml`：按[控制器模板](../templates/controller/controller.toml.example)配置默认分区和 `[executors.<节点名>]`，节点名必须在资源清单中。缺少 SSH 连接参数的节点不自动连接。
- 同一文件的可选 `[compute]` 启用算例 TLS 入口。填写固定本机 IP `listen_host` 和证书、私钥的绝对路径 `tls_cert_file`、`tls_key_file`。`listen_port` 默认 8766，`permission_server_url` 默认 `http://127.0.0.1:8765/compute/permission`，`permission_server_timeout` 默认 5 秒，`max_package_bytes` 默认 1 GiB。用户交付配置见[控制器说明](core.md)。
- `config/inventory.toml`：Slurm 节点及分区资源。使用 `templates/controller/inventory.toml.example` 作为起点。
- `config/slurm.toml` 可选：机构算力池的独立配置，使用 `templates/controller/slurm.toml.example` 为起点。未提供时保持私有集群行为。实际登录地址、Lustre 路径、Python、Account、QoS、GPU 参数留待机构确认；在线调整额度保存在控制器运行目录的同名配置中，普通重新部署不覆盖。机构任务接入前还须在 `controller.toml` 的 `[compute]` 内指定 `permission_report_token_file`，由控制器使用专用凭据上报 Compute 和 CI 的实际用量。
- `config/nodes/<node>.toml`：执行器的本地资源映射和运行模式。使用 `templates/executor/executor.toml.example` 作为起点。
- `config/runner.toml`：可选的 GitHub Runner 配置，见 [Runner 模板](../templates/controller/runner.toml.example)。可选 `[proxy]` 仅供管理员单独运行代理配置工具使用。部署时不会注册实例或启停代理。
- `permission_server/config/users.json` 保存平台账号，`permission_server/config/permissions.json` 保存四个模块的独立授权。两者由仓库根目录下的权限服务维护。在 `permission_server/` 运行 `python3 server.py --init-admin example-admin` 初始化空表，`templates/permission_server/` 提供两个空表模板。参见[权限服务说明](../permission_server/README.md)。
- 管理员在授予 Compute 时填写已开通的 Linux 登录名、UID 和主 GID。调度器的 `[compute.users.<user_id>]` 和机构池的 `compute_accounts` 均使用注册返回的平台 ID。
- `templates/executor/` 下的 JSON 模板：`compute-launcher.accounts.json` 和 `compute-launcher.gpu.json` 由管理员按需安装到启动器所在目录；可选的 `gpu-occupancy-exemptions.json` 放入 `config/`。见[执行器部署](executor.md)。
- SDK、CLI 和 CI 管理查询使用 `~/.config/compute/compute_client.toml` 和 `~/.netrc`，两者均为 `0600`。从 `templates/client/` 取得两份模板。`COMPUTE_CLIENT_CONFIG` 只覆盖 TOML 的路径。参见[客户端配置](local-server.md)。
- 控制器需要 `vendor/slurm-26.11.0.tar.bz2` 和干净的 `vendor/runner-template-2.338.2/`。Slurm 编译脚本使用 `SLURM/SHA256SUMS` 校验归档。

`config/` 与 `vendor/` 均不纳入 Git。部署时如果实际文件位于其他目录，用 `--config-dir`、`--vendor-dir` 指定。权限服务和用户端独立读取其配置，不由安装器复制。

## 手动迁移

**只支持新配置。** 先排空任务，备份部署源和运行配置。安装器不会导入旧文件或迁移凭据。

1. 按[调度器模板](../templates/controller/controller.toml.example)创建 **`config/controller.toml`**，从 `submitter.toml` 迁入分区、调度参数和 `[executors.<节点名>]`。将没有 SSH 的节点也写成空表（如 `[executors.node-b]`），再移除 `executor_names` 列表。`core_root`、`slurm_bin_dir`、`slurm_conf_path`、`inventory_path` 由安装器根据 `--root` 生成。
2. 启用算例时，将 `compute_server.toml`（旧名 `compute_submitter.toml`）的监听、TLS 和权限服务参数放入同一文件的 **`[compute]`**，将 `[users.<用户名>]` 改为 `[compute.users.<user_id>]`。仅使用私有池 CI 时省略整个 `[compute]`。
   - 移除旧 Socket 字段、`default_waiting_limit`、`waiting_limit` 和本地用户凭据。权限服务用 `task_limit` 控制排队限制。
   - 从启动命令移除 `--compute-config`。如显式设置了 `CI_SUBMITTER_CONFIG`，改指向 `<core_root>/runner/submitter/controller.toml`。
3. 启用 GitHub Runner 时创建 **`config/runner.toml`**。将 `runner.conf` 的变量名改为小写（如 `RUNNER_URL` → `runner_url`），字符串加引号。地址与路径填写实际值，不使用 Shell 变量或命令替换。
   - `runner_count` 和 `runner_name_prefix` 只保留在顶层，核对与已注册实例一致。
   - 使用代理时，将 `proxy.toml` 的代理字段移至 `[proxy]`。省略该表不会卸载已安装的代理服务。
4. 在每台执行器对应的 **`config/nodes/<节点名>.toml`** 中移除 `executor_name` 和 `local_resource_groups`，保留 CPU/GPU 映射与隔离策略。部署命令传入 `--root` 和 `--python`。安装器按文件名生成运行配置中的 `executor_name`。
5. 用 `~/.config/compute/compute_client.toml` 保存连接参数与 CA 路径。将权限服务新签发的登录名与密码写入 `~/.netrc`。客户端拒绝旧的 `token` 字段。旧账号表和旧个人凭据不导入。
6. 核对现有运行值后**重新部署**。请执行下方的常规部署，单独运行 `--map-store-only` 无法完成迁移。更新 Runner 启动环境后再接收任务。
   - 已有 `<core_root>/runner/submitter/controller.toml` 时，部署保留现有设置，包括完整的 `[compute]`，不会从源模板恢复已删除的用户。
   - 已有 `<core_root>/gitrunner/runner.toml` 时，部署保留整份文件。

控制器顶层可按需覆盖轮询 `poll_interval`（5 秒）、报告回收 `report_retry_attempts`（3 次）、`report_retry_interval`（5 秒）与日志采集 `service_log_interval`（15 秒）。控制器和执行器各自的 `service_log_retention_days`、`service_log_max_records` 默认分别为 30 天、100000 条。所有顶层字段都写在第一个 TOML 表之前。

## 控制器

在控制设备普通用户环境，从仓库根目录运行：

```bash
python3 deployment/deploy.py core --root /path/to/ci_runner_core --python /path/to/python3.13
```

默认构建并配置 Slurm。`--deps-prefix` 指定私有编译依赖；`--jobs` 指定编译并行数，`--port` 指定 Slurm 私有端口。`--layout-only` 仅生成源码和配置，不编译 Slurm。详见 [Slurm 说明](../SLURM/README.md)。

私有池由 CS Core 按权限服务返回的总量和分型号额度控制 GPU 并发，无需 SlurmDBD。机构池仍由机构 SlurmDBD 和用户专属 Account 执行限额。运行配置和迁移步骤见 [普通算例的 GPU 并发额度](../SLURM/README.md#普通算例的-gpu-并发额度)。

从旧的平铺目录迁移时，先执行上面的控制器安装以更新 `run-submitter.sh` 和 Runner 启动脚本。已有 Slurm 安装可以使用 `--layout-only`。

迁移既有普通算例服务为 TCP 时，先排空任务，再显式更新实际运行目录及源配置中的算例配置；部署程序不会自动覆写已有运行设置或分发私钥。确保固定地址和端口已获网络接入授权，客户端使用匹配的可信证书。CI 本机 Unix Socket 与 Slurm 私有端口保持不变。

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

需要私有 PyPI 的节点将 [配置模板](../templates/executor/ci-pypi.toml.example) 保存为运行目录 `executor/ci-pypi.toml`，与 `job_worker.py` 同目录。填写 HTTPS Simple 索引地址、系统根证书与私有 CA 合并后的证书包路径，以及专用只读账号的 netrc 路径。由部署账号持有这三个文件，仅向隔离 CI 身份授予访问证书包和读取 netrc 所需的权限，并阻止作业修改这些文件。索引地址与文件留在部署节点。部署执行器会保留已有的 `ci-pypi.toml`，新隔离 CI 作业启动时读取该文件。作业显式设置的 pip 或 uv 环境变量优先。

从仓库级环境升级到 workflow 级隔离时，先等待现有 workflow 和报告回传结束，再同步更新提交器和所有执行器的源码与运行副本，最后启动提交器。新 `receive-source <repository> <workflow_id>` 接口与旧执行器不混用。保留节点配置、Slurm 配置、控制端安装锁、已保存报告以及持久化 test map；旧任务目录按确认的结束状态单独归档或清理，不会自动迁移，也不需要重新注册 GitHub Runner。

### 机构 Slurm 执行器

在机构登录节点的普通账号下，从同一源码树使用已填写的 `config/slurm.toml`：

```bash
python3 deployment/deploy.py slurm-executor --pool institution
```

按所选池的 `executor_root` 部署到登录节点与计算节点共同可见的 Lustre 目录。控制器通过该目录下的 `executor/run.sh` 进行 SSH 调用，不需要安装私有 Slurm、注册 Runner 或拥有机构管理员权限。可用 `--root`、`--python` 覆盖实际安装路径，但控制器中的 `executor_root` 必须与之相同。登录地址等控制器专用参数不写入远端执行器配置。

## 启动

部署不会自动启动常驻服务、注册 Runner 或安装 SSH 密钥。按实际设备配置完成 SSH 授权后：

1. 启动控制器 `runner/submitter/run-slurm.sh`，等待 `READY`。
2. 启动控制器 `runner/submitter/run-submitter.sh`，由提交器经 SSH 启动执行器。
3. 按 [Runner 管理说明](../runner/README.md) 注册和启动控制 Runner。

安装后的源码快照保存在目标的 `source/`，保留之前的独立安装方式。实际运行目录见 [控制端](core.md) 和 [执行端](executor.md) 的说明。
