# V3 一键部署

`deploy.py` 是仓库的统一部署入口。该入口读取通用源码、本地配置和第三方依赖，临时组装安装所需文件，再直接生成目标设备上的运行目录。不会在仓库中生成或维护 `deploy/`。

## 本地配置和依赖

要分发独立目录，可先执行 `python3 deployment/deploy.py layout --root <交付目录>`。它从本仓库导出 `server/controller/`、`server/executor/`、`user/local_server/`，并在首次导出时用 [A–E 算例模板](../examples/workspace/README.md)初始化 `user/workspace/`。模板通过 Python SDK 提交，`user/local_server/` 提供独立 CLI。各端的安装、配置与启动说明附在对应目录。

在开发源码目录中，实际配置统一放在 `config/`。各组件只读取其负责的配置；`.example` 文件是示例，不会被自动启用。控制器和执行器的安装配置在安装前检查，Runner 的 Shell 配置仅检查语法、不执行其中的命令，代理配置使用其自身的 TOML 校验规则。

- `config/submitter.toml`：控制器根路径、执行器 SSH 连接及默认分区。使用 `templates/submitter.toml.example` 作为起点。
- `config/compute_submitter.toml` 可选。启用算例时填写控制器固定本机 IP（`listen_host`）、TCP 端口（`listen_port`，默认 8766）、TLS 证书及私钥绝对路径（`tls_cert_file`、`tls_key_file`）。证书身份须匹配客户端使用的固定地址。权限服务地址、超时和结果目录沿用现有字段，私有池的 `users.<用户名>.account` 可省略。再次部署保留运行目录已有的算例配置。迁移旧 Unix Socket 配置时，移除 `socket_path`，填写网络字段，将旧 `token_sha256` 迁移至权限服务后移除本地摘要。用户令牌、授权表及 TLS 私钥不随控制器打包。算例调用和节点解释器要求见 [CI 与算例的两个专用提交器](../docs/ci-runners_v3.md#ci-与算例的两个专用提交器)。
- `config/inventory.toml`：Slurm 节点及分区资源。使用 `templates/inventory.toml.example` 作为起点。
- `config/slurm.toml` 可选：机构算力池的独立配置，使用 `templates/slurm.toml.example` 为起点。未提供时保持私有集群行为。实际登录地址、Lustre 路径、Python、Account、QoS、GPU 参数留待机构确认；在线调整额度保存在控制器运行目录的同名配置中，普通重新部署不覆盖。机构任务接入前还须在 `compute_submitter.toml` 指定 `permission_report_token_file`，由控制器使用专用凭据上报 Compute 和 CI 的实际用量。
- `config/nodes/<node>.toml`：该执行器的本地拓扑、Python 路径及部署根目录。使用 `templates/executor.toml.example` 作为起点。
- `config/runner.conf`、`config/proxy.toml`：可选控制 Runner 和代理设置，模板位于 `templates/`。已有运行配置不覆盖。
- `config/permissions.json`：开发环境独立权限服务的用户授权表，权限服务从此处读取，不随控制器或执行器打包。模板见相邻 `permission_server/permissions.json.example`，也可通过权限服务的 `--permissions` 指定其他实际文件。
- `config/local_server.toml`：从源码运行用户 CLI 时使用的个人配置，填写 `controller_host`、`controller_port` 和可信证书文件 `tls_ca_file`。可以通过 `COMPUTE_SUBMITTER_CONFIG` 或 `--config` 指定其他配置，独立交付仍使用各用户的个人配置。个人 Token 从 `~/.netrc` 中与 `controller_host` 匹配的条目读取。不需要本地转发进程。
- 控制器需要 `vendor/slurm-26.11.0.tar.bz2` 和干净的 `vendor/runner-template-2.338.2/`。Slurm 编译脚本使用 `SLURM/SHA256SUMS` 校验归档。

`config/` 与 `vendor/` 均不纳入 Git。部署时如果实际文件位于其他目录，用 `--config-dir`、`--vendor-dir` 指定。权限服务和用户端独立读取其配置，不由安装器复制。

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
