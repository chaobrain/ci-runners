# 提交器安装目录

此文件也随控制器安装到 `<core_root>/source/README.md`。实际安装由 `deployment/deploy.py core` 完成。

使用导出的 `server/controller/` 时，在本目录从 `submitter.toml.example`、`SLURM/inventory.toml.example` 生成并填写 `submitter.toml` 和 `SLURM/inventory.toml`。启用算例时另从 `compute_submitter.toml.example` 准备 `compute_submitter.toml`。构建 Slurm 时将对应版本的源码归档放入 `SLURM/`，启用 GitHub Runner 时将官方 Runner 模板放在本目录的 `runner-template-2.338.2/`。随后执行

```bash
python3 deploy.py --root /path/to/ci_runner_core --python /path/to/python3.13
```

```text
ci_runner_core/
├── source/                    # 此次安装的源码快照及上游分发物
├── ssh/<node>/id_ed25519       # 本地私钥，部署不生成
├── slurm/                     # 用户态 Slurm 安装及运行状态
├── runner/
│   ├── submitter/
│   │   ├── controller.py           # run-submitter.sh 启动的常驻进程
│   │   ├── ci/                     # CI 的 server.py、admission.py、submitter.py、report.py
│   │   ├── compute/                # 算例的四个对应模块
│   │   ├── ci_client.py            # Runner 使用的 CI 客户端
│   │   ├── ci_slurm_output.py
│   │   ├── compute_client.py       # 算力客户端
│   │   ├── submission_protocol.py
│   │   ├── permission_client.py
│   │   ├── compute_queries.py
│   │   ├── scheduler.py
│   │   ├── test_map_store.py
│   │   ├── submitter.toml
│   │   ├── compute_submitter.toml.example
│   │   ├── compute_submitter.toml  # 可选，启用独立算例 TLS/TCP 入口
│   │   ├── run-slurm.sh
│   │   └── run-submitter.sh
│   └── source/                # 待分发的源码
├── gitrunner/                 # 注册实例、Runner 本地配置
├── persistent/test_maps/      # 跨运行映射，不随报告清理
└── result/                    # workflow 报告
```

在提交器的 `runner/submitter/submitter.toml` 配置实际设备的 SSH 目标和执行器根目录。私钥保留在控制器，公钥授权给对应执行器账户；部署不复制私钥。再次部署保留已有设备连接配置。

启用普通算例前，单独部署并启动权限服务；开发环境默认地址为 `http://127.0.0.1:8765/compute/permission`，正式服务地址可在控制器 `compute_submitter.toml` 修改。源码布局中的权限服务默认读取仓库根目录的 `config/permissions.json`，也可通过 `--permissions` 指定权限表；权限表不随本目录导出或安装。旧版控制器本地 `token_sha256` 必须迁移至权限服务并从控制器配置及以前的部署副本移除，非凭据配置继续保留。部署工具拒绝复制含旧凭据的算例配置，不会自动改写真实用户数据。升级前应核对原有普通算例已经停止并完成清理。

算例服务使用独立 TLS/TCP 监听：`listen_host` 需填控制机固定本机 IP，`listen_port` 默认为 8766（不是 Slurm 的 `--port`）；`tls_cert_file` 和 `tls_key_file` 必须指向实际可读取的绝对路径。证书需匹配用户客户端连接所用的 IP 或域名。TLS 私钥由管理员保存在控制机，不随部署包分发。已有 Unix 算例配置必须显式移除 `socket_path`，填写上述 TCP/TLS 配置后再同步更新程序；安装器会预检而不会自动覆盖已有运行配置。CI 仍通过独立的本机 Unix Socket。

在普通用户环境先启动 `runner/submitter/run-slurm.sh`，等待 `READY`，再启动 `runner/submitter/run-submitter.sh`。控制 Runner 按 `source/runner/README.md` 说明独立注册和启动。管理 `status` 使用管理员个人 Token，CI 提交仍不依赖权限服务。

首次从旧的平铺目录切换时，使用控制器安装命令更新启动脚本。后续在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --root <core_root> --map-store-only`，更新控制器的程序文件、客户端和测试映射工具。此命令同样要求先迁移已启用的普通算例运行配置。常驻服务在下次启动时加载新版本。

控制器交付包中的 `docs/ci-consumer-migration.md` 说明被测仓库如何切换提交脚本和覆盖率导入。

### Stage 3 migration

Upgrade the permission service JSON contract first (including the required
`max_task_minutes` for every user), drain existing work and deploy the
controller and all Executors together. The installed controller and Slurm
launcher share `persistent/inventory.toml`; the installer retains
administrator-saved CPU/RAM caps across reinstallation. Do not edit the
bundle snapshot to manage a live node. Runtime allocation and node management
records are stored under the controller's private persistent directory;
service logs are bounded separately from Task output.
