# 提交器安装目录

此文件也随控制器安装到 `<core_root>/source/README.md`。实际安装由 `deployment/deploy.py core` 完成。

```text
ci_runner_core/
├── source/                    # 此次安装的源码快照及上游分发物
├── ssh/<node>/id_ed25519       # 本地私钥，部署不生成
├── slurm/                     # 用户态 Slurm 安装及运行状态
├── runner/
│   ├── submitter/
│   │   ├── submitter.py
│   │   ├── test_map_store.py
│   │   ├── submitter.toml
│   │   ├── run-slurm.sh
│   │   └── run-submitter.sh
│   └── source/                # 待分发的源码
├── gitrunner/                 # 注册实例、Runner 本地配置
├── persistent/test_maps/      # 跨运行映射，不随报告清理
└── result/                    # workflow 报告
```

在提交器的 `runner/submitter/submitter.toml` 配置实际设备的 SSH 目标和执行器根目录。私钥保留在控制器，公钥授权给对应执行器账户；部署不复制私钥。再次部署保留已有设备连接配置。

在普通用户环境先启动 `runner/submitter/run-slurm.sh`，等待 `READY`，再启动 `runner/submitter/run-submitter.sh`。控制 Runner 按 `source/runner/README.md` 说明独立注册和启动。

在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --root <core_root> --map-store-only`，仅更新测试映射存储和提交 CLI（不重启常驻服务）。
