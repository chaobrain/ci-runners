# GitHub Actions 控制 Runner

GitHub Runner 只部署在提交器设备，Slurm External 作业由各设备的执行器运行。GitHub Runner 每个实例接收一个 GitHub Job，CI 调用提交器，计算任务的并发由 Slurm 分配。

## 目录

完成 `ci_runner_core` 部署后，令 `ROOT` 为本地部署使用的根目录。

```text
ROOT/
├── source/
│   ├── runner/                    # 本目录中的管理脚本
│   └── runner-template-2.338.2/     # 全新的官方 runner 模板
├── runner/
│   └── submitter/                  # 提交器及配置
└── gitrunner/
    ├── deployment.env              # deploy.py 选择的控制 Python
    ├── runner.toml                 # 本地配置
    ├── .venv/                      # 共用的控制 Python 3.13 环境
    ├── controller-slurm-01/            # 独立注册实例及 _work/
    ├── controller-slurm-02/
    └── ...
```

以部署使用的普通用户执行以下操作，不使用 sudo，也不安装系统级服务。实例名称默认采用本机短主机名和 `-slurm-NN`，默认注册 20 个实例。`runner.toml` 顶层的 `runner_name_prefix` 和 `runner_count` 可覆盖这两个值；`runner_template` 和 `runner_root` 可指定模板与实例目录。只支持 TOML 字面值，不执行 Shell 表达式。

## 注册

在提交器设备执行：

```bash
cd "$ROOT/source/runner"
test -e "$ROOT/gitrunner/runner.toml" || install -m 600 runner.toml.example "$ROOT/gitrunner/runner.toml"
# 编辑 runner.toml，设置 runner_url 和需要的 runner_count
bash register.sh
```

如果已经存在 `runner.toml`，直接编辑现有配置即可。控制 Python 默认使用核心部署时选择的 Python 3.13，也可在该文件设置 `runner_control_python`。注册脚本会自动建立或复用 `ROOT/gitrunner/.venv`，不使用执行器的测试虚拟环境。

从 GitHub 仓库或组织的 Settings → Actions → Runners 获取短期 registration token，在提示处输入（不回显），也可由 stdin 提供。脚本只在本次官方注册进程中传递该 token，不将其写入配置、服务或命令行参数。每个实例复制全新的官方模板，已注册的实例不会重新注册。组织级注册可通过 `runner_group` 指定 runner group。

注册的额外标签为 `slurm`，官方 runner 自动添加 `self-hosted`、平台和架构标签。注册完成后不会自动启动。

## 可选代理

省略 `[proxy]` 表示不配置代理。需要代理时，启用 `gitrunner/runner.toml` 中的 `[proxy]` 并填写连接参数。实例数量 `runner_count` 和前缀 `runner_name_prefix` 只在文件顶层设置。然后在提交器普通用户环境执行 `python3 configure-proxy.py --config "$ROOT/gitrunner/runner.toml"`。上游密码在运行时交互输入，不写入源码。该操作独立于部署，不会由一键部署自动执行。

## 启停

仍使用同一普通用户、在上述 runner 管理脚本目录执行：

```bash
bash services.sh install
bash services.sh start
bash services.sh status
bash services.sh stop
bash services.sh uninstall
```

使用 `systemctl --user` 管理 `chaobrain-ci-runner@.service`。卸载服务会停止并禁用这些实例，不会注销 GitHub 中的 runner。单实例也可直接前台运行，例如：

```bash
bash run-instance.sh controller-slurm-01
```

启动方式会设置控制 Python 的 PATH，以及 `CI_RUNNER_CORE_ROOT`、`CI_SUBMITTER_PATH` 和 `CI_SUBMITTER_CONFIG`，默认指向当前核心部署。提交器自身负责私有 Slurm 配置和认证 socket，并主动 SSH 连接执行器；GitHub Runner 不需要连接计算节点。控制器报告依赖安装使用 `CI_PIP_LOCK`，默认指向核心部署相邻的 `ci_runner/pip.lock`；执行器使用其他本地目录时在 `runner.toml` 中设置 `ci_pip_lock` 覆盖此路径。此锁独立于计算任务使用的 `ci_task/envs/<workflow_id>/pip.lock`，不随任务目录清理。提交器另行串行化每个 workflow 在共享控制 Python 中执行的完整报告命令序列。

依赖映射的存储 CLI 为 `CI_SUBMITTER_PATH` 同目录下的 `test_map_store.py`，使用
`CI_RUNNER_CORE_ROOT/persistent/test_maps/`。GitHub Runner 无需为这个接口增加新环境变量或重启。

仓库 CI 使用 `CI_BACKEND=slurm`，匹配 `[self-hosted, linux, x64, slurm]`。如需显式设置 GitHub 仓库的 `CI_SUBMITTER_PATH` 和 `CI_SUBMITTER_CONFIG` 变量，使用 `ROOT/runner/submitter/ci_client.py` 和 `ROOT/runner/submitter/controller.toml` 的实际绝对路径。旧的计划/执行 hook 不再使用。

## 公开日志路径隐私

启动脚本为每个 Job 配置仅注册路径掩码的 `mask-job-paths.sh` job-start hook。掩码覆盖 checkout/workspace、Runner 实例和临时目录、控制器及提交器配置、安装锁、用户目录和控制 Python 的已知内部绝对路径，作用于随后产生的 Actions 日志（包括 `actions/checkout` 及 Python traceback）。它不修改实际路径、任务输出文件、提交器协议或测试结果。

官方 Runner 会先显示 hook 的调用路径，因此启动脚本将 hook 原子安装到当前用户的独占中性运行时目录（`/run/user/<uid>/ci-v3-privacy/`，不可用时使用 `/tmp/ci-v3-privacy-<uid>/`）再启用它。可通过 `runner_privacy_dir` 选择其他已有父目录下的中性绝对路径；不要使用含内部安装位置或机器名称的目录。现有实例无需重新注册或迁移 workspace；更新管理脚本后，在实例无任务时重启即可。掩码仅覆盖所注册的路径和 hook 之后的日志，不替代业务仓库对 executor 输出的脱敏，也不会隐藏 Actions 自己在 setup 阶段显示的 Runner 元数据。
