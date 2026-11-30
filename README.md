# ci-runners V3

V3 使用 External Slurm 分配资源，由普通用户运行的提交器协调各设备执行器。提交器汇集测试报告，并持久化跨运行的测试依赖映射；执行器负责环境准备和独立 Job worker。

## 目录

```text
ci_runner_v3/
├── submitter/     # 提交、调度、SSH、报告和 test map
└── executor/      # 执行器、Job worker 和 pytest 进度
SLURM/             # 用户态 Slurm 构建及配置
runner/            # GitHub 控制 Runner 管理
deployment/       # 唯一部署入口及安装实现
templates/        # 通用配置模板
docs/             # V3 架构文档
config/           # 本地实际配置（Git 忽略）
vendor/           # 上游固定版本分发材料（Git 忽略）
```

## 一键部署

复制 `templates/` 中的相应示例到本地 `config/`，填写设备参数；提交器还需在 `vendor/` 准备指定版本的 Slurm 和官方 Runner 分发物。从仓库根目录执行：

```bash
python3 deployment/deploy.py core --root /path/to/ci_runner_core --python /path/to/python3.13
python3 deployment/deploy.py executor --node node-a --root /path/to/ci_runner --python /path/to/python3.13
```

每台设备执行其对应的部署命令；控制设备也可以部署执行器。源码只维护一份，安装过程自动组装临时文件并直接生成目标运行目录，不需要仓库中的 `deploy/`。

详细步骤见 [部署说明](deployment/README.md)、[计算模块说明](ci_runner_v3/README.md) 和 [V3 架构](docs/ci-runners_v3.md)。

## 本地验证

仓库自身的 GitHub Actions `test` 工作流在 GitHub 托管的 Linux Runner 上使用 Python 3.13 和 3.14 并行运行提交器和执行器的离线单元测试，不需要真实 Slurm、GPU 或设备配置。为兼容 `main` 的现有必需检查，汇总 Job 暂时保留 `unit (3.12)` 名称；只有两种 Python 版本的提交器和执行器测试全部通过，该检查才通过。

```bash
(cd ci_runner_v3/submitter && python3 -m unittest discover -p '*_test.py' -v)
(cd ci_runner_v3/executor && python3 -m unittest discover -p '*_test.py' -v)
python3 -m unittest discover -s deployment -p '*_test.py'
```

实际设备配置、注册凭据、官方二进制、独立消费者仓库及运行数据不进入 Git 历史。
