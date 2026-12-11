# V3.1 升级至新版 CI Runner 的路径变更

本说明记录旧版 CI Runner 升级至 ComputeResource V3.2 时，被测仓库及控制器需要关注的路径变化。以下运行路径均相对于控制器安装根目录 `<core_root>`。

| 用途 | 旧版 | 新版 |
|---|---|---|
| CI 客户端（`CI_SUBMITTER_PATH`） | `runner/submitter/submitter.py` | `runner/submitter/ci_client.py` |
| 控制器常驻进程 | `runner/submitter/submitter.py serve` | `runner/submitter/controller.py` |
| 覆盖率汇总模块 | `runner/submitter/workflow_report.py` | `runner/submitter/ci/report.py` |

## BrainSpike 覆盖率汇总

当前 `.github/localhost/ci_combined_coverage.py` 导入的是旧模块：

```python
from workflow_report import combine_coverage
```

新版应使用：

```python
from ci.report import combine_coverage
```

`combine_coverage` 的调用参数保持不变。汇总函数没有被删除，只是更换了模块路径。未适配时，BrainSpike 的全量 CI 会在汇总 CPU 和 NEST 覆盖率阶段导入失败。

## CI 提交入口

BrainCell 和 BrainSpike 的提交脚本通过 `CI_SUBMITTER_PATH` 定位客户端，无需改变原有的提交计划或命令格式。若在配置或工作流中显式指定了旧路径，需更新为新版客户端路径。

首次升级需使用控制器安装入口更新启动脚本，不能仅使用 `--map-store-only` 刷新程序：旧版平铺的 `submitter.py` 和 `workflow_report.py` 会被移除，而该模式不会更新旧启动脚本。

完整的消费者适配方式见 [被测仓库接入指南](../docs/ci-consumer-migration.md)。
