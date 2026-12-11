# 被测仓库如何接入重组后的 Runner

CI Runner 通过控制机上的 `ci_client.py` 提交计划。被测仓库继续负责选测、分片和生成计划，Runner 的 CI 服务负责校验分片、登记 Workflow 和汇总结果。

## 1. 检查仓库使用的入口

| 仓库中的调用 | 适配方式 |
|---|---|
| BrainCell、BrainSpike 的 `.github/localhost/submit_slurm.py` 从 `CI_SUBMITTER_PATH` 启动子进程 | 使用 Runner 提供的环境变量即可。如果工作流显式覆盖了变量，把值更新为 `<core_root>/runner/submitter/ci_client.py`。 |
| 脚本写死了 `runner/submitter/submitter.py`，或从该文件导入提交函数 | 改为用当前 Python 运行 `CI_SUBMITTER_PATH` 指定的 CLI，将现有计划送入 stdin。 |
| BrainSpike 的 `.github/localhost/pool_status.py` 调用 `user-status` | 使用 `compute_client.py` 和个人 Token 文件（由 `COMPUTE_SUBMITTER_TOKEN_FILE` 指定）。该客户端默认从 CI 客户端的同目录定位，需设置 `COMPUTE_SUBMITTER_CONFIG` 指向独立的用户端 TLS 配置，不能使用控制器旁的服务端配置。普通 CI 提交及管理员的 CI `status` 仍通过本机 Unix Socket。 |
| 仓库调用 `test_map_store.py` 管理测试映射或基线 | 通过 `Path(os.environ["CI_SUBMITTER_PATH"]).resolve().with_name("test_map_store.py")` 定位已安装的工具。 |
| BrainSpike 的 `.github/localhost/ci_combined_coverage.py` 导入覆盖率助手 | 将导入更新为第 3 节的 `ci.report`。 |

可在被测仓库根目录定位调用点。

```bash
rg -n 'CI_SUBMITTER_(PATH|CONFIG)|submitter/submitter\.py|from (submitter|workflow_report|ci_workflow_report) import|test_map_store\.py' .github
```

## 2. 提交计划并传回退出码

Runner 启动脚本设置 `CI_SUBMITTER_PATH`。如果提供了 `CI_SUBMITTER_CONFIG`，调用方应在子命令**之前**传入 `--config`。省略该选项时，客户端读取其同目录的 `submitter.toml`。在 CI 的 Bash 步骤中，已有的计划文件可以直接使用。

```bash
ci=(python3 "${CI_SUBMITTER_PATH:?}")
if [[ -n "${CI_SUBMITTER_CONFIG:-}" ]]; then
  ci+=(--config "$CI_SUBMITTER_CONFIG")
fi
exec "${ci[@]}" submit --output-format actions < plan.json
```

`plan.json` 是一个 JSON 对象。顶层的 `ci_task_list` 是有序分片列表，每个分片包含唯一的 `task_id`、命令数组和 `resources`。`ci_workflow_context` 提供 `repository_name`、`workflow_name`、格式为 `YYYYMMDD-HHMMSS` 的 `workflow_started_at`，以及控制机上已有的 `ci_checkout_dir`。仓库可继续传入自己的报告和选测声明。

- `actions` 把进度写入 GitHub Actions 日志。如果设置了 `GITHUB_OUTPUT`，客户端会写入 `report_dir`，并按实际产物写入 `summary_report`、`item_durations`、`artifacts_manifest` 和 `coverage_report`。
- 本地检查可用 `submit --output-format jsonl`。接受后首先返回带 `workflow_id` 的 `submitted`，末条 `result` 的 `success` 给出最终结果。
- 退出码 `0` 表示成功，`1` 表示任务、报告或提交失败，CLI 处理到键盘中断时返回 `130`。保持客户端进程运行到结束。提前关闭 CI 连接会取消该 Workflow。

## 3. 迁移跨 Workflow 的覆盖率汇总

BrainSpike 的 `deployed_runner()` 已将 CI 客户端所在目录加入 Python 搜索路径。将其中的 `from workflow_report import combine_coverage` 替换为下方的导入。已使用过渡名称 `ci_workflow_report` 的脚本也使用相同的导入路径。

```python
import os
import sys
from pathlib import Path

client = Path(os.environ["CI_SUBMITTER_PATH"]).resolve(strict=True)
sys.path.insert(0, str(client.parent))
from ci.report import combine_coverage
```

调用参数仍是 `combine_coverage(output_dir, checkout, policy, inputs)`，其中 `inputs` 是各分片的原始 Coverage 数据文件。可以在新控制器上、从被测仓库目录验证安装。

```bash
python3 -c 'import os, sys; from pathlib import Path; sys.path.insert(0, str(Path(os.environ["CI_SUBMITTER_PATH"]).resolve(strict=True).parent)); from ci.report import combine_coverage; print(combine_coverage.__module__)'
```

预期输出为 `ci.report`。随后用仓库自己的计划跑一次正常 CI，核对分片 ID、退出码和报告目录。使用跨 Workflow 汇总的仓库还应运行其覆盖率汇总步骤。
