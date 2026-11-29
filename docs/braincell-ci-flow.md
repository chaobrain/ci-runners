# BrainCell 当前 CI 调用过程

> 历史资料：本文件记录此前方案或环境信息，不作为本次重写的实现要求。新架构统一以 [External Slurm CI 集群方案](ci-runners_v3.md) 为准。

本文记录现有 `braincell/.github/workflows/CI.yml` 的执行方式，以核心 pytest（`coverage`）为例。文件路径均相对于 BrainCell 仓库，另有注明的除外。

## 1. 触发 CI

PR 创建、更新、重新打开、转为待审查、添加标签，以及进入合并队列时，GitHub Actions 运行 `CI.yml`。`CI-main.yml` 和 `CI-daily.yml` 也会定时或手动调用它进行全量测试。

`CI.yml` 的 `jobs:` 下有 16 个任务定义。每个条目定义一个独立的 GitHub Job，`matrix` 可以将它展开成多个 Job；`needs` 指定前置任务，`if` 决定是否运行。普通 PR 按变更选择测试；草稿 PR 和来自其他仓库的 PR 不进入当前 `changes` 执行路径。

任务分为：测试选择（`changes`）、常规测试（`checks`、`coverage`、`validation`、`equivalence`、`docs`、`examples`）、慢速测试（`slow_tests`、`slow_tests_neuron`）、平台测试（`test_linux`、`test_macos`、`test_windows`、当前禁用的 `portable_hashes`）、结果汇总（`coverage-report`、`test-map`、`ci-ok`）。

## 2. `changes`：选择测试并确定组数

1. `CI.yml` 的 `changes` Job 下载当前代码。PR 或合并队列还调用 `.github/ci_download_map.py`，下载历史测试映射到 `$RUNNER_TEMP/test-map/test_map.json`。
2. 通过 `.github/actions/runner-part/action.yml` 调用 CI Runner 的 `actions/part@v1`，执行 CI 脚本自测及 `.github/ci_changes.py`。合并队列使用 GitHub 托管 Runner，直接执行相同命令。
3. PR 传入 `--base "$BASE"`（变更前的提交号）、`--map`（历史映射文件）、`--skip-out`（跳过用例的输出路径）；全量测试传入 `--all`。
4. `ci_changes.py` 比较代码修改，通过 `footprints.py` 和历史映射找出受影响的测试；通过 `ci_shards.py` 估算耗时，确定 1～4 组。全量测试固定为 4 组。此时还没有计算每组的具体文件列表。

历史映射记录每个测试文件中哪些测试调用过哪些函数。一个文件通常从首个受影响的测试开始执行到文件结束；缺少可用映射或修改关键 CI、构建配置时，改为全量测试。

`ci_changes.py` 输出 `key=value` 格式的文本，并生成 `skip.json`。例如一次定时全量测试：

```text
mode=all
braincell=true
tests=braincell/
shards=[0, 1, 2, 3]
```

| 输出 | 含义 |
|---|---|
| `mode` | `all` 为全量，`affected` 为按变更选择 |
| `braincell`、`docs`、`neuron`、`bench`、`examples` | 是否运行对应类别 |
| `tests` | 核心测试范围：全量为 `braincell/`，增量为空格分隔的测试文件路径 |
| `shards` | 分组编号的 JSON 数组，不是每组的文件列表 |
| `doctest`、`run_cable`、`run_channel`、`run_ion`、`run_morph`、`run_asc`、`run_synapse`、`run_equivalence`、`run_bench`、`run_tools` | 各类别具体要执行的范围 |
| `skip.json` | 需要跳过的具体 pytest 用例编号，JSON 数组；全量为空 |

## 3. 将 `changes` 的结果交给 GitHub Actions

`CI.yml` 将 Python 的标准输出保存到 `$RUNNER_TEMP/braincell-changes.outputs`。随后追加 `record=true`（定时或手动全量测试时记录历史映射）或 `record=false`（PR、合并队列）。

```yaml
- id: filter
  run: tee -a "$GITHUB_OUTPUT" < "$RUNNER_TEMP/braincell-changes.outputs"
```

`$GITHUB_OUTPUT` 是当前步骤的输出文件，GitHub Runner 读取它。`changes.outputs` 再将步骤输出声明为整个 Job 的输出，例如：

```yaml
outputs:
  braincell: ${{ steps.filter.outputs.braincell }}
  tests: ${{ steps.filter.outputs.tests }}
  shards: ${{ steps.filter.outputs.shards }}
  record: ${{ steps.filter.outputs.record }}
```

`skip.json` 单独上传为名为 `test-skip` 的文件产物，供后续 Job 下载。到此 `changes` Job 结束，GitHub Actions 根据输出决定运行哪些后续 Job。

## 4. `coverage`：按组创建 Job

`CI.yml` 中的 `coverage` 读取 `changes` 的输出：

```yaml
coverage:
  needs: changes
  if: needs.changes.outputs.braincell == 'true'
  strategy:
    matrix:
      shard: ${{ fromJSON(needs.changes.outputs.shards) }}
  uses: ./.github/workflows/coverage-shard.yml
  with:
    shard: ${{ matrix.shard }}
    shard-count: ${{ strategy.job-total }}
    tests: ${{ needs.changes.outputs.tests }}
    record-footprints: ${{ needs.changes.outputs.record }}
```

如果 `shards=[0,1,2,3]`，GitHub Actions 就调用四次 `coverage-shard.yml`，分别传入 `shard`（当前组编号，依次为 `0`、`1`、`2`、`3`）、`shard-count=4`（总组数）、`tests`（测试范围）和 `record-footprints`（是否记录测试与函数的对应关系）。四组的 `tests` 相同。

其他 Job 也根据自己的 `if` 条件读取 `changes` 输出，例如 `docs=true` 才构建文档，`neuron=true` 或 `bench=true` 才运行验证测试；`checks` 没有额外选择条件。

## 5. `coverage-shard.yml`：启动 Runner 上的执行步骤

每次调用 `.github/workflows/coverage-shard.yml`，都会创建一个 `first` Job，普通 PR 使用 `ci-cpu` 自托管 Runner，合并队列使用 GitHub 托管 Runner。它下载代码，再调用 `.github/actions/coverage-part/action.yml`，传入上一步的四个参数。

`coverage-part` 下载 `test-skip` 到 `$RUNNER_TEMP/test-skip/skip.json`，并将输入转换为执行命令的环境变量：

| 输入 | 环境变量 | 第 0 组示例 |
|---|---|---|
| `tests` | `TESTS` | `braincell/` |
| `shard`、`shard-count` | `BRAINCELL_TEST_SHARD` | `0/4` |
| `shard` | `SHARD` | `0`，用于结果文件名 |
| `record-footprints` | `RECORD` | `true` 或 `false` |

自托管路径调用 `chaobrain/ci-runners/actions/part@v1`，传入 `project=braincell`、`id=coverage-0`、内存 `40G`、运行时限 `120` 分钟、排队时限 `15` 分钟和 `command=bash .github/ci_linux.sh coverage_shard`。该 Action 将 `command` 保存为 `IN_COMMAND`，通过 `actions/lib/ci-run.sh part --command "$IN_COMMAND"` 调用 Runner 上安装的 `ci-run part`，在项目环境中执行指定命令。当前这条路径在 CPU Runner 本地运行，不调用 Slurm。合并队列的 GitHub 托管路径通过 `runner-part` 直接执行相同命令。

## 6. `ci_linux.sh`：启动 pytest

`ci_linux.sh` 根据第一个参数 `coverage_shard` 调用同名函数，准备 Python 环境，设置 `BRAINCELL_TEST_SKIP=$RUNNER_TEMP/test-skip/skip.json`；`RECORD=true` 时设置 `BRAINCELL_FOOTPRINT_DIR=$RUNNER_TEMP/footprints`，用于记录测试历史。

`CI_WORKERS` 表示当前执行环境提供的 pytest 并行进程数；`ci_shards.py --coverage-workers` 将它转换为 `coverage_workers`，`--coverage-dist` 返回组内分配方式 `loadscope`（按测试类分配给进程）。实际执行命令为：

```bash
python -m pytest $TESTS -n "$coverage_workers" --dist "$distribution" \
    --cov --cov-report= --cov-fail-under=0 --durations=30 \
    --junitxml="$RUNNER_TEMP/junit-shard-$SHARD.xml"
```

`TESTS` 是文件路径字符串，多个路径以空格隔开。每组只启动一次 pytest，而不是循环为每个文件启动 pytest。若 `TESTS` 为空，则只测量导入 BrainCell 的覆盖率。

## 7. `conftest.py`：确定当前组实际运行的测试

pytest 收集测试后调用 `conftest.py` 的 `pytest_collection_modifyitems(config, items)`，其中 `items` 是当前收集到的测试用例列表。

1. 根据 `BRAINCELL_TEST_SKIP` 读取 `skip.json`，删除需要跳过的用例。
2. 根据 `BRAINCELL_TEST_SHARD` 得到 `index`（当前组编号）和 `count`（总组数）。
3. 将剩余用例对应的文件路径、`index`、`count` 传给 `ci_shards.py` 的 `shard_files(files, index, count)`。
4. `ci_shards.py` 根据 `.github/test_durations.json` 中的文件耗时，将最慢的文件优先放入当前预计耗时最少的组；`assign()` 返回 `shard_of`（文件路径到组编号的字典）。`shard_files()` 返回本组的文件路径集合：

   ```python
   return {name for name, shard in shard_of.items() if shard == index}
   ```

5. `conftest.py` 接收该集合 `keep`，将 `items` 替换为属于当前组的用例。pytest 随后通过 `-n` 指定的进程数并行执行。

`shard_of` 和 `keep` 都只在当前 Python 进程中使用，不会返回 GitHub Actions。分组以测试文件为单位，各组在自己的 pytest 进程里计算分组结果。

## 8. 结果汇总

每组通过后，`coverage-part` 上传 `.coverage`（`coverage-data-<组编号>`）、JUnit 测试报告（`junit-shard-<组编号>`），以及按需记录的 `footprints-shard-<组编号>`。若自托管 Runner 在测试开始前因资源排队超时，`ci_coverage_retry.py` 可允许 `coverage-shard.yml` 的 `retry` Job 再执行一次。

`coverage-report` 等待各组成功，下载覆盖率数据，调用 `ci_linux.sh coverage_report` 合并并检查覆盖率；`test-map` 在 `record=true` 时调用 `footprints.py --build` 生成新的历史测试映射；`ci-ok` 检查所需任务的最终状态。

## 9. 独立的 Plan 入口

`.github/workflows/ci-runners.yml` 是另一个仅手动触发的私有仓库工作流，调用 `.github/ci_runner_plan.py` 输出包含四个 pytest 命令的 Plan JSON，交给 `ci-runners/.github/workflows/ci.yml@v1` 执行。它不是上述普通 PR 的调用路径，也不使用 `ci_changes.py` 选择增量测试；同样通过 `BRAINCELL_TEST_SHARD` 和 `conftest.py` 计算每组内容。
