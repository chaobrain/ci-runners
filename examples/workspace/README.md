# ComputeResource 作业示例

请在个人工作区中运行这些命令。A–D 使用私有池，E 使用机构 Slurm。每次提交一个任务，默认由 Core 保存报告。

| 任务 | CPU 核数 | 内存 | GPU 数量 | 计算内容 |
| --- | ---: | ---: | ---: | --- |
| A | 2 | 2 GiB | 1 | JAX 稠密矩阵乘法与校验 |
| B | 6 | 8 GiB | 3 | 在同一节点的三张卡上分别校验 cuSPARSE 稀疏矩阵乘法 |
| C | 10 | 16 GiB | 0 | JAX CPU 矩阵计算与统计 |
| D | 2 | 2 GiB | 1 | 单卡计算和实时日志 |
| E | 1 | 512 MiB | 0 | 打印 Slurm 作业编号、主机名和平方和 |

## 准备

1. 提交机使用 Python 3.13 或更高版本，安装与模板配套的 ComputeResource SDK。从源码安装时在仓库根目录执行 `python3 -m pip install .`。
2. 配置客户端连接、CA 证书和个人 `~/.netrc`。配置优先使用 `--config` 或 `COMPUTE_SUBMITTER_CONFIG`，其次读取 `../local_server/compute_submitter.toml`，最后使用 SDK 默认配置 `~/.config/compute/compute_submitter.toml`。
3. 确认计算节点上的 Python 解释器绝对路径和依赖。A–D 需要 JAX 和 NumPy，GPU 任务还需要适配节点的 CUDA 环境。B 需要支持 cuSPARSE 的 JAX 版本。E 只依赖标准库。
4. A、B、C 首次运行前，在本目录用装有 NumPy 的 Python 执行 `python3 generate_inputs.py`。脚本使用固定种子生成各任务的 `local_data.npz`，保留已有文件。输入随任务上传，无需预先在共享盘放置数据。

## 提交与查询

先将以下路径替换为目标节点上的解释器路径。下方的 `--print-json` 仅预览提交计划，不连接集群。

```bash
node_python=/path/to/node/env/bin/python
./submit_gpu_task_a.sh --python-path "$node_python" --print-json
python3 submit.py C --python-path "$node_python" --print-json
```

去掉 `--print-json` 即可提交。`submit.py` 接受 A、B、C、D，可用 `--node` 和 `--partition` 限定目标。若多个节点上的解释器路径不同，指定已核实的节点。机构作业使用单独入口，按授权填写池名和分区。

```bash
./query_info_queue.sh
./submit_gpu_task_a.sh --python-path "$node_python"
python3 submit.py C --python-path "$node_python"
python3 submit_slurm.py --pool institution --partition YOUR_PARTITION --python-path /path/to/site/bin/python
```

`./query_info_queue.sh --pool institution` 显示机构分区额度，队列仍包含本人跨池排队任务。收到源码上传确认后按 Ctrl+C 只停止本地等待。取消时从队列复制两个 ID，执行 `./cancel_task.sh WORKFLOW_ID TASK_ID`。脚本先核对本人排队列表。

## 结果

A、B、C 在 `CI_JOB_RESULT_DIR` 写入 `input/local_data.npz`、`result/results.npz`、`result/summary.json` 和 `artifacts.tar.gz`。D、E 的输出在 `console.log` 中。

需要取回报告时，在提交命令中添加 `--result-dir /path/to/authorized/new-run`。父目录须已存在并获授权，最后一级目录由 Core 创建。计算成功看 `success`，交付成功看 `delivery.status` 是否为 `delivered`。

## 离线检查

在本目录执行 `python3 -m unittest discover -s tests -v`，无需真实提交、使用 GPU 或连接 Slurm。
