# 矩阵算例工作区

```text
submit.py                  在用户主机组装请求并调用算例 CLI
cluster_job/               实际上传到集群的目录
├── run.py                 在计算节点上执行
└── data/matrix_input.json  各 Task 共用的输入
tests/test_demo.py          本地算例测试
```

在本目录预览请求或运行本地测试

```bash
python3 submit.py --python-path /usr/bin/python3 --print-json
python3 -B -m unittest discover -s tests -v
```

提交前，在当前终端设置 `COMPUTE_SUBMITTER_CONFIG` 和 `COMPUTE_SUBMITTER_TOKEN_FILE`，并按用户侧说明配置固定控制器地址及可信 TLS 证书，CLI 直接连接控制器，不需要启动本地服务。共享 NFS 数据和业务结果可通过计算节点可见的路径直接读写。配置、令牌和大数据可保存在上传目录以外。提交者负责 `cluster_job/` 中的全部内容，包括隐藏文件。[用户客户端配置](../local_server/README.md)

```bash
python3 submit.py --python-path /usr/bin/python3
```

将 `--python-path` 换成计算节点上备好依赖的解释器绝对路径。默认提交两个 CPU Task，分别计算一次和两倍的矩阵乘积。工作区默认调用同级 `local_server/compute_submitter.py`。如果工作区独立存放，可用 `COMPUTE_SUBMITTER_PATH` 指定该 CLI。

首行回执提供 `workflow_id`、`task_ids` 和 `report_dir`。在控制器的 `<report_dir>/job_index.json` 中按 Task 查找各自的结果目录，其中的 `matrix_result.json` 保存运算结果，`console.log` 保存命令输出。
