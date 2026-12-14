# 用户算例客户端

整个目录可单独复制给用户，目录名 `local_server/` 仅为兼容原有交付布局。使用 Python 3.13 或 3.14。算例 CLI 通过 TLS 加密的 TCP 连接直接访问控制器的固定地址（默认端口 8766），不需要运行本地转发进程。每条请求携带个人凭据，控制器负责身份校验、任务登记与调度。

首次使用时，将 `compute_submitter.toml.example` 复制为个人配置。例如从本目录执行

```bash
mkdir -p "$HOME/.config/compute"
cp compute_submitter.toml.example "$HOME/.config/compute/compute_submitter.toml"
export COMPUTE_SUBMITTER_CONFIG="$HOME/.config/compute/compute_submitter.toml"
```

若直接从开发仓库的 `ComputeResource_V4/compute_client/` 运行，则默认读取仓库根目录的 `config/local_server.toml`（模板为 `templates/local_server.toml.example`），也可以显式指定上述个人配置。开发配置与独立交付中的个人配置相互独立，均不自动读取 `.example`。

在控制器安装目录中直接调用 `runner/submitter/compute_client.py`（包括被测仓库通过该程序查询算例池）时，须设置 `COMPUTE_SUBMITTER_CONFIG` 或传入 `--config`，指向独立的用户端 TLS 配置。同目录的 `compute_submitter.toml` 是服务端监听配置，不能用作客户端配置。CI 客户端的本机 Unix Socket 和配置保持不变。

管理员需提供可信的公开 CA 证书（或用于信任的自签名服务器证书）。将证书放入个人配置目录并填写以下字段。示例地址须替换为实际分配的固定地址，并与服务器证书身份匹配。

```toml
controller_host = "192.0.2.10"
controller_port = 8766
tls_ca_file = "controller-ca.pem"
```

在个人 `~/.netrc` 中添加 Compute 条目，保留已有的 PyPI 条目，并执行 `chmod 600 ~/.netrc`。

```netrc
machine 192.0.2.10
  login user1
  password COMPUTE_TOKEN
```

`machine` 填写上述 `controller_host` 的值，`login` 填权限表中的用户标识，`password` 填原始 Token。从旧版迁移时可直接使用原 Token。

`tls_ca_file` 可以是相对个人配置目录的路径或绝对路径。CLI 必须检验服务器证书及主机名，不支持明文 TCP 或跳过证书验证。从旧版本升级时，显式移除个人配置中的 `socket_path` 和 `controller_socket_path`。重复导出不覆盖已有个人配置，仅移除已淘汰的 `local_server.py`。

设置前述环境变量后，可直接从工作区提交任务。查看和控制任务时可从本目录执行

```bash
python3 compute_submitter.py query  "$workflow_id" "$task_id"
python3 compute_submitter.py query-workflow
python3 compute_submitter.py query-queue "$workflow_id"
python3 compute_submitter.py user-status
python3 compute_submitter.py history
python3 compute_submitter.py cancel "$workflow_id" "$task_id"
python3 compute_submitter.py attach "$workflow_id"
```

CLI 收到 `source_received` 后可断开，算例由控制器继续执行，可按 Workflow ID 接回新产生的输出。完整日志的位置由控制器在提交回执的 `report_dir` 字段中返回；控制器报告目录保持现有授权机制，不提供报告文件自动下载。业务任务可直接读写计算节点可见的 NFS 共享数据和结果路径，无需把这些数据打包上传。个人请求由控制器通过独立权限服务认证；持有管理员 Token 才可调用 `status`。
