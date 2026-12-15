# 用户算例客户端

整个目录可单独复制给用户，目录名 `local_server/` 仅为兼容原有交付布局。使用 Python 3.13 或 3.14。算例 CLI 通过 TLS 加密的 TCP 连接直接访问控制器的固定地址（默认端口 8766），不需要运行本地转发进程。每条请求携带个人凭据，控制器负责身份校验、任务登记与调度。

首次使用时，从本目录安装个人配置模板。若已有个人配置，不要覆盖。

```bash
cfg="$HOME/.config/compute"
mkdir -p "$cfg"
test -e "$cfg/compute_client.toml" || install -m 600 compute_client.toml.example "$cfg/compute_client.toml"
```

源码、交付版、控制器目录内的算例 CLI 和 SDK 默认读取 `~/.config/compute/compute_client.toml`。可用 `COMPUTE_CLIENT_CONFIG` 指定其他路径；显式 `--config` 或 SDK `config=` 优先。服务端配置 `controller.toml` 不能用作个人配置。CI 的本机 Unix Socket 配置不变。

管理员需提供可信的公开 CA 证书（或用于信任的自签名服务器证书）。将证书放入个人配置目录并填写以下字段。示例地址须替换为实际分配的固定地址，并与服务器证书身份匹配。

```toml
controller_host = "server.example.invalid"
controller_port = 8766
tls_ca_file = "controller-ca.pem"
```

在 `~/.netrc` 中添加与 `controller_host` 完全匹配的条目。主机名不带端口。使用权限服务登记的用户名和签发的密码，PyPI 使用同一主机名时共用此条目。将 TOML 和 `.netrc` 的权限都设为 `0600`。TOML 不再接受 `token`。

```text
machine server.example.invalid
login example-user
password REPLACE_WITH_ISSUED_PASSWORD
```

`tls_ca_file` 可相对于个人配置目录，也可以是绝对路径。CLI 必须校验服务器证书及主机名，不支持明文 TCP 或跳过证书验证。

完成配置后，可直接从工作区提交任务。查看和控制任务时可从本目录执行

```bash
python3 compute_submitter.py query  "$workflow_id" "$task_id"
python3 compute_submitter.py query-workflow
python3 compute_submitter.py query-queue "$workflow_id"
python3 compute_submitter.py user-status
python3 compute_submitter.py history
python3 compute_submitter.py cancel "$workflow_id" "$task_id"
python3 compute_submitter.py attach "$workflow_id"
```

CLI 收到 `source_received` 后可断开，算例由控制器继续执行，可按 Workflow ID 接回新产生的输出。完整日志的位置由控制器在提交回执的 `report_dir` 字段中返回；控制器报告目录保持现有授权机制，不提供报告文件自动下载。业务任务可直接读写计算节点可见的 NFS 共享数据和结果路径，无需把这些数据打包上传。个人请求由控制器通过独立权限服务认证；平台管理员才可调用 `status`。
