# 用户本地服务

整个目录可单独复制给用户。使用 Python 3.13 或 3.14。服务接受本机 Unix Socket 连接，双向转发 JSON 消息、源码包和实时日志。每条请求携带算例 CLI 读取的个人凭据，控制器负责身份校验、任务登记与调度。

首次使用时，将 `compute_submitter.toml.example` 复制为个人配置。例如从本目录执行

```bash
mkdir -p "$HOME/.config/compute"
cp compute_submitter.toml.example "$HOME/.config/compute/compute_submitter.toml"
export COMPUTE_SUBMITTER_CONFIG="$HOME/.config/compute/compute_submitter.toml"
export COMPUTE_SUBMITTER_TOKEN_FILE="$HOME/.config/compute/token"
```

将管理员发放的个人令牌放入上述 token 文件。编辑个人配置中的 `controller_socket_path`，填写**用户主机能连接的控制器算例 Socket 的绝对路径**。同机部署时通常是 `<core_root>/runner/submitter/compute_submitter.sock`。跨主机时需已有可访问的 Unix Socket 转发端点。客户端和本地服务默认使用个人配置旁的 `compute_submitter.sock`，也可在同一份配置中设置 `socket_path`。

启动本地服务并保持该终端运行

```bash
python3 local_server.py --config "$COMPUTE_SUBMITTER_CONFIG"
```

在另一个终端设置相同的两个环境变量，从工作区提交任务。查看和控制任务时可从本目录执行

```bash
python3 compute_submitter.py query  "$workflow_id" "$task_id"
python3 compute_submitter.py query-workflow
python3 compute_submitter.py query-queue "$workflow_id"
python3 compute_submitter.py user-status
python3 compute_submitter.py history
python3 compute_submitter.py cancel "$workflow_id" "$task_id"
python3 compute_submitter.py attach "$workflow_id"
```

按 Ctrl+C 可关闭本地服务。CLI 收到 `source_received` 后可断开，算例由控制器继续执行，重新启动本地服务后可按 Workflow ID 接回新产生的输出。完整日志的位置由控制器在提交回执的 `report_dir` 字段中返回。个人请求由控制器通过独立权限服务认证；持有管理员 Token 才可调用 `status`。
