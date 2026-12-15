# 平台权限服务

`server.py` 是本机 HTTP 入口。`user/` 负责账号、授权和持久化，`compute/` 负责算力策略和用量，`pypi/` 返回仓库权限，`token/` 与 `filesys/` 校验登记的模块授权。原有 `permissions.py` 继续向文件系统提供本地 ACL 操作。

## 1. 初始化与启动

在 `permission_server/` 目录执行。`--init-admin` 只在空表或两表都不存在时初始化，创建的管理员密码只显示一次。命令输出含敏感信息。

```bash
python3 server.py --init-admin example-admin
python3 server.py --check
python3 server.py
```

默认监听 `127.0.0.1:8765`。`--port` 改端口，`--permissions /private/config/permissions.json` 指定授权表，用户表固定为同目录下的 `users.json`。首次启动可以直接初始化或先复制 [users.json.example](templates/users.json.example) 与 [permissions.json.example](templates/permissions.json.example)。两张表须一起备份，限制目录和文件的访问权限。

- `config/users.json` 顶层为 `users`，键为永久用户 ID，值包括 `username`、`role`、`password_sha256`、`password_expires_at`。
- `config/permissions.json` 顶层四个模块分别以用户 ID 为键。存在且未过期的条目代表该项授权。额外的 `reporter_token_sha256` 只用于机构用量上报。
- 读写均加锁。跨表修改先落盘到临时事务文件 `.permissions.pending`，再分别原子替换两表。写入中断后，下次读取前执行恢复。表损坏或缺失时停止授权。
- 密码为系统随机生成的 64 位十六进制字符串。注册或重置默认有效 365 天，每个模块从首次授予起默认有效 365 天。时间采用带时区的 ISO 8601 格式，达到到期时刻即失效。重置密码不会给模块续期。

## 2. 管理员接口

使用 `POST /user/permission`，请求头 `Content-Type: application/json`。每次请求都包含管理员的 `login`、`password` 和操作 `type`。管理员身份来自有效平台账号。普通用户不能自行注册、选择密码或更改授权。

| type | 其余请求字段 | 结果 |
|---|---|---|
| `register_user` | `username`，可选 `role`、`password_expires_at`、`permissions` | 注册并返回新 `user_id`、一次性显示的 `password` 及到期时间 |
| `get_all_permissions` | 无 | 所有账号和配置的授权，不含密码或摘要 |
| `query_user_permission` | `user_id` | 单个账号和各模块授权，包括已过期条目 |
| `check_permission` | `user_id`、`module` | `allowed` 表示当前能否准入该模块，管理员可直接读取 PyPI |
| `set_user_permission` | `user_id`、`module`、`permission` | 新增授权或覆盖给出的顶层字段，保留未指定字段 |
| `delete_user_permission` | `user_id`、`module` | 撤销一个模块的授权 |
| `clear_user_permissions` | `user_id` | 清空全部模块授权，保留账号及其平台角色 |
| `set_password_expiration` | `user_id`、`password_expires_at` | 单独调整密码到期时间 |
| `reset_password` | `user_id`，可选 `password_expires_at` | 生成一个新密码，旧密码立即失效 |
| `delete_user` | `user_id` | 删除账号及全部模块授权 |

注册示例。`role` 默认 `user`，可设为 `admin`。省略 `permissions` 时不授予任何模块。`pypi`、`token`、`filesys` 只接受可选的 `expires_at`。模型和文件服务尚未接入这些模块条目。

```json
{
  "type": "register_user",
  "login": "example-admin",
  "password": "<管理员密码>",
  "username": "alice",
  "permissions": {
    "pypi": {},
    "compute": {
      "identity": {"linux_user": "example-user", "uid": 12001, "gid": 12001},
      "allowed_pools": ["local", "institution"],
      "allowed_nodes": ["node-a"],
      "allowed_gpu_models": ["example-gpu"],
      "gpu_limit": 2,
      "gpu_model_limits": {"example-gpu": 2},
      "task_limit": 8,
      "max_task_minutes": 60,
      "pool_policies": {"institution": {"balance": 100.0, "max_task_minutes": 120}}
    }
  }
}
```

授予 Compute 时，管理员提供现有 Linux 账号名、UID 和主 GID。名称和 UID 不能与其他绑定重复。执行节点的 `compute-launcher.accounts.json` 仍由节点管理员维护。各资源列表默认空，限额默认 0。嵌套对象按整个字段替换。`pool_policies` 为机构池提供余额与可选的单独时长上限。

只调整已授权用户的任务上限，保留原到期时间、身份和其他权限。

```json
{
  "type": "set_user_permission", "login": "example-admin", "password": "<管理员密码>",
  "user_id": "<注册返回的 ID>", "module": "compute", "permission": {"task_limit": 12}
}
```

授予或续期 PyPI 读取权限时，使用 `"module": "pypi"` 和 `"permission": {"expires_at": "2028-01-01T00:00:00+08:00"}`。管理员可直接管理仓库。删除再注册同一用户名会得到全新的用户 ID。删除或撤权只影响之后的请求，不终止已受理的作业。

## 3. 业务接口

所有入口使用 POST JSON，最大 16 KiB。格式错误返回 HTTP 400，未知路径返回 404，错误方法返回 405，存储异常返回 503。格式正确的授权决定返回 200，调用方必须检查响应内容。登录失败使用 `invalid_credentials`，授权不足使用 `permission_denied`。

### PyPI

`/pypi/permission` 只接收 `login` 和 `password`。例如普通读者的响应如下。

```json
{"authenticated":true,"user":"u000001","read":true,"publish":false,"delete":false,"manage":false}
```

账号有效但缺少读取权限时 `read` 为 false。管理员的四个操作均为 true。认证失败返回 `{"authenticated":false,"error":"invalid_credentials"}`。

### Compute

`/compute/permission` 接收 `login`、`password`、`type`。除 `query_status_permission` 外可传 `pool`，默认 `local`。

| type | 用途 |
|---|---|
| `query_compute_permission` | 返回 `authenticated`、`user`、`role`、`compute_enabled` 和当前池的有效配额。管理员缺少个人授权时仍可管理平台 |
| `query_execution_permission` | 提交时另返回 `identity`。所有角色都需要有效的 Compute 授权 |
| `query_status_permission` | 只允许管理员查看全局状态，以 `accepted` 表示结果 |
| `query_user_permission` | 管理员传目标 `user_id`，返回 `accepted`、`requester`、`permission`，用于控制器的用户查询 |

`user` 和 `requester` 都是平台 ID。普通用户授权失效后，提交、查询历史、接回、取消等新请求全部被拒绝。控制器的 `[compute]` 默认连接 `http://127.0.0.1:8765/compute/permission`。跨机访问需要 HTTPS。

### 机构用量上报

同一个 `/compute/permission` 入口支持 `report_compute_usage`。控制器使用 `permission_report_token_file` 保存专用服务凭据，权限表中配置其 SHA-256 小写十六进制摘要 `reporter_token_sha256`。此接口不接受平台密码代替服务凭据。

```json
{
  "type": "report_compute_usage", "token": "<服务凭据>", "user": "u000001",
  "source": "compute", "pool": "institution", "workflow_id": "workflow-001",
  "task_id": "task-0", "job_id": 12345,
  "resources": {"cpus": 4, "memory_mib": 8192, "gpus": {"H100": 1}},
  "elapsed_seconds": 3600
}
```

CI 记录使用 `source: "ci"`、`user: "ci"` 和空 GPU 对象。按池、Workflow、Task 和 Job ID 去重，冲突返回 `usage_conflict`。`permissions.usage.jsonl` 不含凭据，上报不会直接扣减余额。

## 4. 测试

在 `ComputeResource/` 运行 `python3 -m unittest discover -s permission_server/test -p '*_test.py'`。本地 ACL 测试需要安装 `pylibacl`。
