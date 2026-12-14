# 普通算例用户身份执行方案

权限服务登记并核验提交者的 Linux 身份。私有池使用提交者的 UID、主 GID 和附加组启动业务命令，机构池以共享账号执行及收包。私有节点归集、Core 结果写入、最终结果包生成及 SSH 回传由服务账号执行。最终交付沿用 [Workflow 结果交付方案](workflow-result-delivery.md)。

## 1. 身份分工

| 环节 | 执行身份 | 职责 |
| --- | --- | --- |
| 用户注册及认证 | 权限服务 | 认证管理员，绑定平台用户与现有 Linux 账号，签发个人 Token，向 Core 提供已核验身份 |
| 私有算例执行 | 提交者的 Linux UID、主 GID 和附加组 | 运行用户命令及其子进程，按实际文件权限读取输入、执行解释器、写入任务产物或用户自己的 NFS 目录 |
| 机构算例执行和结果回收 | 机构共享账号 | 在 Lustre 准备输出目录，运行 Slurm 任务，归集报告。共享账号的任务之间没有 UID 隔离 |
| 私有任务管理和结果回收 | `cirunner` | 管理启动、取消、超时和日志，归集已分配给该任务的结果目录，打包并经 SSH 回收到 Core |
| 最终结果交付 | `cirunner` | 写完 Core 的 Workflow 结果目录后，经 SSH 回传整个目录，或直接写入获准的结果目录 |

每次提交调用权限服务的 `query_execution_permission`。执行身份由管理员登记、Core 获取并下发，用户请求无法指定执行身份。参见[权限服务注册与迁移](../../permission_server/README.md)和[执行器安装](../deployment/executor.md)。

## 2. 用户注册接口

在现有 `POST /compute/permission` 上新增 `type: "register_user"`，由管理员调用，绑定已在受信计算节点和存储环境中开通的 Linux 账号。

| 请求字段 | 用途 |
| --- | --- |
| `type` | 固定为 `register_user` |
| `token` | 管理员的现有 Token，用于验证注册权限 |
| `user_id` | 稳定的平台用户标识，用于关联个人 Token、算力授权和 Linux 身份 |
| `linux_user` | 已开通的 Linux 账号名。服务端据此从可信账号清单核对 UID、主 GID 和附加组 |

可选的 `compute` 对象使用权限表现有算力字段，包括允许的池、节点、GPU 型号、额度、任务上限、时长与机构策略。省略时关闭算力。注册成功返回 `user_id`、普通用户角色、`identity` 和个人 `user_token`。个人 Token 的原文只在注册成功时返回一次。`identity` 包含 `linux_user`、数字 `uid`、主组 `gid` 和附加组列表 `groups`。UID、GID 和附加组由管理侧的账号清单决定。服务端持久化个人 Token 的摘要和已核验的身份映射，Token 轮换沿用同一用户的 UID 绑定。

重复用户、重复 UID、保留账号或未列入可信清单的账号、账号映射冲突均拒绝登记。注册操作通过受保护的管理连接完成，一次提交要同时保存凭据摘要和已核验身份。注册绑定已有账号，算力和数据访问继续按各自的授权配置判定。已有用户由管理员在私有表中补充 identity，保留原 Token 摘要及授权。 [权限表校验](../../permission_server/permission_store.py) · [本地 UID 唯一性校验](../../permission_server/permissions.py)

## 3. 按提交者身份运行任务

1. Core 用请求中的个人 Token 认证平台用户。授权成功后，从服务端身份映射获取 UID、主 GID 和附加组，并将其绑定到本次 Workflow 和对应的节点任务。客户端继续提供原有 Token 和任务参数。
2. Executor 验证派发任务的执行身份与该节点已配置的 Linux 账号一致。私有池由节点受控的系统级启动机制切换身份，实际业务进程及其子进程使用用户身份。源码目录及解释器的访问检查也在这一身份下执行。 [系统服务的用户与组配置](https://freedesktop.org/software/systemd/man/latest/systemd.exec.html#User=)
3. 任务按其实际权限读写 NFS 和本地文件。身份缺失、UID/GID 或附加组不匹配时，任务返回明确的启动错误。`cirunner` 继续管理该任务的资源约束、取消、超时及清理。业务进程使用任务环境，控制凭据及管理通道留在服务端。

旧查询继续按原格式提供算力授权。私有执行器仅在确认受控启动程序可用后声明 `compute_identity_v1`，Core 会拒绝向缺少该能力的节点下发普通算例。启动程序在切换身份前校验节点账号和可信清单，切换后再次核对有效 UID、GID 和附加组。机构池保持原有 Slurm 共享身份。参见[身份启动程序](../ComputeResource_V4/executor/local/compute_launcher.py)和[调度派发](../ComputeResource_V4/submitter/scheduler.py)。

## 4. `cirunner` 写包和 SSH 回传

1. 执行器为每个任务准备 `CI_JOB_RESULT_DIR`。任务 UID 可在自己的结果目录中写入产物，提交的 `task_inputs` 也在该目录供任务读取。`cirunner` 只需要在该任务的结果交接范围内读文件、归集和清理。业务进程的 stdout 和 stderr 由服务接收，服务日志、任务回执和 SSH 凭据保存在单独的服务目录。用户自己写入其他 NFS 目录的文件仍留在对应位置。 [任务启动和日志写入](../ComputeResource_V4/executor/local/job_worker.py)
2. 任务停止后，`cirunner` 收集已完成的任务输出，生成结果归档并经现有的节点 SSH 链路交给 Core。节点只归集这个任务目录内的产物，Core 在自己的目录中生成日志汇总和索引。 [现有任务目录](../ComputeResource_V4/executor/local/executor.py) · [节点归档](../ComputeResource_V4/executor/local/executor.py)
3. Core 以 `cirunner` 完成 `<core_root>/result/<workflow_id>/` 的写入。按结果交付方案选择 SSH 时，由 Core 上的 `cirunner` 打包并发起 SSH 回传，远端文件访问使用已配置的接收账号权限。选择直接写入时，`cirunner` 的写入范围限定在获准的结果目录。

私有池为任务输出目录设置访问和默认 ACL。仅用户和服务账号可访问。用户创建的 `0600` 文件仍可能阻止服务读取，任务停止后由该用户补充服务账号的产物读取与目录遍历权限，归集失败时保留现场。机构池为普通算例单独建立 `0777` 输出目录，控制文件及服务日志放在外面。共享目录可能被其他用户修改，机构侧不提供个人 UID 隔离。 [默认 ACL 与创建模式](https://man7.org/linux/man-pages/man5/acl.5.html)

## 5. 验收要点

| 场景 | 预期结果 |
| --- | --- |
| 注册与认证 | 管理员可绑定已核验账号，个人 Token 可得到对应 UID、主 GID 和附加组。普通调用方、冲突身份及保留账号的绑定请求被拒绝 |
| 两个用户分别运行任务 | 实际进程 UID、主 GID 和附加组与任务身份一致。各用户可以访问自己获准的 NFS 路径，对方的私有目录拒绝访问 |
| 任务启动失败或被取消 | 身份不匹配或节点缺少身份切换能力时拒绝启动。取消和超时后，Executor 能确认业务进程及其子进程已停止 |
| 结果归集 | 用户命令以用户身份产生文件，`cirunner` 能归集可读产物、写包并完成 SSH 回传。服务凭据只有负责传输的服务进程可访问 |
| Core 最终交付 | 按交付方案原样发布本次完成的 Workflow 目录，任务结果和交付结果分别可查 |
