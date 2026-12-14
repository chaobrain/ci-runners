# 普通算例用户身份执行方案

权限服务登记并核验提交者的 Linux 身份。执行器按实际分配节点决定进程身份。Core 按 Workflow 所在资源池决定[最终结果交付方式](workflow-result-delivery.md)。

## 1. 身份分工

| 执行器 | 调度与启动 | 节点身份及输出权限 |
|---|---|---|
| `Executor_UserUID` | 私有池 `local` 排队，节点通过 `compute-launcher` 启动 | 提交者 UID、主 GID 和本机附加组，ACL 交接 |
| `Executor_SharedDirect` | 同一私有池排队，节点按分配绑核，直接运行 Python | 公共账号运行和收包，任务输出目录 `0777` |
| `Executor_SharedSlurm` | 机构池排队，机构侧执行 `sbatch` | 公共账号运行和收包，任务输出目录 `0777` |

两个私有执行器共用节点程序。Core 在每个任务分配完成后检查对应节点的 `compute_mode` 与连接能力。同一个私有 Workflow 可以使用两种节点。两种共享模式都没有用户身份隔离，同账号的任务可能读写彼此的文件。

| 环节 | 执行身份 | 职责 |
| --- | --- | --- |
| 用户注册及认证 | 权限服务 | 认证管理员，绑定平台用户与现有 Linux 账号，签发个人 Token，向 Core 提供已核验身份 |
| 私有池用户身份执行 | 提交者的 Linux UID、主 GID 和本机附加组 | 运行用户命令及其子进程，按实际文件权限读取输入、执行解释器、写入任务产物或用户自己的 NFS 目录 |
| 私有池公共账号直连 | 节点 SSH 登录账号 | 使用分配的 CPU 与 GPU 映射启动程序，处理超时、取消和结果归集 |
| 机构算例执行和结果回收 | 机构共享账号 | 在 Lustre 准备输出目录，运行 Slurm 任务，归集报告。共享账号的任务之间没有 UID 隔离 |
| 用户身份节点的任务管理和结果回收 | `cirunner` | 管理启动、取消、超时和日志，归集已分配给该任务的结果目录，打包并经 SSH 回收到 Core |
| 最终结果交付 | `cirunner` | 写完 Core 的 Workflow 结果目录后，经 SSH 回传整个目录，或直接写入获准的结果目录 |

每次提交调用权限服务的 `query_execution_permission`。Core 只向用户身份执行器下发登录名、UID 和主 GID。用户请求无法指定执行身份。参见[权限服务注册与迁移](../../permission_server/README.md)和[执行器安装](../deployment/executor.md)。

## 2. 用户注册接口

在现有 `POST /compute/permission` 上新增 `type: "register_user"`，由管理员调用，绑定已在受信计算节点和存储环境中开通的 Linux 账号。

| 请求字段 | 用途 |
| --- | --- |
| `type` | 固定为 `register_user` |
| `token` | 管理员的现有 Token，用于验证注册权限 |
| `user_id` | 稳定的平台用户标识，用于关联个人 Token、算力授权和 Linux 身份 |
| `linux_user` | 已开通的 Linux 账号名。服务端据此从可信账号清单核对 UID 和主 GID |

可选的 `compute` 对象使用权限表现有算力字段，包括允许的池、节点、GPU 型号、额度、任务上限、时长与机构策略。省略时关闭算力。注册成功返回 `user_id`、普通用户角色、`identity` 和个人 `user_token`。个人 Token 的原文只在注册成功时返回一次。`identity` 只包含 `linux_user`、数字 `uid` 和主组 `gid`。UID 和主 GID 由管理侧的账号清单决定。服务端持久化个人 Token 的摘要和已核验的身份映射，Token 轮换沿用同一用户的 UID 绑定。

重复用户、重复 UID、保留账号或未列入可信清单的账号、账号映射冲突均拒绝登记。注册操作通过受保护的管理连接完成，一次提交要同时保存凭据摘要和已核验身份。注册绑定已有账号，算力和数据访问继续按各自的授权配置判定。已有用户由管理员在私有表中补充 identity，保留原 Token 摘要及授权。 [权限表校验](../../permission_server/permission_store.py) · [本地 UID 唯一性校验](../../permission_server/permissions.py)

## 3. 按节点选择执行身份

1. Core 用个人 Token 认证平台用户，将权限服务返回的身份绑定到 Workflow。客户端继续提供原有 Token 和任务参数。
2. 私有池默认使用 `user_uid`。节点只有通过受控启动程序探测后才声明 `compute_identity_v1`。启动程序先核对账号名、UID、主 GID 与本机账号库和可信清单是否一致，切换后再核对有效 UID 和主 GID。systemd 根据本机账号设置附加组，各节点可不同。身份或能力不符时拒绝启动。
3. 公共账号节点在 Core 与节点两端显式配置 `shared_direct`，连接时声明 `compute_shared_direct_v1`。节点不需要个人账号、sudo 或本机 Slurm。若用户级 systemd 不能落实内存上限，程序仍可启动，日志提示内存仅计入调度。独立进程组用于取消与超时，同账号下主动脱离会话的进程无法仅靠进程组约束。
4. 机构池继续使用原生 Slurm，机构侧按 Job ID 处理查询与取消。

NFS 路径按实际进程权限访问。调度器不检查挂载、不改写路径，也不会因程序读写失败而改派节点。参见[身份启动程序](../ComputeResource_V4/executor/local/compute_launcher.py)、[公共账号直连](../ComputeResource_V4/executor/local/shared_direct.py)和[调度派发](../ComputeResource_V4/submitter/scheduler.py)。

## 4. `cirunner` 写包和 SSH 回传

1. 执行器为每个任务准备 `CI_JOB_RESULT_DIR`。任务 UID 可在自己的结果目录中写入产物，提交的 `task_inputs` 也在该目录供任务读取。`cirunner` 只需要在该任务的结果交接范围内读文件、归集和清理。业务进程的 stdout 和 stderr 由服务接收，服务日志、任务回执和 SSH 凭据保存在单独的服务目录。用户自己写入其他 NFS 目录的文件仍留在对应位置。 [任务启动和日志写入](../ComputeResource_V4/executor/local/job_worker.py)
2. 任务停止后，节点执行账号收集已完成的任务输出，生成结果归档并经现有的节点 SSH 链路交给 Core。节点只归集这个任务目录内的产物，Core 在自己的目录中生成日志汇总和索引。 [节点归档](../ComputeResource_V4/executor/local/executor.py)
3. Core 以 `cirunner` 完成 `<core_root>/result/<workflow_id>/` 的写入。按结果交付方案选择 SSH 时，由 Core 上的 `cirunner` 打包并发起 SSH 回传，远端文件访问使用已配置的接收账号权限。选择直接写入时，`cirunner` 的写入范围限定在获准的结果目录。

用户身份执行器为任务输出目录设置访问和默认 ACL。用户创建的 `0600` 文件仍可能阻止服务读取，任务停止后由该用户补充服务账号的产物读取与目录遍历权限，归集失败时保留现场。两种公共账号执行器在写好输入后开放单独的 `0777` 输出目录，控制文件及服务日志放在外面。 [默认 ACL 与创建模式](https://man7.org/linux/man-pages/man5/acl.5.html)

## 5. 验收要点

| 场景 | 预期结果 |
| --- | --- |
| 注册与认证 | 管理员可绑定已核验账号，个人 Token 可得到对应登录名、UID 和主 GID。普通调用方、冲突身份及保留账号的绑定请求被拒绝 |
| 用户身份执行器 | 实际进程 UID 和主 GID 与任务身份一致。附加组按本机账号生效。各用户可以访问自己获准的 NFS 路径，对方的私有目录拒绝访问 |
| 公共账号直连执行器 | 指定或自动分配节点均使用公共账号运行，按分配绑核，节点不调用 sudo 或二次投递 Slurm，单个任务取消不影响其他任务 |
| 任务启动失败或被取消 | 身份不匹配或节点缺少身份切换能力时拒绝启动。取消和超时后，Executor 能确认业务进程及其子进程已停止 |
| 结果归集 | 用户命令以用户身份产生文件，`cirunner` 能归集可读产物、写包并完成 SSH 回传。服务凭据只有负责传输的服务进程可访问 |
| Core 最终交付 | 按交付方案原样发布本次完成的 Workflow 目录，任务结果和交付结果分别可查 |
