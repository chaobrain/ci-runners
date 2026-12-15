# 执行器安装目录

此文件也随执行器安装到 `<executor_root>/source/README.md`。实际安装由 `deployment/deploy.py executor` 完成。

独立交付目录 `server/executor/` 包含三份 `.json.example`，分别用于个人账号清单、GPU 隔离和 GPU 占用豁免。它们不会自动生效。启动器账号与隔离策略由节点管理员单独安装，不要放进 `nodes/`。

使用导出的 `server/executor/` 时，在节点上复制 `nodes/executor.toml.example` 为 `nodes/<节点名>.toml`。文件名指定节点名，不再填写 `executor_name`、`local_resource_groups`。核对 `compute_mode` 和 CPU/GPU 编号映射，安装时传入根目录及解释器路径。在本目录执行

```bash
python3 deploy.py --node node-a --root /path/to/ci_runner --python /path/to/python3.13
```

```text
ci_runner/
├── source/                    # 执行器源码快照和本机节点配置
├── executor/
│   ├── executor.py
│   ├── job_worker.py
│   ├── compute_launcher.py
│   ├── shared_direct.py
│   ├── ci_pytest_progress.py
│   ├── executor.toml
│   └── run.sh
├── pip.lock                   # 控制端报告依赖安装锁
└── ci_task/
    ├── source/<workflow_id>/  # 发布锁位于 source/.locks/
    ├── envs/<workflow_id>/    # 按 workflow 划分，运行时创建
    │   ├── .venv/
    │   ├── .venv-ready
    │   └── pip.lock
    ├── <job_id>/
    ├── outputs/<workflow_id>/<job_id>/  # 公共账号直连任务的输出目录
    └── result/<workflow_id>/
```

执行器不持有 SSH 私钥，也不运行 Slurm。将控制器对应公钥授权到执行器普通用户的 `authorized_keys`；由提交器通过 SSH 调用 `executor/run.sh serve`，不需要手动启动进程。

重复部署保留任务目录、pip 锁及 `executor/pip.env` 等本地设置，重新生成 `executor.toml`。在已安装的 `source/` 下也可以独立运行 `python3 deploy.py --node <node-name> --root <executor_root>`。

## 私有池执行模式

在节点模板 `nodes/<节点名>.toml` 的表格之前设置 `compute_mode`，与 Core 的 `[executors.<节点名>]` 保持一致。部署优先使用节点模板中的显式值，省略时沿用已安装的值，新装默认 `"user_uid"`。模式只影响普通算例。执行器用 `base_python_path`，用户程序用提交时指定的 `python_path`。

### 公共账号直连 `shared_direct`

使用普通 SSH 登录账号。无需配置 sudo、个人 Linux 账号、ACL 或节点本机的 Slurm。节点需要可执行的 `/usr/bin/taskset`，登录账号可写执行器目录。连接时声明 `compute_shared_direct_v1`。控制端分配 CPU 和 GPU 编号，节点按配置映射，纯 CPU 任务的 `CUDA_VISIBLE_DEVICES` 为空。

任务在独立会话中运行。有可用的用户级 systemd 和内存控制器时使用 `MemoryMax`，否则在任务日志提示内存仅计入调度。任务停止后检查会话内剩余进程，再通知 Core。仅 `ci_task/outputs/<workflow_id>/<job_id>/` 设为 `0777`。公共账号任务可以相互访问，程序自行读写 NFS 时依赖实际挂载与登录账号权限。

### 用户身份执行 `user_uid`

普通算例要求 Linux systemd 系统管理器、CPU 和内存控制器、`/usr/bin/python3`、`/usr/bin/setfacl` 和支持 POSIX ACL 的任务文件系统。用户必须有到达 `<executor_root>` 的目录遍历权限。执行器给指定用户开放源码的读取和遍历、当前任务 `output/` 的读写。管理文件和日志留在上层目录。

以下安装由节点管理员完成，普通部署程序不会修改主机授权。

1. 将审核过的 `compute_launcher.py` 独立安装为 `/usr/local/bin/compute-launcher`，保留首行，属主为 root，权限 0755。该文件及其父目录只允许管理员修改。禁止把服务账号可改写的源码路径作为 sudo 目标。
2. 管理员建立 `/usr/local/bin/compute-launcher.accounts.json`，属主 root，权限 0600。内容形如 `{"example-user":{"uid":12001,"gid":12001}}`。仅列入允许执行任务的个人账号。登录名、UID、主 GID 必须与权限服务及本机账号库一致。个人任务由 systemd 按本机账号设置附加组。升级时同步更新权限服务、Core、执行器和独立安装的启动器，删除旧个人清单及权限表个人身份中的 `groups`。CI 专用清单保留该字段。
3. 仅允许执行器服务账号以 root 无交互运行上述无参数命令。sudoers 中以 `<服务账号> ALL=(root) NOPASSWD: /usr/local/bin/compute-launcher ""` 表示该授权。保持系统命令路径可信，禁止授予通用 Python、shell 或 systemd 管理命令的 sudo 权限。
4. 新连接会探测 `compute_identity_v1`。缺失该能力时拒绝个人身份算例。每个任务的系统服务为 `ci-job-<job_id>-<worker_pid>.service`。任务用户在命令停止后补充产物 ACL，服务账号确认停止后收包。禁止链接、非本人的产物和特殊文件进入个人身份任务归档。交接失败保留节点现场。

### 私有设备按任务限制 GPU

只在已完成主机权限配置的私有 `user_uid` 节点启用。Core 和 CI 继续使用原有入口、分配及消息格式。节点模板在第一个表之前设置

```toml
compute_mode = "user_uid"
gpu_isolation = true
gpu_occupancy_monitor = true
```

新装默认关闭隔离，重装省略时沿用已安装值。若旧安装曾关闭占用监控，重装时使用 `CI_GPU_OCCUPANCY_MONITOR=1`。隔离节点禁止关闭监控。部署程序只安装执行器文件，不会修改主机权限。

**每台设备首次上线**　先暂停派发并等在途任务结束，由管理员完成以下准备。

1. 核对 cgroup v2 和 systemd 设备控制。先确定本机启用范围，只有管理员可以在启动器的 `compute-launcher.gpu.json` 中选择 `scope`。默认严格模式要求普通 SSH、用户服务所在的 `user.slice` 已禁用计算卡。其他可由用户直接启动进程的入口也要受限。分阶段上线时可先只限制 CS 和 CI 任务，保留现有登录会话的 GPU 权限。
2. 将系统级 `compute.slice` 与 `user.slice` 分开。允许任务账号按底层文件权限访问计算卡和所需控制设备，由每个任务的 `DevicePolicy=closed` 和 `DeviceAllow` 限制实际访问。核对驱动已加载、`/dev/nvidiactl`、`/dev/nvidia-uvm` 和物理卡设备存在。这里按整张 NVIDIA 显卡分配。
3. 按上节安装新版受控启动器和个人账号清单。另设独立无 sudo 的 CI 任务账号，不能与执行器或个人账号共用 UID。管理员在启动器同目录创建 `compute-launcher.gpu.json`，属主 root，权限 0600。内容为一个与本机账号库一致的 CI 身份对象，字段为 `linux_user`、`uid`、`gid` 和 `groups`，前三者分别为账号名、数字 UID、数字主 GID，最后一项为数字附加组列表。该文件存在时拒绝按旧模式启动。
4. CI 账号须可遍历执行器根目录、读取并执行基础 Python 及标准库，不能修改基础解释器、执行器或服务凭据。执行器对工作流源码、虚拟环境、安装锁和任务输出设置 ACL。隔离的 CI 命令仅接收任务环境和运行所需变量，不继承执行器账号的私有环境。若依赖私有包源，核对 CI 账号自己的访问配置。

| CI 身份对象的可选字段 | 启动时的检查 |
|---|---|
| 省略 `scope` 或设置 `"scope": "strict"` | 普通会话的 `user.slice` 和零卡任务服务都必须无法打开计算卡。 |
| `"scope": "tasks"` | 只检查零卡任务服务。SSH、用户服务以及其他独立进程仍可沿用原来的访问权限。 |

其他值会被拒绝。该字段只属于管理员的 GPU 策略，不能放在个人账号清单、提交请求或执行器 TOML 中选择。两种模式都需要独立 CI 账号，都会限制 CS 和 CI 任务。只有严格模式下另行配置了普通会话权限，才能阻止用户在任务之外直接用卡。

**节点启动和运行**　执行器按 PCI 顺序核对 UUID，启动器按驱动记录的设备次编号定位设备文件。每次启动在最终任务身份下检查分配的卡和控制设备可打开，未分配的卡被内核拒绝。身份、映射或权限不符时停止启动。任务和子进程确认结束后，结果交接服务不获得 GPU 权限。占用监控借助独立的短时系统服务执行固定查询，失败时上报未知。

**逐台验证**　重连后，通过原 CI 入口和 CS 分别验证零卡、单卡、修改可见性变量、取消及超时，核对进程身份、获批卡的 UUID、日志、进度、产物回收与后续任务。严格模式还需用同一普通账号验证 SSH 直接计算被拒绝，并检查定时任务和容器等实际入口。切换期间先暂停派发，验证时再按需恢复。无需逐任务审批。

### GPU 占用豁免

`config/gpu-occupancy-exemptions.json` 记录外部进程的豁免规则。`ignored_process_types` 省略时默认为 `["G"]`，驱动的计算进程查询只保留包含计算的进程。`process_exemptions` 是规则列表，节点名 `node`、进程文件名 `process_name` 和 Linux 账号 `user` 三项均精确匹配才跳过该进程。同一张卡上的其他计算进程仍参与占用判断。

部署把规则文件放在本机 `executor.toml` 旁，执行器启动时读取。独立安装包可将同名文件放在 `deploy.py` 旁。重复部署缺少源文件时保留本机规则，随包提供空的 `process_exemptions` 列表即可清除豁免。隔离节点的占用以受控启动器的 GPU 和 PID 为准。旧启动器缺少进程名时，执行器可以从获准的本机 NVIDIA 查询补齐同一 GPU 和 PID 的名称。无法取得名称时按原占用规则处理。

### 其他执行器

机构 Slurm 执行器使用原共享账号，不安装该启动程序。仅普通算例的 `outputs/<workflow_id>/<task_id>/` 为 0777，控制文件和服务日志与其分离。共享身份无法隔离同账号的其他任务。

Workflow venv 和安装锁由执行器按需创建，不需要增加节点配置；该 workflow 的全部任务退出并确认报告回传成功后，独立清理其工作数据，不影响其他 workflow。报告失败的数据保留。`receive-source` 增加 `workflow_id` 参数，更新前等待现有任务和报告处理结束，并同步更新提交器及所有执行器。不迁移或自动删除旧的设备级、仓库级工作目录。
