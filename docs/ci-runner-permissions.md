# V4 服务账号权限与验证

下文用 `example-runner` 代指节点的 Linux 服务账号，配置 sudoers 时请替换为实际账号。`[compute.users.u000001]` 中的 `u000001` 是提交者的平台 ID。私有池按节点选择个人身份或公共账号直连。服务账号无需读写所有用户的家目录、数据集或实验目录。

## 1. 权限清单

| 位置 | 所需权限 |
| --- | --- |
| Core | 可运行 Slurm 提交、查询和取消命令，读写 `runner/source/`、`result/`、`persistent/` 和日志目录。可读取 TLS 与 SSH 私钥，通过 SSH 登录执行器 |
| 私有节点 `user_uid` | 服务账号管理 `<executor_root>/ci_task/`，可创建、归集和清理任务目录，文件系统支持 POSIX ACL。任务用户可遍历到执行器根目录，读取源码并执行指定 Python |
| 私有节点 `shared_direct` | 共享 SSH 账号可使用 `/usr/bin/taskset`，读写任务目录并执行指定 Python。仅任务输出目录设为 `0777`，无需 sudo 或个人 UID 切换 |
| 直接交付 | Core 上的服务账号对已存在的目标父目录有 `rwx`，对各级祖先有 `x`。提交者也须能遍历到目标。文件系统需支持 ACL 和 `RENAME_NOREPLACE` |
| SSH 回传 | Core 服务账号可读取 `<core_root>/ssh/delivery/<平台ID>/id_ed25519`，已核验接收主机指纹。接收账号能运行 Python 3，能在预设根目录创建并发布结果 |
| 机构池 | 共享账号可提交、查询、取消作业并读写工作区。仅任务输出目录设为 `0777`，无需配置身份切换。共享账号不提供个人 UID 隔离 |

## 2. 私有节点验证

**公共账号直连节点** 以共享账号运行 `/usr/bin/taskset -pc $$` 检查可用 CPU。核对 Core 和节点的 `compute_mode = "shared_direct"`，提交一次纯 CPU 任务，确认实际 UID 为共享账号，输出目录为 `0777`。内存上限无法生效时检查日志中的提示。以下 sudo 配置仅用于个人身份节点。

管理员将 [启动程序](../ComputeResource_V4/executor/local/compute_launcher.py) 安装为 `/usr/local/bin/compute-launcher`（root 所有，0755），同目录的 `compute-launcher.accounts.json` 由 root 持有，权限 0600。服务账号不能修改这两个文件及其父目录。仅授权无参数启动命令，详见[节点部署](../deployment/executor.md)。

```sudoers
example-runner ALL=(root) NOPASSWD: /usr/local/bin/compute-launcher ""
```

在每台个人身份节点以服务账号执行，替换示例登录名。首行的账号名、UID、主 GID 应与权限服务及节点清单一致，末行应输出 `compute_identity_v1`。

```bash
id example-user
stat -c '%U %a %n' /usr/local/bin/compute-launcher{,.accounts.json}
printf '%s\n' '{"operation":"probe"}' | sudo -n /usr/local/bin/compute-launcher
```

## 3. Core 交付验证

私有池和机构池共用 Core 的 `runner/submitter/controller.toml` 中的 `[compute.users.<user_id>]`。报告只留在 Core 时无需配置交付。直写配置 `result_roots`，SSH 交付配置 `ssh_target`、`ssh_result_root` 和用户专用密钥。改后重启提交器使配置生效。

```toml
[compute.users.u000001]
result_roots = ["/shared/results/example"]
ssh_target = "receiver.example.invalid"
ssh_result_root = "/receiver/results/example"
```

以 Core 服务账号执行对应检查。把示例值换成实际配置。直接写入测试应能创建并删除临时目录，SSH 测试应无交互输出 Python 版本并成功创建和删除远端临时目录。

```bash
root=/shared/results/example
namei -l "$root"
getfacl -p "$root"
probe=$(mktemp -d "$root/.check.XXXXXXXX") && rmdir "$probe"

ssh -o BatchMode=yes -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes \
  -i /path/to/core_root/ssh/delivery/example/id_ed25519 receiver.example.invalid \
  'python3 -I -V && d=$(mktemp -d /receiver/results/example/.check.XXXXXXXX) && rmdir "$d"'
```

**提交时报 `outside ... authorized result roots`** 表示 Core 拒绝了目标路径。先核对平台 ID 和 `result_roots`，再检查文件系统权限。两池的 `result_dir` 都须指向获准根目录下尚不存在的新目录。

**最终验证** 指定 `result_dir` 提交一个 0 GPU 任务，打印实际 UID 和组，在 `CI_JOB_RESULT_DIR` 创建一个 `0600` 文件。确认执行身份正确、产物可读、`delivery.status` 为 `delivered`，且目标目录含 `job_index.json`、`console.log` 和以 `finished` 结束的 `scheduler.jsonl`。`COLLECTED` 只表示 Core 已收包。详见[结果交付](workflow-result-delivery.md)。
