# Pool 预约策略升级操作

## 目标及修改范围

普通 CPU/GPU 任务只竞争实际可用资源，不再建立未来整节点预约。只有
inventory 中同时满足 `priority_tier > 1` 和 `exclusive = "NODE"` 的分区
（高优先级整节点 Pool）保留预约资格。仍使用 Slurm 实际资源分配、GPU drain
和非抢占策略；普通任务仍须遵守 Pool 已建立的预约。不修改任务资源、
执行器或 inventory 接口。

`SLURM/deploy.py` 生成 `PriorityWeightPartition=10000`、
`bf_min_prio_reserve=5000`，并在创建和更新每个分区时显式设置
`PriorityJobFactor`：Pool 为 1，其余为 0。其余调度参数保持不变。

## 控制器更新

仅需同步控制器已部署的 `source/SLURM/deploy.py`，重启私有 Slurm 和
Submitter。无需重新编译 Slurm、重新部署计算节点或注册 Runner。以下路径
为占位符，采用现有控制器账户、Python 和服务管理方式，不操作系统级 Slurm。

1. 暂停新 CI 提交，等待所有普通和 Pool 任务以及报告回传结束。使用现有
   Pool status 或私有 Slurm 的 `squeue` 确认队列空闲，无未确认的独占清理。
2. 按现有服务管理方式先停止 Submitter，再停止私有 Slurm。保留 Slurm
   状态、认证文件、inventory、SSH 密钥及报告，不清理运行目录。
3. 在控制器备份旧部署脚本，再复制新版脚本：

   ```bash
   repo=/path/to/ci-runners
   core=/path/to/ci_runner_core
   backup="$core/source/SLURM/deploy.py.before-reservation-$(date +%Y%m%d%H%M%S)"
   cp -a -- "$core/source/SLURM/deploy.py" "$backup"
   cp -- "$repo/SLURM/deploy.py" "$core/source/SLURM/deploy.py"
   ```

4. 按原方式启动 `runner/submitter/run-slurm.sh`，等待 `READY`。该入口自动
   生成 `slurm.conf` 并创建或更新动态分区。再启动 `run-submitter.sh`，
   由 Submitter 重新建立执行器连接。

不要在运行中的私有控制器上直接用 `scontrol reconfigure` 代替上述步骤：
默认配置可能重建动态分区。有关行为见
[Slurm ReconfigFlags](https://slurm.schedmd.com/slurm.conf.html#OPT_ReconfigFlags)。

## 启动后验证

使用控制器已有 Python 加载私有 Slurm 环境（避免查询系统 Slurm）：

```bash
python=/path/to/control/python
eval "$("$python" "$core/source/SLURM/deploy.py" --prefix "$core/slurm" env)"
"$core/slurm/bin/scontrol" show config | grep -E 'PriorityWeightPartition|SchedulerParameters|PreemptType'
"$core/slurm/bin/scontrol" show partitions -o
"$core/slurm/bin/sprio" -l
"$core/slurm/bin/squeue" --start
```

确认预约门槛为 5000、分区权重为 10000、`PreemptType=preempt/none`，且所有
实际分区的 `PriorityJobFactor` 符合上述规则；未在当前 inventory 中管理的
遗留分区若存在，先核实其用途和优先级，不要直接恢复 CI 提交。`sprio` 和
`squeue --start` 在受控的调度烟测有等待任务时核对，空闲队列没有任务条目。
验证以下场景：

- 有等待中的普通 GPU 任务时，具备实际资源的 CPU 任务能够启动；反向亦然。
- 普通任务优先级低于 5000，Pool 任务达到门槛；等待中的 Pool 可预约完整
  节点，已有普通任务不被抢占。
- GPU drain、实际资源上限及 Pool 的独占清理行为保持不变。

确认配置和调度行为后恢复 CI 提交。若需回滚，应再次等待队列及报告空闲，
按相同停止顺序恢复备份脚本并重启这两个私有服务；旧配置重新生成后恢复原
预约策略。不要删除 Slurm 状态或重新注册 Runner。
