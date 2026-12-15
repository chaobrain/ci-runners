# 文件系统 API 功能列表

[模块设计](../README.md) · [阶段计划](阶段计划.md) · [阶段 2 接入方案](阶段2_权限服务接入.md)

## 1. 当前接口状态

阶段 1 及阶段 2 的本地 ACL 定时导出、只读查询接口均已实现并通过验收。以下为实际代码中已有的 Python API。`FileSys_Core` 与 `Permission_Core` 运行于同一个 Python 进程，并共享同一个 `FileSys_State` 及其锁；即使在不同线程调用，仍能串行保护共享状态。不同进程不共享这个内存锁，不能依此保证并发安全。`actor` 是可信本地调用方配置的用户标识，不是外部用户自行声明的身份。当前不接入 HTTP/Token 认证，尚未实现文件系统 HTTP 服务、数据集提交器协议或通用文件传输 API。

## 2. 文件操作 API

实现位置为 [dataset_writer.py](../dataset_writer.py) 中的 `FileSys_Core(state, permissions)`。

| API | 功能 | 权限 | 返回 |
|---|---|---|---|
| `Directory_List(actor, path)` | 查询 `workspace/`、`database/` 下获准访问的直属子目录，不列出普通文件 | 管理员；普通用户须有读取权限且实际执行身份匹配 | 子目录名称列表 |
| `Directory_Create(actor, path, *, public=False)` | 创建工作区或数据库目录；受管数据仍仅创建数据集名称、实验项目及实验容器，不创建已装载版本；显式 `public=True` 初始化全员可读写的静态 ACL | 管理员 | 新目录路径 |
| `Directory_Delete(actor, path)` | 删除工作区或数据库目录，固定根目录不允许删除；受管数据删除时清理确认消失的 ACL、授权、元数据及索引条目 | 管理员；受管数据也允许拥有目标或受管父级读取权限的用户 | 已删除路径 |
| `Dataset_Submit(actor, source, dataset, version, *, release=False, published_at=None, notes='')` | 从源目录提交数据集版本，自动关联 ID，记录装载时间；已有版本拒绝覆盖 | 源读取、目标提交权限及实际源读取身份 | 目标路径 |
| `Experiment_Submit(actor, source, project, experiment_id, run_id)` | 提交实验存档，已有运行目录拒绝覆盖 | 同数据集提交 | 目标路径 |
| `Index_Rebuild(actor)` | 扫描数据集和实验存档，重建完整 JSON 索引 | 管理员 | 索引对象 |

文件操作失败以异常返回；`FileSys_PostprocessError.data_committed` 区分数据是否已实际变更，避免索引更新失败后盲目重复提交。每个顶层受控操作结束后追加日志并刷新受管数据 ACL 副本；受管数据创建、提交或删除成功后更新索引。工作区不登记动态 ACL、元数据或索引。

`public=True` 只用于新建目录（或同一个状态实例刚初始化、尚未使用的空固定根目录），设置访问及默认 ACL 为全员 `rwx`。不会覆盖已有目录或打开已有私有父目录；必要时仅对本次新建的父目录开放通行权限。实验区的公开设置是当前临时部署配置，不改变动态授权接口的只读规则。

## 3. 权限管理 API

实现位置为 [permissions.py](../../permission_server/permissions.py) 中的 `Permission_Core(state, users, groups)`。

| API | 功能 | 权限 | 返回 |
|---|---|---|---|
| `Permission_Identity(actor)` | 查询可信 UID/GID、组与角色映射 | 内部调用 | `Identity_Actor` |
| `Permission_Check(actor, operation, path, *, internal=False)` | 根据实际 ACL 检查操作权限 | 可信调用方代表认证用户调用 | `bool`，异常表示非法或检查失败 |
| `Permission_Get(actor, path)` | 读取指定路径的完整实际 ACL（所有者、访问及默认 ACL） | 管理员 | ACL 对象 |
| `Permission_ACLSnapshot()` | 只读查询最近一次完整导出的 `acl.json`，不重新读取实际 ACL、不写入记录 | 可信本地调用方 | ACL 副本对象 |
| `Permission_ListGrants()` | 只读重放 `grants.json`，列出已成功授权且尚未撤销或因删除终止的记录 | 可信本地调用方 | 授权记录列表 |
| `Permission_ExportACL()` | 读取所有当前受管路径的实际 ACL，完整覆盖 `acl.json`，追加权限操作日志；不修改 `grants.json` | 可信本地维护调用方 | 更新后的 ACL 副本对象 |
| `Permission_Add(actor, path, subject_type, subject, permissions=('read',), duration=None)` | 新增用户或组的递归只读授权；检查路径包含及重复授权 | 管理员 | `grant_id` |
| `Permission_Set(actor, path, subject_type, subject, permissions=('read',), duration=None)` | 覆盖指定对象权限，处理修改或失败后的修复 | 管理员 | 新 `grant_id` |
| `Permission_Remove(actor, grant_id)` | 撤销指定授权，保留其他授权及历史 | 管理员 | 无 |
| `Permission_Expire(now=None)` | 检查并撤销已到期授权 | 受信内部 | 成功撤销的授权 ID 列表 |
| `Permission_ExpirationLoop(stop_event)` | 启动时立即检查到期权限及刷新 ACL，此后每 5 秒检查和全量导出，支持停止 | 可信本地维护调用方 | 停止后返回 |
| `Permission_Finalize(actor, operation, path, *, success, error=None, deleted_path=None)` | 处理删除清理、全量 ACL 导出及追加权限操作日志 | 受信文件服务 / 权限库内部 | 无；后处理失败抛异常 |

`Permission_Check` 当前实际支持五类操作：

| operation | 判断方式 |
|---|---|
| `read` | 检查目标文件或目录的实际读取权限及上级可达性 |
| `list` | 检查读取权限；数据目录管理侧的管理员可以查询 |
| `create` | 仅管理员可以创建工作区或数据库目录 |
| `submit` | 管理员，或目标/对应受管父级实际读取权限；源读取另行检查 |
| `delete` | 管理员；受管数据亦可凭目标/对应受管父级实际读取权限删除 |

`Permission_Check` 只确认业务权限，不保证后续操作一定成功。例如目录是否符合结构约定、版本是否存在、源文件是否全部可读，仍由文件操作核心验证。`internal=True` 仅供同进程可信操作调用，不是用户权限选项。

新增只读查询 API 不要求 Token 或 `actor`，仅面向可信本地程序，不绕过既有文件操作、授权管理所需的权限检查。查询不修改 ACL、授权历史或日志。`Permission_ListGrants()` 也可能返回已过期但实际尚未撤销的授权记录，不能作为判断文件访问权限的依据。ACL 副本只反映最近一次成功导出；导出失败保留上一份完整副本并追加错误日志。定时导出复用已有到期循环，由调用方主动运行，不自动另开进程或线程；原有受控操作结束时的即时刷新、日志追加仍保留。

## 4. 底层内部 API

这些接口不进行平台 Token 认证或完整业务权限检查，供核心模块调用，不直接映射成外部 HTTP 接口。

### ACL 操作 `nfs_acl.py`

| API | 功能 |
|---|---|
| `ACL_Get(path)` | 获取实际完整 ACL、所有者 UID/GID |
| `ACL_Check(path, uid, gid, groups=(), access='read', *, ancestors=True)` | 按实际 ACL 判别读或遍历权限 |
| `ACL_Grant(path, subject_type, subject_id, access='read', recursive=True)` | 设置实际用户/组 ACL，包括递归及默认继承 |
| `ACL_Revoke(path, subject_type, subject_id, recursive=True, *, access='read', preserve_empty=False)` | 撤销实际 ACL 或派生父级通行权限 |
| `ACL_SetPublic(path, *, traverse_only=False)` | 初始化新目录的全员访问及默认 ACL；通行模式只开放父目录遍历 |
| `ACL_Expose(stage_path, parent_path)` | 恢复完成复制的暂存目录的目标继承 ACL |

### 集中元数据与索引

| API | 功能 | 返回 |
|---|---|---|
| `Metadata_Validate(published_at=None, notes='')` | 校验、规范化提交元数据 | 日期/时间及备注 |
| `Metadata_Load(state)` | 读取并校验集中元数据文件 | 元数据对象 |
| `Metadata_Register(state, path)` | 注册已创建的数据集容器，分配或复用同名数据集 ID | ID 字符串 |
| `Metadata_Record(state, path, published_at=None, notes='')` | 记录已成功装载的版本及六项元数据 | 版本元数据对象 |
| `Metadata_Delete(state, path)` | 清理确认不存在的目录相关元数据 | 无 |
| `Index_Build(state)` | 结合元数据扫描实际目录，完整重建索引；失败保留此前索引 | 完整未过滤索引 |

### 配置与状态 `core_state.py`

| API | 功能 |
|---|---|
| `Identity_Actor(user, uid, gid, groups=(), role='user')` | 受信身份上下文；`Identity_IsActual()` 检查实际进程身份是否匹配 |
| `FileSys_State(root, state_dir, *, source_roots=None, clock=None)` | 私有状态目录、存储根、源路径配置及共享操作锁 |
| `Path_Data(path, *, allow_root=False, must_exist=False)` | 校验受管数据路径 |
| `Path_Directory(path, *, allow_root=False, must_exist=False)` | 校验工作区或数据库目录管理路径 |
| `Path_IsManaged(path)` | 判断是否属于数据集或实验存档动态 ACL 管理范围 |
| `Path_Source(path, *, must_exist=True)` | 校验配置范围内的源路径 |
| `State_Read(name, default)` / `State_Write(name, value)` | 读取 JSON 状态及原子替换 |
| `Log_Append(name, record)` | 追加操作日志 |
| `Time_Now()` | 生成 UTC ISO 8601 时间 |

## 5. API 审查结论（2026-12-11）

阶段 2 本地验收共 64 项通过。目录管理范围扩展及公开目录初始化完成后，文件系统 39 项、权限服务和独立权限库 35 项，共 74 项均通过。

| 优先级 | 审查发现 | 处理范围 |
|---|---|---|
| 高 | 本地 `actor` 尚无网络认证，身份与角色来自构造时的可信映射。外部请求若直接指定身份会破坏权限边界；现有算力权限表每次请求重新加载，文件接口须同步使用最新角色。 | 后续 HTTP 接入 |
| 高 | ACL 操作可能已部分生效，但导出副本或记录失败。权限管理接口不能把此类错误等同于“未执行”，不能盲目重试。 | 后续 HTTP 接入的错误响应 |
| 高 | 共享锁只在同一进程、同一状态实例中生效；不同服务进程直接修改同一组 JSON 或 ACL 不具备当前串行保证。 | 当前本地阶段单实例，后续服务接入前明确跨进程协调 |
| 高 | 文件服务实际读取尚不支持跨 UID；当前身份不匹配即拒绝。权限查询允许不等于实际可完成读取、提交或删除。 | 阶段 3 / 5 |
| 中 | 本地受管路径 ACL 副本和授权列表已有专门只读查询 API；HTTP 查询及身份认证后续再接入。 | 阶段 2 本地已完成 |
| 中 | 已复用到期循环定时导出完整 ACL；启动时立即刷新，随后每 5 秒检查及导出。调用方负责启动及停止，不新增独立线程。 | 阶段 2 本地已完成 |
| 中 | 尚无普通用户按权限过滤后的索引查询接口；`Index_Rebuild` 是管理员重建，不是用户数据目录查询。 | 后续文件服务或 Web 接入 |

正常 NFS 读取仍由真实 ACL 管理，不另设通用文件读取、写入接口。撤销平台 Token 不自动改变现有 NFS ACL，需要单独执行实际撤权。

## 6. 文件提交器 API

实现位置为 [submitter.py](../submitter.py) 中的 `File_Submitter(file_service)`。调用方传入已构造好的文件服务（当前可直接使用 `FileSys_Core`）及可信的 `actor`；提交器不创建文件服务实例，不自行认证或决定操作权限。

| API | 转发接口 | 返回 |
|---|---|---|
| `Dataset_Submit(actor, source, dataset, version, *, release=False, published_at=None, notes="")` | `FileSys_Core.Dataset_Submit` | 装载成功的版本路径 |
| `Experiment_Submit(actor, source, project, experiment_id, run_id)` | `FileSys_Core.Experiment_Submit` | 实验运行目录路径 |
| `Data_Delete(actor, path)` | 先用文件服务的 `Path_Data` 限定受管数据路径，再调用 `Directory_Delete` | 已删除路径 |

提交器同步返回文件服务结果，按原类型抛出异常（包括 `data_committed` 标识），不自动重试。不接收自行声明的 UID/GID，不复制文件，不直接修改 ACL；权限判断、文件操作及操作记录仍由文件核心负责。路径检查拒绝的非受管目录请求不进入文件操作。调用方负责在可信环境中构造身份，后续统一框架负责外部认证、请求分发及响应。

在 `compute_test/compute_demo/ComputeResource/` 目录下直接导入模块。

```python
from file_sys.submitter import File_Submitter

submitter = File_Submitter(files)  # 文件服务实例由调用方提供
path = submitter.Dataset_Submit("admin", source, "example", "v1",
                                published_at="2026-01-01", notes="sample")
submitter.Data_Delete("admin", path)
```

本轮仅提供本地 API。文件提交器及其 6 项单元测试均置于 `file_sys/`，真实文件核心临时目录集成验证已通过；未修改实际 NFS 存储。
