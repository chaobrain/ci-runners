# 文件系统模块设计方案

[文件数据需求](docs/需求.md) · [实现阶段计划](docs/阶段计划.md) · [API 功能列表](docs/API功能列表.md) · [阶段 2 接入方案](docs/阶段2_权限服务接入.md)

本文记录 compute_demo 的文件系统目标方案。第一阶段本地 Python 核心、独立权限库及测试已实现；阶段 2 本地 ACL 定时导出和只读查询接口已实现并通过验收。文件提交器本地 Python API 已实现。HTTP/Token 权限服务接入、文件服务对外入口、统一框架接入和正式 NFS 部署仍属于后续阶段。

本方案以《2.0 整体架构》和 NFS 规格为背景，描述共享存储接入后的目标。Runner 开发和 Slurm 联调先用本地路径运行算例与 CI，挂载及 ACL 在接入共享存储时配置。各类路径由哪台机器读写见《算力》方案第 5 节“本地路径验证与 NFS 接入”。

## 1. 功能架构

```mermaid
flowchart TD
    Client["BrainCompute 函数 / CLI"] --> Submitter["数据集 / 实验存档提交器<br/>file_sys/submitter.py"]
    Submitter -->|提交或删除请求| FileServer["文件服务"]
    FileServer <-->|操作权限确认及完成后通知| Permission["统一权限服务"]
    Web["Web 管理"] -->|管理授权| Permission
    Web -->|初始目录创建及管理| FileServer
    Permission -->|直接读取、设置或撤销 ACL| ACL["nfs_acl.py / pylibacl"]
    Permission --- Grants["grants.json"]
    Permission --> Log["permission.log"]
    Permission -->|按实际 ACL 重新导出| Snapshot["acl.json<br/>受管路径 ACL 副本"]

    subgraph Storage["NFS 文件系统（6000pro）"]
        Work["普通工作区<br/>含公共缓冲区"]
        Data["数据集区"]
        Experiments["实验存档区"]
    end

    ACL <-->|读取及修改实际 ACL| Data
    ACL <-->|读取及修改实际 ACL| Experiments
    User["用户 / 算例 / CI"] -->|直接访问，按实际文件权限| Storage
    Source["提交者指定且文件服务可访问的源目录"] -->|按提交者实际身份读取| FileServer
    FileServer -->|受控目录操作、提交或删除| Data
    FileServer -->|受控目录操作、提交或删除| Experiments
    FileServer --> Operations["file_operations.log"]
    FileServer --> Metadata["metadata.json"]
    Metadata --> Index
    FileServer -->|受管数据创建、提交或删除成功后更新| Index["build_index.py"]
    Data -->|读取当前目录及文件状态| Index["build_index.py"]
    Experiments --> Index
    Index --> JSON["index.json"]
```

| 组成 | 职责 |
|---|---|
| 数据集 / 实验存档提交器 | 共用 `file_sys/submitter.py`，转发提交或删除请求至文件服务，不经过 Slurm。外部请求由后续统一框架接入。 |
| 文件服务 | 向权限服务查询操作权限，按提交者身份读取源目录，以受控写身份执行目录管理、数据集和实验存档的提交或删除，操作结束后通知权限服务更新 ACL 副本，追加操作日志，内容变更成功后更新索引。 |
| 统一权限服务 | 统一身份映射、操作权限查询、数据集和实验存档 ACL 授权及撤权，每 5s 检查到期授权；直接调用 `nfs_acl.py` 设置权限，管理授权记录及受管路径 ACL 完整副本，不经过提交器或文件业务入口。 |
| NFS | 文件存储、原生文件访问及权限判别。普通用户、算例和 CI 对数据集及实验存档仅可按实际 ACL 浏览、读取。 |
| `nfs_acl.py` | 在 NFS 服务端通过 `pylibacl` 读取、修改和验证数据集及实验存档的实际 POSIX ACL。 |
| `permission.log` | 记录权限操作过程、结果及错误。 |
| `grants.json` | 追加记录授权、撤权及删除路径所终止的授权，供统一权限管理检查临时授权是否到期，不作为文件访问权限依据。 |
| `acl.json` | 保存每个受管路径本身的最新完整实际 ACL 副本，供管理员查看。 |
| `file_operations.log` | 追加记录文件服务的目录管理、读取、提交、删除操作及结果。 |
| `metadata_store.py` / `metadata.json` | 集中保存数据集 ID、容器与版本元数据。 |
| `build_index.py` | 检查结构化数据区当前内容，结合元数据构建并更新 JSON 索引。 |

### 1.1 程序文件结构

```text
ComputeResource/
├── ComputeResource_V4/submitter/ # 算力与 CI 提交器
│   ├── compute/                # 算例提交器
│   └── ci/                     # CI 提交器
├── permission_server/
│   ├── server.py               # 现有算力权限 HTTP 入口（保持不变）
│   ├── permission_store.py     # 现有算力权限表（保持不变）
│   ├── permissions.py          # 已实现：独立文件授权、撤权、到期检查、管理记录
│   └── test/file_permissions_test.py
└── file_sys/                    # 文件系统模块（文件服务及 NFS 本机 ACL 封装）
    ├── README.md                # 模块设计
    ├── docs/需求.md
    ├── server.py               # 后续：请求入口
    ├── core_state.py           # 本地配置、身份上下文及状态文件
    ├── dataset_writer.py       # 已实现：目录管理、提交及删除受管数据
    ├── submitter.py            # 已实现：文件提交器 Python API
    ├── metadata_store.py       # 集中元数据管理
    ├── build_index.py          # 构建及更新结构化数据索引
    ├── nfs_acl.py              # 实际 ACL 操作，由独立权限库直接调用
    ├── requirements.txt       # pylibacl 依赖
    └── test/                  # 本地核心、元数据、索引及真实 ACL 测试
```

运行记录按职责归属：权限服务维护 `permission.log`、`grants.json` 和 `acl.json`；文件服务维护 `file_operations.log`、`metadata.json` 和 `index.json`。本地核心通过共用 `FileSys_State` 串行操作，状态 JSON 原子替换。以上为模块及记录的逻辑组织，不限定具体部署路径。正常 NFS 文件访问不经过文件服务，只有受控业务操作和管理操作进入对应服务。

## 2. 存储分区规划

| 区域 | 用途 | 组织方式 | 索引 |
|---|---|---|---|
| `workspace/` | 日常工作、用户文件、Compute、CI、PyPI 等工作目录及公共缓冲区 | 普通文件系统，自由组织，不纳入统一动态 ACL 管理 | 无 |
| `database/` | 数据集和实验存档 | 按固定路径组织，两类数据采用相同的动态 ACL 管理 | `index.json` |

```text
/nfs/
├── workspace/
│   ├── users/
│   ├── compute/
│   ├── ci/
│   ├── pypi/
│   ├── compute_resource/               # 公共算力资源目录
│   └── buffer/                         # 公共缓冲区，所有平台用户及 CI 可读写
└── database/
    ├── datasets/
    │   ├── release/
    │   │   └── <dataset>/<公开版本号>/
    │   └── non-release/
    │       └── <dataset>/<自定义version>/
    └── experiments/                         # 实验存档
        └── <project>/<experiment_id>/<run_id>/
```

| 数据分类 | 路径规则 |
|---|---|
| Release 数据集 | 对应数据集的官方公开版本号。 |
| Non-release 数据集 | 自定义 `version`，与 Release 数据集使用相同的元数据字段。 |
| 实验存档 | 按项目、实验标识及运行标识组织存放，权限设置与数据集相同。 |

`release` 表示使用公开版本号，不代表本地数据已经对外开放。上述分区为逻辑目录规划，不要求单独划分物理磁盘。

公共缓冲区由管理员指定，当前部署使用 `workspace/buffer/`，另建立公共算力资源目录 `workspace/compute_resource/`。两者通过新目录的访问及默认 POSIX ACL 开放全员读写和遍历，不纳入统一动态 ACL 管理，不构建索引。公共缓冲区可作为文件服务可达的提交源。

## 3. 权限管理

| 权限 | 目录 ACL | 普通文件 ACL | 含义 |
|---|---|---|---|
| `read` | `r-x` | `r--` | 统一只读授权，含浏览、进入目录及读取文件；按需要提供父级通行权限。 |

| 区域 | 权限规划 |
|---|---|
| `workspace/` | 保留普通文件系统权限，不纳入统一动态 ACL 管理；用户与其算例可使用本人工作区，其他工作目录按实际用户或服务身份访问，指定的公共缓冲区允许所有平台用户及普通 CI 读写。 |
| `database/datasets/` | 纳入统一动态 ACL 管理。普通用户、算例和 CI 按用户或组授权浏览、读取，不直接获得写入、创建或删除权限。 |
| `database/experiments/` | 实验存档区，采用与 `database/datasets/` 完全相同的 ACL 设置、授权规则、受控提交和删除及记录方式。 |
| 文件服务写入身份（数据集及实验存档区） | 经权限服务确认请求后，负责实际目录创建、提交、写入及删除，不向普通用户或 CI 开放该身份。 |

- 动态 ACL 管理范围仅为 `database/datasets/` 和 `database/experiments/`，数据集与实验存档的授权和撤权统一由同一权限服务执行。权限服务直接调用 NFS 服务端的 `nfs_acl.py`，通过 `pylibacl` 修改实际 ext4 POSIX ACL，不经过用户提交器或文件服务业务入口。目录授权递归处理已有子目录、文件和默认 ACL 继承。
- 初始待授权容器（如数据集名称目录、实验项目目录）由管理员通过文件服务创建，再由管理员调用权限服务授权；创建目录与授予访问权限是两项独立操作，创建容器不等同于装载数据集版本或实验存档。普通用户及 CI 的提交和删除继续按既有业务权限检查。
- 每个受管路径以其规范化后的实际路径为唯一管理条目，同一路径内的不同用户或组权限集中管理。任意两个不同受管路径必须在目录树中分叉，不得互为父子路径。例如 `/datasets/A/v1` 与 `/datasets/A/v2` 可分别管理，`/datasets/A` 与 `/datasets/A/v1` 不可同时作为独立受管路径。新增管理路径前检查该约束，冲突时拒绝；递归授权的子项不另登记为受管路径。
- 各设备已有 Linux 账号的 UID/GID 可能不同或冲突。后续根据同一平台用户在不同设备上的账号重新分配统一 UID，统一 GID 的要求仍保留；统一身份管理将真实平台成员与全局统一的 UID/GID 绑定，并保证 NFS 服务端及可信客户端实际访问时使用该身份，而非仅在平台保存映射。普通算例的运行身份切换见《算力》方案第 5 节。
- 正常文件访问不调用权限服务或 ACL 管理模块。NFS 根据 UID/GID 与实际 ACL 自行判断权限；计算任务及 CI 同样遵循文件系统权限，无需预先申报访问路径。拥有目标数据集、实验存档或其对应受管父级目录读取权限的用户，默认可通过提交器提交和删除，但每次业务操作仍须由文件服务向权限服务确认。
- 仅保存受管路径本身的完整 ACL 副本，不递归维护逐文件 ACL 副本，不设置独立的计算使用权限或索引权限。取消普通用户和 CI 的 `write` / `modify` ACL 授权；数据集及实验存档内容的提交和删除必须经文件服务。

### 授权 API（管理侧内部接口）

统一权限服务提供授权管理接口，直接调用 `nfs_acl.py`，供管理侧使用。普通用户的 NFS 访问及提交器业务请求不调用这些接口。

| 参数 | 类型 / 默认值 | 含义 |
|---|---|---|
| `path` | `str`，必填 | `database/datasets/` 或 `database/experiments/` 内的受管文件或目录路径。目录授权递归处理，文件授权仅调整文件本身。 |
| `subject_type` | `str`，必填 | `user` 或 `group`。 |
| `subject` | `str`，必填 | 待授权的平台用户或组标识，由权限服务映射为 UID/GID。 |
| `permissions` | `list[str]` / `tuple[str]`，默认 `("read",)` | 仅支持统一 `read` 授权，浏览、遍历不再单独授权。 |
| `duration` | `int \| None = None` | 授权时长（秒），从生效时开始计时；`None` 表示长期授权，直到主动撤销或因受管路径删除而终止。 |

```python
# 给 alice 授予该数据集版本及其子目录、文件的 7 天只读权限。
grant_id = permissions.Permission_Add(
    "admin",
    path="/nfs/database/datasets/release/flywire/v1",
    subject_type="user",
    subject="alice",
    permissions=["read"],
    duration=7 * 24 * 60 * 60,
)

# 提前撤销该次授权。
permissions.Permission_Remove("admin", grant_id)
```

| 接口 | 职责 |
|---|---|
| `Permission_Get(actor, path)` | 读取实际 ACL。 |
| `Permission_ACLSnapshot()` | 只读查询最近一次成功导出的 `acl.json` 副本，不修改记录。 |
| `Permission_ListGrants()` | 只读查询已成功授予且尚未撤销或终止的授权记录，不修改记录。 |
| `Permission_ExportACL()` | 读取全部当前受管路径的实际 ACL，原子覆盖完整 `acl.json`，追加 `permission.log`，不修改授权历史。 |
| `Permission_Add(actor, ...)` | 新增授权；同一路径、同一授权对象的重复授权直接报错，不叠加。 |
| `Permission_Remove(actor, grant_id)` | 撤销授权。 |
| `Permission_Set(actor, ...)` | 按指定授权参数覆盖对应对象的权限，供管理员修改或修复失败的授权。 |
| `Permission_Check(actor, operation, path)` | 基于实际 ACL 检查业务操作权限。 |
| `Permission_Expire(now=None)` | 撤销到期授权；`Permission_ExpirationLoop(stop_event)` 由调用方启动，立即检查及导出 ACL，此后每 5 秒检查并全量导出。 |

授权操作由权限服务直接设置；管理员身份及 UID/GID 由权限服务确定，不由用户请求自行指定。

### 权限操作记录、ACL 副本与到期撤销

统一权限管理维护三个文件：`permission.log` 记录操作过程、结果与错误；`grants.json` 追加记录授权、撤权、授权有效期及删除路径所终止的授权；`acl.json` 保存当前全部受管路径本身的最新完整实际 ACL。三个文件均不作为 NFS 文件访问权限依据，实际文件系统 ACL 是唯一权限依据。不使用数据库存储 NFS 授权记录。

`acl.json` 按受管路径保存完整访问 ACL、所有者 UID/GID，以及目录的默认 ACL，包含所有用户、组、其他用户和 mask 条目。每个受管路径仅保存自身 ACL，不递归复制内部子目录和文件的 ACL。每次受控文件服务操作和权限管理操作结束后（包括查询、读取、权限拒绝及其他失败的操作），由权限服务重新读取全部当前受管路径的实际 ACL 并导出完整副本，同时向对应日志和操作记录追加（append）本次操作及结果，不覆盖历史。导出失败时记录错误，保留此前完整副本，不将其视为最新确认状态；管理员读取副本时用于理解实际权限状态。正常 NFS 直接访问不经过服务，不触发副本导出或服务日志。

定时导出复用已有到期检查循环，启动时立即刷新，此后每 5 秒重新读取全量真实 ACL 并覆盖 `acl.json`，正常受控操作结束后的即时刷新仍保留。`Permission_ExportACL()` 也可主动导出，不覆盖 `grants.json` 历史，仅追加权限日志。`Permission_ACLSnapshot()`、`Permission_ListGrants()` 是可信本地只读查询，不重新导出、不修改 ACL、授权历史及日志；后者列出的未撤销授权可能已到期但尚未完成撤销，不能作为实际权限依据。此类本地查询不要求 Token 或 `actor`，不放开其他文件操作和授权接口权限，HTTP 接入后续再考虑。

受管目录删除成功后，文件服务通知权限服务清理已经删除的路径及其已删除的受管子路径：仅清理实际确认已不存在的路径，将这些路径移出当前受管条目（成功重新导出后不再出现在 `acl.json` 中），终止其仍有效的授权，在 `grants.json` 中按原 `grant_id` 追加路径删除终止记录，并在 `permission.log` 追加清理结果，不删除任何历史记录，再按上述规则重新导出完整 ACL 副本。ACL 读取失败不视为目录删除成功；仍存在的受管父级路径及其授权不受影响。

POSIX ACL 本身没有授权时长字段，限时授权的到期检查从 `grants.json` 的操作记录中识别尚未撤销且未因路径删除终止的授权。

```json
[
  {
    "operation": "add",
    "grant_id": "grant-001",
    "path": "/nfs/database/datasets/release/flywire/v1",
    "subject_type": "user",
    "subject": "alice",
    "permissions": ["read"],
    "duration": 604800,
    "granted_at": "2026-12-05T10:00:00+08:00",
    "result": "success"
  }
]
```

| 操作 | 处理方式 |
|---|---|
| 授权 | 检查路径条目约束与重复授权，修改实际 ACL、读取验证并更新 `acl.json`；将授权参数、生效时间和结果追加到 `grants.json`，同时追加日志。 |
| 到期检查 | 统一权限管理每隔 5s 检查记录中尚未终止的成功授权，判断当前时间与 `granted_at` 的时间差是否达到 `duration`。 |
| 到期撤销 | 到期时调用 `Permission_Remove(actor, grant_id)`，通过 `nfs_acl.py` 撤销对应 ACL 权限并更新副本；追加撤权结果，成功撤销或因路径删除而终止的授权不再参与到期检查。 |
| 长期授权 | `duration` 为 `null` 的记录不参与到期撤销，路径删除时同样终止其有效授权。 |

撤销时保留其他仍有效的权限，未成功撤销的到期授权仍参与后续检查。只在授权管理操作时调整实际 ACL，不对正常 NFS 文件访问进行主动检查。授权记录保留操作历史，不代替实际 ACL。修改或校验失败时记录实际状态及错误，不标记为成功；由管理员调用 `Permission_Set()` 重新设置覆盖权限。

## 4. 索引管理

仅使用一份 `build_index.py` 脚本，检查 NFS 结构化数据区的当前目录和文件状态，结合数据集元数据，按固定路径组织生成或更新 `index.json`。NFS 中的实际内容是索引的来源，不扫描普通工作区；无法读取 NFS 时不将原索引错误更新为空。

| 索引对象 | 记录内容 |
|---|---|
| Release 数据集 | 数据集元数据（下表），版本号使用公开版本号，关联实际路径。 |
| Non-release 数据集 | 数据集元数据（下表），版本号使用自定义版本号，关联实际路径。 |
| 实验存档 | 项目、实验标识、运行标识及对应路径。 |

数据集元数据字段：

| 字段 | 含义 |
|---|---|
| `dataset_name` | 数据集名称。 |
| `dataset_id` | 数据集 ID。 |
| `version` | 版本号。 |
| `published_at` | 发布时间。 |
| `loaded_at` | 装载数据库时间，仅在文件服务成功装载数据后记录；单纯创建空容器不填此字段。 |
| `notes` | 备注。 |

元数据集中保存在私有状态目录的 `metadata.json`，不放入数据集版本目录。首次创建数据集容器时服务自动分配 UUID；release 与 non-release 中同名数据集共享 ID，只要任一容器仍存在便保留该 ID，全部删除后重建时重新分配。发布时间接受 ISO 8601 日期或带时区时间（未知时为 null），装载时间由服务记录 UTC ISO 8601 时间，备注默认空字符串。索引关联数据集实际路径，元数据缺失或不一致时保留旧索引并报告错误。实验存档暂保留上述既有索引字段。

索引只使用 JSON 文件，不建设索引数据库或独立索引查询模块。文件服务每次成功创建受管目录、提交或删除数据集和实验存档后调用 `build_index.py` 更新索引。正常文件使用仍然直接访问 NFS 文件夹；未来对外提供数据的具体方式暂不设计。

## 5. 数据集及实验存档提交器与文件服务

数据集与实验存档提交器位于 `file_sys/submitter.py`，现提供本地 Python API，后续由统一框架对接 BrainCompute 库函数和 CLI。用户自行整理好资料后，指定已有或新的数据集名称及版本，由提交器转发文件服务，不直接复制或删除 NFS 数据集内容。实验存档复用同一提交器和文件服务，目标目录按第 2 节的实验存档路径组织，不直接写入或删除存档内容。

### 5.1 业务操作权限检查

每次操作发起后，文件服务调用权限服务，由权限服务返回允许或拒绝，获准后才执行。权限查询使用经过认证的提交者身份、操作类型及相关路径；UID/GID 不由提交者自行指定。

| 操作 | 权限检查与执行方式 |
|---|---|
| `read` | 检查提交者对实际源文件的读取权限。文件服务按提交者 UID/GID 读取，不以自己的写入身份扩大来源访问范围。 |
| `list` | 按实际读取权限列出直属子目录，管理员可管理查询。 |
| `create` | 管理员创建初始待授权容器，由权限服务检查管理员身份。 |
| `submit` | 检查源目录读取权限，以及提交者是否拥有目标数据集、实验存档或其对应受管父级目录的读取授权；拥有该授权者默认可提交。获准后由文件服务的受控写入身份写入指定数据集版本或实验存档目录。 |
| `delete` | 检查提交者是否拥有目标数据集、实验存档或其对应受管父级目录的读取授权；拥有该授权者默认可删除。获准后由文件服务的受控写入身份删除目标数据。 |

文件服务只能访问其可达的源目录；公共缓冲区当前位于第 2 节所述的 `workspace/buffer/`。文件服务将包括目录管理在内的每次受控操作的操作人、路径、时间及成功或失败结果追加到 `file_operations.log`，并在操作结束后通知权限服务重新导出实际 ACL 完整副本及追加相应管理记录。受管数据创建、提交或删除成功后更新 `index.json`。普通用户及 CI 的直接 NFS 读取和普通工作区访问仍由实际文件权限执行，不经过此业务权限查询链路，也不计入文件服务日志或触发 ACL 副本导出。

### 5.2 基本目录管理接口

在现有 `dataset_writer.py` 中组织以下接口，由文件服务 `server.py` 接收请求并调用权限服务确认权限后执行。目录管理范围为 `workspace/` 与 `database/`；动态 ACL、元数据和索引范围仍为 `database/datasets/` 与 `database/experiments/`。接口不开放对任意路径的写入权限，不允许删除固定根目录。

| 函数 | 功能及权限 |
|---|---|
| `Directory_List(actor, path)` | 列出指定目录下的直属子目录；管理入口确认管理员权限，用户入口以实际认证身份按浏览、读取权限处理。 |
| `Directory_Create(actor, path, *, public=False)` | 管理员创建工作区目录或数据库目录；数据集及实验区仍按既有容器结构创建，不创建已装载的版本或运行记录。默认不主动新增动态授权，可由管理员随后调用权限服务授权；显式 `public=True` 可初始化新建公开目录。 |
| `Directory_Delete(actor, path)` | 删除指定工作区或数据库目录（固定根目录除外）；工作区及非受管目录由管理员管理，普通用户提交器入口对受管数据仍按第 5.1 节的 `delete` 权限检查。受管数据实际删除后执行第 3 节的 ACL 条目及有效授权清理。 |

以上每次操作结束后（包括权限拒绝及失败）均追加相应记录，并由权限服务重新导出 `acl.json` 完整副本；受管数据创建、删除成功后同时更新数据索引；工作区目录操作不更新元数据、动态授权或数据索引。不另设目录管理程序或独立授权体系。本地 Python 核心实现上述接口，`actor` 为受信调用方配置的用户标识，非自行提交的 UID/GID；对外请求入口在后续阶段接入。

### 5.3 数据集提交 API

本地 Python 核心接口为 `Dataset_Submit(actor, source, dataset, version, *, release=False, published_at=None, notes="")`、`Experiment_Submit(actor, source, project, experiment_id, run_id)`。两者先校验并复制到临时目录，使用目标默认 ACL，完成后提交，不覆盖已有版本或运行记录。实际源读取必须匹配当前进程 UID/GID 及附加组；本地核心尚不切换身份，不匹配即拒绝。下列 BrainCompute 与 CLI 示例是后续提交器接入目标，未在本轮实现。

```python
def submit_dataset(
    source: str,
    *,
    dataset: str,
    version: str,
    release: bool = False,
) -> str: ...
```

| 参数 | 类型 / 默认值 | 含义 |
|---|---|---|
| `source` | `str`，必填 | 已整理好的源目录（文件服务可访问的路径）。 |
| `dataset` | `str`，必填 | 数据集名称，可使用已有名称，也可输入新名称。 |
| `version` | `str`，必填 | 数据集版本标识。 |
| `release` | `bool = False` | `True` 使用公开版本号，`False` 使用自定义版本标识。 |
| 返回值 | `str` | 提交成功后的目标 NFS 目录路径。 |

### Python API 示例

```python
import BrainCompute

path = BrainCompute.submit_dataset(
    source="/nfs/workspace/users/alice/prepared_data",
    dataset="flywire",
    version="custom-v1",
    release=False,
)
# path = "/nfs/database/datasets/non-release/flywire/custom-v1/"
```

`BrainCompute.submit_dataset()` 与 CLI 传递相同的参数，由数据集提交器转发文件服务。不经过 Slurm 调度，不需要提交算力任务。

### CLI 示例

```bash
# Non-release 数据集（默认）
compute dataset submit ./prepared_data --dataset flywire --version custom-v1

# Release 数据集，填写公开版本号
compute dataset submit ./prepared_data --dataset flywire --version v1 --release
```

CLI 可根据现有 NFS 数据集目录选择名称，或输入新名称；输入新名称不会自动建立初始授权，没有适用的受管目录或父级授权时，先由管理员创建待授权容器并授权。文件服务根据参数确定目标路径：`/nfs/database/datasets/<release或non-release>/<dataset>/<version>/`。提交时遵守 5.1 节权限检查，不覆盖已有版本目录。成功后返回目标路径，由 `build_index.py` 更新 JSON 索引。

### 5.4 删除数据集与实验存档

数据集提交器同时提供删除操作，由文件服务接收目标数据集、版本或实验存档请求，按 5.1 节检查权限，通过 `Directory_Delete(actor, path)` 执行目录删除，记录结果、清理已删除路径的 ACL 与有效授权、重新导出 ACL 副本及更新索引。普通用户不能绕过提交器直接删除数据集或实验存档。实验存档的外部提交器协议及扩展元数据标准后续确定，权限机制不单独设计。

## 6. 本地核心使用与验收

从 `compute_test/compute_demo/ComputeResource/` 导入模块。`FileSys_State` 必须明确指定存储根目录和独立的服务私有状态目录；首次调用引导固定目录树，不修改系统用户、挂载或现有工作区的权限。`source_roots` 可指定文件服务可访问的源目录（默认 `workspace/`）。管理员可使用 `Directory_Create(..., public=True)` 初始化新建的公共目录。该参数仅接受新目录或当前状态实例刚引导、尚未使用的空固定根目录，不覆盖已有目录的 ACL。

```python
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from file_sys.core_state import FileSys_State, Identity_Actor
from file_sys.dataset_writer import FileSys_Core
from permission_server.permissions import Permission_Core

with TemporaryDirectory() as temporary:
    base = Path(temporary)
    state = FileSys_State(base / "storage", base / "state")
    admin = Identity_Actor("admin", os.geteuid(), os.getegid(),
                           tuple(os.getgroups()), role="admin")
    permissions = Permission_Core(state, {"admin": admin}, {})
    files = FileSys_Core(state, permissions)

    source = state.workspace_root / "prepared"
    source.mkdir()
    (source / "data.txt").write_text("example", encoding="utf-8")
    container = state.dataset_root / "release" / "example"
    files.Directory_Create("admin", container)
    permissions.Permission_Add("admin", container, "user", "admin")
    path = files.Dataset_Submit("admin", source, "example", "v1", release=True,
                                published_at="2026-01-01", notes="example")
    print(path, files.Index_Rebuild("admin"))
```

`actor` 由可信本地调用方提供，身份表来自 `Identity_Actor` 配置。这个核心不是面向不受信任用户的认证服务；普通用户与写入服务在真实部署中必须使用独立的 UID，跨 UID/GID 实际读取须在后续引入受控身份执行。当前不同身份的 ACL 判定通过读取真实 ACL 验证，而实际读取不会以服务身份替代提交者。一个存储根目录只使用一套共享 `FileSys_State` 实例及其进程内锁。同一进程指两个核心运行于同一个 Python 进程内，引用同一个状态对象和锁；多个线程可通过该锁串行执行，不同进程不能共享此内存锁，即使访问相同状态文件也不能保证同步。

状态文件保存在独立私有 `state_dir` 中：`metadata.json` 包含 `datasets`（名称、统一 ID、容器路径）和 `versions`（以根目录相对路径键控六项元数据）；`index.json` 保存两类实际目录的派生索引。删除失败只清理确认已消失的目录。`FileSys_PostprocessError.data_committed` 表示实际数据变更是否已经完成，避免重试时重复写入；索引更新失败可由管理员调用 `Index_Rebuild` 修复。到期与定时导出循环由可信调用方主动运行 `Permission_ExpirationLoop(stop_event)`（停止事件退出），不会自动新建线程；也可以直接执行一次 `Permission_Expire()` 或 `Permission_ExportACL()`，只读查询使用 `Permission_ACLSnapshot()` 和 `Permission_ListGrants()`。

### 本地测试

依赖为 Python 3.12+、支持 POSIX ACL 的 Linux 文件系统及 `pylibacl`（导入名 `posix1e`）。从源码安装 `pylibacl` 需要系统的 libacl 与 Python 开发头文件；不要为本轮开发自行修改系统包。使用已经准备好的虚拟环境执行：

```bash
cd compute_test/compute_demo/ComputeResource
file_sys/.venv/bin/python -m unittest discover -s file_sys/test -p '*_test.py' -v
file_sys/.venv/bin/python -m unittest discover -s permission_server/test -p '*_test.py' -v
```

验证全部在临时目录进行，覆盖真实 ACL、权限及继承、提交删除、集中元数据、索引、部分失败与记录一致性。缺少 `posix1e` 时相关测试会跳过，不将这种运行视为真实 ACL 验收通过。后续接入 HTTP、跨用户读源及 NFS 时须另行验证真实身份隔离。

阶段 2 本地验收：文件系统 29 项、权限服务和独立权限库 35 项，共 64 项全部通过。目录管理扩展后，分别为 39 项和 35 项，共 74 项全部通过。

### 公共目录初始化

[test/create_shared_dirs.py](test/create_shared_dirs.py) 是显式运行的本地管理脚本，不会由单元测试自动执行。它调用 `Directory_Create(actor, path, public=True)` 初始化目录，并读取实际 ACL 进行验证；已有公开目录跳过，遇到已有非公开目录则拒绝覆盖。

以下命令使用当前目录布局与示例路径，参数结构沿用 2026-12-11 的 NFS 服务端执行记录。

```bash
cd compute_test/compute_demo/ComputeResource
file_sys/.venv/bin/python -m file_sys.test.create_shared_dirs \
  --root /path/to/shared_storage \
  --state-dir /path/to/file_sys_state \
  --experiment-name example
```

创建成功的相对路径：`database/experiments/`、`database/experiments/example/`、`workspace/buffer/`、`workspace/compute_resource/`。四处访问及默认 ACL 均为全员 `rwx`，原共享根目录及 `workspace/` 的 ACL 保持不变；首次引导同时初始化固定数据库结构。四次创建均已记录日志并导出 ACL 副本，状态目录权限为 `0700`。实验区全员读写为当前临时部署设定，正式数据区权限规则不变。
