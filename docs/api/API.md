# Journal API 参考 / Journal API Reference

- **状态 / Status：** 单节点 API 已实现；多节点 API 契约待实现 / Single-node API implemented; multi-node contract pending implementation
- **模块 / Module：** `imboy_journal`

## 1. 启动 / Startup

**中文：** 将 `imboy_journal` OTP Application 加入 Release，并确保 `ra` 依赖可用。启动 `imboy_journal` 时，监督树会启动 `imboy_journal_cluster`，读取应用环境，创建独立 Ra System 和单成员 Cluster。默认数据目录为 `data/imboy_journal/ra`。

**English:** Add the `imboy_journal` OTP application to the release and ensure the `ra` dependency is available. Starting `imboy_journal` starts `imboy_journal_cluster` under its supervision tree, reads application environment, and creates a dedicated Ra system and single-member cluster. The default data directory is `data/imboy_journal/ra`.

## 2. 配置 / Configuration

```erlang
{imboy_journal, [
    {mode, single},
    {ra_system, imboy_journal},
    {cluster_name, imboy_journal},
    {cluster_members, []},
    {cluster_seed_node, undefined},
    {data_dir, "data/imboy_journal"},
    {max_events, 100000},
    {max_payload_bytes, 1048576},
    {default_timeout, 5000}
]}.
```

### 配置项说明 / Configuration details

| 参数 / Parameter | 单位 / Unit | 说明 / Meaning |
|---|---|---|
| `data_dir` | 路径 / Path | Journal 数据根目录；支持相对路径和绝对路径 |
| `max_events` | 条 / Events | `legacy`：状态机累计事件上限；`wal`：尚未被所有必要消费者 checkpoint 的待处理事件上限；达到即拒绝新 append |
| `max_payload_bytes` | Byte | 单条事件 payload 的最大二进制字节数；1,048,576 Byte = 1 MiB |
| `default_timeout` | 毫秒 / ms | 默认 Ra 操作等待时间；`append/1`、`get_event/1`、`read_partition/2` 使用该值，显式超时重载可覆盖；启动时校验正整数 |
| `max_read_page_size` | 条 / Events | 单次分页查询最大返回事件数；默认 1000，超过上限返回 `page_size_exceeded` |
| `cluster_members` | Erlang node 名称列表 / Node atoms | cluster 模式必须恰好配置三个唯一成员节点，包含本节点和 seed |
| `cluster_seed_node` | Erlang node atom | 唯一负责首次引导集群的 seed 节点，必须属于 `cluster_members` |
| `cluster_bootstrap_timeout` | 毫秒 / ms | seed 等待所有成员 Ra System 就绪的最长时间；默认 60000 ms |
| `storage_engine` | `legacy` / `wal` | 存储状态机；默认 `legacy`。`wal` 是实验性 opt-in 模式，只能在全新数据目录启用 |
| `required_consumers` | Consumer ID 列表 | WAL 模式的必要消费者；所有必要消费者分别完成分片 checkpoint 后才允许回收该分片正文 |
| `max_pending_payload_bytes` | Byte | WAL 模式下待消费 payload 的逻辑字节上限；默认 1 GiB，不等于 Ra 实际磁盘空间上限 |

**`data_dir` 路径解析 / Path resolution**

**中文：** Journal 启动时调用 `filename:absname(DataDir0)`。因此：
- 相对路径相对于 BEAM OS 进程的当前工作目录（CWD），不是 `sys.config`、`.app` 或源码文件所在目录。
- 绝对路径可以直接使用。
- 例如进程 CWD 为 `/opt/imboy`，配置 `data/imboy_journal`，解析结果为 `/opt/imboy/data/imboy_journal`。
- Ra 实际数据目录为 `<data_dir>/ra`，WAL 目录为 `<data_dir>/ra/wal`。
- 生产环境建议配置绝对路径，并确保目录位于持久化磁盘/卷且运行用户具有读写权限。

**English:** Journal resolves the configured path with `filename:absname(DataDir0)` at startup:
- Relative paths are resolved against the BEAM OS process current working directory (CWD), not the location of `sys.config`, the `.app` file, or source files.
- Absolute paths are supported directly.
- For example, with CWD `/opt/imboy` and `data/imboy_journal`, the resolved path is `/opt/imboy/data/imboy_journal`.
- Ra data is stored under `<data_dir>/ra`; WAL is under `<data_dir>/ra/wal`.
- Production deployments should use an absolute path on persistent storage and grant the service account read/write access.

**容量和超时 / Capacity and timeout**

- `max_events` is measured in Journal events. In `legacy` mode it caps all events retained by the state machine; in `wal` mode it caps events not yet checkpointed by every required consumer. Appends are rejected at the cap. It is not a time-based retention policy.
- `max_payload_bytes` is measured using binary byte size, not character count.
- `default_timeout` is expressed in milliseconds. `append/1`, `get_event/1`, and `read_partition/2` use it; overloads with an explicit timeout override it. Startup rejects non-positive or non-integer values.

**中文：** `mode=single` 启动本机一成员 Ra。`mode=cluster` 当前实现三成员配置：每个成员节点先启动 Journal Application 和本地 Ra System，再启动配置的 seed 节点，由 seed 引导三成员集群。`cluster_members` 必须是三个完整 Erlang node 名称组成的 atom 列表，`cluster_seed_node` 必须属于该列表；每个节点使用本地持久化 `data_dir`。Seed 会在 `cluster_bootstrap_timeout` 范围内等待所有成员节点的 Ra System 可通过分布式 RPC 探测，再引导集群；因此部署时应保证三个 BEAM 节点使用一致的 Erlang cookie、可互相解析和连接。该引导路径已经通过编译和单元测试，但真实三节点运行、故障切换和重启测试尚未通过，暂不得宣称 HA 已验证。`max_events` 是当前状态机硬上限，不是日志保留/压缩策略；达到上限后 durable append 会被拒绝。

**English:** `mode=single` starts a one-member local Ra cluster. `mode=cluster` currently implements a three-member configuration: start the Journal application and local Ra system on each member first, then start the configured seed node to bootstrap the three-member cluster. `cluster_members` must be a list of three full Erlang node-name atoms, and `cluster_seed_node` must be one of them; each node uses its own persistent `data_dir`. This bootstrap path has passed compilation and static checks, but real three-node operation, failover, and restart tests have not yet passed, so HA must not be claimed as verified. `max_events` remains a hard state-machine cap, not a log-retention/compaction policy; durable appends are rejected when reached.

### WAL storage mode (experimental) / WAL 正文存储模式（实验性）

**中文：** 默认 `storage_engine=legacy`，保持现有状态机行为。设置 `storage_engine=wal` 时，Journal 使用 `imboy_journal_wal_machine`：append 正文写入 Ra WAL，状态机只保存元数据；`get_event/1`、`read_partition_page/4` 通过 Ra log effect 取回正文；`checkpoint/3` 或 `checkpoint/4` 推进指定消费者的分片进度；`checkpoint_position/2` 查询 checkpoint。所有必要消费者都推进后，才允许回收相应分片的元数据并推进 Ra release cursor。

**English:** The default is `storage_engine=legacy`, preserving the existing state-machine behaviour. With `storage_engine=wal`, Journal uses `imboy_journal_wal_machine`: append payloads are stored in the Ra WAL while the state machine retains metadata only; `get_event/1` and `read_partition_page/4` retrieve payloads through a Ra log effect; `checkpoint/3` or `checkpoint/4` advances one consumer's partition progress; `checkpoint_position/2` reads a checkpoint. A partition's metadata and log may be reclaimed only after every required consumer has advanced.

**重要 / Important:** WAL 模式与 legacy 状态机的数据结构不同。只能在新的、独立的 Ra System/Cluster 和空数据目录中启用；禁止对已有 legacy Ra 数据目录直接切换 engine。WAL 模式仍属实验性，尚未完成三成员 Snapshot 安装/回收、PG 事务 checkpoint、磁盘水位背压和 30 分钟停机演练。`max_pending_payload_bytes` 只限制逻辑 payload 总量，不代替物理磁盘容量监控。

WAL state format differs from the legacy machine. Enable it only with a new, isolated Ra System/Cluster and an empty data directory; never switch the engine in-place on an existing legacy Ra data directory. WAL mode remains experimental: three-member snapshot install/reclamation, PostgreSQL transactional checkpoints, physical disk-watermark backpressure, and the 30-minute outage drill are not yet complete. `max_pending_payload_bytes` limits logical payload bytes and does not replace physical disk monitoring.
## 3. API / 接口

### `server_id/0`

Returns `{ok, {ClusterName, Node}}` after the Journal cluster process has started, or `{error, not_started}`.

Journal 集群启动后返回 `{ok, {ClusterName, Node}}`；未启动返回 `{error, not_started}`。

### `append(Event, Timeout)`

Submits a durable append command to the local single-member Ra server. The event must contain `event_id`, `idempotency_key`, `partition_key`, `schema_version`, `event_type`, and binary `payload`.

向本地单成员 Ra Server 提交 durable append。事件必须包含 `event_id`、`idempotency_key`、`partition_key`、`schema_version`、`event_type` 和 binary `payload`。

Typical Ra result shape:

```erlang
{ok, {ok, committed, EventId, Partition, PartitionSeq}, LeaderId}
{ok, {ok, duplicate, ExistingEventId}, LeaderId}
{ok, {error, idempotency_conflict}, LeaderId}
{ok, {error, event_id_conflict}, LeaderId}
{ok, {error, capacity_exceeded}, LeaderId}
{timeout, ServerId}
```

**Important:** A timeout is an unknown outcome. Retry with the same idempotency key; do not generate a new key for the same logical event. The current API passes through Ra's raw result and does not yet normalize all result variants.

**重要：** 超时代表结果未知。必须使用相同幂等键重试；同一逻辑事件不得重新生成幂等键。当前 API 透传 Ra 原始结果，尚未统一归一化所有返回类型。`append/1` 使用配置项 `default_timeout`；`append/2` 使用显式毫秒超时。

### WAL 分区所有权 / WAL partition ownership

可信控制面可通过 `transition_partition_owner(Partition, Expected, Target, Timeout)` 显式接管某个非空 binary 分区键。状态初始为 `unowned`。每个 epoch 为 1 到 9223372036854775807 的整数。一次有效变更返回 `{ok, {ok, Target}, LeaderId}`。有效的三种变更如下。

| 原状态 / Expected | 目标 / Target | 约束 / Rule |
|---|---|---|
| `unowned` | `{active, E}` | 首次接管 / First claim |
| `{active, E}` | `{retired, E}` | 退役当前 epoch / Retire the active epoch |
| `{retired, E}` | `{active, F}` | `F > E` |

精确重试最近一次成功变更可返回相同结果。其后发生另一变更时，过期请求返回 `partition_owner_mismatch`。退役分区只能采用更大的 epoch 重新接管。控制命令占用 Ra 日志位置，业务序号只随新业务事件增加。每个显式接管的分区永久保存最近一次转换的前后状态，空间随接管过的唯一分区键及其字节数增长。消息 checkpoint、回收和重启保留该记录，普通写入不会创建它。部署方应按所需分区及持久化容量规划接管范围。

`append_if_owner(Event, Epoch, Timeout)` 在 Ra 应用写命令时核对该分区的活动 epoch，随后执行原有幂等及容量检查。成功结果和 `append/2` 相同。已接管分区的普通 append、错误 epoch 的条件 append 及退役期间的全部 append 均返回 `{ok, {error, partition_owner_mismatch}, LeaderId}`，包括重发的旧事件。未接管的分区继续接受普通 append。读取、checkpoint、正文回收及既有去重语义保持有效。超时意味着结果未知，调用方应使用相同事件、幂等键和 epoch 或精确相同的控制变更重试。固定 epoch 的写在所有权已变更后不能作为查收凭据，调用方需要另行核对已提交事件身份。

升级时保持 Ra 3.3.0 默认的全成员机器版本协商。使用原数据目录逐一升级全部成员。有效版本仍为 0 时，现有 append 和旧快照继续工作，这两个新命令返回 `unsupported_command`。Ra 提交版本 1 后，可从原快照和日志恢复并启用接管。此后所有恢复和回滚部署均须使用支持该机器版本的构建，旧版二进制无法安全恢复服务。传统存储引擎返回 `{error, unsupported_storage_engine}`。该接口仅供可信内部 Erlang 调用。Backend 仍须决定租户、用户或设备权限，协调 PostgreSQL 所有权和未决写入，并处理失效授权。两个存储之间没有共同事务。

A trusted control plane can explicitly claim any nonempty binary partition key using `transition_partition_owner(Partition, Expected, Target, Timeout)`. Its initial state is `unowned`. Epochs are integers from 1 through 9223372036854775807. The three valid transitions appear above. A successful transition returns `{ok, {ok, Target}, LeaderId}`. Retrying the exact most recent transition returns the same reply. After another transition, a stale request returns `partition_owner_mismatch`. A retired partition can be claimed only with a higher epoch. Control commands consume a Ra log index. Only new events advance the partition's business sequence. Each explicitly claimed partition permanently retains the previous and current states of its last transition. Storage grows with the number and size of distinct claimed keys. Checkpoints, reclamation and restarts preserve the record. Ordinary appends do not create these records. Size the set of managed partitions for available persistent storage.

`append_if_owner(Event, Epoch, Timeout)` checks the active epoch when Ra applies the write, then runs the existing idempotency and capacity checks. Successful replies match `append/2`. Plain appends to managed partitions, conditional appends with the wrong epoch and all appends during retirement return `{ok, {error, partition_owner_mismatch}, LeaderId}`, including retries of old events. Unmanaged partitions still accept plain appends. Reads, checkpoints, payload reclamation and existing deduplication rules continue to apply. After a timeout the outcome is unknown. Retry the same event, idempotency key and epoch, or exactly the same control transition. If ownership changed, reconcile the committed event's identity separately.

During a rolling upgrade, retain Ra 3.3.0's default all-member machine-version negotiation. Upgrade every member using its original data directory. At effective version 0 existing appends and snapshots work and both new commands return `unsupported_command`. Once Ra commits version 1, the cluster can recover from old snapshots and logs and accept ownership commands. All subsequent recovery and rollback deployments must support the committed machine version. Downgrading to the old binaries cannot safely restore service. The legacy storage engine returns `{error, unsupported_storage_engine}`. Both interfaces are trusted internal Erlang APIs. Backend remains responsible for tenant, user and device permissions, PostgreSQL ownership coordination, outstanding writes and revocation. The two stores have independent commit boundaries.

### 有序授权撤销控制与检查 / Ordered authorization control and checks

机器版本 2 为同一个 WAL Ra 组增加受信任的内部控制接口。由已认证、可验证变更来源的 Backend 发布版本。Journal 保存不可回退的版本及 active 或 revoked 状态，不保存权限规则、签名密钥或客户端凭据。未登记、已撤销、版本不符、无多数派或结果未知时，不得授予操作。分区、租户及其全部作用域须位于同一 Ra 组。跨集群切流和多分片撤销需要单独的协议。

| API | 返回和作用 |
|---|---|
| `set_lease_fence(Key, V, Status, Timeout)` | 精确重复幂等。新版本须大于旧版本，相同版本换状态、回退版本均失败。Key 为 `{user,T,U}`、`{device,T,U,D}`、`{session,T,U,S}` 或 `{relation,T,U,Peer}`。Status 为 `active` 或 `revoked`。 |
| `protect_partition(P,T,Timeout)` | 永久绑定租户。此后普通 append 和仅带 owner epoch 的 append 均拒绝。在本版本中，已保护分区没有可授予消息序号的发送接口。不要用此操作开启在线业务切流。 |
| `current_lease_versions(Aud, Identity, Timeout)` | 在同一个已提交 Ra 命令中读取全部当前的 active 版本，不创建记录。成功返回 `{ok,{ok,Versions},Leader}`。 |
| `check_session_lease(Proof, Timeout)`、`check_c2c_lease(Proof, Timeout)` | 成功均为 `{ok,ok,Leader}`。只验证单次观察，不创建记录或分配聊天序号。 |

基本 Identity 为 `#{tenant=>T, actor=>U, device=>D, session=>S}`。Aud 为 `session` 时返回版本 `#{actor=>V1, device=>V2, session=>V3}`。Aud 为 `c2c_send` 时 Identity 必须再有 `subject=>Peer`（不同于 actor），Versions 再有 subject、forward、reverse，分别对应对端用户、actor 至对端和逆向关系。基于 Identity 添加 aud、issued_at_ms、expires_at_ms 及 versions 构成 Proof。租户为 1–128 字节，设备和非凭据的不透明会话标识为 1–256 字节，用户 ID、版本和 Unix 毫秒均在 1..2^63−1。Proof 只接受规定的键，两种用途不可互换，租约最长 1,800,000 毫秒。

Backend 验证签名、实际连接身份、授权来源、时钟误差及输出前的有效期。Ra 的日志时间是命令受理时间，`issued_at_ms ≤ system_time < expires_at_ms`。多数提交和接收回复可以发生在到期之后。实测中，租约有效时提交给 leader 的实验消息在失去多数派后超时，到期后恢复多数派才获得业务序号。因此发布接口仅提供控制和检查；通过检查不等同于公开发送授权或准时的消息提交。可信控制面必须同步所有影响账号、会话、设备和关系的变更，并负责版本的单调性。Journal 不从客户提供的版本或旧租约初始化。最多持久保留 1,000,000 个授权作用域及 100,000 个受保护分区，容量耗尽时拒绝新增，已登记项仍能撤销。checkpoint 和消息清理保留版本水位。滚动升级沿用全投票节点协商；在有效版本 0 或 1 时经升级节点发送这些新命令返回 unsupported_command。

Machine version 2 adds trusted control operations in one WAL Ra group. The Backend authenticates the issuer and every control update. The Journal retains monotonic scope versions and active/revoked status. Unknown, revoked or mismatching versions, unavailable quorum and unknown outcomes must fail closed. A partition, its tenant and the required scopes must share one Ra group. Cross-group migrations and revocations require a separate protocol.

The four API families above publish monotonic facts, permanently protect a partition, obtain its active version vector, or check one proof. Exact control retries are idempotent. A repeated version with different status or a lower version is rejected. Protecting a partition rejects both ordinary and owner-only writes. This release provides no message-write path for protected partitions. Do not enable a live traffic cutover with this operation. The version query returns `{ok,{ok,Versions},Leader}` and either proof check returns `{ok,ok,Leader}`. They create no grants and allocate no conversation sequences.

The base identity has tenant, actor, device and session. Session proofs cover actor user, device and session. Send proofs also name a different recipient and cover the recipient account and both directed relation records. Proofs add aud, issued_at_ms, expires_at_ms and versions to the identity. Only the prescribed keys are allowed. Tenant identifiers are 1–128 bytes, device and opaque noncredential session identifiers are 1–256 bytes, and positive user IDs, versions and Unix millisecond timestamps fit signed 64 bits. Session and send audiences are distinct. Maximum TTL is 1,800,000 milliseconds.

The Backend verifies signatures, the actual connection identity, authoritative permissions, bounded clock error and freshness before acting. Ra checks the time recorded on command admission. Quorum commit or delivery of the reply may occur after expiry. A real minority test admitted an experimental write inside its lease and committed it after expiry when the majority returned. These released checks alone cannot authorize a public send or prove a timely message commit. The trusted control plane must order every relevant account, device, session and relation change. Checking an old lease or presenting client-supplied versions never registers a missing scope. At most 1,000,000 scope records and 100,000 protected partitions are retained. Capacity blocks new keys while existing records remain revocable. Checkpoints and payload reclamation preserve these watermarks. During an all-member rolling upgrade, the new operations submitted via an upgraded API return unsupported_command until effective machine version 2.

### WAL 分区路由与租约截止时间 / WAL partition routing and lease deadlines

`partition_owner(Partition, Timeout)` 通过 Ra 多数派命令读取该时点的分区所有权，接受 1 至 256 字节的分区键。成功返回 `{ok, {ok, Owner}, LeaderId}`，其中 `Owner` 为 `unowned`、`{active, Epoch}` 或 `{retired, Epoch}`。调用方收到超时、故障或 `unsupported_command` 时应中止路由。机器有效版本达到 4 后可使用此查询。一次成功读取后仍可能发生所有权变更，实际写入必须另行核对 epoch；旧 PG 写入也需要事务内的所有权保护。

`append_if_owner_and_lease/4` 对格式正确的 WAL 请求返回 `{error, lease_commit_deadline_unavailable}`，在本地拒绝提交。状态机也拒绝直接提交的实验性写命令。已在旧版 #8 草稿环境中获得 ACK 的事件需使用该环境的原始构建和原数据副本核对；仅当已有快照索引引用保留的 WAL 条目时，新版解码器才能读取这类正文。从更早快照重放旧草稿写命令不能重建其业务序号。上述滚动升级从兼容分支 `integration/backend-compat-mvp03` 开始。

`partition_owner(Partition, Timeout)` reads ownership at one point in the quorum log for partition keys of 1–256 bytes. Success returns `{ok, {ok, Owner}, LeaderId}`, where `Owner` is `unowned`, `{active, Epoch}`, or `{retired, Epoch}`. Stop routing on a timeout, failure, or `unsupported_command`. The query becomes available at effective machine version 4. Ownership can change after the read. Fence the actual write by epoch and fence the legacy PostgreSQL writer inside its transaction.

`append_if_owner_and_lease/4` returns `{error, lease_commit_deadline_unavailable}` locally for a well-formed WAL request. The machine also rejects the experimental wire command. If an earlier #8 draft acknowledged writes on a test cluster, reconcile them using the original build and a copy of its data. The decoder can read retained draft entries referenced by an existing snapshot index. Replaying draft commands from an earlier snapshot cannot reconstruct their business sequences. The rolling upgrade described here starts from `integration/backend-compat-mvp03`.

### 默认超时 API / Default-timeout API

- `append(Event)`：使用 `default_timeout`。
- `get_event(EventId)`：使用 `default_timeout`。
- `read_partition(Partition, FromSeq)`：使用 `default_timeout`。
- 对应的显式 Timeout 重载允许调用方覆盖默认值。

- `append(Event)`: uses `default_timeout`.
- `get_event(EventId)`: uses `default_timeout`.
- `read_partition(Partition, FromSeq)`: uses `default_timeout`.
- Overloads accepting an explicit timeout allow callers to override the configured default.

### `get_event(EventId, Timeout)`

Reads an event by ID using a Ra leader query. Result contains Ra query metadata and the state-machine result.

通过 Ra Leader Query 按 ID 读取事件。返回值包含 Ra 查询元数据和状态机查询结果。

### `read_partition(Partition, FromSeq, Timeout)`

Reads events in one partition from the given sequence. Ordering is partition-local; no cross-partition total ordering is provided.

从指定分片序号开始读取事件。只保证分片内顺序，不提供跨分片全局顺序。

### `read_partition_page(Partition, FromSeq, Limit, Timeout)`

Reads at most `Limit` events from one partition, starting at `FromSeq`. In legacy mode this is a bounded leader query. In WAL mode it is a Ra command that uses a partition-local sequence index and a `{log, Indexes, Fun}` effect to read payloads from retained WAL. `Limit` must be a positive integer no greater than the configured `max_read_page_size` (default 1000). Larger requests return `{error, page_size_exceeded}`. This is the preferred API for consumers; keep each page bounded.

从指定分片序号 `FromSeq` 开始，最多读取 `Limit` 条事件。legacy 模式使用有界 Leader Query；WAL 模式使用 Ra command、分片序号索引和 `{log, Indexes, Fun}` effect 从保留的 WAL 读取正文。 `Limit` 必须是正整数且不得超过配置的 `max_read_page_size`（默认 1000）；超过时返回 `{error, page_size_exceeded}`。消费者应优先使用此分页接口，避免无界读取。

### `list_partitions/0`

Returns the committed partition watermarks as `[{Partition, LastSequence}]`. WAL consumers use this to discover partitions and resume each partition from its durable consumer checkpoint plus one.

返回已提交分片水位 `[{Partition, LastSequence}]`。WAL 消费者可据此发现分片，并从每个分片持久化 checkpoint 的下一序号继续消费。

### `overview/0`

Returns the state-machine overview. In WAL mode this includes pending event count, pending logical payload bytes, configured pending-byte cap, retained metadata count, partition count, and required consumers.

返回状态机概览。WAL 模式包含待处理事件数、待处理 payload 逻辑字节数、配置的字节上限、保留元数据数量、分片数量和必要消费者列表。

### `health/0`

Returns Ra member/leader information for the configured local server.

返回当前配置的 Ra 成员与 Leader 信息。

### WAL 引擎消费者接口 / WAL consumer API

这些接口仅在 `storage_engine=wal` 时可用；默认 `legacy` 引擎返回 `unsupported_storage_engine`。

These APIs are available only with `storage_engine=wal`; the default `legacy` engine returns `unsupported_storage_engine`.

- `list_partitions/0`: returns each partition's latest allocated sequence. Consumers discover partitions and resume from their own durable cursor plus one.
- `read_partition_page(Partition, FromSeq, Limit, Timeout)`: reads a bounded page of full payload events from the retained Ra WAL. Reclaimed sequence ranges return `{error, {sequence_reclaimed, ThroughSeq}}`.
- `checkpoint(ConsumerId, Partition, ThroughSeq)`: advances a configured required consumer's monotonic retention checkpoint. Unknown consumers and backward/out-of-range checkpoints are rejected.
- `checkpoint_position(ConsumerId, Partition)`: reads the current Journal retention checkpoint.
- `overview/0`: exposes logical pending event/byte counters and configured limits.

**读取成本 / Read cost:** WAL payload reads currently use a Ra `process_command` to execute the Ra log-read effect. A page read therefore adds a small Ra command to the replicated log; consumers should use bounded pages, avoid tight polling, and apply backoff when idle. This is an explicit prototype trade-off and must be benchmarked before production.

**checkpoint 顺序 / Checkpoint ordering:** Journal checkpoint is a retention acknowledgement, not a substitute for the PostgreSQL projector's own transaction cursor. The PG projector must commit its business projection and PG cursor in one PG transaction first, then advance the Journal checkpoint. See the Backend integration contract's two-level checkpoint section.

## 4. 事件不变量 / Event invariants

- Reusing an idempotency key with the same event returns the original event ID and does not allocate another sequence.
- Reusing an idempotency key with different event content returns `idempotency_conflict`.
- Reusing an event ID with a different idempotency key returns `event_id_conflict`.
- Payload must be binary and no larger than `max_payload_bytes`.
- Sequence is allocated by the state machine and is monotonic within a partition.
- `read_partition_page/4` bounds query result size and uses the per-partition sequence index.
- The current prototype keeps event and deduplication maps in Ra state and has a hard event-count cap; consumer-aware compaction is not implemented.

- 使用相同幂等键和相同事件重试，返回原 event ID，不分配新序号。
- 相同幂等键提交不同事件内容，返回 `idempotency_conflict`。
- 不同幂等键重复使用 event ID，返回 `event_id_conflict`。
- payload 必须为 binary，且不得超过 `max_payload_bytes`。
- 序号由状态机分配，并在单分片内单调递增。
- `read_partition_page/4` 限制查询返回数量，并使用分片序号索引。
- 当前原型在 Ra 状态中保存事件和去重 Map，并设置事件数量硬上限；尚未实现基于消费者进度的安全压缩。

## 5. 当前限制 / Current limitations

**中文：** 当前通过真实 CI 验证的是单节点 Ra 系统启动、提交、停止、重新启动和同数据目录恢复。三节点成员引导、quorum、Leader 故障、网络分区、硬断电、消费者 checkpoint、Snapshot/日志回收、Backend RPC、PostgreSQL Projector 和 30 分钟 PG 停机演练均未完成。

**English:** The real CI validation currently covers single-node Ra system startup, append, stop, restart, and recovery from the same data directory. Three-member bootstrap, quorum, leader failure, network partition, hard power loss, consumer checkpoints, snapshot/log reclamation, Backend RPC, PostgreSQL Projector, and the 30-minute PostgreSQL outage drill are not yet implemented or tested.