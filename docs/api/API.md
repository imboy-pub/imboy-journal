# Journal API 参考 / Journal API reference

模块 / Module: `imboy_journal`。实测结果 / Measured results: [MVP 0.3 acceptance matrix](../testing/MVP-0.3-acceptance-matrix.md).

## 中文

### 存储引擎

`storage_engine=legacy`（默认）选择主线格式 2 的 `imboy_journal_machine`。此模式将正文保存在 Ra 日志，提供下文的全局消费游标、快照与显式回收。实验性的 `storage_engine=wal` 选择独立的 `imboy_journal_wal_machine`，使用分片级 checkpoint，并提供分区所有权和租约写入接口。两者的数据格式和消费位置不同。首次启用 WAL 使用独立、空的数据目录，重启沿用原引擎和目录；所有集群成员选择相同的引擎。

### 生命周期与配置

单成员和三成员使用同一公开 API。`mode=disabled` 不启动 Journal 子进程；`single` 启动本机一成员；`cluster` 要求恰好三个不同的完整 Erlang 节点名、相同的成员列表和 seed。每个成员使用独立持久化目录。

三成员首次引导显式设置 `cluster_allow_bootstrap=true`，先启动两个非 seed 再启动 seed。seed 验证全部成员为空的新存储；成员身份登记同步到磁盘后才开放 append。正常重启保持 bootstrap 为 false，每个成员从原目录独立恢复；两个原成员可以在 seed 缺席时恢复多数派。存在数据但丢失身份或其他恢复错误时拒绝启动，不重新创建空集群。`server_id/0` 在准备完成前返回 `member_not_ready`。

非空存储的身份检查在 Ra System 启动前执行；已有 `names.dets` 以只读且禁止自动修复的方式检查，避免 Ra 恢复将未登记 UID 的日志忽略。该准备状态合同由 Journal 应用生命周期管理。绕过应用直接构建 Ra 节点的嵌入方必须自行保证身份持久化与恢复安全；直接调用 `ra:process_command` 也会绕过 Journal 公开 append 的准入检查。

相对 `data_dir` 按 BEAM 进程 CWD 解析，不是配置文件目录；Ra 文件位于 `<data_dir>/ra`，WAL 位于其 `wal` 子目录。生产应使用绝对路径和持久化卷。应用依赖包括 Ra 3.3.0 和 OTP `os_mon`，无需 RabbitMQ Server。

| 配置 | 默认 | 单位/约束 |
|---|---|---|
| `storage_engine` | `legacy` | `legacy`（格式 2）或 `wal`（显式启用） |
| `max_pending_payload_bytes` / `snapshot_interval` | `1073741824` / `1000` | WAL 待消费正文逻辑字节预算 / 快照提示间隔 |
| `mode` | `single` | `disabled` / `single` / `cluster` |
| `ra_system` / `cluster_name` | `imboy_journal` | 固定 atom，不从客户端输入创建 |
| `data_dir` | `data/imboy_journal` | 每成员独立目录 |
| `cluster_members` / `cluster_seed_node` | `[]` / `undefined` | 三成员模式必填 |
| `cluster_allow_bootstrap` | `false` | 仅首次创建三成员集群开启 |
| `cluster_bootstrap_timeout` / `default_timeout` | `60000` / `5000` | 毫秒，正整数 |
| `max_events` | `100000` | 保留事件数量硬上限 |
| `max_payload_bytes` / `max_total_payload_bytes` | `1048576` / `268435456` | 单条/保留正文总字节 |
| `max_read_page_size` / `max_read_bytes` | `1000` / `4194304` | 每页事件数/正文总字节 |
| `max_dedup_entries` / `max_partitions` | `1000000` / `100000` | 去重条目/分片数量 |
| `max_compact_batch` | `1000` | 每次最多释放事件数 |
| `required_consumers` | `[]` | 最多 32 个唯一的 1–256 字节 binary；空列表禁止回收 |
| `disk_guard_enabled` | `false` | 启用时必须明确设置以下两项容量 |
| `disk_max_bytes` / `disk_min_free_bytes` | `undefined` / `undefined` | 正的目录预算/非负可用空间余量，Byte |
| `disk_probe_interval_ms` / `disk_probe_timeout_ms` | `1000` / `500` | 探测间隔/工作进程 deadline |
| `disk_snapshot_max_age_ms` / `disk_probe_max_files` | `3000` / `10000` | 测量有效期/最多检查文件数 |
| `disk_append_overhead_bytes` | `4096` | 每次预留的额外空间 |

状态机容量在创建时持久化，修改环境不会改变既有 machine 的预算。`max_read_bytes` 不得小于单条正文上限。磁盘水位是有界测量和 Leader 准入，不是 OS 硬配额；测量缺失、过期或空间不足时拒绝新写入。初始探测可能尚未完成，调用方必须处理暂时不可用。

### 默认引擎的事件、读取与确认

```erlang
Event = #{event_id => <<"message-1">>,
          idempotency_key => <<"producer-1/message-1">>,
          partition_key => <<"conversation-1">>, schema_version => 1,
          event_type => <<"message.created">>, payload => <<"opaque bytes">>}.
imboy_journal:append(Event, 2000).
```

只接受这六个顶层字段；业务/授权元数据放在不透明 binary payload 中。`schema_version` 当前仅支持 1，所有序号只能由服务器分配。

| API | 合同 |
|---|---|
| `append(Event[, Timeout])` | 省略超时时使用 `default_timeout` |
| `get_event(EventId[, Timeout])` | 多数派确认后读取保留正文 |
| `read_partition_page(Partition, FromSeq, Limit, Timeout)` | 从包含 `FromSeq` 的分片位置开始，受条数和字节预算限制 |
| `read_page(AfterSeq, Limit, Timeout)` | 从不包含 `AfterSeq` 的 Journal 消费位置开始；适合投影器 |
| `read_partition(Partition, FromSeq[, Timeout])` | 兼容完整读取；超出一页明确返回 `use_bounded_read_api`，不静默截断 |
| `health()` | Ra 成员及 Leader 信息，不代表业务、磁盘或 PG 健康 |

上述接口均有显式 `ServerId` 作为首参数的版本，`ServerId={ClusterName,Node}`。远程 append 仍由实际 Leader 检查准备状态/磁盘水位。`append` 保留 Ra 封套，例如：

```erlang
{ok, {ok, committed, EventId, Partition, PartitionSeq}, Leader}
{ok, {ok, duplicate, ExistingEventId}, Leader}
{ok, {error, idempotency_conflict}, Leader}
{ok, {error, capacity_exceeded}, Leader}
{timeout, ServerId}
{error, disk_capacity_exceeded}
```

还可能返回格式、参数、测量或 Ra 不可用错误；只有成功白名单才可确认 durable。超时代表结果未知，必须使用同一事件和幂等键查询/重试。不同内容复用幂等键会拒绝；不同幂等键复用事件 ID 也会拒绝。

`get_event` 和分片读返回 `{ok,{RaPosition,Result},Leader}`；返回事件包含 `journal_seq` 与 `partition_seq`。全局消费页返回 `{ok,#{events=>Events,next_seq=>Next,first_available_seq=>First,last_seq=>Head}}`，下一页传入 `Next`。字节预算可能产生少于 `Limit` 条的页；应比较 Next 与 Head 判断是否追平。消费序号属于一个 Journal 实例，不是 PG `conv_seq`，也不是跨集群顺序。

消费页的 `AfterSeq` 不包含在结果中。若已释放到 `Released`，`AfterSeq < Released` 返回 `{error,{cursor_expired,Released+1}}`，`AfterSeq = Released` 从第一个保留事件开始；`AfterSeq > Head` 返回 `{error,cursor_ahead}`，等于 Head 时返回空页且 Next 保持 Head。分片页的 `FromSeq` 则包含在结果中：不大于该分片已释放位置时返回 `cursor_expired`，超过分片 head 时返回空列表。不要把过期 cursor 错误转换为正常空结果。

### 默认引擎的消费者和回收

这些 API 均有额外首参数 `ServerId` 的重载，结果归一化，不沿用 append 的完整封套。

| API | 合同 |
|---|---|
| `register_consumer(Name, Timeout)` | 注册有界必要消费者；遵守已释放历史边界 |
| `consumer_checkpoint(Name, Timeout)` | 返回 `{ok,Seq}` |
| `ack_consumer(Name, Seq, Timeout)` | 单调确认已持久化外部副作用，不能超过 Journal head |
| `compact(ThroughSeq, Timeout)` | 不越过全部必要消费者最小 checkpoint，分批释放连续前缀 |
| `snapshot(Timeout)` | 请求 Ra Snapshot/release cursor；响应成功本身不证明文件已写完 |

PG 业务写入、事件收据、checkpoint 应在同一事务中提交，提交后才能确认 Journal checkpoint。Snapshot 保存元数据，通过 `live_indexes` 保留所需正文日志。当前没有自动压缩；幂等墓碑在压缩后继续保留，预算耗尽时拒绝新写入。不要在未验证离线补拉、客户端重试和所有消费者合同前启用回收。

`register_consumer` 成功返回 `{ok,Seq}`；重复注册已有名称返回其当前 checkpoint。只要释放过任何历史，新名称就返回 `{error,history_already_released}`。`ack_consumer` 对较旧位置保持原 checkpoint，对超过 head 的位置返回 `checkpoint_ahead`。`compact` 返回 `{ok,ActualThroughSeq}`，受 `max_compact_batch` 限制，调用方需按实际释放位置继续。回收后的 `get_event` 返回封套中的 `{error,event_released}`；同一事件重试 append 仍可返回 duplicate，但不代表正文还可以重放。

旧原型命令/快照明确拒绝并保留原文件；不支持未经验证的在线格式迁移。Journal 不访问 PG，不负责业务授权或任意业务查询。单成员不防主机/磁盘永久损失；同宿主机三 VM 测试不证明三个独立故障域。完整故障验收边界见矩阵。

### WAL 分片消费、所有权和租约

WAL 的 `list_partitions/0` 返回各分片的末序号；`overview/0` 包含待消费事件数和正文字节数。消费者读出自己的 `checkpoint_position(Consumer, Partition)`，从下一序号调用 `read_partition_page(Partition, FromSeq, Limit, Timeout)`。查询正文通过 Ra 日志命令和关联回复完成。PG 投影器在同一 PG 事务中提交业务副作用和游标，然后调用 `checkpoint(Consumer, Partition, ThroughSeq[, Timeout])`。所有配置的必要消费者都越过同一分片的某个位置后，才允许回收。读取已回收区间返回 `{error,{sequence_reclaimed,ThroughSeq}}`（在 Ra 回复内）。相同事件的重复回执保留原分片和序号。

以下接口供可信 Backend 调用。版本号是所有投票成员协商并由 Ra 提交的有效机器版本。指定版本生效前，相应新命令返回 `unsupported_command`。

| 最低版本 | 接口和约束 |
|---|---|
| 1 | `transition_partition_owner/4` 用预期所有者状态更新 epoch；`append_if_owner/3` 检查活动 epoch。先接管、再用同一 epoch 退役；下次接管须使用更大 epoch。|
| 2 | `set_lease_fence/4` 发布单调版本与 active/revoked 状态；`protect_partition/3` 永久绑定租户；`current_lease_versions/3` 读取活动版本；`check_session_lease/2`、`check_c2c_lease/2` 检查单个证明。|
| 4 | `partition_owner/2` 读取当前所有权。写入仍需检查 epoch。|
| 5 | `append_if_owner_and_lease/4` 原子检查分片、租户、活动 epoch、发送人及 C2C 租约；事件类型为 `message.c2c.accepted`，顶层 `producer_id` 为发送人的十进制 binary。|
| 6 | `activate_partition_cutover/7` 一次提交所有权、租户和序号映射。Journal 起点为分片当前末序号加一，会话起点为旧高水位加一；`partition_cutover/2` 读取映射。|
| 7 | `ensure_lease_versions/3` 为受信任身份补齐缺少的作用域版本。已有撤销记录仍生效。|

租约的新写入使用 Ra 记录的受理时间，要求 `issued_at_ms ≤ system_time < expires_at_ms`。多数派恢复后，已受理的写入可能在租约到期后提交。使用相同事件和幂等键重试时，只要身份、租户和活动所有者仍匹配，就能取回已提交事件的原回执，包括租约过期或撤销后的重试。该回执不再分配序号。签名验证、连接身份及业务授权由 Backend 负责。

## English

### Storage engines

The default `storage_engine=legacy` selects the mainline format-2 `imboy_journal_machine`. Payloads live in the Ra log. This engine provides the global consumer cursor, snapshots and explicit reclamation described below. The opt-in experimental `storage_engine=wal` selects the separate `imboy_journal_wal_machine`, with per-partition checkpoints, partition ownership and lease-conditioned writes. The engines have different on-disk formats and consumer positions. Start WAL in a separate, empty directory. Restart with the original engine and directory. Configure every cluster member with the same engine.

### Lifecycle and configuration

Single-member and three-member modes share the public API. `disabled` starts no Journal children, `single` starts one local member, and `cluster` requires exactly three distinct full Erlang node names with a common member list and seed. Each member needs an independent persistent directory.

Initial three-member creation explicitly requires `cluster_allow_bootstrap=true`: start the two non-seeds, then the seed. The seed verifies empty new storage on every member. Public append opens only after member identity registration is synchronized to disk. Keep bootstrap false for restart. Each member recovers independently from its original directory; two existing members can regain quorum without the seed. Missing identity in an existing store or other recovery errors fail closed, never recreate an empty cluster. `server_id/0` returns `member_not_ready` until ready.

Identity validation of a nonempty store runs before the Ra System starts. Existing `names.dets` is inspected read-only with automatic repair disabled, avoiding recovery that ignores logs for unregistered UIDs. The Journal application lifecycle owns this readiness contract. Embedders constructing Ra nodes directly must provide their own durable identity and safe recovery; direct `ra:process_command` calls also bypass admission checks in Journal's public append API.

Relative data directories resolve against BEAM CWD, not the config file location. Ra files are under `<data_dir>/ra` and WAL in `wal`. Use absolute paths and persistent volumes. Dependencies include Ra 3.3.0 and OTP `os_mon`, with no RabbitMQ Server requirement.

The table above lists every configuration key and exact default. Time values are milliseconds; byte budgets are bytes; other capacities are entry counts. Machine limits persist at creation, so environment edits cannot resize an existing machine. Read-byte capacity must cover the largest allowed payload. Required consumers are limited to 32 unique 1–256-byte binaries; no consumers means no compaction. Disk admission defaults off and requires explicit positive directory-byte and nonnegative free-space budgets when enabled. Sampling/Leader admission is not an OS hard quota. Missing/stale measurements or insufficient space reject new writes; the first measurement may not yet be available at startup.

### Events, reads, and acknowledgements on the default engine

The event example above is the complete six-field top-level schema. Business/authorization metadata goes in opaque binary payloads. Only schema version 1 is supported. The server assigns every sequence.

| API | Contract |
|---|---|
| `append(Event[, Timeout])` | Uses `default_timeout` when omitted |
| `get_event(EventId[, Timeout])` | Quorum-confirmed retained-payload lookup |
| `read_partition_page(Partition, FromSeq, Limit, Timeout)` | Inclusive partition position; count/byte bounded |
| `read_page(AfterSeq, Limit, Timeout)` | Exclusive Journal consumer position; preferred for projectors |
| `read_partition(Partition, FromSeq[, Timeout])` | Complete-result compatibility API; explicitly returns `use_bounded_read_api` rather than silently truncating |
| `health()` | Ra membership/Leader information, not business/disk/PG health |

Each API has an explicit first `ServerId={ClusterName,Node}` overload. Remote append still checks readiness/disk admission on the actual Leader. Append preserves the Ra envelopes shown above. Format, argument, measurement, and Ra-unavailability failures are also possible. Only allowlisted successful results justify a durable ACK. Timeout means an unknown outcome; query/retry the same event and idempotency key. Conflicting content for a key or reuse of an event ID under a different key is rejected.

ID and partition reads return `{ok,{RaPosition,Result},Leader}`; returned events include `journal_seq` and `partition_seq`. Consumer pages return `{ok,#{events=>Events,next_seq=>Next,first_available_seq=>First,last_seq=>Head}}`. Pass Next for the next page. Byte limits may return fewer than Limit events; compare Next with Head to establish catch-up. Consumer positions belong to one Journal instance, not PostgreSQL `conv_seq` or a cross-cluster total order.

Consumer `AfterSeq` is exclusive. If history is released through `Released`, `AfterSeq < Released` returns `{error,{cursor_expired,Released+1}}`, while equality starts at the first retained event. `AfterSeq > Head` returns `{error,cursor_ahead}`; equality returns an empty page with Next still Head. Partition `FromSeq` is inclusive: at or below that partition's released position it returns `cursor_expired`; beyond the partition head it returns an empty list. Never convert an expired-cursor error into a normal empty result.

### Consumers and reclamation on the default engine

These APIs also accept an additional first ServerId and normalize results instead of retaining append's full envelope.

| API | Contract |
|---|---|
| `register_consumer(Name, Timeout)` | Register a bounded required consumer while respecting released history |
| `consumer_checkpoint(Name, Timeout)` | Return `{ok,Seq}` |
| `ack_consumer(Name, Seq, Timeout)` | Monotonically acknowledge durable external side effects, never beyond the Journal head |
| `compact(ThroughSeq, Timeout)` | Release a bounded contiguous prefix no further than every required consumer's minimum checkpoint |
| `snapshot(Timeout)` | Request a Ra snapshot/release cursor; response alone does not prove the file has finished writing |

Commit PG business writes, event receipts, and checkpoints in one transaction before acknowledging the Journal checkpoint. Snapshots contain metadata; live indexes retain referenced payload logs. There is no automatic compaction. Deduplication tombstones survive compaction, and exhausting their budget rejects new writes. Establish offline-backfill, client-retry, and all consumer contracts before enabling reclamation.

Successful `register_consumer` returns `{ok,Seq}`; registering an existing name returns its current checkpoint. Once any history is released, a new name returns `{error,history_already_released}`. Acknowledging an older position preserves the existing checkpoint; acknowledging beyond the head returns `checkpoint_ahead`. Compaction returns `{ok,ActualThroughSeq}`, bounded by `max_compact_batch`; callers must continue from the actual released position. After reclamation, `get_event` returns `{error,event_released}` inside its envelope. Retrying the same append can still return duplicate, which does not imply the payload remains replayable.

Old prototype commands/snapshots are explicitly rejected with files preserved; unverified online format migration is unsupported. Journal neither accesses PG nor owns business authorization/general queries. One member cannot survive permanent host/disk loss. Three VMs on one host do not prove three independent failure domains. See the acceptance matrix for the complete tested boundary.

### Partition consumption, ownership and leases on the WAL engine

`list_partitions/0` returns partition heads. `overview/0` includes pending event and payload-byte counts. Read `checkpoint_position(Consumer, Partition)` and start `read_partition_page(Partition, FromSeq, Limit, Timeout)` at the next sequence. Payload reads use Ra commands and correlated replies. The PostgreSQL projector commits business effects and its cursor in a single PG transaction before calling `checkpoint(Consumer, Partition, ThroughSeq[, Timeout])`. Reclamation is limited by the slowest required consumer in each partition. Reading reclaimed sequences returns `{error,{sequence_reclaimed,ThroughSeq}}` inside the Ra reply. Duplicate receipts retain the original partition and sequence. WAL defaults to a 1 GiB logical pending-payload budget and a snapshot hint interval of 1,000.

These interfaces are for a trusted Backend. Each version below is the effective machine version negotiated across voting members and committed by Ra. A command introduced in a later version returns `unsupported_command` until that version takes effect.

| Minimum version | Interface and contract |
|---|---|
| 1 | `transition_partition_owner/4` changes the epoch using the expected owner state. `append_if_owner/3` checks the active epoch. Claim the partition, retire it at that epoch, and use a higher epoch to claim it again. |
| 2 | `set_lease_fence/4` publishes monotonic versions and active/revoked status. `protect_partition/3` permanently binds a tenant. `current_lease_versions/3` reads active versions. `check_session_lease/2` and `check_c2c_lease/2` check one proof. |
| 4 | `partition_owner/2` reads the current owner. Writes still require epoch checks. |
| 5 | `append_if_owner_and_lease/4` atomically checks the partition, tenant, active epoch, sender and C2C lease. The event type is `message.c2c.accepted` and the top-level `producer_id` is the sender's ID as a decimal binary. |
| 6 | `activate_partition_cutover/7` records ownership, tenant and sequence mapping together. Journal sequences start at the current partition head plus one, and conversation sequences at the old high-water mark plus one. `partition_cutover/2` reads the mapping. |
| 7 | `ensure_lease_versions/3` initializes missing scope versions for a trusted identity. Existing revocations remain effective. |

A new leased write requires `issued_at_ms ≤ system_time < expires_at_ms` at Ra admission. Once a majority returns, an admitted write can commit after lease expiry. Retrying an identical event with the same idempotency key can recover the original receipt after expiry or revocation if the identity, tenant and active owner still match. No new sequence is allocated. The Backend is responsible for signature verification, connection identity and business authorization.
