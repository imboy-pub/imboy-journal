# Journal API 参考 / Journal API reference

**架构决策：WAL-only。** Journal 只有一个生产存储状态机：`imboy_journal_wal_machine`。消息正文只保存在 Ra 复制 WAL；状态机保存有界元数据、幂等墓碑、分区序号、Owner/Lease、Checkpoint 和 WAL 索引。

**Architecture decision: WAL-only.** Journal has one production storage machine, `imboy_journal_wal_machine`. Event payloads live only in the replicated Ra WAL. The state machine stores bounded metadata, idempotency tombstones, partition sequences, ownership/lease state, checkpoints, and WAL indexes.

## 生命周期与配置 / Lifecycle and configuration

单成员和三成员使用同一公开 API。`mode=disabled` 不启动 Journal 子进程；`single` 启动本机一成员；`cluster` 要求恰好三个不同的完整 Erlang 节点名、相同的成员列表和 seed。每个成员使用独立持久化目录。

Single-member and three-member modes share the public API. `disabled` starts no Journal children, `single` starts one local member, and `cluster` requires exactly three distinct full Erlang node names with a common member list and seed. Each member uses an independent persistent directory.

三成员首次引导必须显式设置 `cluster_allow_bootstrap=true`。正常重启保持 false；每个成员从原目录独立恢复。存在数据但丢失身份或其他恢复错误时拒绝启动，不重新创建空集群。`server_id/0` 在准备完成前返回 `member_not_ready`。

Three-member bootstrap requires explicit `cluster_allow_bootstrap=true`. Keep it false during normal restarts. Each member recovers independently from its original directory. If data exists but identity is missing or recovery fails, startup is refused rather than creating an empty cluster. `server_id/0` returns `member_not_ready` until admission is ready.

首次引导时，每个新成员都会发布它愿意加入的集群：seed、成员表、机器配置和机器版本。只有三个成员发布的内容完全一致、且每个成员都设置了 `cluster_allow_bootstrap=true`，seed 才会创建 Ra 集群。Ra 会把 seed 的机器配置持久化到所有成员上，配置不一致的成员此后将无法通过自己的重启校验。创建集群之前，seed 还会把每个成员与其他成员直接相连：成员只与 seed 相连的拓扑会被 `global` 判为重叠分区并断开。

At first bootstrap every new member publishes the cluster it is willing to join: seed, member list, machine configuration and machine version. The seed forms the Ra cluster only when all three members publish exactly the same configuration and every member sets `cluster_allow_bootstrap=true`. Ra persists the seed's machine configuration on every member, so a member configured differently could never pass its own restart check. Before forming the cluster the seed also connects every member directly to every other member: a topology where the members are only linked to the seed can make `global` disconnect them as overlapping partitions.

以下原因出现在 `imboy_journal_cluster` 子进程的启动错误中，与成员相关的原因带有成员节点。

These reasons appear in the startup error of the `imboy_journal_cluster` child; member-specific ones carry the member node.

| 启动拒绝原因 / Startup refusal | 含义 / Meaning |
|---|---|
| `cluster_bootstrap_config_mismatch` | 某成员发布了不同的 seed、成员表、机器配置或版本 / a member published a different seed, member list, machine configuration or version |
| `cluster_bootstrap_declined` | 某成员未授权引导或启动失败 / a member did not authorize bootstrap or failed to start |
| `existing_cluster_requires_member_recovery` | 某成员已是持久化成员，不会被再次引导 / a member is already a persisted member and never bootstraps again |
| `cluster_members_not_ready` | 成员在 `cluster_bootstrap_timeout` 内未就绪 / members were not ready within `cluster_bootstrap_timeout` |
| `cluster_distribution_mesh_incomplete` | 成员之间在超时内无法直连 / members could not reach each other directly within the timeout |
| `ra_member_config_mismatch` | 已有存储绑定的节点、voter 集合或保留策略与当前配置不一致 / an existing store is bound to a different node, voter set or retention policy |
| `ra_member_config_unreadable` | 已持久化的 Ra 成员配置无法读取 / the persisted Ra member configuration cannot be read |

Ra 文件位于 `<data_dir>/ra`，Ra WAL 位于其 `wal` 子目录。生产应使用绝对路径和持久化卷。

Ra files live under `<data_dir>/ra`; the Ra WAL is in its `wal` subdirectory. Use absolute paths and persistent volumes in production.

| 配置 / Config | 默认 / Default | 说明 / Meaning |
|---|---:|---|
| `mode` | `single` | `disabled` / `single` / `cluster` |
| `ra_system` / `cluster_name` | `imboy_journal` | 固定 atom / fixed atoms |
| `data_dir` | `data/imboy_journal` | 每成员独立目录 / per-member directory |
| `cluster_members` / `cluster_seed_node` | `[]` / `undefined` | 三成员模式必填 / required for cluster mode |
| `cluster_allow_bootstrap` | `false` | 仅首次创建三成员集群开启 / only for initial cluster creation |
| `cluster_bootstrap_timeout` / `default_timeout` | `60000` / `5000` | 毫秒 / milliseconds |
| `max_events` | `100000` | 未完成必要消费者 checkpoint 的事件数上限 / pending event cap |
| `max_payload_bytes` | `1048576` | 单条正文最大字节 / max bytes per payload |
| `max_pending_payload_bytes` | `1073741824` | 待消费正文逻辑字节上限 / pending logical payload bytes |
| `max_read_page_size` | `1000` | 单次分区读取条数上限 / max partition page size |
| `max_dedup_entries` | `1000000` | 幂等墓碑上限；达到后拒绝新写入 / tombstone cap; reject writes at cap |
| `max_partitions` | `100000` | 分区数量上限 / partition cap |
| `required_consumers` | `[<<"pg_projector">>]` | 回收前必须完成 checkpoint 的消费者 / consumers required before reclamation |
| `snapshot_interval` | `1000` | 触发 release-cursor 的命令间隔 / release-cursor interval |
| `disk_guard_enabled` | `false` | 启用 Leader 磁盘水位准入 / enable Leader disk admission |
| `disk_max_bytes` / `disk_min_free_bytes` | `undefined` / `undefined` | 目录预算/最小可用空间，Byte / directory budget and free-space floor |

`max_events`、`max_pending_payload_bytes`、`max_dedup_entries` 和 `max_partitions` 是硬上限。达到上限时拒绝新 durable append；不得回收尚未被所有必要消费者 checkpoint 的正文。幂等墓碑在正文回收后继续保留，当前没有自动过期策略，因此 `max_dedup_entries` 耗尽后需要人工容量治理或后续安全墓碑压缩方案。

The event, pending-byte, deduplication-tombstone, and partition limits are hard caps. New durable appends are rejected at a cap; payloads not checkpointed by every required consumer must never be reclaimed. Idempotency tombstones remain after payload reclamation and currently have no automatic expiry policy. Exhausting `max_dedup_entries` therefore requires capacity intervention or a separately validated tombstone compaction policy.

### 存储格式与迁移 / Storage format and migration

新数据目录启动时写入固定格式标记 `.imboy_journal_storage_format=wal-v1`。已有 `.imboy_journal_storage_engine=wal` 的目录可在验证后建立新格式标记；其他旧标记值均拒绝启动。没有标记但 Ra 数据目录非空的目录也拒绝启动。

A new data directory receives the fixed `.imboy_journal_storage_format=wal-v1` marker. A directory marked by the previous `.imboy_journal_storage_engine=wal` marker may be adopted after validation. Other previous marker values are rejected. An unmarked, non-empty Ra data directory is also rejected.

已有存储绑定创建它时的节点、voter 集合和保留策略（`required_consumers`、`max_pending_payload_bytes`、`snapshot_interval`）。Ra 从 Snapshot 恢复状态机，停机期间修改这些配置不会生效，因此这类改动在启动时被拒绝（`ra_member_config_mismatch`），而不是静默沿用旧值。`required_consumers` 的顺序没有含义。

An existing store is bound to the node, voter set and retention policy (`required_consumers`, `max_pending_payload_bytes`, `snapshot_interval`) it was created with. Ra restores machine state from snapshots, so editing these while the node is down would not take effect; such a change is rejected at startup with `ra_member_config_mismatch` instead of silently keeping the old policy. The order of `required_consumers` carries no meaning.

只有 Ra 系统脚手架（`names.dets`、`meta.dets`、`wal/`）的目录仍是新存储：尚未成为成员的节点重启应用后仍可被引导。只有 `<data_dir>/ra/<uid>/` 成员目录才算已有数据；存在成员目录但缺少身份时照旧拒绝启动。

A directory that only holds Ra system scaffolding (`names.dets`, `meta.dets`, `wal/`) is still a fresh store: a node that never became a member may restart its application and still be bootstrapped. Only a member directory `<data_dir>/ra/<uid>/` counts as existing data; a member directory without identity is still refused.

不支持将旧状态机 Snapshot 直接交给 WAL 状态机恢复，不支持在线格式转换。需要保留历史数据时，必须先备份并单独设计、验证离线导出/导入流程。

Incompatible snapshots must not be opened by the WAL machine. Online format conversion is not supported. If historical data must be retained, back it up and design/validate a separate offline export/import process first.

## 事件、读取与确认 / Events, reads, and checkpoints

```erlang
Event = #{event_id => <<"message-1">>,
          idempotency_key => <<"producer-1/message-1">>,
          partition_key => <<"conversation-1">>,
          schema_version => 1,
          event_type => <<"message.created">>,
          payload => <<"opaque bytes">>}.
imboy_journal:append(Event, 2000).
```

只接受六个必需顶层字段；业务/授权元数据放在不透明 binary payload 中。所有序号只能由 Journal 分配。

Only the six required top-level fields are accepted. Business and authorization metadata belong inside the opaque binary payload. All sequence numbers are assigned by Journal.

| API | 合同 / Contract |
|---|---|
| `append(Event[, Timeout])` | WAL durable append；同一幂等键和相同内容重试返回原收据 / durable append; exact retries return the original receipt |
| `get_event(EventId[, Timeout])` | 从保留的 Ra WAL 正文读取 / read retained payload from Ra WAL |
| `read_partition_page(Partition, FromSeq, Limit, Timeout)` | 有界分区读取；FromSeq 包含在结果中 / bounded partition read; FromSeq is inclusive |
| `read_partition(Partition, FromSeq[, Timeout])` | 使用配置的最大页大小读取；超出一页应使用分页 API / one bounded page using configured limit |
| `checkpoint(Consumer, Partition, ThroughSeq[, Timeout])` | 单调推进消费者分区游标；所有必要消费者越过后允许回收 / monotonic per-consumer partition cursor |
| `checkpoint_position(Consumer, Partition)` | 查询已提交分区 checkpoint / read committed partition checkpoint |
| `list_partitions()` | 查询分区与最新分区序号 / list partition heads |
| `overview()` | 查询待消费事件、正文字节和消费者配置 / pending count, payload bytes, and consumers |
| `snapshot(Timeout)` | 请求 Ra Snapshot/release cursor；成功响应不等于物理回收完成 / request snapshot and release cursor; success is not proof of physical reclamation |
| `health()` | Ra 成员和 Leader 信息，不代表 PG、磁盘或业务健康 / Ra membership and leader, not PG/disk/business health |

事件正文读取通过 Ra log effect 完成。读取结果包含服务器分配的 `partition_seq`。若请求位置已经回收，返回 `{error,{sequence_reclaimed,ThroughSeq}}`，不得伪装成正常空页。

Payload reads use a Ra log effect. Returned events include the server-assigned `partition_seq`. A request for reclaimed data returns `{error,{sequence_reclaimed,ThroughSeq}}`, never a normal empty page.

`checkpoint` 只能在对应消费者的外部副作用已经 durable 后推进。PostgreSQL Projector 应先在一个 PostgreSQL 事务中提交业务投影和事件收据，再推进 Journal checkpoint；如果 checkpoint 调用超时，使用相同事件 ID/幂等键重试投影，不得重复业务副作用。客户端 ACK 不等于 Projector checkpoint。

Advance `checkpoint` only after the consumer's external side effect is durable. The PostgreSQL Projector should commit the business projection and event receipt in one PostgreSQL transaction, then advance the Journal checkpoint. If checkpoint acknowledgement times out, retry using the same event ID/idempotency key and make the projection idempotent. A client delivery ACK is not a Projector checkpoint.

Projector 使用 `list_partitions` 发现分区，通过 `read_partition_page` 读取事件，并在 PostgreSQL 投影事务提交后推进该分区的 `checkpoint`。

The Projector discovers partitions with `list_partitions`, reads events with `read_partition_page`, and advances each partition's `checkpoint` after its PostgreSQL projection transaction commits.

### 条件追加 / Conditional append

`append_if_sequence(Event, ExpectedSequence, Timeout)` 在 Ra 状态机版本 10 或更高版本可用。仅允许常规、未划转且无保护的分区。当分区最后一个分配序号不等于预期值时，返回 `partition_sequence_mismatch`，不追加事件。新分区的预期值为 0。收到冲突后，调用方须重读分区并再次执行业务校验，再用原事件 ID 重试。超时依旧表示结果未知。

`append_if_sequence(Event, ExpectedSequence, Timeout)` requires Ra machine version 10 or later. It applies only to regular, unowned, unprotected partitions. If the partition's last assigned sequence differs from the expected value, it returns `partition_sequence_mismatch` and appends nothing. Use 0 for a new partition. On conflict, reread the partition and repeat business validation before retrying with the original event ID. A timeout still means the outcome is unknown.

### RTC 信令追加 / RTC signaling append

`rtc_partition(Tenant, Actor, Peer)` 将双方映射到 64 个固定分区之一。`append_rtc_signal(Event, ExpectedSequence, Proof, Timeout)` 在 Ra 状态机版本 10 起可用，要求 `rtc.signal.accepted` 事件及与生产者、分区相符的双边关系证明。Ra 在同一有序命令中检查租约和预期序号。普通追加不得写入 RTC 分区。Backend 校验通话用途、信令状态及投递截止时间，Ra v13 的 `read_rtc_call(Tenant, {Actor, Peer, CallKey}, Timeout)` 返回一通电话的元数据及所在分区水位。Ra v14 的 `reclaim_expired_rtc(Partition, Timeout)` 每次回收最多 128 条已经超过通话截止时间及保留期的连续前缀记录。普通消费者 checkpoint 会拒绝 RTC 分区。Ra leader 会定期轮转可回收分区。启用 RTC 前需确认分区无旧 RTC 历史或已完成迁移。

`rtc_partition(Tenant, Actor, Peer)` maps the pair to one of 64 fixed partitions. `append_rtc_signal(Event, ExpectedSequence, Proof, Timeout)` requires machine version 10, an `rtc.signal.accepted` event, and a bilateral relationship proof matching the producer and partition. Ra checks the lease and expected sequence in one ordered command. Ordinary appends cannot write to RTC partitions. Backend validates the bound call, signaling state and delivery deadline. Machine v13 adds `read_rtc_call(Tenant, {Actor, Peer, CallKey}, Timeout)` for call metadata and shard head. In v14, `reclaim_expired_rtc(Partition, Timeout)` removes up to 128 entries from the contiguous prefix once their call expiry and retention grace have elapsed. Regular consumer checkpoints reject RTC partitions. The Ra leader periodically selects an eligible partition in rotation. Before enabling RTC, verify the partitions have no pre-v14 RTC history or that it has been migrated.

## Owner / Lease / C2C Cutover

Owner and Lease state is replicated in the same Ra group as Journal events. Public internal APIs include `transition_partition_owner/4`, `partition_owner/2`, `append_if_owner/3`, `append_if_owner_and_lease/4`, `set_lease_fence/4`, `protect_partition/3`, `current_lease_versions/3`, `check_session_lease/2`, `check_c2c_lease/2`, `activate_partition_cutover/7`, and `partition_cutover/2`.

Owner/Lease checks are linearized in the replicated Ra command path. Authentication, signature verification, tenant permissions, and PostgreSQL ownership coordination remain the responsibility of the trusted Backend control plane. The Journal does not make PostgreSQL and Ra one distributed transaction.

## 生产验收边界 / Production acceptance boundary

WAL-only code selection is not proof of production reliability. Before production claims, validate three-member snapshot installation/recovery, leader change during reads, multi-consumer retention, physical WAL segment reclamation, disk-full/backpressure, host-level durability, Backend projector integration, and the 30-minute PostgreSQL outage/catch-up drill.

WAL-only is an architecture decision, not a production reliability claim. The gates above remain required.

### Ra 群发送授权

状态机版本 8 提供 `set_group_member/6` 和 `check_group_send/5`。成员记录属于一个已绑定租户和切换 epoch 的 `c2g:<group_id>` 分区，以递增版本更新。相同记录可安全重试，旧版本和同版本异值会被拒绝。撤权记录保留版本，防止旧成员更新复活授权。

发送检查在 Ra 命令时间验证会话围栏、租约到期、当前成员版本和禁言截止时间。此接口只返回授权判断。独立检查的结果不能作为提交凭据。

`append_group/6` 在一次 Ra 写入命令中校验同一授权并追加 WAL。调用方提供按用户 ID 升序排列的 `recipient_uids`，Ra 核对当前有效群成员后才接受新消息。回读保留首次提交的收件人快照。仍有权限的发送者以完全相同的事件重试时可取回原序号；改变快照或正文会返回冲突。

`group_send_context/4` 从 Ra 获取当前 `member_version` 和按用户 ID 升序排列的 `recipient_uids`。接口要求当前租户、群 epoch、有效会话租约及未禁言的有效成员身份。Backend 可在 PG 不可用时读取该快照。若成员在读取后离开，新 append 携带旧快照会失败。已提交的精确重试仍取回初次序号与初次记录的收件人。

新群切换可由受信任的控制面调用 `activate_group_baseline/6`，用同一个 Ra 命令安装完整的非空成员基线和分区所有权。调用方需先提交 PG 写入围栏并固定高水位和授权数据。相同基线重试返回原切换映射，不覆盖随后发生的退群或禁言；同一 epoch 的不同基线会被拒绝。
