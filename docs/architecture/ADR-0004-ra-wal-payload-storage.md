# ADR-0004：使用 Ra WAL 保存事件正文，状态机只保留元数据 / Keep Event Payloads in Ra WAL and Metadata in the State Machine

- **状态 / Status：** WAL 原型已实现并通过基础集成测试；尚未生产化 / WAL prototype implemented with basic integration CI; not production-ready
- **关联 / Related：** ADR-0001, ADR-0002, ADR-0003
- **依据 / Basis：** Ra v3.3.0 `STATE_MACHINE_TUTORIAL.md`（Reading a log、live indexes、checkpoint/release cursor）及 `ra_machine:live_indexes/1`

## 1. 背景 / Context

**中文：** 当前 MVP 原型将完整事件 payload 保存在 Ra 状态机的 `events` Map 中。Ra 的复制日志已经在磁盘保存命令；再把全部 payload 长期保存在状态机 Map，会导致每个节点同时承担 WAL 和完整内存状态的成本，Snapshot 也会包含大量消息正文。`max_events=100000` 也不足以代表 30 分钟容量。

**English:** The current MVP prototype stores complete event payloads in the state machine `events` map. Ra already persists commands in its replicated log; retaining every payload in the state map as well makes each node pay for both the WAL and a full in-memory copy, while snapshots also contain large message bodies. The current `max_events=100000` is not a meaningful 30-minute capacity guarantee.

## 2. 决策 / Decision

**中文：** 原型验证一种更适合事件日志的布局：Ra WAL 是事件正文的权威持久化来源；复制状态机只保存事件元数据、幂等索引、分片序号、Ra 日志位置、消费者 checkpoint 和容量计数。

**English:** Prototype a layout better suited to an event journal: the Ra WAL is the authoritative durable source for event payloads; the replicated state machine stores only event metadata, idempotency indexes, partition sequences, Ra log positions, consumer checkpoints, and capacity counters.

### 状态机元数据 / State-machine metadata

- `event_id -> raft_index` lookup for retained events.
- `(producer_id, idempotency_key) -> event_id` deduplication mapping.
- `partition_key -> next_sequence` and `(partition_key, sequence) -> raft_index`.
- Consumer-scoped, partition-scoped monotonic checkpoints.
- Pending event count and pending payload byte count.
- Schema and format versions.

状态机不保存完整 payload，也不在 apply callback 中执行文件、网络或 PostgreSQL I/O。

The state machine does not retain full payloads and performs no filesystem, network, or PostgreSQL I/O inside `apply` callbacks.

### 从 Ra WAL 读取事件 / Read events from the Ra WAL

**中文：** 研究使用 Ra 的 `{log, Indexes, Fun}` effect，按状态机保存的 Ra index 从 WAL 读取原始 append 命令，再通过有界、可重试的消费者响应交付事件正文。该 effect 仅在日志条目仍保留时有效，因此日志回收必须受消费者 checkpoint 约束。不要把此 effect 当作普通同步 query；需要明确请求关联 ID、超时未知结果、leader 切换重试和重复响应语义。

**English:** Investigate Ra's `{log, Indexes, Fun}` effect to read original append commands from the WAL by Ra index and deliver payloads through a bounded, retryable consumer response. This effect only works while the log entries remain retained, so log reclamation must be governed by consumer checkpoints. Do not treat it as an ordinary synchronous query; define request correlation IDs, unknown timeout outcomes, leader-change retries, and duplicate-response semantics.

### live indexes、checkpoint 与日志回收 / Live indexes, checkpoints, and log reclamation

**中文：** 实现 `ra_machine:live_indexes/1`，向 Ra 声明仍被状态机元数据引用、不能因 Snapshot 而截断的 WAL indexes。Projector 对每个 partition 持久化 checkpoint。只有当所有 retention-critical consumers 都越过某个日志位置，并且 Snapshot/Checkpoint 满足 Ra 的持久化条件时，才推进 release cursor 允许 Ra 回收旧日志。

**English:** Implement `ra_machine:live_indexes/1` to tell Ra which WAL indexes are still referenced by state-machine metadata and must not be truncated during snapshotting. The Projector persists a checkpoint per partition. Advance the release cursor and allow Ra to reclaim old log entries only after every retention-critical consumer has passed the relevant position and the required snapshot/checkpoint durability conditions are met.

## 3. 消费者与保留策略 / Consumers and retention

- PostgreSQL Projector is initially the primary retention-critical consumer.
- Any additional consumer that must independently replay old events must register as retention-critical before it can read.
- A consumer checkpoint advances only after its side effect is durably committed; PostgreSQL projection and its checkpoint remain in the same PG transaction.
- Realtime delivery may be retried independently; it must not be confused with PostgreSQL projection completion or client delivery ACK.
- Deduplication retention must cover the maximum client retry and recovery horizon. Expiring a dedup key while the corresponding event can still be retried is forbidden.
- If a required consumer stalls, the Ra WAL grows until the configured capacity threshold; the Journal must apply backpressure and reject new durable writes rather than reclaim unconsumed entries.

- PostgreSQL Projector is initially the primary retention-critical consumer.
- Any additional consumer that must independently replay old events must register as retention-critical before it can read.
- A consumer checkpoint advances only after its side effect is durably committed; PostgreSQL projection and its checkpoint remain in the same PG transaction.
- Realtime delivery may be retried independently; it must not be confused with PostgreSQL projection completion or client delivery ACK.
- Deduplication retention must cover the maximum client retry and recovery horizon. Expiring a dedup key while the corresponding event can still be retried is forbidden.
- If a required consumer stalls, the Ra WAL grows until the configured capacity threshold; the Journal must apply backpressure and reject new durable writes rather than reclaim unconsumed entries.

## 4. 容量合同 / Capacity contract

**中文：** 不能仅用 `max_events` 控制容量。至少需要限制 pending event count、pending payload bytes、单条 payload bytes、Ra WAL/segment 磁盘使用和磁盘剩余空间水位。容量必须按实测峰值速率、平均/最大事件字节数、30 分钟停机窗口、复制副本数、恢复追平期间新增流量和安全余量计算。达到硬上限时拒绝新的 durable append；不得删除尚未被必要消费者确认的日志。

**English:** Capacity cannot be governed by `max_events` alone. At minimum, bound pending event count, pending payload bytes, per-event payload bytes, Ra WAL/segment disk usage, and free-disk watermarks. Size capacity using measured peak rate, average/maximum event bytes, the 30-minute outage window, replica count, new traffic during catch-up, and safety margin. At the hard limit, reject new durable appends; never delete log entries that required consumers have not acknowledged.

## 5. Snapshot 与恢复 / Snapshot and recovery

- Snapshot contains compact metadata and indexes, not full event payloads.
- WAL entries referenced by live indexes must remain available after snapshot installation.
- A restarted member must restore metadata from snapshot and continue reading retained payloads from the Ra log.
- Tests must cover snapshot creation/install interruption, leader change during consumer read, checkpoint advancement, release cursor, and recovery after compaction.

- Snapshot contains compact metadata and indexes, not full event payloads.
- WAL entries referenced by live indexes must remain available after snapshot installation.
- A restarted member must restore metadata from snapshot and continue reading retained payloads from the Ra log.
- Tests must cover snapshot creation/install interruption, leader change during consumer read, checkpoint advancement, release cursor, and recovery after compaction.

## 6. 必须完成的原型门禁 / Required prototype gates

1. Append large payloads and prove the state-machine snapshot does not contain those payload binaries.
2. Read payloads by Ra index through a log effect while entries are retained.
3. Prove `live_indexes` prevents premature log truncation.
4. Advance all required consumer checkpoints and prove safe release cursor/log reclamation.
5. Crash/restart a member before and after checkpoint commit; verify no acknowledged event is lost.
6. Lose or restart the leader while a consumer read is pending; prove retry returns the same event without gaps.
7. Stop PostgreSQL for 30 minutes at a defined load; prove WAL capacity, backpressure, and subsequent catch-up.
8. Compare memory, disk, snapshot size, append latency, and recovery time against the current full-payload-in-state prototype.

1. Append large payloads and prove the state-machine snapshot does not contain those payload binaries.
2. Read payloads by Ra index through a log effect while entries are retained.
3. Prove `live_indexes` prevents premature log truncation.
4. Advance all required consumer checkpoints and prove safe release cursor/log reclamation.
5. Crash/restart a member before and after checkpoint commit; verify no acknowledged event is lost.
6. Lose or restart the leader while a consumer read is pending; prove retry returns the same event without gaps.
7. Stop PostgreSQL for 30 minutes at a defined load; prove WAL capacity, backpressure, and subsequent catch-up.
8. Compare memory, disk, snapshot size, append latency, and recovery time against the current full-payload-in-state prototype.

## 7. 当前状态 / Current status

**中文：** 这是下一阶段必须验证的存储设计，不代表当前代码已经采用。当前实现仍把 payload 保存在状态机 Map 中，且 `max_events` 是硬上限。MVP 0.3 不得在该存储模型未经容量与恢复验证前宣称满足 30 分钟目标。

**English:** This is the storage design that must be validated next; it does not mean the current code has adopted it. The current implementation still stores payloads in a state-machine map and uses `max_events` as a hard cap. MVP 0.3 must not claim the 30-minute objective until this storage model passes capacity and recovery validation.
## 8. 原型实现状态 / Prototype implementation status

**中文：** 新增隔离的 `imboy_journal_wal_machine`，当前默认生产/集成路径仍使用旧的 `imboy_journal_machine`，避免未经验证就切换 Journal 存储格式。原型已实现：
- append 时只把 payload 放入 Ra 用户命令日志；状态机 `events` 只存 metadata、payload byte count、SHA-256 和 Ra index。
- 幂等索引保存事件 ID 与事件 hash，不保留正文。
- `read_partition_page` 作为 Ra command，通过 `{log, Indexes, Fun}` 从已保留 WAL 读取原始 append command，再通过 Ra reply effect 返回完整事件。
- `live_indexes/1` 返回仍待必要消费者消费的 Ra indexes。
- 多个静态配置的 required consumers 按 partition 提交单调 checkpoint；只有所有 required consumers 都达到安全水位后，才删除 payload metadata 并发出 `release_cursor` effect。
- pending event count 和 pending payload bytes 都有硬上限；默认 payload pending budget 为 1 GiB。
- checkpoint 和去重 hash 在 Ra System 重启后仍可恢复。

**English:** Added an isolated `imboy_journal_wal_machine`. The default Journal integration path still uses the previous `imboy_journal_machine` so the storage format is not switched before validation. The prototype implements:
- Append commands carry payloads in the Ra user log; the state-machine `events` map stores only metadata, payload byte count, SHA-256, and Ra index.
- Idempotency indexes retain event IDs and event hashes, not message bodies.
- `read_partition_page` is a Ra command that uses the `{log, Indexes, Fun}` effect to read original append commands from retained WAL and returns full events through a Ra reply effect.
- `live_indexes/1` reports Ra indexes still needed by required consumers.
- Configured required consumers advance monotonic per-partition checkpoints; payload metadata is reclaimed and a `release_cursor` effect is emitted only when every required consumer reaches the safe watermark.
- Pending event count and pending payload bytes have hard limits; the default pending payload budget is 1 GiB.
- Checkpoints and deduplication hashes recover after a Ra System restart.

**尚未完成 / Not yet proven：**
- Snapshot has not yet been asserted to contain metadata only and to be installed safely across members.
- The test observes live indexes becoming empty and checkpoint state surviving restart, but does not yet prove Ra has physically compacted/truncated all eligible WAL segments.
- Consumer retries across leader change, multi-partition checkpoint isolation, and PG transactional checkpoint integration remain untested.
- No Backend C2C integration, PostgreSQL outage drill, or capacity benchmark has been performed.

**Not yet proven:**
- Snapshot has not yet been asserted to contain metadata only and to be installed safely across members.
- The test observes live indexes becoming empty and checkpoint state surviving restart, but does not yet prove Ra has physically compacted/truncated all eligible WAL segments.
- Consumer retries across leader change, multi-partition checkpoint isolation, and PG transactional checkpoint integration remain untested.
- No Backend C2C integration, PostgreSQL outage drill, or capacity benchmark has been performed.


## 8. 幂等墓碑保留 / Idempotency tombstone retention

**中文：** 当前 WAL 状态机在消费者 checkpoint 后回收 payload 元数据和分片索引，但仍永久保留 `event_ids` 与 `idempotency` 去重 Map，以便对旧请求返回 duplicate。这避免重复接受，却意味着状态机元数据仍随历史总消息量无界增长。不能把 payload 从 Snapshot 移除就宣称 Journal 已有有界内存。

下一步必须定义生产者最大重试期限（客户端 ACK 丢失、断线重连、后台重试的上限），并设计有界去重保留：
- 未完成必要消费者 checkpoint 的事件，其幂等记录绝不能回收。
- 已完成投影的事件，其去重墓碑至少保留到已确认的生产者重试期限结束。
- 墓碑过期后的重试语义必须明确；不得静默接受同一逻辑事件并产生重复投递。
- 去重容量必须纳入 30 分钟停机和恢复追平容量模型。
- 通过属性测试覆盖边界时间、重放、leader failover 和 Snapshot 恢复。

**English:** The current WAL state machine reclaims payload metadata and partition indexes after consumer checkpoints, but permanently retains the `event_ids` and `idempotency` deduplication maps so old requests can still return duplicate. This prevents duplicate acceptance but means state-machine metadata still grows without bound with the lifetime message count. Removing payloads from snapshots alone does not make Journal memory bounded.

The next step must define the maximum producer retry horizon (lost client ACKs, reconnects, and background retries) and implement bounded dedup retention:
- Never reclaim idempotency records for events not yet checkpointed by every required consumer.
- Keep dedup tombstones for projected events at least until the confirmed producer retry horizon expires.
- Define retry semantics after tombstone expiry; never silently accept the same logical event and create duplicate delivery.
- Include dedup capacity in the 30-minute outage and catch-up capacity model.
- Add property tests for expiry boundaries, replay, leader failover, and snapshot recovery.

