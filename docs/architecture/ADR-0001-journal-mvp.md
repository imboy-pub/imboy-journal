# ADR-0001：Journal MVP 架构决策 / Journal MVP Architecture Decision

- **状态 / Status：** 已接受用于 MVP 实施 / Accepted for MVP implementation
- **许可证 / License：** MPL-2.0
- **运行时 / Runtime：** Erlang/OTP 28+
- **生产共识引擎 / Production consensus engine：** RabbitMQ Ra
- **可选本地投影队列 / Optional local projector queue：** 仅在测量证明有收益时使用 ReplayQ / ReplayQ only when measurements justify it
- **WARaft：** 不纳入生产依赖 / Not included as a production dependency
- **PostgreSQL：** 投影与查询存储，不是 Journal 事件接受的权威来源 / Projection and query store, not the authority for accepted Journal events

## 1. 目标 / Goals

**中文**

1. 单节点和多节点部署使用同一套 Journal API。
2. 只有满足配置的 Ra 提交和持久化合同后，才确认可靠追加成功。
3. 使用稳定的生产者幂等键保证重试安全。
4. 保证 Journal 分片内顺序。
5. 提供有界消费者读取和持久化 checkpoint。
6. 支持进程/节点重启恢复和 Snapshot。
7. 限制磁盘使用，并在耗尽前受控拒绝新写入。

**English**

1. Provide one Journal API for single-node and multi-node deployments.
2. Acknowledge durable append only after the configured Ra commit and persistence contract is met.
3. Make retries safe through a stable producer idempotency key.
4. Preserve ordering within a Journal partition.
5. Expose bounded consumer reads and durable checkpoints.
6. Recover after process/node restart and support snapshots.
7. Bound disk usage and reject new durable writes before exhausting storage.

## 2. 部署模式 / Deployment modes

### 2.1 嵌入式 / Embedded

**中文：** Journal OTP Application 运行在现有 Backend BEAM 节点中，使用独立数据目录、Ra 身份、监督树和资源预算。

**English:** The Journal OTP application runs in each existing Backend BEAM node with its own data directory, Ra identity, supervision tree, and resource budget.

### 2.2 独立部署 / Dedicated

**中文：** 三个独立 Journal BEAM 节点组成 Ra 集群。Backend 使用范围受限且经过认证的 Transport Adapter 调用。Journal API 和事件合同保持一致。独立传输作为单独里程碑，不得暴露任意 Erlang RPC。

**English:** Three independent Journal BEAM nodes form the Ra cluster. Backend nodes use a narrow, authenticated transport adapter. The Journal API and event contract remain identical. Dedicated transport is a separately gated milestone; arbitrary Erlang RPC must not be exposed.

## 3. 持久化合同 / Durability contract

**中文**

- Backend 收到请求不代表事件已持久化。
- Ra Leader 接受 proposal 不代表事件已持久化。
- 本地 WAL append 不足以作为三成员集群的成功确认条件。
- 只有 Ra 在配置多数派及持久化保证下报告命令已提交，才允许返回可靠成功。
- 调用方超时意味着结果未知，不代表失败；使用相同幂等键重试必须返回原逻辑结果。
- 单节点模式在存储介质仍可用时支持进程/VM 重启恢复，但不防主机或磁盘永久损坏。
- 三成员集群必须部署在独立故障域；少数派网络分区不得确认新的可靠写入。

**English**

- A request received by Backend is not yet durable.
- A proposal accepted by a Ra leader is not yet durable.
- A local WAL append is not sufficient for a three-member cluster acknowledgement.
- Durable success is returned only after Ra reports the command committed under the configured quorum and persistence guarantees.
- A caller timeout is an unknown outcome, not proof of failure. Retrying with the same idempotency key must return the original logical result.
- Single-node mode supports process/VM restart recovery while storage survives; it does not protect against permanent host/disk loss.
- A three-member cluster requires independent failure domains. A minority partition must not acknowledge new durable writes.

## 4. 事件合同 / Event contract

**中文：** 每个持久化事件包含稳定 event ID、生产者幂等键、Schema 版本、事件类型、分片键和不透明 payload。Journal 不解释 IMBoy 授权规则或 PostgreSQL Schema。

顺序保证仅限单个分片。会话事件使用 conversation ID 作为分片键。不承诺跨分片全局顺序。

短期事件必须使用独立 API，不能伪装成可靠持久化成功。Ping/Pong 等协议控制帧不进入 Journal。

**English:** Every durable event has a stable event ID, producer/idempotency key, schema version, event type, partition key, and opaque payload. The Journal does not interpret IMBoy authorization rules or PostgreSQL schemas.

Ordering is guaranteed only within a partition. Conversation-scoped events use the conversation ID as the partition key. Cross-partition total ordering is not promised.

Ephemeral events use a separate API and must never be represented as durably accepted. Protocol control frames such as ping/pong are outside the Journal.


## 4.1 职责边界：事件日志，不是第二个 PostgreSQL / Responsibility boundary: event log, not a second PostgreSQL

**中文**

Journal 只负责可靠事件接受、分片内顺序、幂等、Ra 复制持久化、消费者进度、回放、Snapshot 和日志生命周期。它不是通用业务数据库。

Journal 保存已接受事件及正确性所需的最小内部索引（event ID、幂等键、分片序号、consumer checkpoint、格式版本）。不得实现通用 SQL、任意查询、关系连接、报表、用户/好友/群组/权限 CRUD、通用全文搜索或缓存。附件二进制仍由 Garage/S3 保存；业务规则和授权由 Backend 决定。

PostgreSQL 继续作为关系型业务数据和查询投影存储。Backend 决定业务规则，Journal 保存已接受事件事实，Projector 幂等地更新 PostgreSQL。

所有 WebSocket 业务事件通过统一 Journal 入口，但必须由服务端策略区分 durable、ephemeral/coalescible 和 protocol-control。只有 durable 事件能返回可靠持久化 ACK。Typing、presence 和临时信令可以合并或 TTL 清理，但不能伪装成 durable。Ping/Pong 等协议控制帧不进入 Journal。任何要求在 PG 维护期间不能丢失的事件必须是 durable；客户端不得自行选择或降低持久化等级。

**English**

The Journal is limited to durable event acceptance, ordering within partitions, idempotency, Ra replicated persistence, consumer progress, replay, snapshots, and log lifecycle. It is not a general-purpose business database.

The Journal stores accepted events and only the minimal internal indexes required for correctness (event IDs, idempotency keys, partition sequences, consumer checkpoints, and format versions). It must not implement general SQL, arbitrary queries, relational joins, reporting, CRUD for users/friends/groups/authorization, general full-text search, or caching. Attachment binaries remain in Garage/S3; Backend owns business rules and authorization.

PostgreSQL remains the relational business-data and query-projection store. Backend decides business rules, the Journal records accepted event facts, and Projectors idempotently update PostgreSQL.

All WebSocket business events pass through a unified Journal ingress, but server policy must classify them as durable, ephemeral/coalescible, or protocol-control. Only durable events may receive a durable acknowledgement. Typing, presence, and transient signaling may be coalesced or TTL-expired but must never be represented as durable. Protocol control frames such as ping/pong do not enter the Journal. Any event that must survive PostgreSQL maintenance must be durable; clients cannot choose or downgrade durability.

## 5. 消费者合同 / Consumer contract

**中文：** 消费者按分片顺序读取已提交事件。Checkpoint 按消费者隔离且只能单调前进。PostgreSQL 业务数据变更与对应 Projector checkpoint 必须在同一个 PostgreSQL 事务中提交。回放采用至少一次语义，消费者必须幂等。

日志截断必须考虑所有保留关键消费者和 Snapshot。除非确认所有必要消费者都已推进，否则不能仅凭单个 checkpoint 回收日志。

**English:** Consumers read committed entries in partition order. Checkpoints are consumer-scoped and monotonic. PostgreSQL data changes and the corresponding projector checkpoint must commit in the same PostgreSQL transaction. Replay is at-least-once; consumers must be idempotent.

Log truncation must account for every retention-critical consumer and snapshot. A single checkpoint is insufficient unless all required consumers have advanced.

## 6. MVP 范围边界 / MVP boundaries

**中文：** MVP 0.1/0.2 不代表整个 IMBoy 已经能在 PostgreSQL 停机 30 分钟期间完整运行。该能力还需要 Backend 事件链路迁移、权限租约、Projector 集成、离线同步和端到端维护演练。

在事件合同和故障语义验证前，不迁移全部 WebSocket 业务事件。除非直接读取 Ra 日志的方案实测不足，否则不引入 ReplayQ。

**English:** MVP 0.1/0.2 does not claim that the whole IMBoy application can operate for 30 minutes without PostgreSQL. That requires Backend event-path migration, authorization leases, projector integration, offline sync, and end-to-end maintenance drills.

Do not migrate all WebSocket business events until the shared contract and failure semantics are tested. Do not add ReplayQ unless direct Ra-log projection is measured to be insufficient.

## 7. 必需验证 / Required validation

**中文**

- OTP 28 编译和测试。
- 单节点可靠追加及重启恢复。
- 三成员多数派提交及 Follower 重启。
- Leader 终止和重新选举。
- 少数派分区拒绝写入。
- 相同幂等键返回同一逻辑事件。
- 同分片顺序稳定。
- 调用超时后通过幂等查询/重试确定未知结果。
- 磁盘容量耗尽时有界拒绝。
- Snapshot 创建、安装、重启及日志压缩后仍可恢复。
- 在宣称数据库维护自治前，单独验证 PostgreSQL Projector 回放。

**English**

- OTP 28 compilation and tests.
- Single-node durable append and restart recovery.
- Three-member quorum commit and follower restart.
- Leader termination and re-election.
- Minority partition rejects writes.
- Duplicate idempotency key returns the same logical event.
- Same-partition ordering is stable.
- Caller timeout followed by idempotent query/retry resolves an unknown outcome.
- Disk capacity exhaustion produces bounded rejection.
- Snapshot creation, installation, restart, and log compaction preserve recoverability.
- PostgreSQL projector replay is tested separately before claiming database-maintenance autonomy.
