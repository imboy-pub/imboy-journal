# ADR-0002：PostgreSQL 维护期间的聊天自治 / Chat Autonomy During PostgreSQL Maintenance

- **状态 / Status：** 已接受为目标架构；实现与生产保证尚未完成 / Accepted as target architecture; implementation and production guarantees are not yet complete
- **适用版本 / Target:** IMBoy Journal MVP 0.3
- **关联 / Related:** ADR-0001

## 1. 背景与目标 / Context and goal

**中文**

IMBoy 必须支持 PostgreSQL 主动维护或意外不可用约 30 分钟时，核心聊天服务继续运行。已经向客户端确认可靠接受的 durable 事件不得因 PostgreSQL 停机而丢失。接收方离线不影响 Journal 接受消息。PostgreSQL 恢复后，投影必须自动从持久化 checkpoint 继续，且重复回放不得产生逻辑重复。

该目标不等于整个产品所有功能在数据库停机时均可用。依赖关系型查询、未缓存主数据或无法安全验证权限的操作可以受限或拒绝。

**English**

IMBoy must keep core chat services operating during an intentional PostgreSQL maintenance window or an unexpected outage of approximately 30 minutes. Durable events acknowledged as reliably accepted to clients must not be lost because PostgreSQL is unavailable. Recipient offline status does not prevent Journal acceptance. After PostgreSQL recovers, projections must resume automatically from durable checkpoints, and replay must not create logical duplicates.

This goal does not mean every product feature remains available without PostgreSQL. Operations requiring relational queries, uncached master data, or authorization that cannot be safely validated may be limited or rejected.

## 2. Authority boundaries / 权威数据边界

**中文**

- Journal 是已接受 durable 事件的权威日志。
- PostgreSQL 是关系型业务数据和查询投影，不是新 durable 事件接受的前置条件。
- Backend 在 append 前负责身份、租户、权限和业务规则校验。
- 对象存储继续保存附件二进制；Journal 只保存附件引用及必要元数据。
- Journal 不实现通用 SQL、业务 CRUD、搜索或报表。

**English**

- The Journal is authoritative for accepted durable events.
- PostgreSQL is the relational business-data and query projection store; it is not a prerequisite for accepting new durable events.
- Backend validates identity, tenant boundaries, authorization, and business rules before append.
- Object storage continues to hold attachment binaries; the Journal stores references and required metadata only.
- The Journal does not implement general SQL, business CRUD, search, or reporting.

## 3. Event acceptance and acknowledgement / 事件接受与确认

**中文**

1. Backend 使用权限租约和本地可验证上下文完成授权。
2. Backend 构建服务端确定的事件类型、持久化等级、租户和分片键；客户端不能声明或降低 durable 等级。
3. Journal 使用稳定幂等键接受事件。
4. 只有达到配置的 Ra 多数派提交及持久化合同后，才返回 durable accepted。
5. 调用超时为 outcome unknown；客户端必须使用同一幂等键查询或重试。
6. 实时投递与 PostgreSQL 投影是独立消费者，不改变 durable accepted 的含义。

**English**

1. Backend authorizes using a valid authorization lease and locally verifiable context.
2. Backend constructs the server-defined event type, durability class, tenant, and partition key; clients cannot declare or downgrade durability.
3. Journal accepts the event using a stable idempotency key.
4. Durable accepted is returned only after the configured Ra quorum-commit and persistence contract is met.
5. A timeout means outcome unknown; clients must query or retry with the same idempotency key.
6. Realtime delivery and PostgreSQL projection are independent consumers and do not change the meaning of durable accepted.

## 4. Authorization leases / 权限租约

**中文**

- 租约必须包含 subject、tenant、权限版本、签发时间、过期时间和签名/完整性保护。
- 租约 TTL 有明确上限；不能因 PostgreSQL 不可用而无限续期。
- 普通聊天只允许在租约有效且事件满足策略时继续。
- 敏感操作（权限授予/撤销、成员管理、资金、密钥管理等）在无法取得所需权威状态时 fail-closed。
- 撤权事件通过独立控制通道尽快传播；失联节点不得无限期沿用旧权限。
- 必须定义租约过期、时钟偏差、节点重启和撤权传播延迟的上限。

**English**

- A lease must include subject, tenant, authorization version, issue time, expiry time, and signature/integrity protection.
- Lease TTL has a strict maximum and must never be extended indefinitely because PostgreSQL is unavailable.
- Ordinary chat may continue only while the lease is valid and the event satisfies policy.
- Sensitive operations (grant/revoke authorization, membership administration, finance, key management, etc.) fail closed when authoritative state is unavailable.
- Revocation events are propagated through an independent control channel as quickly as possible; disconnected nodes must not use stale authorization indefinitely.
- Lease expiry, clock skew, node restart, and revocation propagation bounds must be specified and tested.

## 5. PostgreSQL projector / PostgreSQL 投影器

**中文**

- 每个 Journal 分片维护独立、单调递增的 Projector checkpoint。
- 一个批次的业务投影写入与该批次 checkpoint 必须在同一 PostgreSQL 事务中提交。
- 投影至少一次；所有写入按 event ID 幂等。
- 事务提交结果未知时，重试整个批次必须安全。
- Projector 使用独立、有界的连接池、并发和批次大小，不得耗尽核心实时路径资源。
- PG 不可用时停止或退避，不允许无限堆积内存。
- 恢复后限速追平，优先保留正常业务的数据库资源。
- 只有所有必要消费者和恢复边界均允许时，才可回收 Ra 日志。

**English**

- Maintain an independent, monotonic Projector checkpoint for each Journal partition.
- Business projection writes and the checkpoint for a batch must commit in the same PostgreSQL transaction.
- Projection is at-least-once; writes are idempotent by event ID.
- If transaction outcome is unknown, retrying the whole batch must be safe.
- The Projector uses separate, bounded connection pools, concurrency, and batch sizes; it must not exhaust resources needed by core realtime paths.
- When PostgreSQL is unavailable, the Projector pauses or backs off and must not accumulate an unbounded in-memory queue.
- After recovery, catch up at a controlled rate while preserving database capacity for normal business.
- Ra log reclamation is allowed only when all required consumers and recovery boundaries permit it.

## 6. Event scope / 事件范围

**中文**

所有 WebSocket 业务事件进入统一 Journal ingress。服务端策略将事件分类为：
- durable：消息创建/编辑/撤回、必要回执、反应以及影响业务状态的会话/群组事件。
- ephemeral/coalescible：typing、presence 等可合并或 TTL 清理的事件，必须明确不提供 durable 保证。
- protocol control：ping/pong 等不进入 Journal。

事件清单必须逐项审计现有 WebSocket action，不能仅靠“所有业务事件”这一概念推断完成。

**English**

All WebSocket business events enter a unified Journal ingress. Server-side policy classifies them as:
- durable: message create/edit/recall, required receipts, reactions, and conversation/group events that change business state.
- ephemeral/coalescible: typing, presence, and similar events that may be coalesced or TTL-expired and carry no durable guarantee.
- protocol control: ping/pong and similar frames are excluded.

Every existing WebSocket action must be audited individually; coverage must not be inferred from the phrase “all business events.”

## 7. Deployment modes / 部署模式

**中文**

- Single：一个 Ra 成员，保护进程/VM 重启且磁盘存活；不防整机或磁盘永久丢失。
- Embedded cluster：Journal 嵌入 Backend BEAM 节点，必须跨独立故障域，独立数据目录和资源预算。
- Dedicated cluster：三个独立 Journal BEAM 节点，Backend 通过认证、限权、有界 deadline 的 transport 调用。
- 两种多节点部署共享同一 Ra 集群、事件 Schema、Journal API 和持久化语义。
- 禁止暴露任意 Erlang RPC。

**English**

- Single: one Ra member; protects against process/VM restart while the disk survives, but not permanent host or disk loss.
- Embedded cluster: Journal runs inside Backend BEAM nodes across independent failure domains, with separate data directories and resource budgets.
- Dedicated cluster: three independent Journal BEAM nodes; Backend uses an authenticated, restricted transport with bounded deadlines.
- Both multi-node deployment modes share the same Ra cluster semantics, event schema, Journal API, and durability contract.
- Arbitrary Erlang RPC must not be exposed.

## 8. Acceptance gates / 验收门槛

**中文**

MVP 0.3 只有同时满足以下条件才可宣称达到目标：
- Journal 三节点多数派 durable append 通过真实持久化路径测试。
- 单节点故障后已确认 durable 事件不丢失。
- 少数派不能确认新 durable 写入。
- PG 停机 30 分钟期间，端到端核心聊天发送/接收继续工作。
- 离线接收方可在恢复/上线后补拉已确认事件。
- 权限租约有效期、撤权传播和敏感操作拒绝行为通过测试。
- PG 恢复后 Projector 自动追平，重复回放无逻辑重复。
- 回放期间实时聊天延迟和资源使用满足预先定义的 SLO。
- 磁盘容量达到上限时有界拒绝，不静默丢弃已确认事件。
- 全量 WebSocket 业务事件清单逐项有测试或明确排除理由。

**English**

MVP 0.3 may be declared to meet the goal only when all of the following pass:
- Three-member durable append is tested through the real persistence path.
- No acknowledged durable event is lost after a single-node failure.
- A minority partition cannot acknowledge new durable writes.
- End-to-end core chat send/receive continues during a 30-minute PostgreSQL outage.
- Offline recipients can later retrieve acknowledged events.
- Authorization lease expiry, revocation propagation, and sensitive-operation rejection are tested.
- The Projector catches up automatically after PostgreSQL recovery, without logical duplicates.
- Realtime chat latency and resource use during replay meet predeclared SLOs.
- Capacity exhaustion produces bounded rejection and never silently drops acknowledged events.
- Every WebSocket business event is individually covered by a test or has an explicit exclusion rationale.

## 9. Non-goals / 非目标

**中文：** 本 ADR 不要求将全部历史 PostgreSQL 消息迁入 Journal，不要求 Journal 提供通用查询/SQL，也不保证 PostgreSQL 不可用时所有管理、搜索、统计和敏感操作均可用。

**English:** This ADR does not require migrating all historical PostgreSQL messages into the Journal, does not require general query/SQL capabilities in the Journal, and does not promise that all administration, search, analytics, or sensitive operations remain available while PostgreSQL is unavailable.
