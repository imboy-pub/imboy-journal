# IMBoy Journal

**中文：** IMBoy Journal 是独立的 Erlang/OTP 应用，为 IMBoy 提供可靠事件接收、复制日志、顺序消费、回放与恢复。它既可嵌入 IMBoy Backend，也可独立运行成 Journal 集群。

**English:** IMBoy Journal is an independent Erlang/OTP application that provides durable event acceptance, replicated journaling, ordered consumption, replay, and recovery for IMBoy. It can be embedded in IMBoy Backend or run as a dedicated Journal cluster.

## 项目状态 / Project status

**中文：** 本仓库处于 MVP 开发阶段。生产共识引擎确定为 RabbitMQ Ra。目标能力包括：

- 单节点和三成员部署模式。
- 可靠追加及明确的提交确认。
- 幂等事件接收。
- 分片内顺序。
- 消费者 offset 与回放。
- Snapshot 和重启恢复。
- 有界存储与背压。

PostgreSQL 投影和 IMBoy 全量 WebSocket 事件迁移属于后续集成里程碑；本仓库初始化不代表这些能力已经完成。

**English:** This repository is in MVP development. RabbitMQ Ra is the selected production consensus engine. Target capabilities include:

- Single-node and three-member deployment modes.
- Durable append with explicit commit acknowledgement.
- Idempotent event acceptance.
- Ordering within a partition.
- Consumer offsets and replay.
- Snapshots and restart recovery.
- Bounded storage and backpressure.

PostgreSQL projection and migration of all IMBoy WebSocket business events are later integration milestones; repository initialization does not mean those capabilities are already implemented.

## 设计约束 / Design constraints

- **中文：** Erlang/OTP 28+。  
  **English:** Erlang/OTP 28+.
- **中文：** 不依赖 Redis，也不要求部署 RabbitMQ Server。  
  **English:** No Redis dependency and no mandatory RabbitMQ Server.
- **中文：** 本仓库采用 MPL-2.0；第三方依赖保留各自许可证和版权声明。  
  **English:** This repository uses MPL-2.0; third-party dependencies retain their own licenses and notices.
- **中文：** 未满足 Ra 提交与磁盘持久化合同前，绝不确认事件已可靠保存。  
  **English:** Never acknowledge an event as durable before the Ra commit and disk durability contract is satisfied.
- **中文：** 单节点不防主机或磁盘永久损坏。三节点容错要求三个独立故障域。  
  **English:** Single-node mode does not protect against permanent host or disk loss. Three-member fault tolerance requires three independent failure domains.
- **中文：** 详细规则见 [AGENTS.md](./AGENTS.md) 和 [ADR-0001](./docs/architecture/ADR-0001-journal-mvp.md)。  
  **English:** See [AGENTS.md](./AGENTS.md) and [ADR-0001](./docs/architecture/ADR-0001-journal-mvp.md) for detailed rules.


## 职责边界：事件日志，不是第二个 PostgreSQL / Responsibility boundary: an event log, not a second PostgreSQL

### 中文

Journal 负责可靠接受事件、分片内顺序、幂等、Ra 复制持久化、消费者进度、回放、Snapshot 和日志生命周期。它保存已接受的事件事实及恢复所需的最小内部索引。

Journal 不实现通用 SQL、任意业务查询、关系连接、报表、用户/好友/群组/权限 CRUD、通用搜索或缓存。图片、视频和附件二进制继续存放在 Garage/S3。业务规则与授权由 IMBoy Backend 负责。

PostgreSQL 继续作为关系型业务数据和查询投影存储。Backend 决定业务规则，Journal 保存已接受事件，Projector 将事件幂等地投影到 PostgreSQL。

所有 WebSocket **业务事件**通过统一 Journal 入口，但按明确策略区分：
- **durable：** 消息创建/编辑/撤回、反应、必要回执及改变业务状态的会话/群组事件；必须满足 Ra 可靠提交合同后才能确认。
- **ephemeral/coalescible：** typing、在线状态变化和临时信令可合并或设置 TTL，但必须明确标记为非持久化语义，不得冒充 durable ACK。
- **protocol control：** ping/pong 等传输控制帧不进入 Journal。

事件持久化等级由服务端 allowlist/schema policy 决定，客户端不能自行降低等级。内部去重、分片序号和 checkpoint 索引必须有界，不得扩展成通用数据库能力。

### English

The Journal handles durable event acceptance, ordering within partitions, idempotency, Ra replicated persistence, consumer progress, replay, snapshots, and log lifecycle. It stores accepted event facts and the minimal internal indexes required for recovery.

The Journal does not implement general SQL, arbitrary business queries, relational joins, reporting, CRUD for users/friends/groups/authorization, general search, or caching. Image, video, and attachment binaries remain in Garage/S3. Business rules and authorization remain in IMBoy Backend.

PostgreSQL remains the relational business-data and query-projection store. Backend owns business rules, the Journal records accepted events, and Projectors idempotently materialize events into PostgreSQL.

All WebSocket **business events** pass through the unified Journal ingress, but are classified by explicit policy:
- **durable:** message creation/edit/recall, reactions, required receipts, and conversation/group events that change business state; acknowledgement requires the Ra durability contract.
- **ephemeral/coalescible:** typing, presence changes, and transient signaling may be coalesced or TTL-bound, but must have explicit non-durable semantics and must never be represented as a durable ACK.
- **protocol control:** transport control frames such as ping/pong do not enter the Journal.

Durability classes are selected by a server-side allowlist/schema policy; clients cannot downgrade them. Internal deduplication, partition-sequence, and checkpoint indexes must be bounded and must not grow into general database capabilities.

## 开发 / Development

**中文：** 开发命令、测试矩阵、接口说明和运维流程将在对应功能实现时同步补充。不得将尚未执行的测试描述为通过。

**English:** Build commands, test matrices, API references, and operational procedures will be added alongside their implementation. Tests that have not been run must never be reported as passing.

## 许可证 / License

MPL-2.0. See [LICENSE](./LICENSE).

MPL-2.0。详见 [LICENSE](./LICENSE)。
