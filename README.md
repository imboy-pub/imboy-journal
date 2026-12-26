## Journal storage architecture

IMBoy Journal uses a single WAL-only storage machine. Event payloads are persisted in the replicated Ra WAL; the state machine stores metadata, partition indexes, idempotency tombstones, ownership/lease state, and per-consumer partition checkpoints.

New data directories are format-marked as `wal-v1`. Incompatible or unmarked non-empty Ra data directories are rejected. Historical data migration is not implicit.

See [WAL-only API contract](docs/api/API.md), [ADR-0004](docs/architecture/ADR-0004-ra-wal-payload-storage.md), and [MVP 0.3 progress](docs/engineering/MVP-0.3-PROGRESS.md).

# IMBoy Journal

**中文：** IMBoy Journal 是独立的 Erlang/OTP 应用，为 IMBoy 提供可靠事件接收、复制日志、顺序消费、回放与恢复。它既可嵌入 IMBoy Backend，也可独立运行成 Journal 集群。

**English:** IMBoy Journal is an independent Erlang/OTP application that provides durable event acceptance, replicated journaling, ordered consumption, replay, and recovery for IMBoy. It can be embedded in IMBoy Backend or run as a dedicated Journal cluster.

## 项目状态 / Project status

**中文：** 当前已实现基于 RabbitMQ Ra 3.3.0 的 Journal 库，完整 MVP 0.3 尚未验收。实现包括单成员/三成员生命周期、提交确认与冲突检测、有界分区分页读取、必要消费者 checkpoint、Snapshot、按必要消费者 checkpoint 回收及可选磁盘水位准入。正文保存在 Ra WAL/segment 中，复制状态机仅保留必要元数据。

2026-12-04 的云电脑验证快照通过 OTP 28.0 EUnit **34/34** 和 xref。真实 Ra 测试覆盖 Leader/Follower VM 退出、失去多数派后拒绝成功、全部三 VM 重启后在 seed 缺席时恢复、Snapshot/回收后的读取，以及缺失身份时在启动 Ra 前拒绝恢复。测试数据位于 `/tmp` 的 tmpfs；这些结果不证明主机断电后的物理磁盘持久性，也不证明三个独立故障域。该快照中的 OTP 29 CI 和 PostgreSQL 停机 30 分钟端到端演练记录为 **NOT_RUN**。

Backend 正在集成普通 C2C `text/e2ee` 创建与送达事件、权限租约和 PostgreSQL 原子投影。该接入范围不代表全部 WebSocket 业务迁移已经完成。实测范围、待完成门禁和证据见 [实施进度](./docs/engineering/MVP-0.3-PROGRESS.md) 与 [验收矩阵](./docs/testing/MVP-0.3-acceptance-matrix.md)。

**English:** The Journal library is implemented on RabbitMQ Ra 3.3.0; the complete MVP 0.3 acceptance is still pending. It includes single-member/three-member lifecycle, commit acknowledgement and conflict detection, bounded partition reads, required-consumer checkpoints, snapshots, explicit consumer-gated reclamation, and optional disk-watermark admission. Payloads remain in Ra WAL/segment files; the replicated machine retains only necessary metadata.

The 2026-12-04 cloud test snapshot recorded OTP 28.0 EUnit **34/34** and xref as passing. Real Ra tests cover leader/follower VM exits, no successful acceptance after quorum loss, recovery after all three VMs restart with the seed absent, reads after snapshots/reclamation, and missing-identity refusal before Ra starts. Test data resides on `/tmp` tmpfs; these results do not prove physical-disk durability across host power loss or three independent failure domains. The snapshot recorded OTP 29 CI and the 30-minute PostgreSQL outage end-to-end drill as **NOT_RUN**.

Backend integration is in progress for ordinary C2C `text/e2ee` creation and delivery events, authorization leases, and atomic PostgreSQL projection. This scope does not imply migration of all WebSocket business events. See [implementation progress](./docs/engineering/MVP-0.3-PROGRESS.md) and the [acceptance matrix](./docs/testing/MVP-0.3-acceptance-matrix.md) for measured scope, outstanding gates, and evidence.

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

目标架构要求所有 WebSocket **业务事件**通过统一 Journal 入口；当前 Backend 接入范围见上文。事件按明确策略区分：

- **durable：** 消息创建/编辑/撤回、反应、必要回执及改变业务状态的会话/群组事件；必须满足 Ra 可靠提交合同后才能确认。
- **ephemeral/coalescible：** typing、在线状态变化和临时信令可合并或设置 TTL，但必须明确标记为非持久化语义，不得冒充 durable ACK。
- **protocol control：** ping/pong 等传输控制帧不进入 Journal。

事件持久化等级由服务端 allowlist/schema policy 决定，客户端不能自行降低等级。内部去重、分片序号和 checkpoint 索引必须有界，不得扩展成通用数据库能力。

### English

The Journal handles durable event acceptance, ordering within partitions, idempotency, Ra replicated persistence, consumer progress, replay, snapshots, and log lifecycle. It stores accepted event facts and the minimal internal indexes required for recovery.

The Journal does not implement general SQL, arbitrary business queries, relational joins, reporting, CRUD for users/friends/groups/authorization, general search, or caching. Image, video, and attachment binaries remain in Garage/S3. Business rules and authorization remain in IMBoy Backend.

PostgreSQL remains the relational business-data and query-projection store. Backend owns business rules, the Journal records accepted events, and Projectors idempotently materialize events into PostgreSQL.

The target architecture requires all WebSocket **business events** to pass through unified Journal ingress; the current Backend integration scope is described above. Events are classified by explicit policy:

- **durable:** message creation/edit/recall, reactions, required receipts, and conversation/group events that change business state; acknowledgement requires the Ra durability contract.
- **ephemeral/coalescible:** typing, presence changes, and transient signaling may be coalesced or TTL-bound, but must have explicit non-durable semantics and must never be represented as a durable ACK.
- **protocol control:** transport control frames such as ping/pong do not enter the Journal.

Durability classes are selected by a server-side allowlist/schema policy; clients cannot downgrade them. Internal deduplication, partition-sequence, and checkpoint indexes must be bounded and must not grow into general database capabilities.

## 开发 / Development

**中文：** 使用 Erlang/OTP 28+ 和 Rebar3，按顺序执行以下命令。公共接口、精确配置默认值、超时和回收语义见 [API](./docs/api/API.md)，存储决策见 [ADR-0004](./docs/architecture/ADR-0004-ra-wal-payload-storage.md)。普通依赖解析使用 `rebar.config` 和 `rebar.lock`；云电脑此次使用经 Hex SHA256 校验的官方源码 checkout，具体限制见验收矩阵。

```sh
rebar3 compile
rebar3 eunit
rebar3 xref
```

三成员首次创建必须显式启用 `cluster_allow_bootstrap`，正常恢复保持关闭；每成员使用独立持久化目录。旧原型磁盘格式明确拒绝，不自动迁移或重置。磁盘水位默认关闭，启用时必须指定目录预算和可用空间余量；它不能代替文件系统配额。启用日志回收前，调用方必须证明所有必要消费者、客户端重试和离线补拉均不再依赖被回收正文。

**English:** Use Erlang/OTP 28+ and Rebar3, then run the commands above in sequence. See the [API reference](./docs/api/API.md) for public interfaces, exact configuration defaults, timeout behavior, and reclamation semantics, and [ADR-0004](./docs/architecture/ADR-0004-ra-wal-payload-storage.md) for the storage decision. Normal dependency resolution uses `rebar.config` and `rebar.lock`; this cloud run used official source checkouts verified against Hex SHA256 values, with limitations recorded in the acceptance matrix.

Initial three-member creation explicitly requires `cluster_allow_bootstrap`; keep it disabled for normal recovery. Each member needs its own persistent directory. Old prototype disk formats are explicitly refused, without automatic migration or reset. Disk-watermark admission defaults off and requires explicit directory and free-space budgets when enabled; it does not replace a filesystem quota. Before enabling reclamation, callers must establish that all required consumers, client retries, and offline backfill no longer depend on reclaimed payloads.

## 许可证 / License

MPL-2.0. See [LICENSE](./LICENSE).

MPL-2.0。详见 [LICENSE](./LICENSE)。

### 群加密开关 / Group encryption switch

状态机 v61 支持 `enable_group_encryption/5`。先升级投影器和写入端，再启用。
群主按租户、群、切换代次单向开启，重试返回原控制事件。提交后拒收明文与明文编辑。
C2G schema 3 仅传输不透明密文，协议校验与密钥分发由客户端和业务层负责。
已有开启记录的集群不可降级至旧版本。

Machine v61 adds `enable_group_encryption/5`. Upgrade projectors and writers before enabling.
The owner enables encryption once per tenant, group and cutover epoch. Retries return the same
control event. Plain messages and plaintext edits are refused after commit. C2G schema 3 carries
opaque ciphertext. Protocol validation and key distribution belong to the application and clients.
Do not downgrade a cluster after enabling encryption.

### 投影命令的签名截止时间 / Signed projection command deadline

仅在新建 v63 隔离库中，将所有成员和中继的 `imboy_journal.projection_deadline` 同时设为 `true`。该设置随 Ra 成员配置持久化，重启时不允许切换。启用后，激活、提交和恢复使用 `imboy_projection_v2`，签名覆盖主库租约截止时间（向下取整到 Unix 毫秒）。安装与冻结保留 v1。未启用的旧库保持原协议，不能原地当作新库。Ra 3.3.0 的日志创建时间必须早于截止时间。此检查依赖时钟可比性，只能拒绝在日志创建时已经过期的命令，无法证明排队后应用时仍然有效。正式所有权验收仍为 HOLD。

Set `imboy_journal.projection_deadline` to `true` on every member and relay of a fresh isolated v63 store. Ra persists this setting in member configuration and refuses a change on restart. Activation, commit and recovery use `imboy_projection_v2` with the primary lease deadline signed in Unix milliseconds rounded down. Installation and freezing retain v1. Existing stores without this setting retain their original protocol and require separate migration. The Ra 3.3.0 command creation timestamp must precede the deadline. This check assumes comparable clocks and covers expiry at command creation only. It cannot prove lease validity after queueing at application time. Formal ownership acceptance remains on HOLD.
