# ADR-0004：Journal 采用 WAL-only 存储架构 / Adopt WAL-only Storage for Journal

- **状态 / Status：** 已采纳；生产验收仍进行中 / Accepted; production acceptance in progress
- **日期 / Date：** 2026-12-06
- **关联 / Related：** ADR-0001, ADR-0002, ADR-0003

## 1. 决策 / Decision

IMBoy Journal 只保留一个生产存储架构：Ra WAL 保存事件正文，Ra 状态机只保存元数据、索引、幂等墓碑、分区序号、Owner/Lease 和消费者 checkpoint。

IMBoy Journal has one production storage architecture: Ra WAL stores event payloads; the replicated state machine stores metadata, indexes, idempotency tombstones, partition sequences, Owner/Lease state, and consumer checkpoints.

## 2. 原因 / Rationale

- 两套相近状态机增加 API 分支、测试矩阵、恢复路径和发布风险。
- WAL 是 MVP 0.3 需要验证的目标：PG 故障期间持续接受消息，恢复后由独立消费者追平。
- 现有 WAL 状态机已经包含 Owner/Lease、分区 checkpoint、WAL log effect 读取和 release-cursor 机制。
- 资源有限，维护单一架构比长期维护两个存储实现更可持续。

Two similar state machines multiply API branches, test combinations, recovery paths, and release risk. WAL is the target architecture needed for MVP 0.3. With limited engineering capacity, one implementation is more sustainable.

## 3. 数据与格式安全 / Data and format safety

- 新数据目录固定写入 `.imboy_journal_storage_format=wal-v1`。
- 旧 `.imboy_journal_storage_engine=wal` 标记可在验证后升级为固定格式标记。
- 没有标记但 Ra 数据目录非空的目录拒绝启动。
- 不允许 WAL 状态机读取 不兼容的 Snapshot 或以空状态覆盖历史数据。
- 本决策不自动迁移历史数据；需要保留的历史数据必须通过独立离线迁移工具处理。

New directories receive a fixed WAL format marker. Previous WAL-marked directories may be adopted after validation. Incompatible and unmarked non-empty stores are rejected. WAL must never reinterpret an incompatible snapshot or overwrite historical data with an empty state. Historical data migration is a separate offline process and is not implicit in this decision.

## 4. 运行合同 / Runtime contract

- WAL 是唯一生产状态机。
- 必要消费者在配置中固定声明；没有必要消费者或 checkpoint 不得回收正文。
- 每个消费者按分区推进单调 checkpoint。
- 读取通过 Ra log effect 从保留 WAL 获取正文。
- 事件数、pending payload bytes、dedup tombstones、分区数和磁盘空间必须有硬边界。
- 达到硬容量上限时拒绝新 durable append，不得回收未确认正文。
- Owner、Lease 和 C2C Cutover 与消息事件共用 Ra 复制状态。

状态机 v29 激活后，新接受的 C2C 消息正文从 Ra 接纳时起保留至少 60 分钟。正文到期且所有必要消费者的 checkpoint 均已越过该消息后，才可回收。空闲分区也参与到期扫描。保留期间正文继续计入容量预算。已被旧版回收的正文无法恢复，v29 激活前的消息沿用原回收规则。

Once machine v29 is active, newly accepted C2C payloads are retained for at least 60 minutes from Ra admission. Reclamation requires both expiry and progress past the message by all required consumers. The expiry sweep includes idle partitions. Retained payloads continue to count against capacity. Payloads already reclaimed by older versions cannot be restored, and messages admitted before v29 keep their previous reclamation rules.

C2C 离线补拉按租户和收件人发现正文引用。索引只记录 v29 下通过有租约的所有权写入，每条在库正文最多一条索引。分页按 Ra 日志位置排序并校验当前会话租约，单页最多 64 条。正文回收时同时移除引用，快照保留仍可重放的引用。

C2C replay discovers payload references by tenant and recipient. Only v29 appends guarded by ownership and a lease enter the index. It holds at most one reference per retained event, pages by Ra log position, checks the current session lease, and returns at most 64 references. Reclamation removes the reference with the body. Snapshots preserve the references still available for replay.

C2C 回执以租户、收件人、设备和原 WAL 事件 ID 唯一标识。Ra 在同一命令中验证当前会话和原事件归属，再写入独立回执。同一设备重试返回原回执；其他设备仍可补拉。同一设备的补拉引用标明是否已确认。回执正文可在消费者追平后回收，去重记录继续保留并占用既有容量预算。

C2C receipts identify a tenant, recipient, device, and exact source WAL event. One Ra command checks the current session and source ownership before appending a receipt. A retry on the same device returns the original receipt, and other devices remain eligible for replay. Replay references indicate confirmation for the requesting device. Consumer progress allows receipt payload reclamation while deduplication records remain within the existing capacity budget.

## 5. 不变量 / Invariants

1. 一条逻辑消息只有一个 Journal durable append。
2. 只有完全相同的幂等重试才能恢复原收据。
3. 只有所有必要消费者都越过某分区序号，才允许回收该分区正文。
4. Snapshot 不得丢失 live WAL indexes 指向的正文。
5. 无多数派、磁盘准入失败或成员未就绪时不得确认 durable append。
6. PG 不可用不得使已授权的 Journal durable append 依赖 PG。
7. 客户端 ACK、实时投递成功与 PG Projector checkpoint 是不同的状态。

## 6. 验收门禁 / Acceptance gates

WAL-only 合并不代表生产验收完成。仍须验证：

- OTP 28/29 exact-head CI。
- 三成员 Snapshot 安装、Follower 恢复和 Leader 切换。
- WAL Read 在 Leader 变更期间的关联、重试和完整性。
- 多消费者、多分区 checkpoint 与物理 segment 回收。
- Dedup tombstone 容量上限和后续安全治理。
- 磁盘满、磁盘水位、预留空间和背压。
- Backend PostgreSQL 投影与事件收据事务。
- PostgreSQL 停机 30 分钟及恢复追平演练。
- Flutter 离线补拉和 ACK 端到端验证。

## 7. 影响 / Consequences

Backend Projector 按分区读取并推进 checkpoint。接入与故障恢复需在 Backend 集成环境单独验证。

The Backend Projector reads and checkpoints each partition independently. Verify integration and recovery in the Backend environment.
