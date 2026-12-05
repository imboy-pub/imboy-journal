# ADR-0004：Journal 采用 WAL-only 存储架构 / Adopt WAL-only Storage for Journal

- **状态 / Status：** 已采纳；生产验收仍进行中 / Accepted; production acceptance in progress
- **日期 / Date：** 2026-12-06
- **替代决策 / Supersedes：** Legacy/WAL 双引擎选择及 WAL opt-in 过渡方案
- **关联 / Related：** ADR-0001, ADR-0002, ADR-0003

## 1. 决策 / Decision

IMBoy Journal 只保留一个生产存储架构：Ra WAL 保存事件正文，Ra 状态机只保存元数据、索引、幂等墓碑、分区序号、Owner/Lease 和消费者 checkpoint。删除 Legacy/WAL 双引擎选择，不提供运行时 engine selector，不再增加只服务于 Legacy 的业务功能。

IMBoy Journal has one production storage architecture: Ra WAL stores event payloads; the replicated state machine stores metadata, indexes, idempotency tombstones, partition sequences, Owner/Lease state, and consumer checkpoints. The Legacy/WAL selector is removed. There is no runtime engine selector and no new Legacy-only functionality.

## 2. 原因 / Rationale

- 两套相近状态机增加 API 分支、测试矩阵、恢复路径和发布风险。
- WAL 是 MVP 0.3 需要验证的目标：PG 故障期间持续接受消息，恢复后由独立消费者追平。
- 现有 WAL 状态机已经包含 Owner/Lease、分区 checkpoint、WAL log effect 读取和 release-cursor 机制。
- 资源有限，维护单一架构比长期维护两个存储实现更可持续。

Two similar state machines multiply API branches, test combinations, recovery paths, and release risk. WAL is the target architecture needed for MVP 0.3. With limited engineering capacity, one implementation is more sustainable.

## 3. 数据与格式安全 / Data and format safety

- 新数据目录固定写入 `.imboy_journal_storage_format=wal-v1`。
- 旧 `.imboy_journal_storage_engine=wal` 标记可在验证后升级为固定格式标记。
- 标记为 `legacy` 的目录拒绝启动。
- 没有标记但 Ra 数据目录非空的目录拒绝启动。
- 不允许 WAL 状态机读取 Legacy Snapshot 或以空状态覆盖历史数据。
- 本决策不自动迁移历史数据；需要保留的历史数据必须通过独立离线迁移工具处理。

New directories receive a fixed WAL format marker. Previous WAL-marked directories may be adopted after validation. Legacy-marked and unmarked non-empty stores are rejected. WAL must never reinterpret a Legacy snapshot or overwrite historical data with an empty state. Historical data migration is a separate offline process and is not implicit in this decision.

## 4. 运行合同 / Runtime contract

- WAL 是唯一生产状态机。
- 必要消费者在配置中固定声明；没有必要消费者或 checkpoint 不得回收正文。
- 每个消费者按分区推进单调 checkpoint。
- 读取通过 Ra log effect 从保留 WAL 获取正文。
- 事件数、pending payload bytes、dedup tombstones、分区数和磁盘空间必须有硬边界。
- 达到硬容量上限时拒绝新 durable append，不得回收未确认正文。
- Owner、Lease 和 C2C Cutover 与消息事件共用 Ra 复制状态。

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

旧的全局 `read_page`、`register_consumer`、`ack_consumer` 和 `compact` API 被分区 checkpoint 模型替代。Backend Projector 必须迁移到 `list_partitions`、`read_partition_page` 和 `checkpoint`。本次 Journal PR 不应被视为 Backend 迁移已经完成。

WAL-only simplifies the Journal runtime but requires Backend Projector migration from the old global cursor/compaction APIs to partition reads and checkpoints. This Journal change does not itself complete the Backend migration.
