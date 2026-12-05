# Journal WAL-only 存储架构 / Journal WAL-only Storage

**状态 / Status：** 唯一生产存储架构已确定；物理回收、集群故障与端到端生产验收仍待完成。

**Decision:** Journal uses one WAL-only production machine. The former Legacy/WAL runtime selector is removed.

## 1. 架构 / Architecture

Ra WAL 是事件正文的权威持久化来源；复制状态机只保存有界元数据、幂等墓碑、分区索引、Owner/Lease、Checkpoint 和 Ra log indexes。读取通过 Ra `{log, Indexes, Fun}` effect 获取原始 append 命令并返回正文。

The Ra WAL is the authoritative durable source for event payloads. The replicated state machine stores bounded metadata, idempotency tombstones, partition indexes, Owner/Lease state, checkpoints, and Ra log indexes. Payload reads use Ra log effects to fetch the original append commands.

## 2. 容量与准入 / Capacity and admission

| Config | Unit | Default | Meaning |
|---|---:|---:|---|
| `max_events` | events | 100,000 | Maximum uncheckpointed event count |
| `max_payload_bytes` | bytes/event | 1 MiB | Maximum event payload |
| `max_pending_payload_bytes` | bytes | 1 GiB | Maximum uncheckpointed payload bytes |
| `max_read_page_size` | events/page | 1,000 | Maximum page size |
| `max_dedup_entries` | entries | 1,000,000 | Maximum retained idempotency tombstones |
| `max_partitions` | partitions | 100,000 | Maximum partition count |
| `required_consumers` | consumer IDs | `pg_projector` | Consumers required before reclamation |

这些是安全硬上限，不是生产容量建议。容量规划必须依据峰值事件速率、payload 大小分布、停机时长、恢复追平流量、副本数、Ra framing/segment 开销、Snapshot 大小和磁盘余量。达到硬上限时拒绝新 append，不得回收未 checkpoint 的正文。

These are hard safety limits, not production sizing recommendations. Capacity planning must use measured peak event rate, payload-size distribution, outage duration, catch-up traffic, replica count, Ra framing/segment overhead, snapshot size, and disk headroom. Reject new appends at a hard cap; never reclaim uncheckpointed payloads.

## 3. Checkpoint 与回收 / Checkpoints and reclamation

每个必要消费者按 partition 保存单调 checkpoint。只有所有必要消费者都推进后，才允许回收对应分区正文并推进 Ra release cursor。幂等墓碑在正文回收后继续保留，防止迟到重试生成重复事件。

Each required consumer has a monotonic checkpoint per partition. Reclaim partition payloads and advance the Ra release cursor only after every required consumer has advanced. Idempotency tombstones remain after payload reclamation to prevent late retries from creating duplicate events.

当前没有自动 tombstone 过期策略。达到 `max_dedup_entries` 后拒绝新写入是有意的 fail-closed 行为；在设计并验证安全 retry horizon 和墓碑压缩协议之前，不得擅自删除墓碑。

There is currently no automatic tombstone expiry. Rejecting new writes at `max_dedup_entries` is intentional fail-closed behavior. Do not delete tombstones until a safe retry horizon and compaction protocol have been designed and validated.

## 4. 数据格式 / Data format

新数据目录固定写入 `.imboy_journal_storage_format=wal-v1`。旧的 Legacy 标记目录拒绝启动；未标记但非空的 Ra 目录也拒绝启动。当前不提供自动在线格式迁移或 Legacy 数据导入。

New directories receive the fixed `.imboy_journal_storage_format=wal-v1` marker. Legacy-marked stores and unmarked non-empty Ra directories are rejected. No online format migration or Legacy data import is provided.

## 5. 当前验证边界 / Current verification boundary

已存在的测试覆盖单节点 WAL append/read、元数据不含 payload、分区 checkpoint、幂等重试和重启恢复。仍需 exact-head 验证：

- OTP 28/29 编译、EUnit、xref。
- 三节点 Snapshot 安装与恢复。
- Leader 切换期间 WAL page read 的完整性和重试。
- 多消费者、多分区物理 segment 回收。
- 磁盘满和真实持久化卷背压。
- Backend Projector 事务及 checkpoint 接入。
- PostgreSQL 停机 30 分钟与恢复追平。

已有单节点或同宿主机 CI 证据不能证明三个独立故障域、主机断电持久性或真实 ENOSPC。

## 6. Backend 接口迁移 / Backend API migration

旧全局 `read_page`、`register_consumer`、`ack_consumer`、`compact` API 被分区模型替代。Projector 使用 `list_partitions` 发现分区，使用 `read_partition_page` 分页读取，PostgreSQL 业务投影和事件收据事务提交后调用 `checkpoint`。客户端 ACK 与 Projector checkpoint 不得混淆。
