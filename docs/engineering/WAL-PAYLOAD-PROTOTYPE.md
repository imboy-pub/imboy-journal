# Ra WAL Payload Prototype / Ra WAL 正文存储原型

- **Status / 状态:** Experimental; not enabled by the default Journal application / 实验性；默认 Journal Application 未启用
- **Module / 模块:** `imboy_journal_wal_machine`
- **Related / 关联:** ADR-0004

## 1. Purpose / 目的

**中文：** 本原型验证消息正文是否可以只存在 Ra 复制日志中，而复制状态机只保留元数据和 WAL 索引。它与当前默认 `imboy_journal_machine` 隔离，不会改变现有 Journal API 的生产行为。

**English:** This prototype validates keeping message payloads only in the replicated Ra log while the replicated state machine stores metadata and WAL indexes. It is isolated from the default `imboy_journal_machine` and does not change the production behaviour of the existing Journal API.

## 2. State layout / 状态布局

State machine stores:

- `event_id -> metadata` (partition, sequence, Ra index, payload byte count, SHA-256).
- `idempotency_key -> {event_id, event_hash}`.
- `event_id -> event_hash` for event-ID conflict detection.
- `partition -> sequence -> {event_id, Ra index}`.
- `consumer_id + partition -> checkpoint sequence`.
- Pending event count and pending payload bytes.

It does **not** store the payload binary in the `events` map. The original `{append, Event}` command remains in the Ra log until no required consumer references its Ra index and Ra advances its snapshot/release cursor.

状态机不在 `events` Map 中保存 payload binary。原始 `{append, Event}` 命令留在 Ra 日志中，直到所有必要消费者都不再引用对应 Ra index，并且 Ra 推进 Snapshot/release cursor。

## 3. Commands / 命令

### Append

`{append, Event}`

The command is committed to Ra. The state machine records metadata only and assigns a partition-local sequence. Retrying the same event with the same idempotency key and hash returns the original event ID. Conflicting reuse is rejected.

命令提交到 Ra；状态机只记录元数据并分配分片内序号。使用相同幂等键和相同事件 hash 重试，返回原 event ID；冲突复用会被拒绝。

### Read a bounded partition page

`{read_partition_page, Partition, FromSeq, Limit}`

The state machine resolves the Ra indexes for the requested page, then returns `'$ra_no_reply'` and a Ra `{log, Indexes, Fun}` effect. The effect reads the original append commands from retained WAL and replies with the full events. The page size is bounded by `max_read_page_size`.

状态机先解析目标分页对应的 Ra indexes，然后返回 `'$ra_no_reply'` 和 Ra `{log, Indexes, Fun}` effect。effect 从保留的 WAL 读取原始 append 命令，再向调用方返回完整事件。页大小受 `max_read_page_size` 限制。

This read is currently a Ra command, not a pure query, so it adds a small Ra log entry per page request. Measure this write amplification before production adoption.

当前分页读取是 Ra command，不是纯 query，因此每次分页请求都会额外产生一条 Ra 日志记录。生产采用前必须测量这部分写放大。

### Consumer checkpoint

`{checkpoint, ConsumerId, Partition, ThroughSeq}`

Only consumers listed in `required_consumers` may advance checkpoints. Checkpoints are monotonic and cannot exceed the partition's committed sequence. Payload metadata is reclaimed only through the minimum checkpoint of all required consumers. If any required consumer has not checkpointed a partition, the safe watermark remains at zero for that partition.

只有配置在 `required_consumers` 中的消费者可以推进 checkpoint。Checkpoint 单调递增，不能超过分片已提交序号。只有所有必要消费者 checkpoint 的最小值，才是可回收水位。任何必要消费者尚未推进该分片时，该分片的安全水位保持为零。

When payload metadata is reclaimed, the state machine emits a Ra `{release_cursor, Index, State}` effect. `live_indexes/1` returns all still-retained payload log indexes so Ra cannot truncate referenced entries prematurely.

回收 payload 元数据时，状态机发出 Ra `{release_cursor, Index, State}` effect。`live_indexes/1` 返回仍被保留的 payload 日志索引，防止 Ra 提前截断仍被引用的日志条目。

## 4. Capacity controls / 容量控制

| Config | Unit | Default | Meaning |
|---|---:|---:|---|
| `max_events` | events | 100,000 | Maximum pending, unprojected event count |
| `max_payload_bytes` | bytes/event | 1 MiB | Maximum payload size per event |
| `max_pending_payload_bytes` | bytes | 1 GiB | Maximum pending payload bytes |
| `max_read_page_size` | events/page | 1,000 | Maximum page size |

These are prototype defaults, not a production sizing recommendation. A real 30-minute capacity budget must be derived from measured peak event rate, payload-size distribution, outage duration, catch-up traffic, replica count, Ra framing/segment overhead, snapshot size, and free-disk safety margin.

以上是原型默认值，不是生产容量建议。30 分钟容量必须依据实测峰值消息速率、payload 大小分布、停机时长、恢复追平期间的新流量、副本数、Ra framing/segment 开销、Snapshot 大小和磁盘安全余量计算。

When either pending event count or pending payload bytes reaches its hard cap, append is rejected. No uncheckpointed payload log entry may be reclaimed to make room.

待处理事件数量或 payload 字节数达到硬上限时，拒绝新的 append。不得为了腾出空间而回收尚未被必要消费者 checkpoint 的 payload 日志。

## 5. Current test evidence / 当前测试证据

The integration test exercises a real single-member Ra System:

1. Append two payload events.
2. Read both payloads back through the Ra log effect.
3. Verify the state-machine metadata contains no payload binary.
4. Verify `live_indexes/1` contains the exact Ra indexes of the two events.
5. Commit the required consumer checkpoint.
6. Verify metadata and live indexes are removed only after checkpoint.
7. Restart the Ra System using the same data directory.
8. Verify the checkpoint query and deduplication state recover.

真实单节点 Ra System 集成测试执行：提交两条消息、通过 WAL effect 读回正文、验证状态机不含 payload、验证 live indexes、提交消费者 checkpoint、验证安全水位后元数据回收、使用原数据目录重启，并验证 checkpoint 和幂等状态恢复。

**Not yet tested / 尚未验证：**

- Physical WAL segment truncation after Ra snapshot.
- Snapshot installation and recovery on multiple Ra members.
- Leader failover while a WAL page read is pending.
- Consumer retry and duplicate response handling across leader change.
- PostgreSQL projection and checkpoint in the same PostgreSQL transaction.
- Real disk-full/backpressure behaviour and 30-minute PostgreSQL outage.
- Memory/disk/latency benchmarks at representative IMBoy load.

## 6. Production adoption gate / 生产采用门禁

Do not switch the default Journal machine or integrate Backend against this prototype until all of the following pass:

1. Snapshot contents are proven metadata-only.
2. Ra snapshot/release cursor is proven to truncate only entries below every required consumer's safe watermark.
3. Restart and leader-change tests prove no missing or duplicated committed events.
4. Multiple required consumers and multiple partitions are tested.
5. WAL disk budget and free-space backpressure are measured on persistent storage.
6. Backend C2C vertical slice and PostgreSQL projector are integrated.
7. The 30-minute PostgreSQL outage and catch-up drill passes.

以下门禁全部通过前，不得将默认 Journal machine 切换为该原型，也不得让 Backend 生产接入：证明 Snapshot 仅含元数据；证明 Ra 只回收所有必要消费者安全水位以下的日志；通过重启和 Leader 切换测试；覆盖多消费者、多分片；验证持久化磁盘容量和背压；完成 Backend C2C 与 PG Projector 集成；通过 PG 停机 30 分钟演练。

## 7. Latest snapshot and physical log-reclamation evidence / 最新 Snapshot 与物理日志回收证据

- CI run: [47274081649](https://github.com/imboy-pub/imboy-journal/actions/runs/47274081649), commit `aa1770bb0046ec2d1055b66d87bf801967fbccf8`.
- OTP 28 and OTP 29: compile PASS; EUnit 19 tests / 0 failures; xref PASS.
- The real Ra integration test now waits for the snapshot after the required consumer checkpoint and asserts `snapshot_index >= 5` and `num_segments = 0` before restarting the Ra system.
- After restart, the test verifies reclaimed event metadata is absent, live indexes are empty, the committed consumer checkpoint remains at sequence 2, and duplicate append remains deduplicated.
- This is evidence for a one-member Ra system on CI local disk. It is not yet proof of replicated snapshot installation/reclamation on three members or consumer retry during leader failover.
## 8. Explicit reclaimed-range semantics and remaining metadata growth / 已回收序号语义与剩余元数据增长

**中文：** 新增 `reclaimed_through` 分片水位。若消费者请求的 `FromSeq` 小于或等于该分片已回收水位，WAL page read 返回 `{error, {sequence_reclaimed, ThroughSeq}}`，不再把“数据已回收”伪装成正常空页。消费者必须从持久化 checkpoint 的下一序号继续读取。

**English:** Added a per-partition `reclaimed_through` watermark. If a consumer requests a `FromSeq` at or below the reclaimed watermark, a WAL page read returns `{error, {sequence_reclaimed, ThroughSeq}}` rather than disguising reclaimed data as a normal empty page. Consumers must resume from the next sequence after their durable checkpoint.

**剩余限制 / Remaining limitation:** `idempotency` and `event_ids` exact tombstone maps are intentionally retained after payload reclamation so late retries cannot silently create duplicate messages. They currently have no bounded expiry/compaction policy, so metadata memory still grows with lifetime accepted events. A producer retry-horizon contract and safe dedup-tombstone retention policy are required before production capacity claims.

The exact `idempotency` and `event_ids` tombstone maps are intentionally retained after payload reclamation so late retries cannot silently create duplicate messages. They currently have no bounded expiry/compaction policy, so metadata memory still grows with lifetime accepted events. A producer retry-horizon contract and safe dedup-tombstone retention policy are required before production capacity claims.
## 9. Public API opt-in and storage-format guard / 公共 API opt-in 与存储格式保护

- `storage_engine=wal` is now an opt-in Journal startup mode; the default remains `legacy`.
- Public API dispatches append, event read, bounded partition page read, consumer checkpoint, and checkpoint-position query to the WAL machine when WAL mode is selected.
- Startup writes `.imboy_journal_storage_engine` in the Journal data root. A later startup with a different engine is rejected. If a WAL engine is selected without a marker and the Ra data directory is non-empty, startup is rejected rather than risking interpretation of legacy Ra state as WAL state.
- All three cluster members must agree on the storage engine, required-consumer list, and pending-payload logical-byte budget before the seed bootstraps the cluster.
- The public API test verifies append/read/page/checkpoint, reclaimed-sequence reporting, restart recovery, duplicate idempotency, and refusal to switch the same data directory from WAL back to legacy.