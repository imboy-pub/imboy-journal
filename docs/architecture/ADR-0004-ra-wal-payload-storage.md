# ADR-0004：事件正文留在 Ra 日志 / Payloads remain in the Ra log

- 状态：已实现，局部故障验证通过；完整 MVP 0.3 验收未完成。
- 关联：ADR-0001、ADR-0002、ADR-0003；实际结果见 [验收矩阵](../testing/MVP-0.3-acceptance-matrix.md)。
- 依据：锁定的 Ra 3.3.0 `ra:consistent_aux/3`、`ra_aux:log_fetch/2`、`ra_machine:live_indexes/1`；实现见 `src/imboy_journal_machine.erl`。

## 中文

### 决策与读取路径

状态机格式 2 只保存事件 ID、内容指纹、Ra index、分片序号、Journal 消费序号、容量计数和必要消费者 checkpoint。完整 binary payload 保留在 Ra 的 WAL/segment 日志中。状态机的 `apply/3` 不执行文件、网络或 PostgreSQL I/O。

消费者先通过 `ra:consistent_aux/3` 获得多数派确认的 Leader 读取，再由辅助回调使用公开的 `ra_aux:log_fetch/2` 读取被选中的原始命令。索引选择与正文读取在同一个有界回调中完成，避免与压缩交错。每页同时受事件数量和正文总字节数限制；查询不会追加 Ra 命令。

最初提议使用 `{log, Indexes, Fun}` effect。Ra 3.3.0 实测中，经 `consistent_aux` 返回的该 effect 没有按预期执行 Leader 读取回调。因此采用上面的公开 API 组合；没有修改 Ra，也没有调用私有日志 API。读取可能占用 Ra 回调执行时间，所以仍需保持小批量；这不是无限吞吐或零磁盘延迟的承诺。

### 保留与恢复

`live_indexes/1` 报告所有仍被事件元数据引用的日志位置。Snapshot 包含元数据，不包含整份消息正文。只有全部必要消费者都确认过的连续 Journal 消费前缀，才允许显式 `compact/2` 分批释放；未配置必要消费者时拒绝压缩。

消费者 checkpoint 只能在其外部副作用已持久化后推进。Backend 必须将 PostgreSQL 业务写入、事件收据与数据库 checkpoint 放在同一事务中，提交后才确认 Journal checkpoint。实时投递和客户端送达 ACK 是另外的状态，不能代替 PG checkpoint。

压缩不删除幂等墓碑；墓碑到达 `max_dedup_entries` 后拒绝新的事件。当前没有后台自动压缩、墓碑自动过期或消费者删除操作。需要新增消费者时必须遵守已释放前缀的限制，不能假设能读取已回收历史。

旧原型格式不是已验证的升级来源。旧命令/快照必须明确拒绝，保留原文件；不得把不兼容数据当作空集群自动重新引导。生产迁移需要单独的导出、转换和一致性验收。

### 容量与磁盘边界

复制状态机硬限制事件数量、单条/总正文字节数、分片数、幂等条目和每次压缩数量。可选 `imboy_journal_disk_guard` 使用 OTP `os_mon` 在独立、限时的单个工作进程中测量专属 Ra 目录和可用空间；Leader 只读取新鲜测量并扣减本地预留。测量缺失、过期、超时、文件数量超限或容量不足均拒绝新的 append。

磁盘保护是保守水位控制，**不是文件系统硬配额**。测量间隔中的外部写入、Ra 开销、未完成的 WAL 写入和 Leader 切换可能产生偏差；部署需要独占目录、足够余量和实际文件系统配额。达上限时拒绝新写入，不删除必要消费者仍需的数据。

容量需按峰值消息速率 × 每条消息产生的事件数 × 停库窗口计算，并加入已存在积压、恢复期间新流量、正文大小、元数据、Ra 文件和三副本成本。`max_events=100000` 本身不证明 30 分钟可用性：即使每条消息仅产生创建和送达两个事件、且初始日志为空，也只相当于约 27.8 条消息/秒的 30 分钟数量预算；多设备 ACK 会进一步降低这个数。

### 验证范围

真实 Ra 测试验证：正文不驻留于状态机/Snapshot、有界页读取且不增加日志位置、Snapshot 后重启读取、慢消费者禁止回收、确认后压缩与再次重启、重复重试、结果未知的超时、三节点故障及全 VM 重启恢复。磁盘测试验证真实临时目录采样和 Leader 拒绝写入，不通过填满宿主机磁盘制造故障。

这些测试不替代硬断电、实际 ENOSPC、文件截断/损坏、Snapshot 安装中断、生产负载和三个独立故障域的验收。完整结果及 NOT_RUN 项以验收矩阵为准。

## English

### Decision and read path

State-machine format 2 retains only event IDs, content fingerprints, Ra indexes, partition sequences, Journal consumer sequences, capacity counters, and required-consumer checkpoints. Complete binary payloads remain in the Ra WAL/segment log. The replicated `apply/3` callback performs no filesystem, network, or PostgreSQL I/O.

Consumers obtain a quorum-confirmed Leader read through `ra:consistent_aux/3`; the auxiliary callback uses the public `ra_aux:log_fetch/2` API to read selected original commands. Index selection and payload retrieval happen in one bounded callback, preventing compaction from interleaving. Both event count and total payload bytes bound each page. Queries do not append Ra commands.

The original proposal used a `{log, Indexes, Fun}` effect. In the Ra 3.3.0 experiment, that effect returned through `consistent_aux` did not execute the expected Leader-read callback. The implementation therefore uses the public API combination above, without modifying Ra or calling private log APIs. Reads still occupy callback execution time and require small batches; this is not a promise of unlimited throughput or zero disk latency.

### Retention and recovery

`live_indexes/1` identifies every log entry still referenced by retained event metadata. Snapshots contain metadata rather than complete message bodies. Explicit `compact/2` releases a bounded, contiguous consumer prefix only after every required consumer has acknowledged it. Compaction is rejected if no required consumer is configured.

A consumer advances its checkpoint only after its external side effects are durable. Backend must commit PostgreSQL business writes, event receipts, and its database checkpoint in one transaction before acknowledging the Journal checkpoint. Realtime delivery and client delivery ACKs are separate states and cannot replace the PG checkpoint.

Compaction preserves deduplication tombstones; reaching `max_dedup_entries` rejects new events. There is no background automatic compaction, automatic tombstone expiry, or consumer deletion. A new consumer must respect the released prefix and cannot assume reclaimed history remains readable.

The old prototype is not a verified upgrade source. Old commands/snapshots must be explicitly rejected while preserving their files; incompatible data must never be treated as an empty cluster for automatic bootstrap. Production migration requires a separate export, conversion, and consistency acceptance process.

### Capacity and disk boundaries

The replicated machine enforces event-count, per-event/total payload-byte, partition, deduplication, and compaction-batch limits. Optional `imboy_journal_disk_guard` uses OTP `os_mon` and one deadline-bounded worker to measure the dedicated Ra directory and available space. Leader admission reads a fresh measurement and deducts local reservations. Missing, stale, timed-out, file-count-exceeded, or insufficient-space measurements reject new appends.

This is a conservative disk watermark, **not a filesystem hard quota**. External writes between measurements, Ra overhead, unfinished WAL writes, and Leader changes may produce discrepancies. Deployments need exclusive directories, headroom, and real filesystem quotas. Reaching a limit rejects new writes; it never deletes data still required by consumers.

Size capacity as peak message rate × events per message × outage duration, plus existing backlog, new traffic during recovery, payloads, metadata, Ra files, and three replicas. `max_events=100000` alone does not establish 30-minute availability: even with only one create and one delivery event per message and an empty initial log, it gives roughly 27.8 messages/second for 30 minutes. Additional device ACKs reduce that budget.

### Validation scope

Real Ra tests cover payload-free machine/snapshot state, bounded reads without log growth, snapshot/restart reads, slow-consumer retention, checkpoint-gated compaction followed by restart, duplicate retry, unknown timeout outcome, three-node faults, and recovery after stopping every VM. Disk tests use a real temporary directory and verify Leader-side rejection without filling the host disk.

They do not substitute for hard power loss, actual ENOSPC, truncated/corrupt files, interrupted snapshot installation, production load, or three independent failure domains. The acceptance matrix is authoritative for results and NOT_RUN items.
