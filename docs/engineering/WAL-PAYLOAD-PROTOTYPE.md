# Ra WAL 正文存储原型 / Ra WAL payload prototype

## 中文

### 存储和恢复

`storage_engine=wal` 显式选择实验性的 `imboy_journal_wal_machine`。默认的 `storage_engine=legacy` 使用格式 2 的 `imboy_journal_machine`，也将正文保存在 Ra 日志里。两种引擎的数据格式、读协议和 checkpoint 合同不同。首次启用 WAL 时使用独立的 Ra 集群和空数据目录，此后的成员恢复使用原目录和引擎。集群所有成员须采用相同的引擎和保留配置。引擎标记位于数据根目录的 `.imboy_journal_storage_engine`。启动时，标记不匹配或选择 WAL 时 Ra 目录已有数据但缺少标记，均会被拒绝。接口与配置见 [API 参考](../api/API.md)。

正文保存在 Ra 已提交的 append 命令中。状态机保留事件标识、完整事件的幂等指纹、分片序号和索引、Ra 日志位置、正文字节数与哈希、消费者进度和待处理计数。其 `events` 映射不含正文。每个新事件推进所属分片的序号；内容一致的精确重试返回原回执，冲突的幂等键会被拒绝。

### 读取与保留

`get_event` 和 `read_partition_page` 使用带请求引用的 Ra 命令读取正文。Ra 记录读请求后，日志 effect 按 index 取回原始 append 并把回复送至请求方。因此每次分页也会写入一条日志。设置分页上限并在预计负载下衡量这部分成本。

只有预配置的必要消费者可调用 `checkpoint`。每个分片的 checkpoint 单调前进，最多到达该分片末序号。分片的安全回收水位取所有必要消费者的最小 checkpoint，尚未确认的消费者在该分片的水位为零。`live_indexes/1` 保留仍被引用的日志，`release_cursor` 允许 Ra 对已释放位置进行快照和日志回收。读请求的 `FromSeq` 小于或等于已回收水位时返回 `{error,{sequence_reclaimed,ThroughSeq}}`。消费者从已持久化 checkpoint 的下一序号继续。

回收正文后仍保留 `idempotency` 和 `event_ids` 墓碑，以识别延迟重试。墓碑目前没有基于时间的过期策略，容量规划必须涵盖整个运行期累积的去重元数据。未来的有界策略需覆盖生产者重试期限并规定墓碑过期后的语义。

### 容量和验证

| 配置 | 默认 | 约束 |
|---|---:|---|
| `max_events` | 100,000 | 待消费事件数 |
| `max_payload_bytes` | 1 MiB | 单条正文字节数 |
| `max_pending_payload_bytes` | 1 GiB | 待消费正文的逻辑字节数 |
| `max_read_page_size` | 1,000 | 每个分片页的事件数 |

新增事件会超出硬上限时拒绝写入，未确认正文继续保留。要估计 30 分钟的容量，须测量峰值事件率、正文大小分布、停机期间已有积压、追平期间新流量、副本数、Ra 分帧和 segment 开销、快照大小及磁盘可用空间余量。

一次历史单成员 CI 在 OTP 28、29 上均通过编译、EUnit（19 项，0 失败）和 xref。用例追加两个事件，经 Ra 日志读回正文，核对元数据与 live indexes，提交消费者 checkpoint，并在重启前观察到 `snapshot_index >= 5` 和 `num_segments = 0`。同目录重启后，checkpoint 保持为 2，已回收元数据和 live indexes 为空，重复写入仍被识别。结果对应提交 `aa1770bb0046ec2d1055b66d87bf801967fbccf8` 和 CI runner 的本地磁盘。[CI 运行 47274081649](https://github.com/imboy-pub/imboy-journal/actions/runs/47274081649)

评估生产采用还需核对多成员快照安装或中断、leader 切换中的分页读取与重试、多必要消费者和多分片的回收边界、持久磁盘的写满与背压、代表性负载下的内存/磁盘/时延，以及真实 Backend C2C 投影事务和 PostgreSQL 停机 30 分钟后的追平。各候选的证据见 [验收矩阵](../testing/MVP-0.3-acceptance-matrix.md)。

## English

### Storage and recovery

Set `storage_engine=wal` to select the experimental `imboy_journal_wal_machine`. The default `storage_engine=legacy` uses the format-2 `imboy_journal_machine`, which also stores payloads in the Ra log. The engines have distinct disk formats, read protocols and checkpoint contracts. First enable WAL in a separate Ra cluster with an empty data directory. Recover members with their original directories and engine. All cluster members must agree on the engine and retention configuration. The engine marker is `.imboy_journal_storage_engine` in the data root. Startup rejects a mismatched marker and refuses to open a nonempty unmarked Ra directory in WAL mode. See the [API reference](../api/API.md) for interfaces and configuration.

Payloads remain in committed Ra append commands. The machine retains event IDs, complete-event idempotency fingerprints, partition sequences and indexes, Ra log positions, payload byte counts and hashes, consumer positions and pending counters. Its `events` map contains no payloads. Each new event advances its partition sequence. An identical retry returns the original receipt, and conflicting key reuse is rejected.

### Reads and retention

`get_event` and `read_partition_page` issue Ra commands with request references. After Ra records the read, a log effect retrieves the original append by index and sends a correlated reply. Each page request therefore adds a log entry. Bound page sizes and measure that cost under the intended workload.

Only configured required consumers can call `checkpoint`. Checkpoints are monotonic per partition and cannot exceed the partition head. The safe reclamation watermark is the lowest checkpoint across all required consumers in that partition. A consumer that has not acknowledged any event there holds the watermark at zero. `live_indexes/1` protects retained log entries. A `release_cursor` allows Ra to snapshot and reclaim eligible positions. A read at or below the reclaimed watermark returns `{error,{sequence_reclaimed,ThroughSeq}}`. Resume from the sequence following the durable checkpoint.

Reclamation retains the `idempotency` and `event_ids` tombstones needed to identify late retries. They have no time-based expiry. Capacity planning must include the accumulated cost of lifetime deduplication metadata. Any bounded policy must cover the producer retry horizon and specify the outcome of a retry after expiry.

### Capacity and verification

| Configuration | Default | Limit |
|---|---:|---|
| `max_events` | 100,000 | Pending event count |
| `max_payload_bytes` | 1 MiB | Payload bytes per event |
| `max_pending_payload_bytes` | 1 GiB | Logical bytes of pending payloads |
| `max_read_page_size` | 1,000 | Events per partition page |

An append exceeding a hard limit is rejected while unacknowledged payloads remain retained. A 30-minute budget needs the measured peak event rate, payload-size distribution, existing backlog, incoming catch-up traffic, replica count, Ra framing and segment overhead, snapshot size and free-disk headroom.

A historical single-member CI run passed compilation, EUnit (19 tests, zero failures) and xref on both OTP 28 and 29. It appended two events, read their payloads through the Ra log, checked metadata and live indexes, then checkpointed the consumer. Before restart it observed `snapshot_index >= 5` and `num_segments = 0`. After restarting in the same directory, the checkpoint was still 2, reclaimed metadata and live indexes were empty, and duplicate appends remained identifiable. These results apply to commit `aa1770bb0046ec2d1055b66d87bf801967fbccf8` on the CI runner's local disk. [CI run 47274081649](https://github.com/imboy-pub/imboy-journal/actions/runs/47274081649)

Production evaluation also calls for evidence of multi-member snapshot installation and interruption, paged reads and retries during leader changes, reclamation across multiple required consumers and partitions, persistent-disk exhaustion and backpressure, representative memory/disk/latency measurements, Backend C2C projection transactions and catch-up after a real 30-minute PostgreSQL outage. See the [acceptance matrix](../testing/MVP-0.3-acceptance-matrix.md) for evidence by candidate.
