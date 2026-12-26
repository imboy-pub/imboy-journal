# MVP 0.3 验收矩阵 / MVP 0.3 Acceptance Matrix

- **状态 / Status：** 验收设计，尚未执行 / Acceptance design; not yet executed
- **关联 / Related：** ADR-0001, ADR-0002

## 1. 验收原则 / Acceptance principles

**中文：** 本文件定义目标测试，不代表测试已经通过。所有生产可靠性声明必须由真实 Ra 节点、真实持久化目录和可重复故障注入支持。Mock 只能用于单元测试，不能证明复制、磁盘持久化或恢复保证。

**English:** This document defines target tests; it does not mean the tests have passed. Production reliability claims must be supported by real Ra nodes, real persistence directories, and repeatable fault injection. Mocks may be used for unit tests but cannot prove replication, disk durability, or recovery guarantees.

## 2. Journal core / Journal 核心

| ID | 中文场景 | Expected result | English scenario |
|---|---|---|---|
| J-001 | 单成员 append 后重启 VM | 已确认事件仍可读取 | Single-member append followed by VM restart; acknowledged event remains readable |
| J-002 | 相同幂等键重复 append | 返回同一逻辑事件，不新增序号 | Duplicate append with same idempotency key returns same logical event and sequence |
| J-003 | 同分片并发 append | 序号唯一且严格递增 | Concurrent appends in one partition receive unique, increasing sequence numbers |
| J-004 | 不同分片并发 append | 允许并行，不承诺全局顺序 | Different partitions may progress concurrently; no global order is promised |
| J-005 | payload 超过上限 | 明确拒绝，不截断 | Oversized payload is rejected, never truncated |
| J-006 | 磁盘达到硬上限 | 有界拒绝新写入，不删除未确认数据 | Hard disk limit causes bounded rejection; unacknowledged data is not silently deleted |
| J-007 | append 调用超时但命令可能已提交 | 同幂等键查询/重试得到原结果 | Timeout with possible commit is resolved by querying/retrying the same idempotency key |
| J-008 | 非法事件/未知 schema | 在边界拒绝 | Invalid event or unknown schema is rejected at ingress |

## 3. Three-member Ra / 三成员 Ra

| ID | 中文场景 | Expected result | English scenario |
|---|---|---|---|
| R-001 | 三节点多数派 append | 满足真实持久化合同后才 ACK | Three-member append is acknowledged only after the actual durability contract |
| R-002 | Leader 进程终止 | 重新选举后继续服务 | Leader process termination; service resumes after election |
| R-003 | 一个 Follower 终止 | 多数派仍可提交 | One follower terminates; remaining quorum can commit |
| R-004 | 少数派网络分区 | 少数派拒绝 durable append | Minority partition rejects durable append |
| R-005 | Leader 本地写后、多数派提交前崩溃 | 客户端不得已收到成功 ACK | Leader crashes after local write but before quorum commit; client must not have received success |
| R-006 | 多数派提交后 Leader 与一个 Follower 故障 | 已确认事件仍存在 | After quorum commit, leader and one follower fail; acknowledged event remains |
| R-007 | 节点全量重启 | 集群和已确认事件可恢复 | Full cluster restart recovers membership and acknowledged events |
| R-008 | Follower 磁盘损坏 | 隔离并按受支持流程重建副本 | Follower disk corruption is isolated and replica is rebuilt using supported procedure |

## 4. Snapshot and retention / Snapshot 与日志保留

| ID | 中文场景 | Expected result | English scenario |
|---|---|---|---|
| S-001 | Snapshot 创建期间节点崩溃 | 恢复到最后有效 Snapshot 和日志 | Crash during snapshot creation recovers from last valid snapshot and log |
| S-002 | Snapshot 安装中断 | 不破坏先前有效状态 | Interrupted snapshot installation does not corrupt previous valid state |
| S-003 | 慢消费者 checkpoint 落后 | 不回收其仍需要的日志 | Slow consumer prevents reclamation of required log entries |
| S-004 | 所有必要消费者追平 | 按策略安全压缩日志 | Logs compact only after all required consumers have advanced |
| S-005 | 格式版本升级 | 旧数据可按兼容策略读取或明确拒绝升级 | Format upgrade reads old data compatibly or explicitly blocks unsupported upgrade |

## 5. PostgreSQL maintenance / PostgreSQL 维护

| ID | 中文场景 | Expected result | English scenario |
|---|---|---|---|
| P-001 | 停止 PostgreSQL 30 分钟 | durable Journal 接收和实时投递继续 | Stop PostgreSQL for 30 minutes; durable Journal acceptance and realtime delivery continue |
| P-002 | 接收方离线 | 事件仍可靠接受，稍后可补拉 | Offline recipient does not prevent durable acceptance and can later backfill |
| P-003 | PG 恢复 | Projector 从 checkpoint 自动追平 | Projector automatically catches up from checkpoint after PG recovery |
| P-004 | PG 事务提交后 Projector 崩溃 | 重放不产生逻辑重复 | Projector crash after PG commit does not create logical duplicates on replay |
| P-005 | PG 提交结果未知 | PG 业务投影与 PG cursor 在同一事务；事务提交后才推进 Journal retention checkpoint | Unknown PG commit outcome is safe to retry; PG projection and PG cursor are atomic, and Journal retention checkpoint advances only after PG commit |
| P-006 | 回放期间持续有新消息 | 实时业务优先，积压逐步减少 | New messages continue during replay; realtime workload is prioritized and backlog decreases |
| P-007 | Projector 长时间失败 | 有界退避，不无限占用内存/连接 | Long projector failure backs off without unbounded memory/connection use |
| P-008 | Journal 容量达到上限 | 明确拒绝新 durable 写入，不谎报成功 | Journal capacity limit explicitly rejects new durable writes without false success |

## 6. Authorization lease / 权限租约

| ID | 中文场景 | Expected result | English scenario |
|---|---|---|---|
| A-001 | 有效租约下 PG 停机 | 允许策略范围内普通聊天 | Ordinary chat within policy remains available under a valid lease during PG outage |
| A-002 | 租约过期 | 拒绝需要新授权的操作 | Operations requiring fresh authorization are rejected after lease expiry |
| A-003 | 敏感权限变更 | 无权威状态时 fail-closed | Sensitive authorization changes fail closed without authoritative state |
| A-004 | 节点隔离且发生撤权 | 在约定传播/租约上限内停止旧权限 | Isolated node stops honoring stale authorization within the defined propagation/lease bound |
| A-005 | 篡改租约或租户不匹配 | 拒绝 append | Tampered lease or tenant mismatch rejects append |

## 7. End-to-end WebSocket event inventory / WebSocket 业务事件清单

**中文：** 每个现有 WebSocket action 必须建立一行清单，记录 action、handler、logic/DS 调用、PG 依赖、durability class、幂等键、分片键、投递行为、失败语义、测试用例。未完成逐项审计前，不得宣称“所有 WebSocket 业务事件已接入 Journal”。

**English:** Every existing WebSocket action must have an inventory row recording action, handler, logic/DS calls, PostgreSQL dependencies, durability class, idempotency key, partition key, delivery behaviour, failure semantics, and test case. Do not claim all WebSocket business events are Journal-backed until this inventory is complete.

## 8. Required evidence / 必需证据

每个测试结果至少记录 / Every test result records:
- Exact commit SHA / 精确提交 SHA
- OTP and Ra versions / OTP 与 Ra 版本
- OS and filesystem / 操作系统与文件系统
- Exact command and exit code / 命令及退出码
- Fault injection procedure / 故障注入步骤
- Before/after event IDs and counts / 故障前后事件 ID 与数量
- Journal commit and consumer positions / Journal 提交位置与消费者位置
- Logs and checksums / 日志与校验和

测试状态仅允许 NOT_RUN、PASS、FAIL、BLOCKED、WAIVED_WITH_REASON。豁免不能将未测试的持久化保证变成 PASS。
Test statuses are limited to NOT_RUN, PASS, FAIL, BLOCKED, and WAIVED_WITH_REASON. A waiver never converts an untested durability guarantee into PASS.

## 9. 30-minute load and capacity profile / 30 分钟负载与容量合同

**中文：** P-001 不允许只做“停 PG 后发几条消息”的轻量演示。每次正式验收必须在测试报告中固定并记录：
- durable event arrival rate：持续平均值、峰值 events/s；
- payload size：平均值、P95、P99 和最大值（Byte）；
- C2C/C2G 等 durable action 比例、每条事件的元数据大小；
- 30 分钟停机窗口内持续流量，以及恢复追平期间持续到达的新流量；
- 三个 Ra 成员各自的磁盘容量、可用空间阈值、文件系统、WAL/snapshot 实际占用；
- Projector 正常处理能力 μ（events/s）、PG 恢复后保留给实时查询的资源预算；
- 预期追平时限。

容量至少按下式计算初始 payload 下界（再加实测 Ra WAL、元数据、Snapshot 和安全余量）：

`backlog_events = arrival_rate_events_per_sec × 1800`

`payload_backlog_bytes = backlog_events × measured_average_payload_bytes`

三副本集群总磁盘成本至少包含每个成员的 WAL/segment/snapshot 实际占用，不能把逻辑 payload budget 当作物理磁盘上限。恢复后若持续到达速率为 λ、Projector 有效处理速率为 μ，则必须满足 μ > λ；理想化追平时间约为 `backlog_events / (μ - λ)`，最终以实测为准。

**English:** P-001 must not be a lightweight demonstration that merely sends a few messages while PG is stopped. Every formal acceptance run must fix and record:
- durable event arrival rate: sustained average and peak events/s;
- payload size: average, P95, P99, and maximum bytes;
- durable action mix (C2C/C2G, etc.) and per-event metadata size;
- sustained traffic during the 30-minute outage and new arrivals during catch-up;
- per-member disk capacity, free-space thresholds, filesystem, and actual WAL/segment/snapshot usage;
- normal Projector throughput μ (events/s) and resources reserved for realtime PG queries after recovery;
- target catch-up deadline.

At minimum, calculate the initial payload lower bound (then add measured Ra WAL, metadata, snapshots, and safety margin):

`backlog_events = arrival_rate_events_per_sec × 1800`

`payload_backlog_bytes = backlog_events × measured_average_payload_bytes`

Total disk cost for three replicas must include actual WAL/segment/snapshot usage on every member; the logical payload budget is not a physical disk limit. After PG recovers, with continuing arrival rate λ and effective Projector throughput μ, require μ > λ. The idealized catch-up time is approximately `backlog_events / (μ - λ)`; final acceptance uses measured results.

**状态 / Status:** 当前未定义正式生产负载 profile，P-001 仍为 NOT_RUN。不得将默认 `max_events=100000` 或 `max_pending_payload_bytes=1GiB` 解释为已满足 30 分钟容量。
**Status:** The formal production load profile is not yet defined; P-001 remains NOT_RUN. The default `max_events=100000` and `max_pending_payload_bytes=1GiB` must not be represented as proof of 30-minute capacity.

## 投影 checkpoint 所有权 / Projection checkpoint ownership

**HOLD。** `imboy_journal_checkpoint_owner_tests` 通过状态机单测，覆盖已登记分区旧命令拒绝、交接、已提交前缀回退拒绝、同位置重试及多消费者回收边界。测试夹具提供模拟的已验证上下文。内部纯函数 `apply_verified_checkpoint/4` 校验操作、身份、分区、位置及日志索引绑定，再复用原 checkpoint 与回收逻辑。测试覆盖 Erlang term 往返，以及用 Ra 3.3.0 的 `ra_log_snapshot` 对合成状态执行独占临时目录写入、校验与读回。未启动 Ra 节点。v62 没有登记入口，未登记分区仍按旧规则推进。后续版本必须独立验证与本次应用绑定的身份、PG 已提交连续位置及应用时租约有效性。不得从命令直接读取验证结论，也不得依赖 Ra 提交前的时间戳。仍需真实单成员和三成员交接、过期、快照恢复和换主验证。

**HOLD.** `imboy_journal_checkpoint_owner_tests` covers legacy command rejection on registered partitions, handoff, committed prefix regression, retries and multi-consumer reclamation in state-machine unit tests. Fixtures supply synthetic verified contexts. The internal pure function `apply_verified_checkpoint/4` checks operation, identity, partition, position and log index bindings before reusing checkpoint and reclamation logic. Tests cover Erlang term round trips and writing, validating and recovering synthetic state via Ra 3.3.0 `ra_log_snapshot` in a private temporary directory. No Ra server was started. Version 62 has no registration entry point and unregistered partitions retain legacy behavior. A future version must independently verify identity, the committed PG prefix and lease validity at application, bound to that application. Never take verification results from commands or rely on pre-commit Ra timestamps. Real single-member and three-member handoffs, expiry, snapshot recovery and leadership changes remain unverified.
