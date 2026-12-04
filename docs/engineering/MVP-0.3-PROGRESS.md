# MVP 0.3 实施进度 / MVP 0.3 Implementation Progress

- **更新日期 / Updated:** 2026-12-04
- **状态 / Status：** 开发中，尚未达到 MVP 0.3 / In progress; MVP 0.3 not yet achieved
- **Journal branch:** `feat/journal-mvp-01`
- **Backend branch:** `feat/message-journal-mvp-02`

## 1. 已完成 / Completed

| 项目 / Item | 证据 / Evidence |
|---|---|
| Journal 独立仓库、MPL-2.0、双语 Agent 规范 / Independent repository, MPL-2.0, bilingual agent rules | `README.md`, `LICENSE`, `AGENTS.md` |
| MVP 0.3 目标和验收合同 / MVP 0.3 goal and acceptance contract | ADR-0001, ADR-0002, MVP-0.3 acceptance matrix |
| Backend WebSocket 初步事件盘点 / Initial Backend WebSocket event inventory | `WEBSOCKET-EVENT-INVENTORY.md` |
| Backend Ra dependency pin 更新到 v3.3.0 / Backend Ra dependency pin updated to v3.3.0 | Backend `include/deps.mk` on feature branch |
| Journal OTP 28/29 compile、EUnit、xref / Journal OTP 28/29 compile, EUnit, xref | CI run 47260397406, commit `05dd786` |
| Ra 3.3.0 上游运行依赖核对 / Ra 3.3.0 upstream runtime dependency review | `RA-VERSION-COMPATIBILITY.md` |

## 2. 尚未完成 / Not yet completed

| 项目 / Item | 状态 / Status |
|---|---|
| Journal Ra application/system 启动生命周期 / Journal Ra application/system lifecycle | Single and configured three-member bootstrap implemented; three-peer CI exercised |
| 可配置 data_dir / Configurable data_dir | IMPLEMENTED for single-node Ra system |
| 多 Journal 分片与资源隔离 / Multiple Journal partitions and resource isolation | NOT_IMPLEMENTED |
| 单节点 Ra 持久化与系统重启恢复 / Single-node Ra persistence and Ra-system restart recovery | PASS in CI integration test; hard VM restart/power-loss not tested |
| 三节点 Ra cluster formation / Three-member Ra cluster formation | PASS in three-BEAM-peer CI integration |
| Quorum、Leader 故障和 minority partition / Quorum, leader failure, minority partition | Leader peer loss and no-quorum write rejection PASS; packet-level network partition NOT_TESTED |
| 有界 Consumer API 和 checkpoint / Bounded consumer API and checkpoint | Experimental WAL machine has bounded page read and per-consumer partition checkpoints; not wired to default Journal API |
| Snapshot、日志回收和恢复 / Snapshot, log reclamation, and recovery | Experimental live_indexes/release_cursor implemented; physical segment truncation and snapshot install NOT_VERIFIED |
| Backend release 实际包含 imboy_journal 和 Ra 3.3.0 / Backend release actually includes imboy_journal and Ra 3.3.0 | BLOCKED |
| WebSocket durable event vertical slice / WebSocket durable event vertical slice | NOT_IMPLEMENTED |
| PostgreSQL Projector 与原子 checkpoint / PostgreSQL Projector and atomic checkpoint | NOT_IMPLEMENTED |
| Authorization lease / 权限租约 | NOT_IMPLEMENTED |
| PG 停机 30 分钟端到端演练 / 30-minute end-to-end PG outage drill | NOT_RUN |

## 3. 关键技术风险 / Critical technical risks

1. **Ra dependency graph:** Backend dependency pin is updated, but the current Makefile `DEPS` list does not yet include `ra` or `imboy_journal`; a clean Release must prove exactly one Ra 3.3.0 application is packaged.
2. **Ra system ownership:** Journal must configure a dedicated data directory/system without restarting or mutating a Ra application already used by other Backend components.
3. **State machine growth:** The legacy `imboy_journal_machine` still stores full payloads and has a hard event-count cap. The isolated `imboy_journal_wal_machine` prototype stores metadata only and tracks live Ra indexes, but is not yet the default machine; its physical WAL compaction path still needs proof.
4. **Query complexity:** The legacy partition read scans and sorts all events; its bounded page API uses an index. The WAL prototype reads payloads by indexed Ra log positions, but its query-command write amplification must be measured.
5. **Delivery semantics:** Current Backend message delivery is triggered by domain logic and includes timers/device ACK handling. It must be migrated behind a Journal committed-event consumer without bypassing existing authorization and E2EE constraints.
6. **Authorization leases:** No lease implementation exists. It must not be approximated by indefinitely cached permissions.

## 4. 下一步优先级 / Next priorities

1. Prove Ra snapshot contents are metadata-only and physical WAL segment truncation respects every required consumer's live indexes.
2. Add leader-change/read-retry tests, multi-partition checkpoint tests, and multiple required-consumer tests.
3. Measure pending payload capacity, Ra WAL/segment disk amplification, snapshot size, memory, append latency, and catch-up throughput.
4. Add persistent-disk free-space monitoring and explicit disk-pressure backpressure; event-count/byte limits alone do not bound all Ra disk usage.
5. Decide and test the deduplication retention horizon so compact idempotency indexes do not grow without bound or expire before client retries are safe.
6. Only after the WAL prototype gates pass, wire it into the default Journal API and prove the release packages exactly one Ra 3.3.0.
7. Integrate a Backend C2C durable-message vertical slice without bypassing authorization, E2EE, sender-device, ACK, and offline-delivery semantics.
8. Implement the PostgreSQL Projector with its projection and checkpoint committed atomically in PostgreSQL; add authorization leases.
9. Expand the event migration and execute the 30-minute PostgreSQL outage, catch-up, and consistency drill.

## 5. 声明规则 / Claim policy

**中文：** 在 WAL 容量、Snapshot/日志回收、Backend 消息接入、PostgreSQL Projector、权限租约和端到端 30 分钟故障演练全部通过之前，不得宣称 IMBoy 已实现“PostgreSQL 停机 30 分钟，核心聊天可靠运行”。

**English:** Do not claim that IMBoy can reliably keep core chat running during a 30-minute PostgreSQL outage until WAL capacity, snapshot/log reclamation, Backend message integration, PostgreSQL projection, authorization leases, and the end-to-end 30-minute outage drill have all passed.
## 6. 最新 CI / Latest CI

- [Journal CI run 47260820878](https://github.com/imboy-pub/imboy-journal/actions/runs/47260820878), commit `f946972a7ee1ab02a730377d2035830159f2966f`.
- OTP 28: compile PASS; EUnit 7 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 7 tests / 0 failures; xref PASS.
- Scope remains state-machine unit tests and static checks. No real Ra node, disk restart, quorum, PostgreSQL projector, or outage drill was run.
## 7. 真实 Ra 单节点集成测试 / Real Ra single-node integration test

- [Journal CI run 47261572274](https://github.com/imboy-pub/imboy-journal/actions/runs/47261572274), commit `04a3e28358f4726fc9246feb33f59a024af2f6c4`.
- OTP 28: compile PASS; EUnit 8 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 8 tests / 0 failures; xref PASS.
- The added integration test starts a real Ra system and one-member cluster, commits an event, stops the Journal supervisor and Ra system, restarts them using the same data directory, and reads the event back.
- This proves a local single-member Ra system restart/recovery path under CI. It is not a hard power-loss test, does not prove three-member quorum, and does not prove PostgreSQL outage autonomy.
## 8. 单节点代码状态 / Single-node implementation status

**中文：** 当前已实现 `imboy_journal_cluster`，启动独立命名 Ra System，使用配置的数据目录和 `datasync` WAL 策略，并启动单成员 Ra Cluster。`imboy_journal` 提供无需调用方传入 Ra Server ID 的 `append/2`、`get_event/2`、`read_partition/3`、`health/0`。真实 Ra 集成测试已验证 append 后停止 Journal supervisor 和 Ra System，再以相同数据目录重启并读取已提交事件。多节点模式仍显式拒绝启动，避免把未实现的集群能力误报为可用。

**English:** `imboy_journal_cluster` is now implemented. It starts a dedicated named Ra System using the configured data directory and `datasync` WAL policy, then starts a single-member Ra cluster. `imboy_journal` exposes `append/2`, `get_event/2`, `read_partition/3`, and `health/0` without requiring callers to provide a Ra server ID. A real Ra integration test appends an event, stops the Journal supervisor and Ra System, restarts them using the same data directory, and reads the committed event back. Multi-node mode still explicitly refuses to start so unimplemented cluster capability is not misrepresented as available.
## 9. 配置与有界读取增量 / Configuration and bounded-read increments

**中文：**
- `data_dir` 支持相对和绝对路径；相对路径按 BEAM OS 进程 CWD 解析。生产建议绝对路径。
- `max_events` 单位为条 Journal Event，是当前原型硬上限，不是保留期限或安全日志回收机制。
- `max_payload_bytes` 单位 Byte；1,048,576 Byte = 1 MiB。
- `default_timeout` 单位毫秒；新增 `append/1`、`get_event/1`、`read_partition/2` 使用该配置，显式 Timeout 重载可覆盖。
- 新增 `read_partition_page/4`，限制每次读取数量，并在状态机维护分片序号索引，避免旧查询路径扫描所有事件并排序。
- 新增 EUnit 覆盖分页顺序和页大小；真实 Ra 恢复测试同时验证分页读取已恢复事件。

**English:**
- `data_dir` supports relative and absolute paths; relative paths resolve against the BEAM OS process CWD. Absolute paths are recommended in production.
- `max_events` is measured in Journal events and is a hard prototype cap, not a retention period or safe log-reclamation mechanism.
- `max_payload_bytes` is measured in bytes; 1,048,576 bytes = 1 MiB.
- `default_timeout` is measured in milliseconds. New `append/1`, `get_event/1`, and `read_partition/2` overloads use it; explicit-timeout overloads override it.
- Added `read_partition_page/4`, which bounds each read and uses a per-partition sequence index instead of scanning and sorting all events.
- Added EUnit coverage for page ordering/size; the real Ra recovery test also verifies paged reads of recovered events.

**限制 / Limitation:** 当前旧版 `read_partition/3` 仍保留无界结果语义以兼容既有 API；新消费者应使用 `read_partition_page/4`。尚未实现 consumer checkpoint、snapshot-aware retention 和安全日志回收。
**Limitation:** The legacy `read_partition/3` retains unbounded-result semantics for compatibility; new consumers should use `read_partition_page/4`. Consumer checkpoints, snapshot-aware retention, and safe log reclamation remain unimplemented.
## 10. 最新 CI：默认超时与有界分页 / Latest CI: default timeout and bounded pagination

- Workflow: [Journal CI run 47263363037](https://github.com/imboy-pub/imboy-journal/actions/runs/47263363037)
- Commit: `77e73e464d6a0e5fba6b1e7e453f7ad1e048766f`
- OTP 28: compile PASS; EUnit 9 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 9 tests / 0 failures; xref PASS.
- Covers configured default timeout overloads, bounded per-partition page query, and the page query after single-node Ra restart recovery.
- Does not cover multi-member cluster, consumer checkpoint, log retention, Backend integration, PostgreSQL projector, authorization leases, or the 30-minute outage drill.
## 11. 分页上限与服务端序号保护 / Page cap and server-owned sequence

**中文：** 新增 `max_read_page_size`，单位为条 Event，默认 1000；状态机对单次分页查询强制执行上限，超限返回 `page_size_exceeded`。事件入口拒绝客户端传入保留字段 `partition_seq`，该序号只能由 Journal 状态机分配。新增测试覆盖分页上限与序号字段保护。

**English:** Added `max_read_page_size`, measured in events, defaulting to 1000. The state machine enforces the cap on each page query and returns `page_size_exceeded` when exceeded. Event ingress rejects the client-supplied reserved field `partition_seq`; only the Journal state machine may assign this sequence. Tests cover both the page cap and server-owned sequence invariant.
## 12. 最新容量边界 CI / Latest bounded-capacity CI

- Workflow: [Journal CI run 47263906709](https://github.com/imboy-pub/imboy-journal/actions/runs/47263906709)
- Tested commit: `ec63d721bda3acde7d6664721501ab1b34c98f43`
- OTP 28: compile PASS; EUnit 11 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 11 tests / 0 failures; xref PASS.
- Added tests reject client-supplied `partition_seq` and enforce `max_read_page_size`.
## 13. 三成员集群引导代码 / Three-member cluster bootstrap code

**中文：** 新增 `mode=cluster` 的三成员配置入口：`cluster_members`、`cluster_seed_node`。每个成员节点启动自己的 Ra System 和独立 `data_dir`；仅 seed 节点调用 Ra 集群引导，其他节点等待 seed 引导。当前只允许恰好三个唯一成员，且本节点和 seed 必须在成员列表中。Journal 的状态 API 会返回实际 Ra 成员和 Leader。

**English:** Added a three-member `mode=cluster` configuration using `cluster_members` and `cluster_seed_node`. Each member starts its local Ra system with an independent `data_dir`; only the seed invokes cluster bootstrap while other members wait for the seed. Exactly three unique members are currently required, and both the local node and seed must belong to the member list. Journal status reports the actual Ra members and leader.

**验证限制 / Validation limitation：** 最新 CI 仅证明 OTP 28/29 编译、现有 EUnit 和 xref 通过；尚未启动三个真实 Erlang 分布式节点验证 cluster bootstrap、quorum、Leader 故障、少数派分区或独立节点重启。该模式是已编写但未完成运行验证的实现，不得作为生产 HA 交付。

**Validation limitation:** Latest CI proves OTP 28/29 compilation, existing EUnit tests, and xref only. It has not started three real distributed Erlang nodes to validate cluster bootstrap, quorum, leader failure, minority partition, or independent node restart. This mode is implemented in code but not runtime-validated and must not be treated as production HA.
## 14. Cluster seed readiness 与 CI / Cluster seed readiness and CI

- Added `cluster_bootstrap_timeout` (milliseconds, default 60000). The seed waits for all configured member Ra systems to become reachable before attempting the initial Ra cluster bootstrap.
- Cluster bootstrap configuration and readiness code compiled and passed the current unit/static CI: [run 47264657140](https://github.com/imboy-pub/imboy-journal/actions/runs/47264657140), commit `f45729cec0cbdfeeb28bb791884a8090dba4c4e8`.
- OTP 28 and OTP 29: compile PASS, EUnit PASS, xref PASS.
- This CI does not start three distributed Erlang nodes. Real cluster formation, quorum, failover, minority partition, and independent node restart remain NOT_TESTED.
## 15. Journal Application 三节点集成与 Follower 故障 / Three-member application integration and follower failure

- Workflow: [Journal CI run 47265240701](https://github.com/imboy-pub/imboy-journal/actions/runs/47265240701)
- Commit: `551ae331dd43b7dd34b28657c28157b1dd5651a0`
- OTP 28: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- `imboy_journal_cluster_mode_tests` starts two real peer BEAM nodes plus the test node, starts Journal applications on all three, lets the seed bootstrap the configured three-member cluster, commits an event, stops one follower peer, then commits a second event through the remaining quorum.
- This validates the Journal application's three-member bootstrap and continued commit after one BEAM peer is stopped, all on one CI host. It does not prove three independent physical failure domains, minority network partition behaviour, leader loss, disk/power failure, or independent peer restart.
## 16. Leader 故障转移与少数派拒绝写入 / Leader failover and minority write rejection

- Workflow: [Journal CI run 47265455089](https://github.com/imboy-pub/imboy-journal/actions/runs/47265455089)
- Commit: `b1b44e746996c1e5e57269d3f66dd8749c76bad3`
- OTP 28: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- The Journal cluster-mode integration test now transfers leadership to a peer when needed, stops the leader BEAM peer, waits for a new leader, verifies a subsequent durable append, then stops the remaining peer and verifies a single remaining member cannot commit another event.
- Scope: three BEAM nodes on one CI host. This validates Ra leader failover and quorum rejection under peer-process loss; it does not validate independent physical failure domains, network packet partition, power loss, or disk corruption.
## 17. 容量架构风险与下一步 / Capacity architecture risk and next step

**中文：** 代码仍把完整 payload 保存在 Ra 状态机 Map 中，`max_events=100000` 是保守硬上限，无法直接证明 30 分钟目标。新增 ADR-0004 提议把事件正文留在 Ra WAL，状态机只保存索引/幂等/分片序号/checkpoint，并利用 Ra `log` effect、`live_indexes/1`、checkpoint 和 release cursor 做按需读取与安全回收。该设计尚未实现，必须先做独立原型和快照/恢复/容量测试。

**English:** The current code still stores complete payloads in the Ra state-machine map; `max_events=100000` is a conservative hard cap and cannot prove the 30-minute objective. New ADR-0004 proposes keeping payloads in the Ra WAL while the state machine stores only indexes/idempotency/partition sequences/checkpoints, using Ra `log` effects, `live_indexes/1`, checkpoints, and release cursors for on-demand reads and safe reclamation. This design is not implemented yet and requires an isolated prototype plus snapshot/recovery/capacity tests.
## 18. 最新三节点故障 CI / Latest three-member fault CI

- Workflow: [Journal CI run 47265455089](https://github.com/imboy-pub/imboy-journal/actions/runs/47265455089)
- Tested commit: `b1b44e746996c1e5e57269d3f66dd8749c76bad3`
- OTP 28: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 13 tests / 0 failures; xref PASS.
- Covered: cluster-mode bootstrap across three BEAM peers; leadership transfer when needed; stopping the leader peer; election of a new leader; successful append after failover; stopping the remaining peer; rejection of a new durable append without quorum.
- Limitation: all three BEAM nodes run on one CI host. This is a protocol/failover test, not proof of three independent physical failure domains or network packet partition.

## 19. 下一项存储原型 / Next storage prototype

ADR-0004 proposes keeping event payloads in the replicated Ra WAL and retaining only metadata in the state machine, using `log` effects, `live_indexes/1`, consumer checkpoints, and release cursors. This is the next critical capacity milestone because the current full-payload state map and 100,000-event hard cap cannot substantiate a 30-minute outage at production load.
ADR-0004 提议将事件正文保留在 Ra 复制 WAL 中，状态机只保存元数据，并利用 `log` effect、`live_indexes/1`、消费者 checkpoint 和 release cursor 管理读取与回收。这是下一项关键容量里程碑，因为当前完整 payload 状态 Map 和 100,000 条硬上限无法证明生产负载下的 30 分钟自治能力。
## 20. Ra WAL 正文存储原型 / Ra WAL payload storage prototype

- Added isolated `imboy_journal_wal_machine`; the default Journal machine and Backend integration have not been switched.
- State-machine event metadata omits payload binaries and stores payload byte count, SHA-256, and Ra log index.
- A real Ra integration test reads full payloads through the Ra `{log, Indexes, Fun}` effect and confirms metadata-only state.
- `live_indexes/1` retains WAL indexes until all configured required consumers checkpoint the partition.
- Checkpoint advancement reclaims metadata only at the all-consumer safe watermark and emits a Ra `release_cursor` effect.
- The integration test confirms metadata is removed, live indexes become empty, deduplication still works, and checkpoint state recovers after Ra System restart.
- Added hard pending event and pending payload byte limits; WAL prototype default pending payload budget is 1 GiB.
- CI: [run 47272499119](https://github.com/imboy-pub/imboy-journal/actions/runs/47272499119), commit `afa33e4f19191daae9f129b15986f2540230c888`; OTP 28 and OTP 29 each compile PASS, EUnit 19 tests / 0 failures, xref PASS.

**限制 / Limitations:** CI proves WAL payload read effect, metadata-only machine state, checkpoint gating, live-index removal, and restart recovery. It does not yet prove physical WAL segment truncation after snapshot, multi-member snapshot installation, consumer retry across leader change, PG transactional checkpoint, Backend integration, or the 30-minute outage objective.
## 21. WAL 原型 checkpoint 恢复查询 CI / WAL prototype checkpoint recovery query CI

- Workflow: [Journal CI run 47272893062](https://github.com/imboy-pub/imboy-journal/actions/runs/47272893062)
- Tested commit: `5f8ced52f2523b15fbc5ce1cc892c2f0f7c13477`
- OTP 28: compile PASS; EUnit 19 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 19 tests / 0 failures; xref PASS.
- The real Ra WAL prototype test reads payloads through the Ra log effect, verifies metadata-only state and exact live indexes, commits a required consumer checkpoint, verifies payload metadata/live-index reclamation, restarts the Ra System from the same directory, then verifies the checkpoint query and idempotency state.
- Physical WAL segment truncation after snapshot remains NOT_VERIFIED.
## 20. WAL checkpoint、Snapshot 与物理日志回收 / WAL checkpoint, snapshot, and physical log reclamation

- Fixed the integration test's snapshot helper result pattern; the previous failure was an incorrect test tuple match, not a reported data-loss failure.
- CI: [run 47274081649](https://github.com/imboy-pub/imboy-journal/actions/runs/47274081649), commit `aa1770bb0046ec2d1055b66d87bf801967fbccf8`.
- OTP 28 and OTP 29: compile PASS; EUnit 19 tests / 0 failures; xref PASS.
- The real single-node Ra integration test now asserts that after the required consumer checkpoint, Ra has taken a snapshot at or beyond the checkpoint command and reports `num_segments = 0`; after Ra System restart, checkpoint and deduplication state are recovered while reclaimed payload metadata remains absent.
- Added partition-isolation tests: checkpointing partition A does not reclaim partition B; the required consumer must checkpoint each partition independently. Added checkpoint regression and unknown-consumer rejection tests.
- Still not proven: multi-member snapshot install/reclamation, leader change during a WAL read, durable PostgreSQL transaction + checkpoint, physical disk-watermark backpressure, and the 30-minute PostgreSQL outage drill.
## 21. WAL engine 公共 API 接入（仍为 opt-in）/ Public API wiring for WAL engine (still opt-in)

**中文：** 新增 `storage_engine=wal` 实验性配置。Journal 启动时可选择 `imboy_journal_wal_machine`；`imboy_journal` 公共 API 已按 engine 分派 `append`、`get_event`、`read_partition_page`，并新增 `checkpoint/3`、`checkpoint/4`、`checkpoint_position/2`。默认仍为 `legacy`，不会自动切换现有数据目录。WAL 模式要求独立全新 Ra System/Cluster 和空数据目录；三节点启动时会校验成员的 storage engine、required consumers 和 pending-byte budget 一致。

**English:** Added experimental `storage_engine=wal`. Journal startup can select `imboy_journal_wal_machine`; the public `imboy_journal` API now dispatches `append`, `get_event`, and `read_partition_page` by engine, and adds `checkpoint/3`, `checkpoint/4`, and `checkpoint_position/2`. The default remains `legacy`; existing data directories are never switched automatically. WAL mode requires a fresh isolated Ra System/Cluster and empty data directory. Cluster bootstrap checks that members agree on storage engine, required consumers, and pending-byte budget.

**中文：** 新增 `reclaimed_through` 分片水位，读取已经回收的序号会明确返回 `sequence_reclaimed`，避免将已回收数据误报为正常空页。已识别的剩余风险：精确 `idempotency` 和 `event_ids` tombstone 目前不会随正文回收，尚无有界过期策略，长期元数据仍会增长。

**English:** Added a per-partition `reclaimed_through` watermark; reads at reclaimed sequences explicitly return `sequence_reclaimed` instead of reporting a normal empty page. Remaining known risk: exact `idempotency` and `event_ids` tombstones are not reclaimed with payloads and have no bounded expiry policy, so long-term metadata still grows.

**限制 / Limitation:** 该公共 API 接入尚需 CI 验证；WAL engine 仍未用于 Backend 生产消息流，PG Projector 的业务事务和 checkpoint 尚未集成。
## 22. WAL 公共 API 集成验证 / WAL public API integration validation

- CI: [run 47275960404](https://github.com/imboy-pub/imboy-journal/actions/runs/47275960404), commit `126650cfeb12b123386293d2f5c3b53a70965a29`.
- OTP 28: compile PASS; EUnit 23 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 23 tests / 0 failures; xref PASS.
- Public API now supports opt-in WAL engine dispatch for append, get_event, bounded partition reads, consumer checkpoints, and checkpoint-position queries. Default remains legacy.
- Storage-engine marker prevents in-place legacy/WAL format switching; cluster seed verifies all configured members agree on storage engine and WAL consumer/budget settings.
- The public API integration test covers append, WAL read effects, checkpoint, reclaimed sequence errors, Ra System restart, checkpoint recovery, and duplicate retry.
- Still not production-ready: PostgreSQL projector/transactional checkpoint, actual Backend C2C integration, bounded dedup tombstone retention, physical disk-watermark admission/backpressure, three-member WAL snapshot transfer, leader failover during WAL read, and 30-minute PostgreSQL outage drill.
## 23. Projector 所需的分片发现与容量查询 / Partition discovery and capacity APIs for the projector

- Added `imboy_journal:list_partitions/0`, returning each committed partition's last sequence so a consumer can discover partitions and resume from its own checkpoint + 1.
- Added `imboy_journal:overview/0` to expose state-machine capacity counters and configured limits for operational monitoring.
- Both legacy and WAL state machines expose partition watermarks; WAL overview includes pending event count, logical payload bytes, retained metadata, partition count, and required consumer IDs.
- The PostgreSQL projector is not implemented yet; these APIs establish the minimal discovery/monitoring contract it needs.
## 24. WAL checkpoint Snapshot 等待条件与测试隔离 / WAL checkpoint snapshot wait conditions and test isolation

- Fixed the snapshot integration test to wait for the required snapshot index rather than accepting any pre-existing snapshot. The post-checkpoint assertion now waits for a snapshot at or beyond the checkpoint command index before checking segment reclamation.
- Isolated Journal integration tests with unique Ra System/Cluster names and restored application environment after each test. The three-member test now starts/stops the local Journal supervisor directly instead of relying on shared application-controller state.
- Backend integration contract now explicitly defines two-level checkpoints: PG business projection + PG cursor commit atomically in one PostgreSQL transaction first; Journal retention checkpoint is advanced only after that PG commit. Never advance Journal retention before PG commit.
- Journal API documentation now states WAL page reads currently use a Ra `process_command` to execute the log-read effect, so page reads add Ra log traffic; consumers must use bounded pages and avoid tight polling.
- CI: [run 47280638213](https://github.com/imboy-pub/imboy-journal/actions/runs/47280638213), commit `a91b000a59d37f5199c3363bbc8dbf28d0e2c460`.
- OTP 28: compile PASS; EUnit 23 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 23 tests / 0 failures; xref PASS.

**仍未达到 MVP 0.3 / MVP 0.3 remains incomplete:** PostgreSQL Projector executable implementation, PG transaction/cursor integration, Backend durable C2C vertical slice, authorization lease, disk physical-watermark backpressure, multi-node WAL snapshot install/recovery, leader change during WAL payload read, and 30-minute outage/catch-up drill remain outstanding.
## 25. WAL 元数据索引优化与去重保留风险 / WAL metadata index optimization and dedup-retention risk

**中文：** 分片序号索引从普通 Map 改为 `gb_trees`。分页按序号查找为有序树查询；checkpoint 回收通过 `take_smallest` 只遍历待回收前缀，避免每次 checkpoint 都扫描整个分片索引。这是面向高积压消费的复杂度优化，仍需 OTP 28/29 CI 与多节点 WAL 集成测试验证。

同时确认一个尚未解决的容量问题：WAL checkpoint 会回收 payload metadata 和 partition index，但 `event_ids` 与 `idempotency` tombstone 目前永久保留，以支持历史重复请求返回 duplicate。这两张 Map 仍随历史事件总量无界增长。ADR-0004 已记录必须定义生产者最大重试期限，并实现有界 tombstone 保留；在此之前不能宣称 Journal 状态机元数据已完全有界。

**English:** The partition sequence index has been changed from a plain Map to `gb_trees`. Page lookup uses ordered-tree access; checkpoint reclamation repeatedly takes the smallest sequence and visits only the reclaimable prefix instead of scanning the entire partition index on every checkpoint. This reduces work for high-backlog consumers and still requires OTP 28/29 CI plus multi-member WAL integration validation.

A remaining capacity issue is now explicit: WAL checkpoint reclaims payload metadata and partition indexes, but `event_ids` and `idempotency` tombstones are retained forever to preserve duplicate responses for historical retries. These maps still grow without bound with lifetime event count. ADR-0004 records the need to define the producer retry horizon and implement bounded tombstone retention; until then, Journal state-machine metadata is not fully bounded.
## 20. WAL log-effect reply protocol correction / WAL log-effect 响应协议修正

**中文：** CI 47283389142 显示 WAL 读取路径在 Ra Leader 内触发 `case_clause, none`。根因是原型把 `Meta.from` 当作可直接用于 deferred reply 的句柄，但该路径下该值可能为 `none`。已改为显式携带调用进程 PID 和 request reference：Ra `log` effect 读取 WAL 后通过 `{send_msg, Pid, {imboy_journal_wal_reply, Ref, Result}}` 返回结果；公共 API 先等待 Ra 命令提交确认，再按 reference 等待读取结果。此方式允许超时后用新的只读请求重试，不把不存在的 Ra reply handle 交给 Leader。

**English:** CI 47283389142 showed `case_clause, none` on the WAL read path inside the Ra leader. The prototype incorrectly treated `Meta.from` as a usable deferred-reply handle, although it may be `none` on this path. The code now carries the caller PID and request reference explicitly: after reading the WAL, the Ra `log` effect sends `{imboy_journal_wal_reply, Ref, Result}` to that PID. The public API first waits for the Ra command commit acknowledgement, then waits for the correlated read result. A timed-out read can be retried as a new read-only request without passing a missing Ra reply handle to the leader.

**另一个测试修复 / Additional test fix:** WAL cluster test now accepts `{error, {already_loaded, imboy_journal}}` when the EUnit process has already loaded the application.

- Fix commits: `b9803eb`, `17b924e`, `b5672a3`, plus the already-loaded test fix `aa94d9e`.
- New CI: [run 47285250971](https://github.com/imboy-pub/imboy-journal/actions/runs/47285250971), pending at the time this note was written.
- No claim of WAL correctness or 30-minute PostgreSQL autonomy until this CI and the full WAL cluster recovery tests pass.
## 26. WAL 三节点 Snapshot 测试顺序修正 / WAL three-member snapshot test ordering correction

CI run `47288403909` (commit `52f55bd`) compiled successfully on OTP 28 but EUnit had one failure: the three-member WAL test expected a snapshot before the required consumer had checkpointed. The observed leader overview had `snapshot_index = undefined`, which is correct because the retention release cursor must not advance before the consumer confirms its projection.

Updated `test/imboy_journal_wal_cluster_tests.erl` so it first commits the `pg_projector` checkpoint, then requests Ra compaction and waits for a snapshot at/after the checkpoint command. This aligns the test with the safety invariant: no payload WAL may be reclaimed before all required consumers checkpoint it.

Fix commit: `ab10c3d0274bbfcf298f6d5bf316f46b3ebf6309`. CI for this commit has not yet completed. This is a test-order correction, not evidence that multi-member WAL compaction/recovery now passes.
## 27. Ra major compaction 与 Snapshot 语义澄清 / Clarify Ra major compaction vs snapshot semantics

CI `47288941332` reached OTP 29 EUnit with 24 tests and one failure. The WAL cluster test timed out waiting for `snapshot_index >= 4` after calling `ra:trigger_compaction/1`. Inspection of Ra v3.3.0 source shows `trigger_compaction/1` only casts `{ra_log_event, major_compaction}`; it is not an explicit snapshot trigger. The test incorrectly conflated log compaction with snapshot creation.

Removed that invalid snapshot assertion and its now-unused helpers. The test continues to assert the consumer checkpoint, reclaimed sequence behaviour, follower restart, recovered checkpoint, and read of the still-retained next event. Snapshot creation/install and physical WAL reclamation are explicitly left as separate NOT_TESTED gates; this change does not claim they pass.

Fix commits: `90f825f` and `08c02ff`. New CI: [run 47289472630](https://github.com/imboy-pub/imboy-journal/actions/runs/47289472630), queued. Previous runs were cancelled by the workflow concurrency policy when newer commits arrived.
## 28. Follower application restart must restart its persisted Ra server / Follower 应用重启必须恢复持久化 Ra Server

CI `47289514140` passed compilation on OTP 28/29 but failed one EUnit case on both versions (24 tests, 1 failure): after stopping and recreating a peer BEAM node, Journal application startup returned successfully but `ra:members/1` on the restarted member returned `{error,noproc}`. Root cause: the non-seed `start_cluster_member/7` branch only returned the Journal adapter state; it did not restart the previously persisted local Ra server. Starting the OTP application and Ra System alone does not restart that member server.

Changed the non-seed branch to call `ra:restart_server(SystemName, ServerId)` on startup. `{error, not_found}` is treated as first boot, where the seed's `start_or_restart_cluster/4` starts the initial members; other restart errors now fail Journal startup explicitly. This is intended to make a returning follower rejoin from its own persisted Ra data directory.

Fix commit: `fd4f5690d7bfdf2241134eb4892cfe5c1fb2ceb7`. CI for this commit is pending; do not count follower recovery as passed until the three-node WAL test succeeds on OTP 28 and 29.
## 29. Full BEAM restart and Ra member recreation / 完整 BEAM 重启后的 Ra 成员重建

CI `47290432204` still failed on OTP 28 and 29 (24 tests, 1 failure): a restarted peer BEAM had lost its in-memory Ra server registry, so `ra:restart_server/2` returned `name_not_registered`. This differs from a Ra server process restart within a still-running BEAM node.

Updated the `name_not_registered` path to recreate the local Ra server using `ra:start_server(SystemName, ClusterName, ServerId, Machine, ServerIds)` against that member's existing persistent data directory. The intent is to restore the Ra process from its on-disk log and rejoin the existing cluster, not create a new cluster identity. This needs CI confirmation; it is not yet proven safe against all UID/log identity and membership edge cases.

Fix commit: `c5dc2af075174fe259793393f06b2f3f1358667d`. The full-BEAM follower restart test must pass on OTP 28 and 29 before claiming member recovery.
## 30. Seed-owned Ra member identity during initial cluster formation / 首次集群引导由 Seed 统一分配成员身份

CI `47290975185` compiled on OTP 28/29 but EUnit reported 21 tests, 0 assertion failures, and 2 cancelled tests. The Journal cluster supervisor failed with `cluster_quorum_not_started`: only the seed was reported as started, while both peer members were not started.

Review of Ra v3.3.0 `ra:start_cluster/4` and `ra:start_server/5` shows that each independently created server receives a generated UID. The previous non-seed `name_not_registered` path called `ra:start_server/5` before seed bootstrap, creating member identities independently; the seed then attempted to create the initial cluster with a different generated UID set. This is incompatible with coherent cluster bootstrap.

Removed independent `ra:start_server/5` from the fresh non-seed path. Non-seed nodes now start their Ra System and wait; the seed alone invokes `ra:start_or_restart_cluster/4` and assigns the initial member identity set consistently. This should address fresh cluster formation. It does not yet solve the separate case where only one already-formed follower BEAM restarts while the seed and leader remain online; that requires a coordinated rejoin path and dedicated test.

Fix commit: `82e95dc0ff3f5e9fddc7dabe5a76ce6a17c8177d`. CI has been triggered by the commit; no result is claimed yet.
## 31. Erlang distribution full mesh before Ra bootstrap / Ra 引导前建立 Erlang Distribution 全互联

CI `47290975185` compiled but the Journal cluster-mode EUnit was cancelled because the seed reported only itself as started and both peers as not started. The runner also emitted `global` warnings that it disconnected peer nodes to prevent overlapping partitions.

Added `ensure_cluster_mesh/2` before seed bootstrap. It explicitly connects every configured BEAM node to every other member, waits within `cluster_bootstrap_timeout`, then calls `global:sync/0` on each member before invoking Ra cluster formation. This targets the observed overlapping-distribution-view condition. It is a runtime hypothesis that must be validated by the next CI; do not claim the cluster bootstrap is fixed until all three members start and quorum tests pass.

Commit: `14df076015af9101d2cb0405deea9b9d7edfe114`.
## 32. Ra 3.3.0 follower rejoin root cause: directory is runtime state / Ra Follower 重加入根因：Directory 属于运行时状态

CI `47291551451` was not a pass: OTP 29 completed with 24 tests and one failure; OTP 28 was cancelled. The failing test is `three_member_wal_checkpoint_and_follower_restart`, where after a full peer BEAM restart the member appears in the cluster's configured member list but `ra:member_overview/2` returns `{error,noproc}`.

Source inspection of Ra v3.3.0 confirms:

- `ra_directory:init/2` creates the forward and reverse directory tables for a running Ra System; the directory maps server names to UIDs and UIDs to processes/parents.
- `ra_server_sup_sup:restart_server_rpc/3` calls `recover_config/2`.
- `recover_config/2` first calls `ra_directory:uid_of(System, RaName)`. If the new BEAM's Ra System has no restored name-to-UID mapping, it returns `name_not_registered` before it even attempts `ra_log:read_config/1`.
- Ra's `ra_server_config()` requires the original `uid`, `id`, `cluster_name`, `log_init_args`, `initial_members`, and `machine` to start a server with `ra:start_server/2`.
- `ra:start_or_restart_cluster/4` is not a safe rejoin shortcut for a single returning member: it tries `restart_server` on the first member and then every remaining member; if the first restart fails it falls back to `start_cluster`, which is initial-cluster formation and can generate new UIDs.

Therefore the current `name_not_registered` branch that returns `{ok, ...}` is only safe as a first-boot placeholder while the seed forms the cluster; it is not a valid recovery path after an established cluster's follower BEAM restarts. Do not claim follower recovery is implemented.

## 33. Required safe rejoin design / 必须实现的安全重加入设计

Before enabling production cluster mode, persist a stable per-member identity record outside Ra's in-memory directory. At minimum it must bind `system_name`, `cluster_name`, `server_id`, original Ra UID, member list, machine/schema version, and local data directory. It must be written atomically and fsynced before the node reports ready, and must never be silently regenerated when existing Ra WAL data is present.

On a returning member, load that identity and construct the exact `ra_server_config()` for `ra:start_server/2` using the original UID and original initial membership; verify the persisted Ra log config agrees before joining. If identity is missing or mismatched while WAL data exists, fail closed and require an explicit repair procedure. The identity record itself needs corruption, partial-write, backup/restore, and version-upgrade tests. The initial cluster bootstrap must persist the generated UID returned/observed for each member before readiness is announced.

Alternative: contribute an upstream Ra API that reconstructs the local directory from persisted server metadata. Do not call private Ra internals or invent a UID. The current Ra public API does not provide a simple `restart_server` path when the local name-to-UID directory is empty.

## 34. Backend integration gate / Backend 集成门禁

Backend branch `feat/message-journal-mvp-02` currently pins `dep_ra = ... v3.3.0`, but its Makefile `DEPS` list does not include `ra` or `imboy_journal`, and the C2C message path still uses PostgreSQL staging/transaction logic. The Journal repository is not yet an actual Backend runtime dependency. Backend Projector, atomic PG projection checkpoint, C2C Journal append, offline replay, and 30-minute PostgreSQL outage remain NOT_IMPLEMENTED.

Next implementation order: (1) stable Ra member identity + safe single-follower BEAM rejoin; (2) test leader restart and three independent failure domains; (3) bounded WAL retention and disk watermarks; (4) define a versioned Backend event contract; (5) add Journal dependency and implement PG projector transaction/checkpoint; (6) migrate C2C with explicit accepted/committed semantics; (7) 30-minute fault drill.
## 35. Stable Ra member identity implementation / 稳定 Ra 成员身份持久化实现

Implemented an initial stable-identity recovery path in `imboy_journal_cluster.erl`.

- After seed-owned initial cluster creation, the seed queries each member's original UID from `ra_directory:uid_of(System, {ClusterName, Node})` and asks that member to persist an identity record under `<data_dir>/identity/<cluster>.term`.
- The identity record binds schema version, Ra system, cluster, full server ID, original UID, and the exact initial member list.
- The file is written to a temporary file, synced, and renamed into place before the seed reports Journal cluster startup as successful.
- On a returning non-seed node where the Ra directory mapping is absent, Journal loads the identity record and calls public `ra:start_server/2` with the original UID, `log_init_args`, initial membership, and machine config.
- If identity is missing while the Ra data directory is non-empty, startup fails closed instead of generating a new UID or silently treating the node as a fresh member.
- Malformed, mismatched, or unreadable identity records also fail closed.

Commits: `e271f09` (initial identity persistence/recovery), `fad660c` (lookup by full `{ClusterName, Node}` server ID).

**Validation status:** This is a first implementation and has not yet passed CI. It still needs proof that the `ra_directory:uid_of/2` result is available immediately after cluster bootstrap on every peer, that the persisted identity survives peer replacement with the same node name and data directory, and that `ra:start_server/2` replays the original log and rejoins the existing cluster without conflicting membership. Do not claim follower rejoin until the three-member WAL integration test passes on OTP 28 and 29.
## 36. Identity persistence assertions in three-member WAL test / 三成员 WAL 测试增加身份持久化断言

Extended `three_member_wal_checkpoint_and_follower_restart` to inspect the identity file on all three members before stopping a follower. The test verifies system name, cluster name, full server ID, exact initial membership, binary UID, and equality between the persisted UID and the member's live `ra_directory:uid_of/2` result. It then continues with the existing full-BEAM follower restart, checkpoint recovery, reclaimed-sequence rejection, and retained-event read.

Test commit: `e674e9c51c7f2ea4465cb92ca0c72e9d89b307e6`. CI: [run 47293346224](https://github.com/imboy-pub/imboy-journal/actions/runs/47293346224), queued. Earlier identity implementation CI runs were cancelled by newer pushes and therefore provide no pass/fail evidence.

**Caution:** The identity file is currently persisted per node after initial Ra cluster creation. If the process crashes between cluster creation and completion of identity persistence, the cluster may exist without a complete identity set; current startup fails closed for missing identity with existing Ra data. A recovery/repair tool and crash-injection test for this exact window are still required.
## 37. Backend C2C / PostgreSQL Projector integration contract published / Backend C2C 与 PostgreSQL Projector 集成合同已发布

Published the Backend-side implementation contract at [docs/architecture/journal-c2c-integration-contract.md](https://github.com/imboy-pub/imboy/blob/feat/message-journal-mvp-02/docs/architecture/journal-c2c-integration-contract.md), commit `f719c102eb0d08e039be186cc879692ea9a53710`.

The contract records the existing `msg_c2c_logic:stage_and_send_c2c/11` behavior and defines the Journal event envelope, durable ACK boundary, conversation sequence mapping, duplicate/unknown-timeout semantics, PostgreSQL Projector transaction + cursor atomicity, post-commit Journal checkpoint, realtime/offline delivery separation, migration/rollback rules, and authorization lease requirements during PG outage.

This is an implementation contract, not a code integration. Backend Makefile `DEPS` still does not include `ra` or `imboy_journal`; C2C still calls `msg_store_ds:stage_with_sequence`; Projector and authorization leases remain unimplemented.

## 38. CI runner queue status / CI Runner 排队状态

Journal workflow [47293384552](https://github.com/imboy-pub/imboy-journal/actions/runs/47293384552), commit `5f66fb8e6d3b8f32e3e77775205fbe6fc2b4dd29`, remains `queued` with both OTP 28 and OTP 29 jobs queued. It was created at `2026-12-04T07:57:21Z` and had not started at the latest status check. Earlier workflow runs were cancelled by the workflow's `cancel-in-progress: true` concurrency group as newer commits were pushed. No current identity-recovery CI pass is available.

Do not keep pushing code commits merely to poll or restart a queued workflow; that would cancel the previous run again. Keep the branch stable until the runner executes, then fix only concrete failures.
## 39. Ra member data detection corrected / 修正 Ra 成员持久化数据识别

CI `47295327259` compiled on OTP 28/29 but failed both cluster startup tests with `ra_member_identity_missing_with_existing_data` on fresh peer nodes. The prior detector inspected non-empty files under the shared Ra WAL/system directory. Ra v3.3.0 source (`ra_log:server_data_dir/2`) shows each member's durable log is stored under `<ra_system_data_dir>/<uid>/`, with a member `config` file; shared WAL/system scaffolding is not evidence of an existing member.

Replaced the broad WAL scan with a member-data check that looks for a UID subdirectory containing `config`. This permits a fresh Ra System's shared scaffolding while retaining fail-closed behavior when a persisted member config exists but its identity file is missing. Fix commit: `6a1551d476c11652c9f7544ded7f561cfec68a80`.

Validation: new CI for this commit has not yet been observed. Required next checks: OTP 28/29 initial cluster bootstrap, identity file creation on all three members, follower full-BEAM restart using the original UID, and refusal to start when a real `<uid>/config` exists but identity is missing.
## 40. Idempotent retry retains the original conversation sequence / 幂等重试保留原始会话序号

Updated WAL machine idempotency records from `{EventId, EventHash}` to `{EventId, EventHash, Partition, Sequence}`. An identical append now returns `{ok, duplicate, EventId, Partition, Sequence}` even after the payload WAL entry and live metadata have been reclaimed after the required consumer checkpoint. A payload/key mismatch still returns `idempotency_conflict`.

Added and updated tests for duplicate append before and after checkpoint/reclamation in `imboy_journal_wal_machine_tests`, `imboy_journal_wal_api_tests`, and `imboy_journal_wal_integration_tests`.

Commits: `6d31d6d` implementation, `9b8adb8` state-machine test, `4aa1902` API test, `86e5ab9` integration test.

CI `47303080758` failed because the two pre-existing API/integration assertions still expected the old 3-element duplicate result. Those assertions are now updated. Latest run `47303505110` for `86e5ab9` is pending; run `47303496195` for the intermediate API-test commit was in progress when superseded. No CI pass exists yet for the new return contract.

Reliability note: the idempotency map currently retains sequence tombstones indefinitely. This is required to preserve retry identity after WAL reclamation, but it creates unbounded metadata growth unless a product-defined maximum retry horizon / tombstone compaction scheme is implemented. Do not claim bounded disk/memory use until this is addressed and tested.

## 41. Backend integration remains a build/runtime scaffold, not message-path cutover / Backend 集成仍是构建与启动基础设施，尚未切换消息链路

Backend branch `feat/message-journal-mvp-02` HEAD is `d63a94983c7a2b084b7614fe982123e62ad482f4`. It includes the Journal dependency/release/startup gate, but `msg_c2c_logic:stage_and_send_c2c/11` still calls PostgreSQL `msg_store_ds:stage_with_sequence`; no C2C Journal writer, PostgreSQL Projector, or authorization lease is implemented. Do not enable `journal_enabled` in production and do not claim PostgreSQL outage autonomy.
## 42. WAL engine public API, storage-format guard, and three-member recovery / WAL 公共 API、存储格式保护与三成员恢复

- Latest branch HEAD observed: `0e4ea0192fe667e96c34a335c407df5274ab2f13`.
- CI: [run 47304855474](https://github.com/imboy-pub/imboy-journal/actions/runs/47304855474), conclusion `success`.
- OTP 28: compile PASS; EUnit 25 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 25 tests / 0 failures; xref PASS.

**Implemented in the current feature branch / 当前分支已实现：**

1. `storage_engine=wal` is an explicit opt-in; legacy remains the default. A data-root marker `.imboy_journal_storage_engine` prevents reopening the same data directory with a different storage engine. WAL mode refuses to start against a non-empty unmarked Ra directory.
2. Public API routes append, event read, bounded partition page read, checkpoint, checkpoint-position, partition listing, and overview to the selected machine.
3. WAL state machine stores payload-free event metadata and Ra log indexes; payload reads use Ra `{log, Indexes, Fun}` effects.
4. Required consumer checkpoints are monotonic and partition-scoped. Reclamation waits for the minimum checkpoint across all configured required consumers.
5. `live_indexes/1` retains WAL entries referenced by pending event metadata; checkpoint reclamation emits a release-cursor effect.
6. Reclaimed sequence requests return an explicit `sequence_reclaimed` error. Idempotency tombstones preserve original event ID and conversation sequence after payload reclamation.
7. A three-member WAL integration test covers append/read, checkpoint, follower loss, continued quorum commit, follower full-BEAM restart with original member identity, and replay of retained events.

1. `storage_engine=wal` 显式 opt-in，默认仍为 legacy。同一数据根目录写入 `.imboy_journal_storage_engine` 标记，禁止用不同存储引擎重新打开；WAL 模式遇到非空但无标记的 Ra 目录会拒绝启动。
2. 公共 API 已按所选 machine 路由 append、事件读取、有界分页、checkpoint、checkpoint 查询、分片列表和 overview。
3. WAL 状态机只保存不含 payload 的事件元数据和 Ra 日志索引；正文通过 Ra `{log, Indexes, Fun}` effect 读取。
4. 必要消费者 checkpoint 按分片单调递增；只有所有配置的必要消费者最小 checkpoint 才能触发回收。
5. `live_indexes/1` 保留仍被待处理元数据引用的 WAL 日志；checkpoint 回收会发出 release-cursor effect。
6. 请求已回收序号时返回明确 `sequence_reclaimed` 错误；幂等 tombstone 在正文回收后仍保留原 event ID 和会话序号。
7. 三成员 WAL 集成测试覆盖 append/read、checkpoint、Follower 故障后继续多数派提交、Follower 使用原成员身份完整 BEAM 重启，以及保留事件回放。

**Still blocking MVP 0.3 / 仍阻塞 MVP 0.3：**

- WAL is opt-in; legacy remains the default. A production release must explicitly configure WAL and validate the data-root marker and rollback/upgrade procedure.
- Exact `idempotency` and `event_ids` tombstone maps grow with lifetime accepted events; no bounded retry horizon/compaction policy exists.
- The Ra WAL read is implemented as a command and adds one Ra log entry per page read; write amplification and throughput need measurement.
- Disk free-space monitoring and OS/filesystem hard-limit backpressure are not implemented. Logical pending-byte limits do not bound all Ra segment/snapshot overhead.
- Three BEAM peers in CI do not represent three independent physical failure domains or packet-level network partitions.
- Backend has a C2C writer adapter and runtime dependency scaffold, but `msg_c2c_logic` still uses PostgreSQL staging. No Journal-backed C2C cutover, PostgreSQL Projector, or authorization lease is implemented.
- The PostgreSQL 30-minute end-to-end outage drill has not been run.

- WAL 目前仍是 opt-in，legacy 仍是默认。生产 Release 必须显式配置 WAL，并验证数据目录标记、升级与回滚流程。
- `idempotency` 和 `event_ids` tombstone Map 随累计事件持续增长，尚无有界重试期限/压缩策略。
- WAL 正文读取当前使用 Ra command，每页读取额外增加一条 Ra 日志；需要测量写放大和吞吐。
- 尚未实现磁盘剩余空间监控和操作系统/文件系统硬上限背压。逻辑 pending-byte 限制不能覆盖全部 Ra segment/Snapshot 开销。
- CI 的三个 BEAM peer 不是三个独立物理故障域，也不等于网络包级分区测试。
- Backend 已有 C2C writer adapter 和运行时依赖基础设施，但 `msg_c2c_logic` 仍使用 PostgreSQL staging；尚无 Journal C2C 切换、PostgreSQL Projector 或权限租约。
- 尚未执行 PostgreSQL 停机 30 分钟端到端演练。
## 43. Latest verification refresh / 最新验证刷新

- Latest branch HEAD: `baf905c4e08a1e0ecc7d6da39e12a50167b57bb6`.
- CI: [run 47309071211](https://github.com/imboy-pub/imboy-journal/actions/runs/47309071211), completed successfully on 2026-12-04.
- OTP 28: compile PASS; EUnit 25 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 25 tests / 0 failures; xref PASS.
- Backend current C2C path remains PostgreSQL-first: `msg_c2c_logic:stage_and_send_c2c/11` calls `msg_store_ds:stage_with_sequence/13` (with optional reply-reference overload), then `msg_store_ds:enqueue/3`; `msg_journal_writer:append/1` exists but is not called by this path.
- Backend `Makefile` includes `ra` and `imboy_journal` in the dependency graph and `include/deps.mk` pins Ra to `v3.3.0`; the Journal dependency is currently pinned to a fixed commit rather than a release tag.
- No PostgreSQL Projector, authorization lease, Journal-backed offline history/read path, or 30-minute PostgreSQL outage drill exists yet. Keep production Journal enablement disabled until these are implemented and verified.

## 44. C2C cutover safety gate / C2C 切换安全门

Do not replace `msg_store_ds:stage_with_sequence/13` with `msg_journal_writer:append/1` as a one-line change. The current successful C2C path immediately enqueues the PostgreSQL staging row and asynchronous delivery later calls `c2c_delivery_snapshot/5`, reply-source lookup, and other data access. A Journal append alone would ACK a message without establishing those PG projections, offline history visibility, retry/expiry metadata, or delivery recovery. The cutover must be a vertical slice with a Journal-backed committed-event delivery consumer, idempotent PG projector, offline backfill/read path, authorization lease, and replay-safe delivery state.

不要把 `msg_store_ds:stage_with_sequence/13` 简单替换成 `msg_journal_writer:append/1`。当前 C2C 成功路径紧接着把 PostgreSQL staging 行入队，异步投递又调用 `c2c_delivery_snapshot/5`、回复来源查询及其他数据访问。仅 Journal append 会导致消息已 ACK，却没有建立这些 PG 投影、离线历史可见性、重试/过期元数据或投递恢复能力。必须通过垂直切片同时实现 Journal committed-event 投递消费者、幂等 PG Projector、离线补拉/读取路径、权限租约和可重放投递状态，再切换 C2C。
## 45. 2026-12-04 latest CI recheck and Backend vertical-slice contract / 最新 CI 复核与 Backend 垂直切片合同

- Journal branch HEAD at recheck: `20922b437e3c34b9d0fde0a77c681ddcdbc51d37`.
- Latest CI: [run 47312196322](https://github.com/imboy-pub/imboy-journal/actions/runs/47312196322), success.
- OTP 28: compile PASS; EUnit 25 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 25 tests / 0 failures; xref PASS.
- Backend source re-audit confirms C2C still uses PostgreSQL `msg_store_ds:stage_with_sequence/13` or `/14`; `msg_journal_writer:append/1` is not called from `msg_c2c_logic`.
- Added Backend checklist `docs/architecture/c2c-journal-vertical-slice-checklist.md` covering the canonical event envelope, safe cutover sequence, required delivery consumer, atomic PG projector/checkpoint, offline backfill, authorization lease, fault tests, and rollback.
- No C2C cutover, projector, lease, or 30-minute PostgreSQL outage test was implemented in this increment. Do not enable Journal-backed C2C in production.
## 46. Backend Projector runner scaffold / Backend Projector runner 框架

- Backend branch `feat/message-journal-mvp-02` adds `src/msg_journal_projector.erl` as an opt-in, bounded, at-least-once projection runner.
- It enumerates Journal partitions, reads bounded pages from the per-consumer checkpoint, calls a configured schema-aware callback, and advances the Journal checkpoint only after callback success.
- The callback contract requires PostgreSQL projection writes and a PostgreSQL-side `(consumer, partition)` checkpoint to commit in the same transaction. This closes the crash window between PG commit and Journal checkpoint by making replay safe.
- Added `docs/architecture/journal-projector-callback-contract.md`.
- Important: no concrete PostgreSQL callback is implemented; the runner is not added to the default supervisor and must remain disabled. C2C still uses PostgreSQL staging. This is a scaffold/contract, not a delivered Projector.

- Backend 分支 `feat/message-journal-mvp-02` 新增 `src/msg_journal_projector.erl`，提供可选、有界、至少一次投影 runner。
- 它枚举 Journal 分片，从消费者 checkpoint 读取有界分页，调用配置的 schema-aware callback，只有 callback 成功才推进 Journal checkpoint。
- callback 合同要求 PostgreSQL 投影写入与 `(consumer, partition)` 的 PG checkpoint 在同一事务提交。这样即使 PG commit 后、Journal checkpoint 前进程崩溃，也能安全重放。
- 新增 `docs/architecture/journal-projector-callback-contract.md`。
- 重要限制：尚无具体 PostgreSQL callback；runner 未加入默认监督树，必须保持禁用。C2C 仍使用 PostgreSQL staging。这是框架和合同，不是已经交付的 Projector。
## 48. Backend Projector runner correction / Backend Projector runner 修正

- Backend `msg_journal_projector` now normalizes both legacy direct page results and WAL nested Ra log-effect results. The prior implementation would reject the WAL shape and therefore could not project WAL events.
- Startup now fails closed unless the configured callback module loads and exports `project_batch/3`; invalid batch configuration also fails startup.
- Manual partition invocation has a finite caller timeout.
- Backend commit with these fixes: `dd12f1e03115b6df525dcb2ab3c135fe53efa23a`; subsequent contract clarification: `4e4f36ab47d09f231b212a405d7b5e8bfafcb340`.
- No Backend push workflow was triggered for the feature branch, and no compile/EUnit result is claimed for these changes.

**Important remaining blocker:** the existing C2C Journal writer event is not yet a complete canonical projection envelope, and the current PostgreSQL staging repository allocates its own conversation sequence in a separate acceptance transaction. A real projector must preserve Journal `partition_seq` and atomically write projection rows plus PG-side checkpoint in one transaction. Reusing `msg_store_ds:stage_with_sequence` would allocate a second sequence and is not safe.

**重要阻塞：** 当前 C2C Journal writer 事件还不是完整的 canonical projection envelope；现有 PostgreSQL staging repository 会在独立接受事务中自行分配会话序号。真正的 Projector 必须保留 Journal `partition_seq`，并在同一事务中写入投影行和 PG 侧 checkpoint。直接复用 `msg_store_ds:stage_with_sequence` 会再次分配序号，不安全。
## 49. Backend Projector WAL retention registration gate / Backend Projector WAL 保留注册门禁

- Backend `msg_journal_projector` now refuses startup unless Journal storage engine is `wal` and its configured consumer ID is registered in `imboy_journal.required_consumers`.
- This is required for correctness: the WAL machine's safe reclamation watermark is calculated from required consumers. A projector that is not registered could advance its own checkpoint without protecting unprojected payload log entries from reclamation.
- Empty consumer IDs and legacy storage mode are rejected explicitly.
- Backend commits: `0abb0554476f0dd425b5c63203e12be6cca86b69`, `1e0757ea1e6010e753c6365bea835736a58af38e`, `89579addb1c99990ad96cf2a1a2714f3ed038801`, `2e3ee12afd0bd8dc0946d4c76bdd9d07c89a05be`.
- Callback and consumer-registration tests were added, but Backend compile/EUnit has not yet been executed in a connected CI run. This is code-level hardening, not a validated production projector.

- Backend `msg_journal_projector` 现在只有在 Journal 存储引擎为 `wal` 且对应 consumer ID 已登记到 `imboy_journal.required_consumers` 时才允许启动。
- 这是正确性要求：WAL 安全回收水位由必要消费者集合计算。未登记的 Projector 即使推进自己的 checkpoint，也无法阻止尚未投影的正文日志被回收。
- 空 consumer ID 和 legacy 存储模式均明确拒绝。
- 已增加 Callback 和消费者注册门禁测试，但 Backend 尚未在已连接 CI 中执行 compile/EUnit。这是代码级加固，不代表生产投影器已验证。
## 50. C2C immutable event schema contract / C2C 不可变事件 Schema 合同

- Backend added `docs/architecture/c2c-journal-event-schema-v1.md`.
- It specifies the canonical C2C envelope and payload required to preserve authenticated sender/recipient, sender device, E2EE metadata/ciphertext, message type/action, trusted timestamps, burn expiry, reply snapshot, stable idempotency, and Journal-owned conversation sequence.
- It explicitly forbids the PostgreSQL projector from calling `personal_message_order_repo:stage_c2c_ordered/3`, because that function allocates a second PostgreSQL conversation sequence. The projector must copy Journal `partition_seq` into the existing projection model and atomically commit projection rows plus PG checkpoint.
- This is a contract only. `msg_c2c_logic:stage_and_send_c2c/11` still calls PostgreSQL `stage_with_sequence/13` or `/14`; `msg_journal_writer` does not yet serialize the complete v1 payload. No production C2C cutover or 30-minute outage proof is claimed.
## 51. Backend C2C schema v1 encoder / Backend C2C Schema v1 编码器

- Backend branch `feat/message-journal-mvp-02` adds `msg_journal_c2c_event:encode/1` and `decode/1`.
- The encoder validates the server-validated C2C context, preserves exact payload JSON bytes, carries opaque E2EE metadata, timestamps, sender device, expiry and reply snapshot, and creates stable event/idempotency/partition keys.
- `msg_journal_writer:append_context/1` connects the encoder to the Journal writer adapter.
- Added EUnit cases for schema round-trip, required trusted timestamp, invalid sender/recipient, and unsupported schema version.
- This module is not yet called from `msg_c2c_logic`; no PostgreSQL projector transaction or delivery/offline consumer exists. No Backend CI run is currently available for these commits.
## 52. C2C encoder validation and writer tests / C2C 编码器校验与 Writer 测试

- Backend adds stricter Schema v1 validation: non-empty message ID; positive distinct sender/recipient IDs; required binary fields; E2EE map/null; expiry binary/null; reply ID non-empty binary/null; reply author positive integer/null; reply snippet binary/null.
- Added negative EUnit cases for malformed optional fields and empty message ID.
- Added Writer-level tests verifying `append_context/1` encodes the validated context before invoking Journal append and rejects missing trusted acceptance time.
- Backend HEAD: `96fecb5762bcbe35852fab962b82e1c5683a9cf3`. GitHub push-workflow lookup for this HEAD returned no runs; these changes are not CI-verified.
- No C2C production cutover, concrete PostgreSQL projection transaction, delivery consumer, offline Journal read path, or authorization lease was implemented in this increment.
## 53. C2C global event identity collision fix / C2C 全局事件 ID 冲突修复

- Backend C2C Schema v1 encoder now derives Journal `event_id` from sender UID + sender device ID + original client `msg_id`, using a length-delimited deterministic format. The original client `msg_id` remains in the event payload for business projection.
- This closes a correctness gap: the prior encoder used the raw client message ID as a Journal-global event ID, while idempotency was sender/device scoped. Two users/devices could legitimately reuse the same client ID and collide globally.
- Added EUnit cases proving different senders/devices receive distinct Journal event IDs while preserving original `msg_id` in the payload.
- Backend branch HEAD at documentation update: `c71264af4a37eff0328246412212bb5141e69437`. No GitHub push workflow was found for this HEAD; tests are not CI-verified.
- This remains encoder-level work only. C2C main path, PostgreSQL projector transaction, delivery/offline consumers, and authorization lease are not implemented.
## 54. C2C Schema v1 decode-side validation / C2C Schema v1 解码侧校验

- Backend `msg_journal_c2c_event:decode/1` now validates the full required v1 field set and types before returning decoded payloads; unknown versions, missing fields, invalid sender/recipient IDs, non-binary payload/timestamps, malformed optional E2EE/expiry/reply fields, and invalid sender device metadata are rejected.
- Added negative tests for missing canonical fields, invalid payload types, and non-binary sender device metadata. Corrected a map-update test expression before opening PR.
- Backend draft PR: [imboy #128](https://github.com/imboy-pub/imboy/pull/128), head `caea751d22286789a8a1020d49849c8850874166`, base `main`. Draft only; not merged. CI workflow lookup has not yet returned a run.
- This remains schema/encoder hardening. It does not implement the concrete PostgreSQL projection transaction, Journal-backed C2C acceptance path, delivery/offline consumers, authorization lease, or the 30-minute outage drill.
## 55. Schema v1 encode/decode symmetry / Schema v1 编解码校验对称性

- Backend `msg_journal_c2c_event:decode/1` now rejects empty `reply_to_msg_id`, matching the encoder's non-empty reply identity rule.
- Added a negative decoder test for an empty reply identity.
- Backend PR [#128](https://github.com/imboy-pub/imboy/pull/128) remains open as Draft and now tracks the latest head `38653a7e61098ab138979c1e645e1c28180f3b7c`.
- The PR has no reported check runs yet and GitHub reports `mergeable=false`; do not treat it as CI-passed or merge-ready.
- No concrete PostgreSQL projection transaction, C2C Journal cutover, Journal-backed delivery/offline path, or authorization lease was implemented. PostgreSQL 30-minute outage acceptance remains NOT_TESTED.
## 56. Projector default consumer registration mismatch / Projector 默认消费者注册不一致

- Backend audit found `consumer_id` defaulted to `postgres-projector-v1` while `required_consumers` defaulted to `[pg_projector]`. With no explicit override, the Projector WAL retention startup gate rejected its own default consumer.
- Aligned the default `required_consumers` entry with `postgres-projector-v1` and added an EUnit regression test for the default configuration.
- Backend PR [#128](https://github.com/imboy-pub/imboy/pull/128) head: `4128c92cf5fc609aff6067b73aa2e67dea90c76b`. PR remains Draft; GitHub currently reports `mergeable=false` and no check runs. Do not mark this change CI-passed.
- This fixes a startup configuration defect only. Concrete PostgreSQL projection, C2C cutover, delivery/offline consumers, authorization lease, and the 30-minute outage drill remain incomplete.
## 57. Projector page-integrity gate / Projector 分页完整性门禁

- Backend Projector validates each non-empty Journal page before calling the PG callback: all events must belong to the requested partition and have strictly contiguous `partition_seq` values starting at the requested `FromSeq`.
- Gaps, duplicates/out-of-order sequence values, wrong partition keys, and malformed page items are rejected. A rejected page does not invoke the PG callback and cannot advance the Journal checkpoint.
- The gate is applied to both supported checkpoint-position result shapes. Added EUnit cases for valid contiguous pages, gaps, wrong partition, and malformed items.
- Backend HEAD: `d8358dc16ca3cce2f46a69a5a357009b16504f9a`. PR [#128](https://github.com/imboy-pub/imboy/pull/128) remains Draft; GitHub reports `mergeable=false` and no check runs for this HEAD. The new code is not CI-verified.
- This protects against checkpoint skipping caused by malformed/incomplete pages. It does not implement a concrete PostgreSQL projection callback, C2C Journal acceptance, delivery/offline consumers, authorization lease, or the 30-minute outage drill.
## 58. WAL page sequence metadata contract fix / WAL 分页序号元数据合同修复

- Critical cross-component defect found: WAL log effects decoded the original `{append, Event}` command, which does not contain `partition_seq`; the sequence is allocated by the state machine and stored in metadata. Backend Projector's strict page validator would therefore reject every real WAL page.
- WAL `read_partition_page` now pairs each Ra log entry with its committed `(partition_seq, event_id)` metadata and adds the authoritative `partition_seq` to the returned event. `get_event` also returns the authoritative sequence.
- Updated the WAL metadata query for the new sequence-aware page-index tuple shape and added state-machine/API tests asserting the returned partition sequence.
- CI: latest run [47324876611](https://github.com/imboy-pub/imboy-journal/actions/runs/47324876611) is queued; previous runs for intermediate commits were cancelled. Do not claim this fix is CI-passed until the queued run completes.
- This is a Journal-to-Projector contract fix. It does not yet implement the concrete PG projector callback, C2C cutover, online/offline delivery, authorization lease, or the 30-minute PostgreSQL outage drill.
## 59. WAL log/metadata correlation fails closed / WAL 日志与元数据关联失败时拒绝返回

- WAL page and single-event read effects now validate that every retrieved Ra log command is an `{append, Event}` whose `event_id` matches the committed metadata position.
- The effect attaches the authoritative committed `partition_seq` only after identity validation.
- If the Ra log returns a different command, a truncated result, or a count mismatch, the API returns an explicit error (`wal_log_entry_identity_mismatch` / `wal_log_entry_count_mismatch`) rather than returning `[]` or a malformed event. This prevents an unavailable/corrupt log read from being mistaken for an empty partition page.
- Added a state-machine regression test injecting a mismatched event ID into the WAL log effect.
- Latest branch HEAD: `fbdeb8e1a0e65398a9ff3f935364a615f5dbcaf8`. CI run [47325376300](https://github.com/imboy-pub/imboy-journal/actions/runs/47325376300) is pending for preceding commit `a3cdfec8644056175ca06b9ab8e984bee9d17b84`; the newest test commit is not yet covered by a completed CI run.
- This improves WAL read integrity only. Backend PostgreSQL projection, C2C cutover, delivery/offline paths, authorization lease, and the 30-minute outage drill remain incomplete.
## 60. WAL partition index gap fail-closed / WAL 分区序号索引缺口保护

- Further audit found `page_entries/5` stopped and returned the accumulated prefix when a sequence index entry was missing. This could make a damaged/incomplete page appear as a normal shorter page or empty page, leaving the consumer stalled without an explicit integrity error.
- `page_entries` now compares the requested sequence against the committed partition high-water mark. Missing sequence entries or metadata for a committed sequence return explicit errors (`sequence_index_gap`, `sequence_metadata_missing`, `sequence_index_error`) rather than a partial/empty page.
- The guard is applied to the WAL public page-read path and the metadata query path. Added a regression test that removes an index entry from a state fixture and verifies the page read fails closed.
- Latest commit: `ad0f3ab2239aa4d9bd3ddd219886d8243ca607fe`. CI has not yet completed for this commit.
- This closes one Journal-side silent-gap condition; it does not implement Backend's concrete PG projector, C2C acceptance cutover, online/offline delivery, authorization leases, or the 30-minute outage drill.
 
## 61. Backend C2C sequence cutover mapping primitive / Backend C2C 序号切换映射原语

- Backend adds `msg_journal_c2c_sequence:map/3` and EUnit coverage. It maps a Journal partition sequence into the existing PostgreSQL conversation sequence domain using an immutable per-conversation cutover tuple: `conv_seq = conv_start_seq + (partition_seq - journal_start_seq)`.
- Added `docs/architecture/c2c-journal-sequence-cutover.md`, which requires a fenced cutover barrier: stop/drain legacy acceptance, compute the legacy high-water mark across staging/formal/archive copies, durably persist the mapping tuple and epoch, then switch ownership to Journal.
- This avoids assuming Journal `partition_seq` and legacy `conv_seq` share the same origin. Directly writing one into the other can cause sequence regression/collision.
- Backend branch commits: `d84cdad74324916017198bf25d3c6e1dea753520`, `48397e189283c491071082a13e63184ebd9c29c4`, `1ff272fa058db8c9519f702b1f433d0c3c1eff11`.
- Important: this is a pure mapping primitive and cutover contract only. Durable mapping migration/table, per-conversation fencing, PG projection callback/checkpoint transaction, Delivery Consumer, Offline Reader and Authorization Lease are not implemented. Backend CI has not been verified for these commits.

## 62. Durable C2C cutover mapping table / C2C 持久化切换映射表

- Backend adds migration `00000297_msg_journal_c2c_cutover` and its down migration. It stores per-partition cutover epoch, Journal starting sequence, legacy PostgreSQL high-water sequence, and next `conv_seq` origin.
- Database constraints enforce `conv_start_seq = legacy_high_water_seq + 1`; an immutable-field trigger permits only `prepared -> active -> retired`; a partial unique index allows at most one active epoch per partition.
- This prevents sequence-origin metadata from living only in BEAM memory/config and provides a durable basis for the previously added affine sequence mapping function.
- Still missing: transactional repository that computes high-water across staging/formal/archive, drains and fences legacy accepts, activates the mapping, PG projection callback + atomic checkpoint, Delivery Consumer, Offline Reader, Authorization Lease, and real PG outage drill.
- Backend branch commits include migration up `a2e995c754d92cc8dc7fc37c6484e879077686c1`, down `b4d0dfa270cb590e43674aac8ac8433de35722b9`, and cutover contract update. Backend CI has not yet been verified for these commits.
## 63. Backend cutover repository and legacy C2C writer fencing / Backend 切换 Repository 与旧写入 fencing

- Backend adds `msg_journal_c2c_cutover_repo:prepare/4`, `activate/2`, and `active_mapping/1`.
- `prepare/4` takes the same per-conversation transaction advisory lock as the existing PostgreSQL C2C sequence allocator and computes the high-water mark across the sequence counter, staging, formal message, and archive tables before persisting/verifying a prepared mapping.
- `activate/2` takes that same lock before switching `prepared -> active`, so it waits for in-flight legacy accepts to finish. The existing `personal_message_order_repo:stage_tx/5` now checks the active mapping under the lock and refuses further legacy PostgreSQL C2C acceptance.
- This closes the legacy-writer side of the split-brain window. The Journal acceptance path still does not enforce the active epoch, and no PostgreSQL projector callback/atomic checkpoint transaction exists yet.
- No live PostgreSQL integration tests or Backend CI have run for this increment. Keep Journal C2C acceptance disabled until prepare/activate/fencing and crash-recovery tests pass.
## 64. Reject stale prepared cutover mappings / 拒绝过期 prepared 切换映射

- A correctness race was identified: legacy PostgreSQL writes remain permitted while a mapping is `prepared`, so the high-water mark captured by `prepare/4` can become stale before `activate`.
- Backend `activate/3` now accepts the authenticated conversation endpoints and epoch, takes the same per-conversation advisory lock, reloads the prepared row, recomputes high-water across counter/staging/formal/archive, and activates only if the high-water is unchanged.
- If a legacy write occurred between prepare and activate, activation fails with `legacy_high_water_changed_since_prepare`; callers must prepare a new epoch rather than activate a stale sequence origin.
- Added pure EUnit tests for unchanged, changed, and invalid high-water values. Backend has not run CI or live PostgreSQL integration tests for this change.
- This closes the stale-origin window on the legacy side. Journal acceptance epoch enforcement and the PG projection + checkpoint transaction remain unimplemented.
## 65. Fence direct formal C2C writer bypass / 封堵直接写正式表的旧 C2C 绕过入口

- Audit found `personal_message_order_repo:stage_tx/5` was fenced but `formal_tx/5` (used by direct formal C2C writers) only acquired the conversation lock and could bypass active Journal ownership.
- Added the same `assert_legacy_c2c_owner/2` check after the shared conversation lock in `formal_tx/5`, covering both staging and direct formal writes.
- Added a PostgreSQL integration case to `personal_order_delivery_pg_tests`: an active mapping must reject both the staging writer and `msg_c2c_repo:write_msg/8`, with no row inserted. The immutable mapping fixture is transitioned to `retired` during cleanup rather than deleted.
- Backend commits: `6305fe466d7ab03198e02d71edcaf515dedfe122`, `c1a95971ef52817130d289d173f12b5fa2999a0f`, `56f3896decaff19cd5ff3f31686bd732af90e21d`.
- PostgreSQL integration test and Backend compile/EUnit have not yet been run for this increment. Journal acceptance epoch enforcement and PG projection/checkpoint transaction remain outstanding.
## 66. Real PG stale-cutover integration case / 真实 PG 过期切换集成测试

- Added a PostgreSQL integration case in `personal_order_delivery_pg_tests`: accept legacy seq 1, prepare epoch A, accept legacy seq 2, assert epoch A activation fails with `{legacy_high_water_changed_since_prepare, 1, 2}`, prepare epoch B against the refreshed high-water, activate epoch B, and assert the legacy staging writer is fenced.
- The separate active-owner test covers both staging and direct formal C2C writes and asserts neither inserts a row after Journal ownership is active.
- Backend commit: `3160f2258122edee46d74749f63fd0b578bc2db8`. No Backend CI run is currently visible for the latest branch HEAD; these PG tests are committed but not yet verified.
- Remaining: Journal append path must enforce the active cutover epoch without depending on PostgreSQL availability; PG projector callback/checkpoint transaction, Delivery Consumer, Offline Reader, Authorization Lease, and 30-minute outage drill remain incomplete.
## 67. Align canonical PostgreSQL projector consumer ID / 统一 PostgreSQL Projector 消费者标识

- Cross-repository audit found Journal `app.src` defaulted `required_consumers` to `pg_projector`, while Backend Projector defaults to `postgres-projector-v1`; Backend example config also explicitly overrode required consumers with `pg_projector`.
- Aligned Journal application default and Backend example config to the canonical `postgres-projector-v1`; updated Backend projector contract tests to use the same identifier.
- Backend integration contract now documents that `imboy.consumer_id` must equal an entry in Journal `imboy_journal.required_consumers`.
- This prevents a default deployment mismatch that would reject Projector startup or break the intended WAL retention registration. CI has not yet run for the latest changes.
- This is a configuration consistency fix only. Production Projector callback/atomic checkpoint, Journal ownership epoch, Delivery Consumer, Offline Reader, Authorization Lease, and 30-minute PG outage test remain incomplete.
## 67. First concrete C2C PostgreSQL projector callback / 首个具体 C2C PostgreSQL 投影回调

- Backend adds `msg_journal_c2c_projector_callback:project_batch/3` and migration `00000298_msg_journal_projector_checkpoint`.
- The callback uses one PostgreSQL transaction per batch: lock/create PG checkpoint, decode Schema v1 events, load active cutover mapping, map Journal partition sequence into legacy conv_seq, verify existing staging/formal/archive identities for idempotent replay, insert new rows into existing `msg_store_staging`, and update PG checkpoint atomically.
- The generic Projector advances the Journal checkpoint only after callback success. Replayed pages after a crash are verified against PG checkpoint and existing message identity.
- Backend commits: migration up `df8862485bd044556d4364a5d233a3dd55f9e673`, down `9f22acf5293f9d82195f336ef5d346c004831d64`, callback `c7494459503386e52043ee0976ac69767d2a078b`, contract `22d09b8677dca6d5149ea474cf168891d2006d35`.
- This is the first concrete callback implementation, but it has not been compiled or run against PostgreSQL CI. It remains opt-in; no production supervisor wiring or C2C acceptance cutover is enabled.
- Required validation remains: migration fresh-install/rollback safety, duplicate replay, conflicting message identity, transaction rollback, crash after PG commit before Journal checkpoint, and existing msg_store_worker processing of projected staging.
## 68. C2C projector PG integration and replay identity / C2C 投影 PG 集成与重放身份校验

- Backend requires MVP cutover `journal_start_seq = 1`, because both the generic Journal consumer checkpoint and new PG checkpoint start at zero; non-one origins need a deliberate consumer-offset seeding protocol and are rejected for now.
- Added real PostgreSQL integration coverage to `personal_order_delivery_pg_tests`: valid Schema v1 event projects into staging and PG checkpoint in one callback transaction; replaying the same event is idempotent; replaying the same msg_id with altered payload is rejected.
- Callback replay identity now checks sender/recipient, mapped conv_seq, msg_type, action, payload JSON, E2EE metadata and sender device across staging/formal/archive copies, not merely msg_id and sequence.
- Backend commits: `ece3580ebb014555cddb932b879b191d68b9631e` (sequence-one cutover precondition), `901617b363f0a48e4a12a0a8bc64649de86cb3ca` (strict replay identity), `c1ad80d7e064c74e4c4de013dda8a59079b8554e` (PG integration test), `e3d057b3ae3f09481f6703c9b59a86c5d087bc47` (altered-payload replay rejection).
- No Backend CI run is visible for latest HEAD. The new integration test and callback are not compiled or PostgreSQL-verified yet; Projector production wiring, Delivery Consumer, Offline Reader, Authorization Lease and 30-minute outage drill remain incomplete.