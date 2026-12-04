# MVP 0.3 验收矩阵 / MVP 0.3 Acceptance Matrix

- **更新日期 / Updated:** 2026-12-04
- **状态 / Status:** 当前 Journal 候选局部验证通过；完整 MVP 0.3 待验收 / Scoped Journal checks passed; full MVP 0.3 acceptance pending
- **关联 / Related:** ADR-0001, ADR-0002, ADR-0004

## 中文

### 1. 证据与声明范围

本页的 PASS 只适用于明确列出的场景和候选，不代表完整产品验收。当前代码在基线 `728834e774390da36bea452dc6d7e9bba0a5dc04` 上尚未提交；该 SHA 不是候选测试提交。17 个源码、测试和构建文件的校验清单记录在会话外部证据 `../runtime/journal-candidate-sha256.json`，最终发布时必须与提交及 CI 结果绑定。

| 环境/检查 | 记录 |
|---|---|
| 日期与环境 | 2026-12-04；Debian 13.7；OTP 28.0 / ERTS 16.0；Rebar3 3.28.0；Ra 3.3.0 |
| 文件系统 | 工作区 `statfs`: `ext2/ext3`；实际 EUnit 数据在 `/tmp` tmpfs |
| 节点拓扑 | 同宿主机真实 BEAM VM，经 `127.0.0.1` Erlang distribution 通信；独立成员目录 |
| EUnit | PASS，退出 0；34 项，0 失败；14.506 秒；包含 warnings-as-errors 编译 |
| xref | PASS，退出 0；按 `rebar.config` 的检查范围 |
| OTP 29、新候选远端 CI | NOT_RUN；旧提交的结果不作为本候选证明 |
| 干净 Hex 依赖解析、Backend Release | NOT_RUN；此次 checkout 构建不能替代打包验收 |

本次使用官方 Hex 包的原版源码 checkout；SHA256 与官方 release 信息一致，记录在 `../runtime/journal-verified-hex/provenance.json`。Erlang HTTP 客户端访问 Hex registry 返回 503，因此没有把正常依赖解析标记为通过。`proper` 可选 `covertool` 插件下载有警告；测试和 xref 仍以退出码 0 完成，没有覆盖率通过声明。运行后恢复了经校验的四个运行依赖锁定值。

精确执行命令（工作目录为 Journal 仓库）：

```sh
. ../runtime/env.sh
REBAR_GLOBAL_CONFIG_DIR=../runtime/journal-rebar-global ../runtime/rebar-3.28.0/rebar3 eunit > ../runtime/journal-full-eunit.log 2>&1
REBAR_GLOBAL_CONFIG_DIR=../runtime/journal-rebar-global ../runtime/rebar-3.28.0/rebar3 xref > ../runtime/journal-xref.log 2>&1
```

| 外部证据文件 | SHA256 |
|---|---|
| `journal-candidate-sha256.json` | `23ccd1c43f80cc9d972b5dabe23a8ddaa82ff5f2e3d6d63f30be2b2d4b62d649` |
| `journal-full-eunit.log` | `a9822a7579b22f79a367f01b274a0ba6f1c5b1388e1bf973fcded5427a77d36c` |
| `journal-xref.log` | `1c402e89dec190740b6658ed872d4adeec144956d10ddc47ce16edb8059221e2` |
| `journal-identity-eunit.log` | `a6a922cde882b2dd4c6fbc1bf1989e6c7e3719bf1e6fb6be44097cab52989dd7` |

这些文件位于 `../runtime`，不提交临时日志；最终 PR/CI 需保留可访问的脱敏证据。下表测试模块均位于仓库 `test/`，名称省略共同前缀 `imboy_journal_` 与 `.erl`。34 项由 22 个 machine 测试、6 个 disk_guard 测试及 6 个真实 Ra 集成测试组成。

### 2. Journal 核心

| ID | 场景与预期 | 状态 | 证据/限制 |
|---|---|---|---|
| J-001 | 单成员独立 VM 重启后已确认事件可读 | NOT_RUN | 已测单成员 Ra System 重启见 J-009；三 VM 重启见 R-007 |
| J-002 | 幂等重复返回同一事件，不新增序号；冲突明确拒绝 | PASS | `machine_tests`, `storage_tests`；含回收后的去重 |
| J-003 | 同分片并发 append 的序号唯一且递增 | NOT_RUN | 当前测试验证确定性顺序，没有并发负载测试 |
| J-004 | 多分片并发和资源隔离 | NOT_RUN | 当前一个 Ra cluster；不承诺跨集群/业务全局顺序 |
| J-005 | 超大正文拒绝，不截断 | PASS | `machine_tests` |
| J-006 | 实际磁盘硬配额/ENOSPC 时拒绝且不丢已确认数据 | NOT_RUN | 没有填满宿主机或施加真实文件系统配额 |
| J-007 | 超时后迟到提交，查询/同键重试恢复原结果 | PASS | `storage_tests` 暂停真实 Ra 进程，原始 `ra:process_command` 超时后恢复；公开 API 重试为 duplicate |
| J-008 | 非法事件、未知 schema、保留字段拒绝 | PASS | `machine_tests`；六字段与 metadata/identifier 边界 |
| J-009 | 单成员 Ra System 停止/重启后可读 | PASS | `cluster_tests`, `storage_tests`；同 VM、真实文件、tmpfs |
| J-010 | 分片序号、全局消费页、条数/字节上限和 cursor 边界 | PASS | `machine_tests`, `storage_tests`；读取不增加 Ra last_index |
| J-011 | 事件/总正文/去重容量及回收批量上限 | PASS | `machine_tests`；分片数量上限已实现，本次没有单独的边界用例 |
| J-012 | 有界磁盘测量、过期/超时/缺失保护及 Leader 准入 | PASS | `disk_guard_tests`, `cluster_mode_tests`；真实目录与人工小预算，不等于 ENOSPC |

### 3. 三成员 Ra

| ID | 场景与预期 | 状态 | 证据/限制 |
|---|---|---|---|
| R-001 | 三成员实际 Ra 提交后返回 ACK | PASS | `cluster_mode_tests`, `cluster_quorum_tests`；同宿主机/tmpfs范围 |
| R-002 | Leader 退出后重新选举并继续提交 | PASS | `cluster_mode_tests` 确认目标为 Leader 后停止其 VM |
| R-003 | 一个 Follower VM 退出，多数派仍提交 | PASS | `cluster_quorum_tests` |
| R-004 | 网络隔离少数派，不返回 durable 成功 | NOT_RUN | 节点退出后的 quorum 丢失已测，不等于网络分区注入 |
| R-005 | Leader 本地写后、quorum 提交前精确崩溃 | NOT_RUN | 未注入该临界点 |
| R-006 | quorum 提交后指定两个成员故障的定点恢复 | NOT_RUN | 全 VM 退出/恢复已测，不替代该精确故障窗口 |
| R-007 | 全部三 VM 退出后从原目录恢复 | PASS | `recovery_tests`；先恢复两个非 seed，读取原事件并提交，再恢复 seed，UID 不变 |
| R-008 | Follower 文件损坏/截断及安全重建 | NOT_RUN | 不把身份表缺失回归当成完整磁盘损坏验收 |
| R-009 | 停止两个成员后剩余节点不成功确认 append | PASS | `cluster_mode_tests`；2000 ms 调用返回 timeout |
| R-010 | 初次引导保持未准备状态，身份同步后开放 | PASS | `cluster_mode_tests`；非 seed 的 `server_id` 拒绝、激活状态与随后 append |
| R-011 | 非空存储丢失身份时禁止重新创建空 cluster | PASS | `identity_tests`；Ra 启动前拒绝；测试修复原 UID 后读取并确认 duplicate |

### 4. Snapshot 与回收

| ID | 场景与预期 | 状态 | 证据/限制 |
|---|---|---|---|
| S-001 | Snapshot 创建期间崩溃并恢复 | NOT_RUN | 当前等待 Snapshot 完成后才停止 System |
| S-002 | Snapshot 安装中断不破坏旧状态 | NOT_RUN | 未执行 |
| S-003 | 慢消费者阻止释放所需正文 | PASS | `machine_tests`, `storage_tests`；PG=3、offline=0 时拒绝回收 |
| S-004 | 全部必要消费者确认后安全逻辑回收与恢复 | PASS | `storage_tests`；offline=1 后仅释放 seq 1，重启保留 seq 2/3 及 checkpoints；不证明物理空间立即释放 |
| S-005 | 不兼容旧原型格式明确拒绝 | PASS | `machine_tests`；旧 snapshot 和包含未知 schema/额外字段的旧 append 拒绝，不部分重放为成功；无迁移承诺 |
| S-006 | 元数据 Snapshot、live indexes 与正文恢复 | PASS | `storage_tests`；三条 32 KiB 正文不在机器状态内，Snapshot 完成后恢复；回收后再次恢复 |

### 5. PostgreSQL 与业务故障门

以下是端到端目标；独立的 Journal 测试不能替代这些场景。Backend 的定向 SQL/单元测试应在最终集成证据中另列。

| ID | 场景与预期 | 状态 |
|---|---|---|
| P-001 | PostgreSQL 停机满 30 分钟，durable 接收与实时投递继续 | NOT_RUN |
| P-002 | 接收方离线仍可接受，稍后可补拉 | NOT_RUN |
| P-003 | PG 恢复，Projector 自动从 checkpoint 追平 | NOT_RUN |
| P-004 | PG 提交后 Projector 崩溃，重放无逻辑重复 | NOT_RUN |
| P-005 | PG 提交结果未知时，投影/收据/checkpoint 原子且重试安全 | NOT_RUN |
| P-006 | 恢复期间持续聊天，积压逐步减少 | NOT_RUN |
| P-007 | Projector 长期失败，有界退避和资源占用 | NOT_RUN |
| P-008 | Journal 达上限时实际客户端明确失败，不谎报成功 | NOT_RUN |
| A-001 | 有效权限租约下，停库期间仅允许策略内聊天 | NOT_RUN |
| A-002 | 租约到期拒绝需新授权的操作 | NOT_RUN |
| A-003 | 无权威状态时敏感操作 fail-closed | NOT_RUN |
| A-004 | 隔离节点在撤权传播/租约上限内停止旧权限 | NOT_RUN |
| A-005 | 篡改租约或部署实例不匹配拒绝 append | NOT_RUN |

### 6. 仍需遵守的证据规则

全量 WebSocket 业务迁移须逐 action 记录 handler、PG 依赖、持久化等级、幂等/分片键、失败语义和用例；见 [事件盘点](../integration/WEBSOCKET-EVENT-INVENTORY.md)。当前普通 C2C 范围不能代表全部事件。

每次故障验收必须绑定最终提交（未提交阶段用基线加源码清单），记录版本、OS/文件系统、命令和退出码、故障步骤、事件 ID/数量、Journal/消费者位置及日志校验和。状态仅允许 NOT_RUN、PASS、FAIL、BLOCKED、WAIVED_WITH_REASON；豁免不把未测试的持久性变成 PASS。主机断电、物理磁盘写满、三个独立故障域和生产容量目前均未验收。

## English

### 1. Evidence and claim boundary

PASS applies only to the named scenario and candidate, not to complete product acceptance. The tested code was an uncommitted working tree based on `728834e774390da36bea452dc6d7e9bba0a5dc04`; that SHA is not a candidate test commit. The 17-file source/test/build manifest is external session evidence at `../runtime/journal-candidate-sha256.json`. Bind it to the final commit and CI results before release.

The run took place on 2026-12-04 with Debian 13.7, OTP 28.0 / ERTS 16.0, Rebar3 3.28.0, and Ra 3.3.0. Workspace `statfs` reports `ext2/ext3`; actual EUnit data resides on `/tmp` tmpfs. Real BEAM VMs share one host, use independent member directories, and communicate through loopback Erlang distribution.

EUnit, including warnings-as-errors compilation, passed **34 tests / 0 failures in 14.506 seconds**, exit 0. xref passed with exit 0 using the checks configured in `rebar.config`. OTP 29 and remote CI for this candidate, clean Hex resolution, and Backend Release packaging remain **NOT_RUN**; old-commit results and checkout builds do not satisfy those gates.

The exact commands and evidence SHA256 values are listed above. Artifacts reside outside the repository under `../runtime`; temporary logs are not committed, and final PR/CI evidence must remain accessible and sanitized. The run used unmodified official Hex package checkouts verified against official release SHA256 values; provenance is in `journal-verified-hex/provenance.json`. Normal registry access returned HTTP 503. The optional `covertool` plugin used by `proper` emitted download warnings, but EUnit and xref completed with exit 0. No coverage pass is claimed. Verified pins for four runtime dependencies were restored afterward.

Module names below are under `test/`, omitting their common `imboy_journal_` prefix and `.erl` suffix. The suite comprises 22 machine tests, 6 disk-guard tests, and 6 real Ra integration tests.

### 2. Journal core

| ID | Scenario and expectation | Status | Evidence/limit |
|---|---|---|---|
| J-001 | Acknowledged event survives a standalone single-member VM restart | NOT_RUN | Single-member Ra System restart is J-009; three-VM restart is R-007 |
| J-002 | Duplicate returns the same event without new sequence; conflicts fail explicitly | PASS | `machine_tests`, `storage_tests`, including deduplication after reclamation |
| J-003 | Concurrent appends within one partition receive unique increasing sequences | NOT_RUN | Deterministic sequencing is tested, concurrent load is not |
| J-004 | Concurrent partitions and resource isolation | NOT_RUN | One Ra cluster currently; no cross-cluster/business total-order promise |
| J-005 | Oversized payloads are rejected, never truncated | PASS | `machine_tests` |
| J-006 | Actual filesystem quota/ENOSPC rejects writes without losing accepted data | NOT_RUN | No host disk fill or real filesystem quota was injected |
| J-007 | Late commit after timeout is resolved through lookup/same-key retry | PASS | `storage_tests` suspends real Ra, times out raw `ra:process_command`, resumes, then observes public retry as duplicate |
| J-008 | Invalid event/schema/reserved fields are rejected | PASS | `machine_tests`; six-field schema and metadata/identifier bounds |
| J-009 | Single-member Ra System stop/restart retains events | PASS | `cluster_tests`, `storage_tests`; same VM, real files on tmpfs |
| J-010 | Partition sequencing, global feed, count/byte limits, and cursor boundaries | PASS | `machine_tests`, `storage_tests`; reads do not grow Ra last_index |
| J-011 | Event/aggregate-payload/dedup and compaction-batch budgets | PASS | `machine_tests`; partition-count cap is implemented but has no dedicated boundary case in this run |
| J-012 | Bounded measurement, stale/timeout/missing guard refusal, Leader admission | PASS | `disk_guard_tests`, `cluster_mode_tests`; real directories and artificial small budgets, not ENOSPC |

### 3. Three-member Ra

| ID | Scenario and expectation | Status | Evidence/limit |
|---|---|---|---|
| R-001 | ACK follows actual three-member Ra commit | PASS | `cluster_mode_tests`, `cluster_quorum_tests`; same-host/tmpfs scope |
| R-002 | Leader exit triggers election and further commits | PASS | `cluster_mode_tests` confirms leadership before stopping that VM |
| R-003 | One follower VM exits; quorum still commits | PASS | `cluster_quorum_tests` |
| R-004 | Network-isolated minority never returns durable success | NOT_RUN | Quorum loss after node exits is tested, not a network partition |
| R-005 | Precise crash after leader local write but before quorum commit | NOT_RUN | That write boundary was not injected |
| R-006 | Targeted two-member failure/recovery immediately after quorum commit | NOT_RUN | Full-VM restart does not replace this precise failure window |
| R-007 | All three VMs exit and recover from original directories | PASS | `recovery_tests`; two non-seeds recover/read/append first, then seed returns with all UIDs unchanged |
| R-008 | Follower file corruption/truncation and safe rebuilding | NOT_RUN | Missing-identity regression is not complete disk-corruption acceptance |
| R-009 | Remaining node does not acknowledge append after two members stop | PASS | `cluster_mode_tests`; 2000 ms call returns timeout |
| R-010 | Initial bootstrap remains unready until identity synchronization | PASS | `cluster_mode_tests`; non-seed `server_id` refusal, activation status, and subsequent append |
| R-011 | Existing data with lost identity never bootstraps an empty cluster | PASS | `identity_tests`; refusal before Ra starts; restoring the original UID in the test recovers reads/duplicate recognition |

### 4. Snapshots and reclamation

| ID | Scenario and expectation | Status | Evidence/limit |
|---|---|---|---|
| S-001 | Crash during snapshot creation recovers safely | NOT_RUN | Current tests wait for completed snapshots before stopping the System |
| S-002 | Interrupted snapshot installation preserves prior valid state | NOT_RUN | Not executed |
| S-003 | Slow consumer prevents release of needed payloads | PASS | `machine_tests`, `storage_tests`; PG=3 and offline=0 blocks reclamation |
| S-004 | All required checkpoints gate logical reclamation and recovery | PASS | `storage_tests`; offline=1 releases only seq 1; restart retains seq 2/3 and checkpoints; no immediate physical-space-release claim |
| S-005 | Incompatible prototype formats are explicitly refused | PASS | `machine_tests`; old snapshot and append with unknown schema/extra fields cannot partially replay as success; no migration promise |
| S-006 | Metadata snapshots, live indexes, and payload recovery | PASS | `storage_tests`; three 32 KiB payloads are absent from machine state, recover after snapshot, and recover again after reclamation |

### 5. PostgreSQL and business fault gates

These are end-to-end targets. Independent Journal tests cannot replace them; Backend SQL/unit results should be recorded separately in final integration evidence.

| ID | Scenario and expectation | Status |
|---|---|---|
| P-001 | PG remains stopped for 30 minutes while durable acceptance/realtime delivery continue | NOT_RUN |
| P-002 | Offline recipient does not prevent acceptance and later backfill | NOT_RUN |
| P-003 | Projector automatically catches up from its checkpoint after PG returns | NOT_RUN |
| P-004 | Projector crash after PG commit causes no logical duplicate on replay | NOT_RUN |
| P-005 | Unknown PG commit outcome preserves atomic projection/receipt/checkpoint and safe retry | NOT_RUN |
| P-006 | New chat continues during recovery while backlog decreases | NOT_RUN |
| P-007 | Prolonged projector failure has bounded backoff/resource use | NOT_RUN |
| P-008 | Real clients receive explicit failure at Journal capacity, never false success | NOT_RUN |
| A-001 | Valid leases allow only policy-covered chat during PG outage | NOT_RUN |
| A-002 | Expired leases reject operations requiring renewed authorization | NOT_RUN |
| A-003 | Sensitive operations fail closed without authoritative state | NOT_RUN |
| A-004 | Isolated node stops stale authorization within the revocation/lease bound | NOT_RUN |
| A-005 | Tampered lease or deployment-instance mismatch rejects append | NOT_RUN |

### 6. Remaining evidence rules

Full WebSocket migration requires an action-by-action record of handler, PG dependencies, durability class, idempotency/partition keys, failure semantics, and tests; see the [event inventory](../integration/WEBSOCKET-EVENT-INVENTORY.md). The current ordinary C2C scope does not cover every event.

Every fault run must identify the final commit, or base plus source manifest while uncommitted, and record versions, OS/filesystem, command/exit code, injection steps, event IDs/counts, Journal/consumer positions, and log checksums. Allowed statuses are NOT_RUN, PASS, FAIL, BLOCKED, and WAIVED_WITH_REASON. A waiver cannot turn untested durability into PASS. Host power loss, physical disk exhaustion, three independent failure domains, and production capacity remain unverified.
