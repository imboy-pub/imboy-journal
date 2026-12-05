# WAL-only 架构决策更新（2026-12-06）

Journal 已决定只保留 `imboy_journal_wal_machine` 作为唯一生产状态机。Legacy/WAL 双引擎选择、全局 `read_page/register_consumer/ack_consumer/compact` 接口和旧状态机实现进入删除范围。消费者统一使用固定 `required_consumers` 配置和分区 checkpoint。

本次代码收口仍需通过 exact-head OTP 28/29 CI。以下事项不因删除 Legacy 自动完成：Backend Projector 从全局游标迁移到分区读取；多节点 Snapshot 安装与恢复；Leader 切换期间 WAL Read；物理 segment 回收；磁盘满背压；PG 停机 30 分钟及恢复追平演练。

旧格式目录不会被 WAL 自动打开：Legacy 标记明确拒绝；无标记但非空的 Ra 目录拒绝；历史数据迁移需要独立离线工具。

---

# MVP 0.3 实施进度 / MVP 0.3 Implementation Progress

- **更新日期 / Updated:** 2026-12-04
- **状态 / Status:** Journal 库已实现并完成下述局部验证；完整 MVP 0.3 未验收 / Journal library implemented and locally verified as scoped below; full MVP 0.3 acceptance pending
- **Journal branch:** `feat/journal-mvp-01`
- **Backend branch:** `feat/message-journal-mvp-02`

## 中文

### 当前 Journal 能力

本页记录当前状态，不以旧提交的测试结果证明新候选。接口和配置见 [API](../api/API.md)，逐项结果见 [验收矩阵](../testing/MVP-0.3-acceptance-matrix.md)。

| 能力 | 实现与边界 |
|---|---|
| Ra 生命周期 | 独立命名 Ra System；`disabled`、单成员和三成员模式；每成员独立目录，配置 `datasync` WAL |
| 引导与恢复 | 三成员首次引导需显式授权；身份登记同步后才开放 append；原成员独立恢复，不依赖 seed 或全部节点同时在线 |
| 身份损坏保护 | 非空目录缺少身份时，在启动 Ra WAL 恢复前拒绝；已有 DETS 以只读、禁止修复方式检查，不新建空身份覆盖旧日志 |
| 接收与幂等 | 六字段 schema 1、服务器序号、完整事件指纹、事件 ID/幂等键冲突拒绝；超时保留结果未知语义 |
| 正文存储 | 格式 2 状态机仅存有界元数据；正文保留在 Ra WAL/segment；复制 `apply/3` 不做外部 I/O |
| 有界读取 | 多数派确认的 `consistent_aux` 与公开 `ra_aux:log_fetch/2`；分片页和消费页同时受条数/字节限制，查询不追加命令 |
| 消费与回收 | 必要消费者持久 checkpoint、单调确认；全部确认后才允许显式分批回收；`live_indexes` 保留 Snapshot 仍依赖的正文 |
| 容量与准入 | 事件数、单条/总正文、分片、去重条目和压缩批量硬上限；可选 Leader 磁盘水位与预留，缺失/过期测量拒绝写入 |
| 格式边界 | 新写入使用内部 `append_v2`；旧原型命令/快照明确拒绝，不进行部分重放或自动迁移 |

回收保留幂等墓碑，没有自动过期或后台自动压缩。没有必要消费者时禁止回收；释放历史后禁止注册新消费者。磁盘水位不能代替文件系统配额；生产需独占目录与足够余量。多个业务分片目前共用一个 Ra cluster，尚未实现多 Ra cluster 的资源隔离或吞吐扩展。

### 当前候选的验证结果

2026-12-04 云电脑环境：**OTP 28.0 / ERTS 16.0、Ra 3.3.0、Rebar3 3.28.0、Debian 13.7**。代码候选基于 `728834e774390da36bea452dc6d7e9bba0a5dc04`，验证时尚未提交。该基线 SHA 不是已测试候选 SHA；代码清单和校验和见验收矩阵。

| 检查 | 结果 | 范围 |
|---|---|---|
| EUnit，含 warnings-as-errors 编译 | PASS，34 项、0 失败，14.506 秒 | 22 个状态机、6 个磁盘保护、6 个真实 Ra 集成测试 |
| xref | PASS，退出码 0 | 已配置的未定义、弃用和局部调用检查 |
| `git diff --check` | PASS | 当前差异无空白错误 |
| OTP 29 / 新候选远端 CI | NOT_RUN | 历史提交的 OTP 28/29 结果不适用于本候选 |
| 干净环境依赖解析与 Backend Release 打包 | NOT_RUN | 集成候选需证明只包含一个 Ra 3.3.0 和实际 Journal 版本 |

真实 Ra 测试覆盖单成员 System 重启、正文不驻留于机器状态、有界日志读取、Snapshot 完成后重启、慢消费者阻止回收、回收后恢复与幂等重试、超时后迟到提交、Leader/Follower VM 退出、失去多数派、全部三 VM 退出后使用原目录恢复，以及 seed 缺席时多数派继续提交。身份丢失回归验证：拒绝时 Ra System 未启动；测试中恢复原 UID 后，已确认正文仍可读，重复事件仍可识别。

测试目录位于 `/tmp`，文件系统为 **tmpfs**；工作区 `statfs` 类型为 `ext2/ext3`。三 VM 位于同一宿主机，经 loopback Erlang distribution 通信。测试验证真实 Ra 文件与进程/VM 恢复路径，**不证明主机断电后的物理磁盘持久性、真实 ENOSPC 或三个独立故障域**。网络分区、写入临界点崩溃、文件截断/损坏和 Snapshot 安装中断仍待执行。

普通 Hex registry 请求遇到 HTTP 503；本次使用经官方 Hex release SHA256 核对的原版包 checkout，未修改依赖源码。`proper` 的可选 `covertool` 插件下载仍有警告；EUnit 和 xref 均完成并退出 0，没有覆盖率通过声明。发布前需在正常依赖解析路径重验，并把清单和日志绑定到最终提交。

### Backend 集成与剩余目标

Backend 分支正在集成普通 C2C `text/e2ee` 创建、送达事件、有限时权限租约、预留消息 ID 命名空间、实时投递及 PostgreSQL 业务写入/事件收据/checkpoint 的原子投影。这是代码范围，不是完整产品验收结果。Journal 自身不访问 PostgreSQL，不承担业务授权或任意业务查询。

| 目标 | 验收状态 |
|---|---|
| PG 停机 30 分钟仍可接受并投递聊天 | NOT_RUN，等待实际 WebSocket + 三成员 Journal 演练证据 |
| PG 恢复自动追平且持续接收新消息 | NOT_RUN，需记录事件 ID、数量、checkpoint 与积压变化 |
| 离线补拉、有限租约、撤权边界 | NOT_RUN（完整端到端门禁），不能由 Journal 单元测试推导 |
| 全部 WebSocket 业务迁移 | 尚未完成；群聊、编辑/撤回、反应等需逐项接入和验收 |
| 生产负载与容量规划 | NOT_RUN；需计入每消息事件数、已有积压、恢复流量、正文、元数据和 Ra 文件成本 |

下一步先完成冻结候选的干净构建与受控端到端演练，再执行剩余故障门、客户端兼容和必要业务迁移。在 30 分钟演练及必要故障门通过前，不宣称已达到“PostgreSQL 停机 30 分钟，IMBoy 核心聊天可靠运行”的完整 MVP 0.3 目标。

## English

### Current Journal capabilities

This page records current status; older test results do not validate the new candidate. See the [API reference](../api/API.md) for interfaces/configuration and the [acceptance matrix](../testing/MVP-0.3-acceptance-matrix.md) for individual results.

| Capability | Implementation and boundary |
|---|---|
| Ra lifecycle | Dedicated named Ra System; disabled, single-member, and three-member modes; independent member directories with `datasync` WAL configuration |
| Bootstrap and recovery | Explicit authorization for initial three-member creation; append opens after identity synchronization; existing members recover without the seed or every node online |
| Damaged identity protection | Missing identity in a nonempty store is refused before Ra WAL recovery starts; existing DETS is inspected read-only with repair disabled, without replacing old logs with a new empty identity |
| Acceptance and idempotency | Six-field schema 1, server-assigned sequences, complete-event fingerprints, event-ID/idempotency-key conflict refusal, and unknown-outcome timeout semantics |
| Payload storage | Format 2 machine state retains bounded metadata only; payloads remain in Ra WAL/segments; replicated `apply/3` performs no external I/O |
| Bounded reads | Quorum-confirmed `consistent_aux` with public `ra_aux:log_fetch/2`; partition and consumer pages are bounded by count/bytes; queries do not append commands |
| Consumers and reclamation | Durable required-consumer checkpoints, monotonic acknowledgement, explicit bounded reclamation only after all consumers advance, and `live_indexes` preserving payloads still needed by snapshots |
| Capacity and admission | Hard event-count, per-event/aggregate-payload, partition, deduplication, and compaction-batch limits; optional Leader disk watermarks/reservations; missing/stale samples reject writes |
| Format boundary | New writes use internal `append_v2`; old prototype commands/snapshots are explicitly refused without partial replay or automatic migration |

Reclamation preserves deduplication tombstones; there is no automatic expiry or background compaction. No required consumers means no reclamation, and released history prevents new consumer registration. Disk watermarks do not replace filesystem quotas; production needs a dedicated directory and headroom. Business partitions currently share one Ra cluster; resource isolation and throughput scaling across multiple Ra clusters are not implemented.

### Verification of the current candidate

The 2026-12-04 cloud environment was **OTP 28.0 / ERTS 16.0, Ra 3.3.0, Rebar3 3.28.0, Debian 13.7**. The candidate was an uncommitted working tree based on `728834e774390da36bea452dc6d7e9bba0a5dc04`. That base SHA is not the tested candidate SHA; the acceptance matrix records the code manifest and checksums.

| Check | Result | Scope |
|---|---|---|
| EUnit, including warnings-as-errors compilation | PASS, 34 tests, 0 failures, 14.506 seconds | 22 machine, 6 disk-guard, and 6 real Ra integration tests |
| xref | PASS, exit 0 | Configured undefined, deprecated, and local-call checks |
| `git diff --check` | PASS | No whitespace errors in current changes |
| OTP 29 / remote CI for this candidate | NOT_RUN | Historical OTP 28/29 results do not apply to this candidate |
| Clean dependency resolution and Backend Release packaging | NOT_RUN | The integration candidate must prove it contains exactly one Ra 3.3.0 and the actual Journal version |

Real Ra tests cover single-member System restart, payload-free machine state, bounded log reads, restart after completed snapshots, slow consumers blocking reclamation, post-reclamation recovery/deduplication, late commit after timeout, leader/follower VM exits, quorum loss, recovery from original directories after all three VMs exit, and majority commits with the seed absent. The missing-identity regression proves refusal does not start Ra; restoring the original UID in the test recovers acknowledged payloads and duplicate recognition.

Test directories reside on `/tmp` **tmpfs**; workspace `statfs` reports `ext2/ext3`. All three VMs share one host and communicate through loopback Erlang distribution. These tests exercise real Ra files and process/VM recovery, **not physical-disk persistence across host power loss, actual ENOSPC, or three independent failure domains**. Network partitions, crashes at specific write boundaries, file truncation/corruption, and interrupted snapshot installation remain untested.

Normal Hex registry requests returned HTTP 503. This run used unmodified official package checkouts verified against official Hex release SHA256 values. The optional `covertool` plugin used by `proper` still emitted download warnings; EUnit and xref completed with exit 0. No coverage pass is claimed. Before release, rerun normal dependency resolution and bind the manifest/logs to the final commit.

### Backend integration and remaining goals

The Backend branch is integrating ordinary C2C `text/e2ee` creation, delivery events, time-bounded authorization leases, reserved message-ID namespaces, realtime delivery, and atomic PostgreSQL business-write/event-receipt/checkpoint projection. This describes code scope, not complete product acceptance. Journal neither accesses PostgreSQL nor owns business authorization or arbitrary business queries.

| Goal | Acceptance status |
|---|---|
| Accept and deliver chat during a 30-minute PG outage | NOT_RUN; awaiting actual WebSocket plus three-member Journal drill evidence |
| Automatic PG catch-up while new chat continues | NOT_RUN; event IDs, counts, checkpoints, and backlog changes must be recorded |
| Offline backfill, bounded leases, and revocation limits | NOT_RUN for complete end-to-end gates; Journal unit tests cannot establish them |
| Migration of every WebSocket business event | Incomplete; group chat, edits/recalls, reactions, and other actions need individual integration and acceptance |
| Production load and capacity planning | NOT_RUN; include events per message, existing backlog, recovery traffic, payloads, metadata, and Ra-file cost |

Next, complete clean builds and a controlled end-to-end drill of the frozen candidate, then remaining fault gates, client compatibility, and necessary business migration. Do not claim the complete MVP 0.3 goal of reliable IMBoy core chat through a 30-minute PostgreSQL outage until the drill and required fault gates pass.
