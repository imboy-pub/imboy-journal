# WAL-only 架构决策更新（2026-12-06）

Journal 已决定只保留 `imboy_journal_wal_machine` 作为唯一生产状态机。消费者统一使用固定 `required_consumers` 配置和分区 checkpoint。

本次代码收口仍需通过 exact-head OTP 28/29 CI。仍需验证以下事项：Backend Projector 从全局游标迁移到分区读取；多节点 Snapshot 安装与恢复；Leader 切换期间 WAL Read；物理 segment 回收；磁盘满背压；PG 停机 30 分钟及恢复追平演练。

旧格式目录不会被 WAL 自动打开：不兼容的格式标记明确拒绝；无标记但非空的 Ra 目录拒绝；历史数据迁移需要独立离线工具。

---

# MVP 0.3 实施进度 / MVP 0.3 Implementation Progress

- **更新日期 / Updated:** 2026-12-04
- **状态 / Status:** Journal 库已实现并完成下述局部验证；完整 MVP 0.3 未验收 / Journal library implemented and locally verified as scoped below; full MVP 0.3 acceptance pending
- **Journal branch:** `feat/journal-mvp-01`
- **Backend branch:** `feat/message-journal-mvp-02`

## 中文

当前接口、格式和回收规则见 [API](../api/API.md)。

### 2026-12-04 候选的历史验证结果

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

See the [API reference](../api/API.md) for current interfaces, storage format and reclamation rules.

### Historical verification of the December 4 candidate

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
