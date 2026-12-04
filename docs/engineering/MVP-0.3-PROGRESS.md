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
| Journal Ra application/system 启动生命周期 / Journal Ra application/system lifecycle | PARTIAL: real single-member Ra System/Cluster startup is implemented; cluster mode is not implemented |
| 可配置 data_dir / Configurable data_dir | IMPLEMENTED for single-node Ra system |\n| 多 Journal 分片与资源隔离 / Multiple Journal partitions and resource isolation | NOT_IMPLEMENTED |
| 单节点 Ra 持久化与系统重启恢复 / Single-node Ra persistence and Ra-system restart recovery | PASS in CI integration test; hard VM restart/power-loss not tested |
| 三节点 Ra cluster formation / Three-member Ra cluster formation | NOT_IMPLEMENTED |
| Quorum、Leader 故障和 minority partition / Quorum, leader failure, minority partition | NOT_TESTED |
| 有界 Consumer API 和 checkpoint / Bounded consumer API and checkpoint | NOT_IMPLEMENTED |
| Snapshot、日志回收和恢复 / Snapshot, log reclamation, and recovery | NOT_IMPLEMENTED |
| Backend release 实际包含 imboy_journal 和 Ra 3.3.0 / Backend release actually includes imboy_journal and Ra 3.3.0 | BLOCKED |
| WebSocket durable event vertical slice / WebSocket durable event vertical slice | NOT_IMPLEMENTED |
| PostgreSQL Projector 与原子 checkpoint / PostgreSQL Projector and atomic checkpoint | NOT_IMPLEMENTED |
| Authorization lease / 权限租约 | NOT_IMPLEMENTED |
| PG 停机 30 分钟端到端演练 / 30-minute end-to-end PG outage drill | NOT_RUN |

## 3. 关键技术风险 / Critical technical risks

1. **Ra dependency graph:** Backend dependency pin is updated, but the current Makefile `DEPS` list does not yet include `ra` or `imboy_journal`; a clean Release must prove exactly one Ra 3.3.0 application is packaged.
2. **Ra system ownership:** Journal must configure a dedicated data directory/system without restarting or mutating a Ra application already used by other Backend components.
3. **State machine growth:** Current prototype stores all events and dedup keys in an in-memory state map reconstructed from Ra log. It has a hard event-count cap and no consumer-aware compaction; this is a prototype, not the final retention model.
4. **Query complexity:** Current partition read scans all events and sorts them; this is not acceptable as the final high-volume read path.
5. **Delivery semantics:** Current Backend message delivery is triggered by domain logic and includes timers/device ACK handling. It must be migrated behind a Journal committed-event consumer without bypassing existing authorization and E2EE constraints.
6. **Authorization leases:** No lease implementation exists. It must not be approximated by indefinitely cached permissions.

## 4. 下一步优先级 / Next priorities

1. Implement and test Ra system startup/configuration with a dedicated data directory.
2. Implement a real single-node Journal server and restart/recovery integration test.
3. Add bounded event/query APIs and fix event-ID/idempotency invariants.
4. Implement a real three-member cluster harness and quorum/failure tests.
5. Implement consumer read/checkpoint semantics and retention barriers.
6. Integrate one C2C durable-message vertical slice in Backend.
7. Implement PostgreSQL projector and authorization lease.
8. Expand the migration to every audited WebSocket business action.
9. Run the 30-minute PostgreSQL outage and catch-up drill.

## 5. 声明规则 / Claim policy

**中文：** 在第 9 项端到端演练和全部必要故障门通过之前，不得宣称 IMBoy 已实现“PostgreSQL 停机 30 分钟，核心聊天可靠运行”。

**English:** Do not claim that IMBoy can reliably keep core chat running during a 30-minute PostgreSQL outage until the end-to-end drill in item 9 and all required fault gates have passed.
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