# 文档索引 / Documentation Index

## 中文

| 文档 | 用途 | 状态 |
|---|---|---|
| [README](../README.md) | 项目定位、能力范围和约束 | 已建立 |
| [AGENTS.md](../AGENTS.md) | Agent、编码、测试和文档规范 | 已建立 |
| [CONTRIBUTING](../CONTRIBUTING.md) | 贡献流程 | 已建立 |
| [ADR-0001](./architecture/ADR-0001-journal-mvp.md) | Journal MVP 架构决策和持久化合同 | 已建立 |
| [ADR-0002](./architecture/ADR-0002-postgres-maintenance-autonomy.md) | PostgreSQL 维护期间聊天自治目标 | 已建立 |
| [ADR-0003](./architecture/ADR-0003-backend-ra-compatibility.md) | Backend 与 Ra 版本兼容门禁 | 已建立 |
| [ADR-0004](./architecture/ADR-0004-ra-wal-payload-storage.md) | Ra WAL 正文存储、live indexes 与消费者保留 | 提议验证 |
| [ADR-0005](./architecture/ADR-0005-s2c-delete-witness-retention.md) | S2C 删除见证、去重容量与快照恢复 | 提议评审 |
| [ADR-0006](./architecture/ADR-0006-idempotency-capacity-safe-reclaim.md) | 幂等墓碑、删除见证与围栏的容量安全回收：设计与实施记录 | 已实现（机器 v60），待验收 |
| [API](./api/API.md) | 当前单节点 API 和限制 | 已建立 |
| [WebSocket Event Inventory](./integration/WEBSOCKET-EVENT-INVENTORY.md) | Backend WebSocket 业务事件盘点 | 初步盘点 |
| [MVP 0.3 Acceptance Matrix](./testing/MVP-0.3-acceptance-matrix.md) | 目标故障测试与验收标准 | 已建立，未全部执行 |
| [Ra Compatibility](./engineering/RA-VERSION-COMPATIBILITY.md) | Ra 3.3.0 版本与 CI 证据 | 持续更新 |
| [Capacity Audit](./engineering/CAPACITY-GOVERNANCE-AUDIT.md) | 幂等与围栏容量的根因审计、实测记录与分类 | 事实记录，2026-12-14 |
| [Retention Operations](./engineering/IDEMPOTENCY-RETENTION-OPERATIONS.md) | 幂等保留的容量规划、指标、告警、启用顺序与升级兼容 | 已建立，2026-12-15 |
| [ADR-0006 Acceptance](./testing/ADR-0006-acceptance-report.md) | ADR-0006 验收清单的逐行证据、测试执行报告与未覆盖项 | 已执行，2026-12-15 |
| [MVP 0.3 Progress](./engineering/MVP-0.3-PROGRESS.md) | 已完成工作、阻塞项和真实 CI 证据 | 持续更新 |

## English

| Document | Purpose | Status |
|---|---|---|
| [README](../README.md) | Project purpose, scope, and constraints | Created |
| [AGENTS.md](../AGENTS.md) | Agent, coding, testing, and documentation rules | Created |
| [CONTRIBUTING](../CONTRIBUTING.md) | Contribution workflow | Created |
| [ADR-0001](./architecture/ADR-0001-journal-mvp.md) | Journal MVP architecture and durability contract | Created |
| [ADR-0002](./architecture/ADR-0002-postgres-maintenance-autonomy.md) | Chat autonomy during PostgreSQL maintenance | Created |
| [ADR-0003](./architecture/ADR-0003-backend-ra-compatibility.md) | Backend and Ra version compatibility gates | Created |
| [ADR-0004](./architecture/ADR-0004-ra-wal-payload-storage.md) | Ra WAL payload storage, live indexes, and consumer retention | Proposed for validation |
| [ADR-0005](./architecture/ADR-0005-s2c-delete-witness-retention.md) | S2C delete witnesses, dedup capacity and snapshot recovery | Proposed for review |
| [ADR-0006](./architecture/ADR-0006-idempotency-capacity-safe-reclaim.md) | Safe capacity reclamation for idempotency tombstones, delete witnesses and fences: design and implementation record | Implemented (machine v60), awaiting acceptance |
| [API](./api/API.md) | Current single-node API and limitations | Created |
| [WebSocket Event Inventory](./integration/WEBSOCKET-EVENT-INVENTORY.md) | Backend WebSocket business event inventory | Initial inventory |
| [MVP 0.3 Acceptance Matrix](./testing/MVP-0.3-acceptance-matrix.md) | Target fault tests and acceptance criteria | Created; not all tests executed |
| [Ra Compatibility](./engineering/RA-VERSION-COMPATIBILITY.md) | Ra 3.3.0 version and CI evidence | Maintained |
| [Capacity Audit](./engineering/CAPACITY-GOVERNANCE-AUDIT.md) | Root-cause audit, measurements and classification of idempotency and fence capacity | Factual record, 2026-12-14 |
| [Retention Operations](./engineering/IDEMPOTENCY-RETENTION-OPERATIONS.md) | Capacity planning, metrics, alerts, enabling sequence and upgrade compatibility for idempotency retention | Created, 2026-12-15 |
| [ADR-0006 Acceptance](./testing/ADR-0006-acceptance-report.md) | Row-by-row evidence for the ADR-0006 acceptance list, the test execution report and what is not covered | Executed, 2026-12-15 |
| [MVP 0.3 Progress](./engineering/MVP-0.3-PROGRESS.md) | Completed work, blockers, and actual CI evidence | Maintained |
