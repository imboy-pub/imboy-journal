# Agent Instructions / Agent 协作与开发规范

本文件是本仓库 AI Agent 与人工贡献者必须遵守的仓库级规范。
This file is the repository-level source of truth for AI agents and human contributors.

## 1. 项目定位 / Project identity

IMBoy Journal 是独立 Erlang/OTP 应用，负责可靠事件接收、复制日志、顺序消费、回放与恢复。它既可嵌入 IMBoy Backend，也可独立部署为 Journal 集群。

IMBoy Journal is an independent Erlang/OTP application for durable event acceptance, replicated journaling, ordered consumption, replay, and recovery. It can be embedded in IMBoy Backend or run as a dedicated Journal cluster.

本仓库是基础设施，不是第二套业务数据库，也不是通用消息代理。公共 API 应保持精简、稳定。
This repository is infrastructure, not a second business database or a general-purpose message broker. Keep the public API small and stable.

## 2. 规范来源与范围 / Authority and scope

1. 首先遵守本文件，其次遵守目录级规则，再遵守已接受的架构决策记录（ADR）。
   Follow this file first, then directory-level instructions, then accepted ADRs.
2. IMBoy Backend 规范用于参考仓库治理、分层、测试、安全和运维文档；不得复制 Backend 业务耦合到本库。
   IMBoy Backend conventions are a reference for repository hygiene, layering, tests, security, and operations; do not copy Backend business coupling into this library.
3. Erlang/OTP 官方设计原则和 API 契约优先于个人风格偏好。
   Erlang/OTP official design principles and API contracts take precedence over personal style preferences.
4. 不得虚构运行时保证。必须以 CI 使用的锁定 Ra、OTP 版本及实测为准。
   Never invent runtime guarantees. Verify behaviour against the pinned Ra and OTP versions used by CI.
5. 所有持续维护的文档必须中英双语：先中文，再提供完整英文对应内容。代码标识符、命令、路径和协议字面量保持原样。
   All maintained documentation must be bilingual: Chinese first, followed by a complete English equivalent. Keep code identifiers, commands, paths, and protocol literals unchanged.

## 3. 不可违反的架构规则 / Non-negotiable architecture rules

- 生产共识引擎仅使用 RabbitMQ Ra；WARaft 不进入生产依赖。
  Production consensus engine: RabbitMQ Ra only. WARaft is not a production dependency.
- ReplayQ 为可选依赖；只有可重复测试证明其相较直接读取 Ra 已提交日志有明显收益时才引入。
  ReplayQ is optional. Add it only when repeatable measurements prove material benefit over reading committed Ra entries directly.
- 不引入 Redis，也不要求部署 RabbitMQ Server。
  No Redis and no mandatory RabbitMQ Server.
- 单节点一成员模式与多节点 Ra 模式必须共用同一套 Journal 公共契约。
  Single-member and multi-member modes must share one public Journal contract.
- 嵌入式与独立部署必须共用事件 Schema、持久化语义和 API；独立部署不得暴露任意 Erlang RPC。
  Embedded and dedicated deployments must share event schemas, durability semantics, and API. Dedicated mode must not expose arbitrary Erlang RPC.
- 只有满足配置的 Ra 提交及磁盘持久化合同后才能返回可靠成功。调用超时代表结果未知，不代表提交失败。
  A durable success is allowed only after the configured Ra commit and disk durability contract is met. A timeout is an unknown outcome, not proof of failure.
- 单节点无法抵御主机或磁盘永久损坏；三成员容错要求三个独立故障域。
  Single-node mode cannot survive permanent loss of its host or disk. Three-member fault tolerance requires three independent failure domains.
- 除非另有经过证明的协议，不得承诺跨分片全局顺序。
  Do not promise cross-partition total ordering without a separately proven protocol.
- 消费者采用至少一次语义，必须幂等。PostgreSQL 投影写入与 checkpoint 必须在同一 PostgreSQL 事务中提交。
  Consumers are at-least-once and must be idempotent. A PostgreSQL projection write and its checkpoint must commit in the same PostgreSQL transaction.
- 任何必要消费者或恢复快照仍依赖权威日志时，禁止截断或回收该数据。
  Never truncate authoritative journal data while a required consumer or recovery snapshot still needs it.


## 3.1 Journal is an event log, not a second PostgreSQL / Journal 是事件日志，不是第二个 PostgreSQL

### 中文：职责边界

Journal 的权威职责仅限于可靠事件接收、事件顺序、幂等、复制持久化、消费者进度、回放、Snapshot 和日志生命周期管理。它不是通用业务数据库，也不是 PostgreSQL 替代品。

**Journal 应保存：**
- 已通过 Backend 业务验证、需要可靠接受的业务事件及其不透明 payload。
- Journal 自身必需的内部元数据：事件 ID、幂等键、分片序号、Ra 日志位置、消费者 checkpoint、格式版本和 Snapshot 元数据。
- 为保证正确恢复所必需的最小索引。

**Journal 不应实现：**
- 通用 SQL、任意条件查询、关系连接或报表查询。
- 用户资料、好友关系、群组成员、权限规则等业务主数据的通用 CRUD 数据库。
- 通用全文搜索、二级索引平台、缓存平台或通用 KV 数据库。
- Garage/S3 已负责的图片、视频和附件二进制存储。
- IMBoy 业务授权决策。Journal 只验证事件结构和必要的提交约束；授权由 Backend 在 append 前依据有效权限租约完成。

PostgreSQL 继续作为关系型业务数据和查询投影存储。Journal 保存已接受的事件事实；Backend 决定业务规则；Projector 将事件幂等地投影到 PostgreSQL 及其他读模型。

允许为 Journal 内部正确性建立有限索引，例如 event ID / idempotency key 去重索引、分片序号索引和 consumer checkpoint。这些索引必须有明确容量、保留期和恢复规则，不得演变为任意查询能力。

### 事件范围与持久化等级

所有 WebSocket **业务事件**必须通过 Journal 的统一事件入口，以便统一验证、路由、分类和观测；这不意味着所有事件都永久保存或都获得 durable ACK。

- **Durable events：** 必须经过 Ra 的可靠提交合同后才能确认成功。包括消息创建、编辑、撤回、反应、必要回执及影响业务状态的会话/群组事件。
- **Ephemeral/coalescible events：** 例如 typing、在线状态变化和临时业务信令，可按事件策略合并、设置 TTL 或仅短期保存。它们必须使用明确的非 durable 语义，不能返回 durable accepted，也不能成为历史消息事实。
- **Protocol control frames：** ping/pong、传输层控制帧不属于 WebSocket 业务事件，不进入 Journal。

任何被业务要求在 PostgreSQL 停机期间不得丢失的事件，都必须归类为 durable；不得仅因事件频率高而静默降为 ephemeral。事件分类必须由明确的 allowlist/schema policy 决定，不能由客户端自行声明持久化等级。

### 禁止的范围膨胀

新增查询引擎、通用索引、业务 CRUD、缓存或工作流能力前，必须先证明 Journal 核心合同无法满足需求，并新增 ADR 评审。默认优先将查询和业务投影交给 PostgreSQL，将附件交给对象存储，将业务决策交给 Backend。

### English: Responsibility boundary

The Journal is authoritative only for durable event acceptance, ordering, idempotency, replicated persistence, consumer progress, replay, snapshots, and log lifecycle management. It is not a general-purpose business database or a replacement for PostgreSQL.

**The Journal should store:**
- Opaque payloads of business events that have passed Backend validation and require reliable acceptance.
- Minimal internal metadata required by the Journal: event IDs, idempotency keys, partition sequences, Ra log positions, consumer checkpoints, format versions, and snapshot metadata.
- Only the indexes required for correctness and recovery.

**The Journal must not implement:**
- General SQL, arbitrary predicate queries, relational joins, or reporting queries.
- A general CRUD database for user profiles, friendships, group membership, or authorization rules.
- A general full-text search, secondary-index, cache, or key/value platform.
- Image, video, or attachment binary storage already handled by Garage/S3.
- IMBoy business authorization decisions. The Journal validates event structure and commit constraints; Backend authorizes appends using valid authorization leases.

PostgreSQL remains the relational business-data and query-projection store. The Journal records accepted event facts; Backend owns business rules; Projectors idempotently materialize events into PostgreSQL and other read models.

Limited internal indexes are allowed for correctness, such as event-ID/idempotency deduplication, partition sequence lookup, and consumer checkpoints. They must have explicit capacity, retention, and recovery rules and must not evolve into arbitrary query capabilities.

### Event scope and durability classes

All WebSocket **business events** must pass through the Journal's unified event ingress for consistent validation, routing, classification, and observability. This does not mean every event is retained forever or receives a durable acknowledgement.

- **Durable events:** Must satisfy the Ra durable-commit contract before success is acknowledged. Examples include message creation, edits, recalls, reactions, required receipts, and conversation/group events that change business state.
- **Ephemeral/coalescible events:** Typing, presence changes, and transient business signaling may be coalesced, TTL-bound, or retained only briefly according to policy. They must have explicit non-durable semantics, must not return a durable-accepted result, and must not become historical message facts.
- **Protocol control frames:** Ping/pong and transport-level control frames are not WebSocket business events and do not enter the Journal.

Any event required not to be lost during PostgreSQL maintenance must be classified as durable. High frequency alone is not a reason to silently downgrade an event to ephemeral. Event classes must be selected by an explicit allowlist/schema policy, never by a client-supplied durability flag.

### Preventing scope creep

Any proposal to add a query engine, general index, business CRUD, cache, or workflow capability requires evidence that the Journal's core contract cannot meet the need and a new ADR. By default, queries and business projections belong in PostgreSQL, attachments in object storage, and business decisions in Backend.

## 4. Erlang/OTP 工程规范 / Erlang/OTP engineering rules

### 4.1 OTP 行为与监督 / OTP behaviours and supervision

- 有生命周期管理的进程使用 OTP behaviours：application、supervisor、gen_server、gen_statem。自定义循环必须说明原因。
  Use OTP behaviours for lifecycle-managed processes. Document why a custom loop is necessary.
- Callback 必须短小且避免阻塞。禁止在共享注册进程或状态机 callback 中执行无界磁盘、网络或数据库操作。
  Keep callbacks short and non-blocking. Never perform unbounded disk, network, or database work inside a shared registry or state-machine callback.
- 按故障归属设计监督树。禁止通过重建空 ETS 或空文件来静默重置持久状态。
  Supervise according to failure ownership. Never silently reset durable state by recreating empty ETS tables or files.
- 明确设计并测试关闭、重启和恢复语义。
  Make shutdown, restart, and recovery semantics explicit and tested.

### 4.2 并发与消息传递 / Concurrency and messaging

- 避免共享瓶颈进程。限制 mailbox 增长、工作队列、并发数和请求 deadline。
  Avoid shared bottleneck processes. Bound mailbox growth, work queues, concurrency, and request deadlines.
- 除非进程协议明确要求永久等待，否则 receive 必须设置有界超时。
  Use bounded receive timeouts unless a process intentionally waits for its lifetime protocol.
- 耗时和 deadline 使用 erlang:monotonic_time；不得使用墙上时钟计算超时。
  Use erlang:monotonic_time for elapsed-time and deadline calculations, never wall-clock time.
- 分布式调用可能出现结果未知；重试必须使用稳定幂等键。
  Distributed calls may have unknown outcomes; retries must use stable idempotency keys.
- 没有明确协议时，不得假定不同发送者、节点或分片之间存在消息顺序。
  Do not assume ordering across senders, nodes, or partitions without an explicit protocol.

### 4.3 数据与持久化 / Data and persistence

- 在边界验证外部输入；导出函数必须提供明确 -spec。
  Validate external input at boundaries; exported functions must have explicit -spec declarations.
- Ra 状态机命令必须确定且无外部副作用。禁止在复制状态机内执行网络、PostgreSQL、文件系统或依赖外部时间的调用。
  Ra machine commands must be deterministic and side-effect free. Do not perform network, PostgreSQL, filesystem, or external-time-dependent calls from the replicated state machine.
- 持久化 Schema/格式版本。磁盘格式变更必须增加兼容性与恢复测试。
  Persist schema/format versions. On-disk format changes require compatibility and recovery tests.
- 限制 payload 大小、事件数量、去重记录保留期、快照和磁盘使用量。
  Bound payload size, event count, deduplication retention, snapshots, and disk usage.
- 未经实际 Ra API 和存储路径验证，不得宣称已实现 fsync、多数派持久化或崩溃安全。
  Never claim fsync, quorum durability, or crash safety unless the actual Ra API and storage path prove it.

### 4.4 错误处理与可观测性 / Errors and observability

- 使用明确 tagged result；不得把存储错误静默转换为空成功值。
  Use explicit tagged results; never silently convert storage errors into empty success values.
- 明确区分 no_quorum、unavailable、capacity_exceeded、timeout_unknown、输入错误和内部故障。
  Distinguish no_quorum, unavailable, capacity_exceeded, timeout_unknown, invalid input, and internal failure.
- 日志使用基数受控的标识；不得记录消息正文、凭据、Token 或 E2EE 明文。
  Use bounded-cardinality identifiers in logs. Never log message payloads, credentials, tokens, or E2EE plaintext.
- 导出提交延迟、多数派可用性、磁盘使用量、日志落后量、消费者积压、回放吞吐和拒绝写入指标。
  Export commit latency, quorum availability, disk usage, log lag, consumer lag, replay throughput, and rejected-write metrics.

## 5. Erlang 风格与代码质量 / Erlang style and code quality

- 遵循 OTP 库常见风格：模块命名清晰、函数短小、使用模式匹配和明确子句，避免复杂宏抽象。
  Follow OTP library conventions: clear module names, small functions, pattern matching, explicit clauses, and no clever macro-heavy abstractions.
- 函数和变量使用 snake_case；固定内部标签使用 atom；外部标识和 payload 根据协议使用 binary。
  Use snake_case for functions and variables; atoms for fixed internal tags; binaries for external identifiers and payloads where appropriate.
- 禁止根据外部输入动态创建 atom。
  Never create atoms dynamically from external input.
- 不使用 process dictionary 保存业务状态；优先通过 OTP callback 显式传递 state。
  Avoid process dictionary for business state; pass state explicitly through OTP callbacks.
- 公共 API 与 Ra 适配器、内部状态机模块分离。
  Keep public API modules separate from Ra adapters and internal machine modules.
- 注释解释不变量和不明显的故障语义，不逐行复述代码。
  Comments should explain invariants and non-obvious failure semantics, not narrate every line.
- 不对无关文件进行纯格式化改动。
  Avoid formatting-only churn in unrelated files.

## 6. 测试要求 / Testing requirements

- 每个 Bug 修复必须包含回归测试。
  Every bug fix must include a regression test.
- 确定性状态机逻辑应在不启动集群的情况下进行单元测试。
  Unit-test deterministic state-machine logic without starting a cluster.
- 集成测试必须启动真实 Ra 节点并验证实际持久化路径。
  Integration tests must start real Ra nodes and exercise the actual persistence path.
- 故障测试覆盖 Leader/Follower 故障、少数派分区、进程/VM 重启、磁盘写满、文件损坏/截断、Snapshot 恢复，以及调用方超时但提交结果未知。
  Fault tests cover leader/follower loss, minority partition, process/VM restart, disk full, corrupted/truncated files, snapshot recovery, and caller timeout with unknown commit outcome.
- 必须同时测试一成员和三成员配置；不得从单节点测试推导集群保证。
  Test both one-member and three-member configurations; never infer cluster guarantees from single-node tests.
- 按仓库配置运行格式检查、warnings-as-errors 编译、EUnit、Common Test、Dialyzer 和 xref。
  Run formatting, warnings-as-errors compilation, EUnit, Common Test, Dialyzer, and xref where configured.
- 测试报告记录 OTP、Ra、操作系统、文件系统和执行命令版本。
  Test reports record OTP, Ra, OS, filesystem, and exact test commands.

## 7. 文档要求 / Documentation requirements

README、ADR、接口参考、测试计划、测试案例、运维指南、发布说明和示例等所有持续维护文档必须中英双语，中文在前、英文在后。

All maintained documentation, including README, ADRs, API references, test plans, test cases, operations guides, release notes, and examples, must be bilingual, Chinese first and English second.

每项保证都必须说明适用范围和故障假设，明确区分已实现、已测试和计划实现的行为。

Every guarantee must state its scope and failure assumptions. Distinguish implemented, tested, and planned behaviour.

## 8. 变更流程 / Change workflow

1. 修改前阅读本文件和相关 ADR。 / Read this file and relevant ADRs before editing.
2. 检查分支、工作区和已有改动，禁止覆盖用户工作。 / Inspect branch, working tree, and existing changes; never overwrite user work.
3. 采用最小完整改动并补测试。 / Make the smallest coherent change and add tests.
4. 先运行定向测试，再运行更广泛质量门。 / Run focused tests before broader quality gates.
5. 中英文文档同步更新。 / Update Chinese and English documentation together.
6. 报告准确提交、命令、结果和缺口；不得声称未执行的测试通过。 / Report exact commits, commands, results, and gaps; never claim an unrun test passed.

## 9. 规范参考 / References

- Erlang/OTP Design Principles: https://www.erlang.org/doc/system/design_principles.html
- Erlang/OTP System Principles: https://www.erlang.org/doc/system/system_principles.html
- Erlang Reference Manual: https://www.erlang.org/doc/system/ref_man.html
- RabbitMQ Ra: https://github.com/rabbitmq/ra
- IMBoy Backend Agent instructions: https://github.com/imboy-pub/imboy/blob/main/AGENTS.md
- IMBoy Backend: https://github.com/imboy-pub/imboy
