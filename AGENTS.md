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
