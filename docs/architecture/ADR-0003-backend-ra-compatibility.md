# ADR-0003：Backend 集成与 Ra 版本兼容 / Backend Integration and Ra Version Compatibility

- **状态 / Status：** 待验证；兼容性门禁通过前禁止集成 / Pending validation; integration is blocked until compatibility gates pass
- **关联 / Related：** ADR-0001, ADR-0002

## 1. 初始设计基线（历史） / Initial design baseline (historical)

**中文**

当前 Journal 分支 feat/journal-mvp-01 的 rebar.config 声明 Ra 3.3.0。当前 Backend 分支 feat/message-journal-mvp-02 的 include/deps.mk 声明 Ra v2.15.4。Journal 当前 append/3 调用 ra:process_command/3，但 Journal Supervisor 为空，尚未看到完整 Ra Server/Cluster 启动与恢复装配。当前 machine state 使用内存 Map 保存事件。

这些是仓库文件观察，不代表两个 Ra 版本已经证明不兼容；但同一 BEAM Release 中若两个应用需要不同 Ra 版本，不能假设可以安全共存。

**English**

The current Journal branch feat/journal-mvp-01 declares Ra 3.3.0 in rebar.config. The current Backend branch feat/message-journal-mvp-02 declares Ra v2.15.4 in include/deps.mk. Journal append/3 calls ra:process_command/3, but its supervisor is empty and no complete Ra server/cluster startup and recovery wiring is present. The current machine state stores events in an in-memory map.

These are repository observations, not proof that the Ra versions are incompatible. However, two applications in the same BEAM release cannot be assumed to safely use different Ra versions.

## 2. 禁止事项 / Prohibitions

- 不得把两个 Ra 版本放入同一个 release 并假设模块隔离。
- 不得仅因两个版本都有 ra:process_command/3 就认定 API、持久化格式、配置和恢复兼容。
- 不得在未核对 Backend 的实际 Ra 使用点前升级 Backend 的 Ra。
- 不得让 Journal 启动一个与 Backend 同一 VM 中另一 Ra 版本冲突的 Ra application。
- 不得在缺少真实持久化和重启测试时将当前内存状态机描述为 durable。

- Do not place two Ra versions in one release and assume module isolation.
- Do not infer API, persistence-format, configuration, or recovery compatibility merely because both versions expose ra:process_command/3.
- Do not upgrade Backend Ra before auditing its actual usage.
- Do not let Journal start a Ra application that conflicts with another Ra version in the same Backend VM.
- Do not describe the current in-memory state machine as durable without real persistence and restart tests.

## 3. 必须完成的兼容性验证 / Required compatibility gates

1. 固定 Journal 与 Backend 各自的 OTP、Ra、rebar3/erlang.mk 版本。
2. 检查 Backend 对 Ra 的直接及传递 API 使用。
3. 检查 Ra 3.3.0 在 OTP 28 的构建、测试和运行支持。
4. 评估统一到一个 Ra 版本的影响范围、升级成本及回滚方案。
5. 在一个干净 Backend release 中同时启动 Backend 和 Journal OTP applications。
6. 验证单节点启动、停止、重启、数据目录隔离和应用升级。
7. 在三节点测试中验证成员身份、quorum、Leader 故障和磁盘恢复。
8. 将证据写入兼容矩阵；未通过前 Journal 不得作为 Backend 必需依赖发布。

1. Pin the OTP, Ra, rebar3, and erlang.mk versions for both repositories.
2. Audit direct and transitive Ra API usage in Backend.
3. Verify Ra 3.3.0 build, test, and runtime support on OTP 28.
4. Assess the impact, upgrade cost, and rollback plan for converging on one Ra version.
5. Start Backend and Journal OTP applications together in a clean Backend release.
6. Verify single-node startup, shutdown, restart, data-directory isolation, and application upgrade.
7. In a three-node test, verify membership, quorum, leader failure, and disk recovery.
8. Record evidence in a compatibility matrix. Journal must not become a required Backend dependency before these gates pass.

## 4. 首选决策 / Preferred decision

**中文：** 优先让同一 Backend release 只包含一个 Ra 版本。由兼容性验证决定采用 Backend 已有 v2.15.4，还是统一升级到 Journal 选定的稳定版本。若无法在可接受成本内统一版本，独立 Journal 集群通过受限 RPC 隔离 Ra 依赖版本；嵌入模式则必须延期，不能用不安全的模块隔离技巧。

**English:** Prefer exactly one Ra version in a Backend release. Compatibility evidence must decide whether to use Backend's existing v2.15.4 or converge on the stable version selected by Journal. If versions cannot be unified at acceptable cost, isolate the Ra dependency in a dedicated Journal cluster behind restricted RPC; embedded mode must be deferred rather than using unsafe module-isolation tricks.

## 5. MVP 0.3 集成顺序 / MVP 0.3 integration sequence

- Journal real Ra lifecycle and durable storage.
- Single-node restart/recovery tests.
- Three-member cluster and quorum tests.
- Stable append/idempotency/query contract.
- Backend adapter and explicit unknown-outcome handling.
- Per-WebSocket-action event inventory and migration.
- Realtime/offline delivery consumer.
- PostgreSQL projector with atomic projection/checkpoint transaction.
- Authorization lease and 30-minute PostgreSQL outage drill.
## 6. 2026-12-04 配置更新 / Configuration update on 2026-12-04

**中文：** Backend `include/deps.mk` 已在分支 feat/message-journal-mvp-02 将 `dep_ra` pin 更新为官方上游 `rabbitmq/ra` tag `v3.3.0`；Journal `rebar.config` 已声明 Hex Ra `3.3.0`。上游 Ra v3.3.0 的 `ra.app.src` 声明 OTP 27/28/29 支持，运行依赖为 `gen_batch_server 0.10.0`、`aten 0.6.0`、`seshat 1.0.1`。上游 Ra 为 Apache-2.0/MPL-2.0 双许可证，Journal 自身仍为 MPL-2.0。

**重要限制：** Backend 当前 Makefile 显式 `DEPS` 列表尚未包含 `ra` 或 `imboy_journal`。因此此次只完成依赖 pin 对齐，尚未证明 Backend Release 实际解析并运行 Ra 3.3.0。待 Journal 进入 Backend Release 依赖图后，必须执行干净构建并检查最终 `ra.app` 版本。

**English:** On branch feat/message-journal-mvp-02, Backend `include/deps.mk` now pins `dep_ra` to the official upstream `rabbitmq/ra` tag `v3.3.0`; Journal `rebar.config` declares Hex Ra `3.3.0`. Upstream Ra v3.3.0 declares OTP 27/28/29 support in `ra.app.src`, with runtime dependencies `gen_batch_server 0.10.0`, `aten 0.6.0`, and `seshat 1.0.1`. Upstream Ra is dual-licensed under Apache-2.0/MPL-2.0; Journal itself remains MPL-2.0.

**Important limitation:** Backend's current explicit Makefile `DEPS` list does not yet include `ra` or `imboy_journal`. This change aligns the dependency pin only; it does not prove that the Backend release resolves or runs Ra 3.3.0. Once Journal is added to the Backend release dependency graph, a clean build must verify the final `ra.app` version.

## 7. 后续验证记录 / Follow-up verification

> 以下条目为 2026-12-04 时点的记录。其后 MVP03 车道已运行的验证（Journal CI、三成员
> quorum/转主/少数派定向测试、PostgreSQL 30 分钟停库演练）以
> `docs/engineering/RA-VERSION-COMPATIBILITY.md` §7 状态回填为准。
> The entries below are the 2026-12-04-era record; verifications run since then
> (Journal CI, three-member quorum/leader-change/minority-partition directed tests,
> the PostgreSQL 30-minute outage drill) are tracked in the §7 status backfill of
> `docs/engineering/RA-VERSION-COMPATIBILITY.md`.

- Ra pin alignment: **DONE on feature branches**.
- Journal CI workflow for OTP 28/29 compile, EUnit, xref: **ADDED; NOT YET RUN**.
- Backend clean release dependency resolution: **BLOCKED until Journal is added to active DEPS graph**.
- Ra server lifecycle and durable restart: **NOT RUN**.
- Three-member quorum/fault tests: **NOT RUN**.
- PostgreSQL 30-minute end-to-end outage drill: **NOT RUN**.
