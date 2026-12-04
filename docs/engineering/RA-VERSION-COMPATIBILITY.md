# Ra 版本兼容矩阵 / Ra Version Compatibility Matrix

- **状态 / Status：** 静态配置已对齐；构建与运行验证待 CI / Static configuration aligned; build and runtime verification pending CI
- **目标版本 / Target version：** Ra 3.3.0
- **Journal 分支 / Journal branch：** feat/journal-mvp-01
- **Backend 分支 / Backend branch：** feat/message-journal-mvp-02

## 1. 当前配置 / Current configuration

| 项目 / Item | Ra 声明 / Ra declaration | 证据 / Evidence |
|---|---|---|
| Journal | Hex `ra` 3.3.0 | `rebar.config` |
| Backend dependency pin | Git tag `v3.3.0` from `rabbitmq/ra` | `include/deps.mk` |
| Backend active DEPS graph | 尚未证明 ra 已加入当前 Makefile `DEPS` 列表 / Not yet proven that ra is included in current Makefile `DEPS` list | `Makefile` |
| Khepri upstream main | declares `ra` 3.3.0 | `rabbitmq/khepri/rebar.config` |

**中文：** Backend 的 `include/deps.mk` 中 `dep_ra` 已从 `v2.15.4` 更新为官方上游 `v3.3.0`。但当前 Backend Makefile 的显式 `DEPS` 列表没有直接列出 `ra` 或 `khepri`。因此目前完成的是版本 pin 对齐，不应声称 Backend Release 已经实际包含或运行 Ra 3.3.0。只有在 Journal 被加入 Backend Release 依赖图后，才需要通过干净 Release 构建验证实际解析版本。

**English:** Backend `include/deps.mk` now pins `dep_ra` to the official upstream `v3.3.0` instead of `v2.15.4`. However, the current Backend Makefile's explicit `DEPS` list does not directly include `ra` or `khepri`. Therefore, the completed change aligns the version pin; it does not prove that the Backend release currently includes or runs Ra 3.3.0. The resolved version must be verified in a clean release build when Journal is added to the Backend release dependency graph.

## 2. Upstream metadata / 上游元数据

- Ra tag: `v3.3.0` at https://github.com/rabbitmq/ra/tree/v3.3.0
- Ra runtime dependencies declared in upstream `rebar.config`: `gen_batch_server 0.10.0`, `aten 0.6.0`, `seshat 1.0.1`.
- Ra application declares OTP applications `kernel`, `stdlib`, `sasl`, `crypto`, `aten`, `gen_batch_server`, `seshat`.
- Upstream README lists OTP 27, 28, and 29 support.
- Upstream Ra license is dual Apache-2.0 / MPL-2.0. IMBoy Journal remains MPL-2.0; retain upstream notices and license texts.

## 3. Required gates / 必须通过的门禁

| ID | 验证 / Gate | 状态 / Status |
|---|---|---|
| V-01 | Journal rebar3 compile on OTP 28 | PASS — CI run 47260397406, commit 05dd786 |
| V-02 | Journal EUnit on OTP 28 | PASS — 3 tests, 0 failures; CI run 47260397406 |
| V-03 | Journal xref on OTP 28 | PASS — CI run 47260397406 |
| V-04 | Journal compile/EUnit on OTP 29 | PASS — 3 tests, 0 failures; xref pass; CI run 47260397406 |
| V-05 | Backend clean dependency resolution includes exactly Ra 3.3.0 | BLOCKED: Journal not yet in active Backend DEPS graph |
| V-06 | Backend full compile and relevant tests after Journal integration | NOT_RUN |
| V-07 | Single-node Journal real disk restart/recovery | NOT_RUN |
| V-08 | Three-node quorum, leader failure, minority partition | NOT_RUN |
| V-09 | Backend + Journal co-start in one clean release | NOT_RUN |

## 4. Decision / 决策

**中文：** 同一 BEAM Release 只允许一个 Ra application 版本。优先统一到 Ra 3.3.0；禁止通过复制模块、修改 application 名称或运行时 code path 技巧在同一 VM 中加载两份 Ra。若 Backend 集成前发现其他依赖强制要求不兼容版本，暂停嵌入式模式并评估独立 Journal RPC，不得绕过冲突。

**English:** A single BEAM release must contain exactly one Ra application version. The preferred target is Ra 3.3.0. Do not attempt to load two Ra versions in one VM through copied modules, renamed applications, or runtime code-path tricks. If another dependency requires an incompatible version before Backend integration, block embedded mode and evaluate dedicated Journal RPC rather than bypassing the conflict.

## 5. CI interpretation / CI 结果解释

**中文：** 新增 Journal CI 将在 OTP 28 和 29 上执行 compile、EUnit 和 xref。CI 未运行前所有状态保持 NOT_RUN。通过这些门禁也不能代替三节点真实故障测试或 PostgreSQL 30 分钟端到端演练。

**English:** The new Journal CI runs compile, EUnit, and xref on OTP 28 and 29. All statuses remain NOT_RUN until CI actually runs. Passing these checks does not replace real three-node fault tests or the end-to-end 30-minute PostgreSQL outage drill.
## 6. 已执行的 CI 证据 / Executed CI evidence

- Workflow: [Journal CI run 47260397406](https://github.com/imboy-pub/imboy-journal/actions/runs/47260397406)
- Commit: `05dd7860fbc6bb72dfe7d81b4a2c727c8cd72def`
- OTP 28: compile PASS; EUnit 3/3 PASS; xref PASS.
- OTP 29: compile PASS; EUnit 3/3 PASS; xref PASS.
- Scope: compile/static cross-reference and the three existing state-machine EUnit tests only. This does not test real Ra server startup, disk recovery, multi-member quorum, or PostgreSQL outage autonomy.

**中文：** 后续 `actions/checkout` 升级提交 `d3da218` 的 CI 已排队；以上 PASS 证据对应 `05dd786`，不得错误归因到后续提交。

**English:** CI for the subsequent `actions/checkout` update commit `d3da218` is queued. The PASS evidence above belongs to `05dd786` and must not be attributed to the later commit.
### Latest real Ra integration CI / 最新真实 Ra 集成 CI

- [Journal CI run 47261572274](https://github.com/imboy-pub/imboy-journal/actions/runs/47261572274), commit `04a3e28358f4726fc9246feb33f59a024af2f6c4`.
- OTP 28: compile PASS; EUnit 8 tests / 0 failures; xref PASS.
- OTP 29: compile PASS; EUnit 8 tests / 0 failures; xref PASS.
- Includes a real one-member Ra system/cluster append and Ra-system stop/restart recovery test.
- Does not cover hard VM/power loss, multi-member quorum, minority partitions, or PostgreSQL outage.

最新 CI 证明单成员 Ra 在同一 VM 内停止并重启 Ra System 后，可以从原数据目录恢复已提交事件；这不是 VM 重启或断电证明，也不是三节点可靠性证明。
The latest CI proves that a single-member Ra system can recover a committed event from the same data directory after stopping and restarting the Ra System within one VM. It does not prove VM restart or power-loss recovery, nor three-member reliability.