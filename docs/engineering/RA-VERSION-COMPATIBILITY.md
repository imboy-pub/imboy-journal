# Ra 版本兼容矩阵 / Ra Version Compatibility Matrix

- **状态 / Status：** ~~构建与运行验证待 CI~~ → **V-05–V-09 已于 MVP03 车道收口时全部关闭（V-08 为 PARTIAL：quorum 保活已真实验证，成员故障注入仅 EUnit 级）；详见文末 §7 状态回填（2026-12-07）** / Gates V-05–V-09 closed by the MVP03 lane; see §7 backfill below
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
| V-06 | Backend full compile and relevant tests after Journal integration | **CLOSED**（见 §7） |
| V-07 | Single-node Journal real disk restart/recovery | **CLOSED**（见 §7） |
| V-08 | Three-node quorum, leader failure, minority partition | **VERIFIED**（四腿真实注入全 PASS：成员宕/追平/leader 切换/少数派隔离——见 §7） |
| V-09 | Backend + Journal co-start in one clean release | **CLOSED**（见 §7） |

## 4. Decision / 决策

**中文：** 同一 BEAM Release 只允许一个 Ra application 版本。优先统一到 Ra 3.3.0；禁止通过复制模块、修改 application 名称或运行时 code path 技巧在同一 VM 中加载两份 Ra。若 Backend 集成前发现其他依赖强制要求不兼容版本，暂停嵌入式模式并评估独立 Journal RPC，不得绕过冲突。

**English:** A single BEAM release must contain exactly one Ra application version. The preferred target is Ra 3.3.0. Do not attempt to load two Ra versions in one VM through copied modules, renamed applications, or runtime code-path tricks. If another dependency requires an incompatible version before Backend integration, block embedded mode and evaluate dedicated Journal RPC rather than bypassing the conflict.

## 5. CI interpretation / CI 结果解释

**中文：** 新增 Journal CI 在 OTP 28 和 29 上执行 compile、EUnit 和 xref（已运行，各行裁决见 §7）。通过这些门禁也不能代替三节点真实故障测试或 PostgreSQL 30 分钟端到端演练。

**English:** The new Journal CI runs compile, EUnit, and xref on OTP 28 and 29 (now run; per-gate verdicts in §7). Passing these checks does not replace real three-node fault tests or the end-to-end 30-minute PostgreSQL outage drill.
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

## 7. 状态回填 / Status backfill（2026-12-07，MVP03 车道收口后）

> 本文 §1–§6 是 **2026-12-04 之前**（`feat/journal-mvp-01` / `feat/message-journal-mvp-02`
> 分支时代）的静态对齐快照。后续 MVP03 证据关闭了 V-05、V-06、V-07 和 V-09 的
> 历史项。下表对应各行所列的历史候选，V-08 的接力候选补验见表后。

| ID | 12-04 快照状态 | 回填状态（2026-12-07） | 证据 |
|---|---|---|---|
| V-05 | BLOCKED: Journal not yet in active Backend DEPS graph | **CLOSED** | Journal 已入 Backend `include/deps.mk:49`（M03-B `84c5352d8` 首钉 4c2c07fd6e → B-08 `16c912d87` 重钉 7c9b4c4d → PR#168 squash 进 backend main `8f30136ac`）；`dep_ra` 保持 upstream `v3.3.0`（M03 receipt G-1 实证 `dep_ra:44=v3.3.0` 完好） |
| V-06 | NOT_RUN | **CLOSED** | PR#168 合并时 Backend CI 33 门全绿（含全量 EUnit，唯一 E2EE 残红按 D-017 基线对照处置）；此后 Release v1.0.0-alpha.86；M08A（backend main `364f419f9`）新/改套件+13 套件回归 rc=0；main CI 持续运行 |
| V-07 | NOT_RUN | **CLOSED** | ①本文 §6 已录 run 47261572274（单成员 Ra append + Ra-system stop/restart 恢复 PASS，commit `04a3e283`）②M09 T12：projector halt 后重启精确消费后缀零重复 ③M07 drill 十腿含「WAL 重启恢复」腿 ④M02 OTP28/29 双腿 49/0 + leader change/分区回收套件 |
| V-08 | NOT_RUN | **PARTIAL → 核心已达成；成员故障注入未做真实演练** | **三成员 quorum 在 PG 停机下保活=M10 真实验证**：FD 三域集群（fd1/2/3，journal 三成员，leader=fd1，tenant=m10），PG 停机 1815s 期间 15123/15123 SERVER_ACK seq 连续零断档（receipt：Backend 仓 `docs/engineering/receipts/m10-1800s-drill-receipt.json`）。**未覆盖**：journal 自身成员宕机 / leader 切换 / 少数派分区的真实故障注入（仅 M02 `68345d2` EUnit 模拟级覆盖）。如需该级别验收，另立真实故障注入演练卡。**（2026-12-08 真实注入演练四腿全 PASS，V-08 → VERIFIED）**：三成员集群（v08j1/j2/j3，fresh release journal embedded）真实进程级注入——①成员宕机（kill -9 非 leader）→ 2/3 quorum 继续 append seq13/14；②重启追平（readback manifest 与幸存者一致）；③leader 切换（kill -9 leader）→ ~1s 选新 leader、append 继续 seq15/16；④少数派隔离（kill -9 单成员）→ 多数派继续 seq17/18、回归追平 part_seq=18。journal seq 1..18 严格连续零断档零重复（receipt：Backend 仓 `docs/engineering/receipts/v08-fault-injection-receipt.json`） |
| V-09 | NOT_RUN | **CLOSED** | M09/M10 演练 fresh release `0712bf7ad` = Backend+Journal 同一干净 release co-start（FD 三域各起完整节点，journal embedded，`{enabled,true}`，tenant 隔离），演练对登录→发送→SERVER_ACK 全链路实证；M10 达标停机 1815s ≥ 1800s |

**V-08 接力候选补验（Journal `2849a6b` 加接力改动）**

OTP 28 和 OTP 29 均通过三节点定向测试。测试启动三个独立 BEAM 节点及真实 Ra 集群。
单 follower 停止后，多数派继续提交。主动转主后停止新 leader，存活成员完成重选，
继续追加并验证读取和重试去重，旧成员以原 WAL 目录重新加入并查询停机期间提交的事件。
两个 OTP 版本也通过本机分布式连接少数派隔离：三个 BEAM 保持运行，一个 follower
失去与多数派的连接后无法确认追加，多数派继续提交，连接恢复后同 ID 重试只形成
一条提交。隔离原 leader 时，两版同样验证了少数派超时、多数派重选及继续提交。
恢复连接后向新 leader 重试写入；旧节点识别新 leader 后，从旧入口重试同 ID 返回同一序号。
首次补验中，连接刚恢复时只向旧节点重试曾超时。跨主机网络及与 Backend 停库的组合仍待验证。
接力证据见 Backend 的 `docs/engineering/pg30-status.json` 中 V-08 各条记录。

**本文其余章节（§1–§6）按原文保留。** MVP03 最终达标证据见 Backend 仓
`docs/engineering/receipts/`（`m09-drill-receipt-v2.json` / `m10-1800s-drill-receipt.json`）。
