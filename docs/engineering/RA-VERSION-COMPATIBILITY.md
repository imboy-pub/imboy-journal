# Ra 版本兼容矩阵 / Ra Version Compatibility Matrix

## PG30 本地候选 / PG30 local candidate · 2026-12-12

Backend `7dcbe0226` 与 Journal `42894a4` 均含未提交源码。按 Backend
`docs/engineering/pg30-status.json` 中的源码指纹和 `pg30_bound1_20261212` 核对。

- Backend 的 `BUILD_DEPS` 列出 Ra 和 Journal，`relx.config` 将两者列为 `load`。
  隔离节点实际运行 Ra 3.3.0、Journal 机器 v47。15 个 Journal 模块与构建产物匹配。
- Journal 在 OTP 28、29 上各通过 106 项 EUnit 和 xref。
- **发行依赖仍待核销**。Backend 固定的 Journal `cc7c510d` 早于本地候选。
  需要用可获取的完整版本重新做干净 Release 构建及同版本集群验证。
  §7 保留 MVP03 当时的判定，不能代替当前候选签收。

The isolated node loaded Ra 3.3.0 and Journal machine v47 from local sources.
Both OTP versions passed 106 tests and xref. The Backend dependency pin predates
these sources. A clean release and cluster validation remain open.

### 企业单聊授权 / Enterprise direct-message authorization · v51

企业单聊的绑定命令从 Ra 有效机器版本 v51 开始可用。v50 继续按原合同重放旧命令。
v51 接受新命令前，先校验当前资源授权及精确事件与回执绑定，再占用请求 nonce。
WAL 读取支持两种命令格式。OTP 28、29 的单节点隔离升级均以 v50 有效机器版本
写入真实 Ra WAL，再由 v51 读取原事件及重放原回执，分区序号仍为 1。
混合版本集群滚动升级和 Backend 已发布依赖绑定仍待验收。

### 受约束事件的紧凑回执 / Compact fenced-event receipts · v52

从有效机器版本 v52 起，`append_fenced_event/3` 可在写入时原子保留客户端请求的
SHA-256 摘要和最多 1024 字节的不透明回执。回执随既有幂等记录保留，正文回收后仍可
通过 `fenced_event_receipt/3` 获取。读取按当前会话租约及修订栅栏授权，核对请求摘要
仍由调用方负责。原有记录不补造回执。OTP 28、29 的三成员 v51 → v52 隔离演练验证了
新命令的有效版本门禁、v51 事件可读及 v52 回执在 leader 切换后仍可读取。

Starting at effective machine version v52, `append_fenced_event/3` can atomically store
a client request SHA-256 digest and up to 1024 bytes of opaque receipt data. The receipt
follows the existing idempotency record's retention and remains readable through
`fenced_event_receipt/3` after payload reclamation. Reads check the current session lease
and revision fences. Callers compare the request digest. Historical entries are not
backfilled. Isolated three-member v51 → v52 exercises on OTP 28 and 29 verified the
effective version gate, v51 event readback and v52 receipt readback after leader failover.

### 会话级幂等键 / Conversation-scoped idempotency · v53

有效版本 v53 支持 `cs_conversation_v1`。客服会话内同一请求键只占一个 WAL 序号。
事件及回执绑定真实提交者。追加和查询都要求与会话范围完全一致的活跃分派栅栏，
且栅栏中的提交者必须与当前租约匹配。换人后沿用旧请求键或更改请求摘要均返回幂等冲突。v52 原日志仍可回放，v53 不迁移旧接力数据的逐提交者幂等键。OTP 28、29 的
隔离三成员 v52 → v53 滚动验证已覆盖混合版本拒绝、历史读取和切主后回执保留。

Effective version v53 supports `cs_conversation_v1`. A request key owns one WAL position
within a customer-service conversation. Both append and readback require the exact active
conversation assignment fence, bound to the current lease actor. Reusing a key after
reassignment or changing its request digest returns an idempotency conflict. v52 logs still replay. v53 does not migrate the old
actor-scoped keys from development fixtures. The isolated three-member v52 → v53 checks
on OTP 28 and 29 verified mixed-version rejection, historical readback and receipt
readback after leader failover.

### 历史请求占位 / Legacy request reservations · v54

有效版本 v54 才接受客服会话的历史请求占位命令。Backend 必须先停用该会话的旧写入路径，
再以不可变清单和切换标识开始导入。Ra 按会话和请求键摘要去重计数，只有保留的唯一键数量
达到清单数量才允许正式接管。旧键只有占位，重试返回明确的幂等冲突。新请求的接受时间可
设下界，由 Ra 在首次接受时校验。v53 原日志继续回放，混合版本期间新命令被拒绝。

Effective version v54 enables customer-service legacy request reservations. The Backend
first fences the conversation's previous writers and then starts seeding an immutable
inventory with a fixed cutover identifier. Ra counts unique conversation-scoped request
digests and enables the WAL path only after the expected count has been reserved.
Historical keys carry a reservation only and return an explicit idempotency conflict.
New requests can require a minimum Ra acceptance time. Earlier v53 records still replay.
New commands are rejected while the cluster runs an earlier effective version.

### 授权会话重放 / Authorized conversation replay · v55

有效机器版本 v55 支持 `cs_conversation_replay/3`。Ra 在同一命令中校验当前会话租约、精确的
活跃分派、工作区和坐席栅栏，以及调用方提供的额外修订栅栏，再读取有界 WAL 页。下一页沿用上一页的
`through_seq`，可在有新写入时稳定枚举。正文已回收或存在序号缺口时返回显式错误，
不跳过缺失消息。读取不产生设备确认。

Effective machine version v55 enables `cs_conversation_replay/3`. One Ra command checks
the current session lease, exact active assignment, workspace and seat fences, and
additional supplied revision fences before reading a bounded WAL page. Reuse the previous page's `through_seq` for stable traversal
while new events arrive. Reclaimed payloads or index gaps return explicit errors.
Reads do not record device acknowledgements.

### 客服首响事实 / Customer-service first response · v56

v56 允许在会话分派关闭、所有权栅栏不存在、导入就绪且分区为空时，以精确的接管、会话和
阶段标识写入首响基线。
新坐席消息在同一次 Ra 提交中核对当前分派、工作区、坐席、接管权和会话，校验消息携带的
首响效果并更新事实。回执查询同样要求实时校验这些栅栏。重复请求不推进事实，正文回收后
仍可读取首响状态。v56 只接受坐席
消息，访客消息需另有可持久化入口；访客能力就绪前不得开放正式接管。

v56 permits response-baseline seeding while the assignment is closed, the ownership
fence is absent, inventory is ready and the partition is empty. The seed is bound to the exact enrollment, session and stage
identity. A new seat message checks the current assignment, workspace, seat, ownership
and admission before applying the verified response effect in the same Ra commit.
Receipt reads check the same live fences. Retries do not advance the fact, which remains readable after payload reclamation.
v56 accepts seat messages only. Keep production activation closed pending durable visitor
admission.

### Widget 访客可靠收发 / Widget visitor WAL commands · v57

v57 按安装、令牌摘要、默认工作区、组织、会话、接管权和准入栅栏验证访客请求，并以 Ra
时钟检查到期。访客与坐席共用会话顺序和幂等键空间，写入者类型不同。首条访客文本和首响
状态在同一次提交中写入。回执绑定原会话、访客和请求摘要，重放也核对每条消息的会话和
访客。附件明确拒绝。此处记录 Journal 能力，Widget HTTP 路由仍须独立验收。

In v57, Widget commands verify installation, token digest, default workspace, organization,
session, ownership and admission fences. Token expiry uses Ra time. Visitors share the
conversation sequence and idempotency namespace with seats, with distinct producer
identities. The first visitor text and response-state transition commit atomically.
Receipts bind the original session, visitor and request digest. Replay checks the session
and visitor on every event. Attachments are rejected explicitly. The Widget HTTP routes
require separate verification.

### 客服原生设备回执 / Native customer-service device receipts · v58

v58 使用当前坐席会话和租约中的设备标识，确认同一客服会话内精确的消息 ID 和 WAL 序号。
设备回执写入独立分区。Ra 在提交时导出原消息 ID、当前坐席身份及接受时间，供投影校验。
原生 v58 和 Widget v57 的去重记录保留目标会话。
缺少该字段的旧坐席消息只允许用仍保留的精确原始事件确认。已经接受的回执可在目标正文
回收后进行幂等重试。Widget 凭据未绑定设备，不签发设备回执。

In v58, native device receipts use the current seat session and the device ID from its
lease to confirm an exact message ID and WAL sequence in the same customer-service
session. Receipts use a separate partition. At commit, Ra derives the canonical message
ID, current business identity and acceptance time for projection verification. Native
v58 and Widget v57 deduplication records keep the target session. Older seat messages
require the exact retained original event. An accepted receipt can be retried after the
target body is reclaimed. Widget credentials have no device binding, so they cannot
issue device receipts.

### 普通租约上限 2040 秒 / Ordinary lease ceiling 2040 s · v59

有效机器版本 v59 起，普通 `session` 与 `c2c_send` 租约的 `expires_at_ms - issued_at_ms`
上限从 1800000ms 提高到 2040000ms（30 分钟停库窗 + 4×60s 客户端心跳间隔：停库前至多
一个心跳周期的租约年龄 + 恢复后下一次心跳 + 允许一次心跳失败 + 一个周期余量）。
有效机器版本 ≤58 的命令回放与混合版本集群仍按 1800000ms 校验，保证确定性。
签发与校验模型不变：租约只能来自 PostgreSQL 权威事实，围栏吊销立即生效，Ra 时钟
到期判定不变；企业设备 proof（10 小时）与命令形状不变。旧 Backend 仍可用 ≤1800s
租约与新 Journal 协作；新 Backend 的 2040s 租约需要 Journal 先升级到 v59。

From effective machine version v59, ordinary `session` and `c2c_send` leases may have
`expires_at_ms - issued_at_ms` up to 2040000ms (30 min outage + 4 x 60 s client heartbeat
interval: up to one heartbeat of age before the outage, the next heartbeat after recovery,
one tolerated miss and one interval of slack). Commands applied at effective machine
version <=58 keep the 1800000ms ceiling for deterministic replay and mixed clusters.
Issuance and verification are otherwise unchanged: leases come only from authoritative
PostgreSQL facts, fence revocation still takes effect immediately and Ra-time expiry is
unchanged; enterprise device proofs (10 h) and command shapes are unchanged. An old
Backend still interoperates with a v59 Journal using <=1800 s leases; v59 Journal must be
rolled out before a Backend issues 2040 s leases.

### 幂等墓碑与删除见证容量安全回收 / Idempotency tombstone and witness reclamation · v60

有效机器版本 v60 起，可按 ADR-0006 启用的保留策略退役过期幂等墓碑、删除见证及其关联索引，
冻结容量仍由 `max_dedup_entries` 等硬上限保护；策略默认关闭。v59 已用于普通租约上限 2040 秒，
本功能在其之上只占用 v60，v58 日志与快照可被 v60 直接读入，旧命令按原机器版本重放。
混合版本集群中有效版本低于 v60 时，策略与回收命令答 `{error, unsupported_command}`。
滚动升级与快照兼容细节见 [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md)
和[运维手册](IDEMPOTENCY-RETENTION-OPERATIONS.md)。

From effective machine version v60, the retention policy of ADR-0006 can retire expired idempotency
tombstones, delete witnesses and their related indexes; the frozen capacity stays protected by the
hard caps such as `max_dedup_entries`, and the policy is off by default. v59 is already used by the
ordinary lease ceiling of 2040 s, so this feature takes v60 on top of it; v58 logs and snapshots are
read directly by v60 and old commands replay under their original machine version. In a mixed
cluster whose effective version is below v60, policy and reclamation commands answer
`{error, unsupported_command}`. Rolling-upgrade and snapshot compatibility details are in
[ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md) and the
[operations guide](IDEMPOTENCY-RETENTION-OPERATIONS.md).

### 自退与群主转让 / Self-leave and ownership transfer · v48

后续候选 `pg30_bound5_v48_20261212` 在同一隔离节点加载 v48，复用 v47 数据目录。
OTP 28、29 各通过 106 项 EUnit 和 xref。Ra 在最终写入自退时再校验当前代际的角色，
拒绝群主自退及缺少可信角色的请求。旧日志按写入时的机器版本重放。
新调用方须等集群的有效机器版本达到 v48 才能使用新预检，禁止回退旧预检。
升级前暂停旧调用方的自退请求。尚未验证混合版本滚动升级。

The later local candidate loaded v48 with the v47 data directory on one isolated node.
OTP 28 and 29 each passed 106 EUnit tests and xref. Ra checks the current tenure's
rank again at commit, denying owners and unverified roles. Replay retains the
original machine version semantics. Suspend self-leave from older callers before
upgrading. New callers require effective cluster version 48 and must never fall
back to the old preflight. Mixed-version rolling upgrades remain unverified.

## 1. 依赖声明 / Dependency declarations

| 项目 / Item | Ra 声明 / Ra declaration | 证据 / Evidence |
|---|---|---|
| Journal | Hex `ra` 3.3.0 | `rebar.config` |
| Backend dependency pin | Git tag `v3.3.0` from `rabbitmq/ra` | `include/deps.mk` |
| Backend build and release | `BUILD_DEPS` and explicit `load` entries | `Makefile`, `relx.config` |
| Khepri upstream main | declares `ra` 3.3.0 | `rabbitmq/khepri/rebar.config` |

## 2. Upstream metadata / 上游元数据

- Ra tag: `v3.3.0` at https://github.com/rabbitmq/ra/tree/v3.3.0
- Ra runtime dependencies declared in upstream `rebar.config`: `gen_batch_server 0.10.0`, `aten 0.6.0`, `seshat 1.0.1`.
- Ra application declares OTP applications `kernel`, `stdlib`, `sasl`, `crypto`, `aten`, `gen_batch_server`, `seshat`.
- Upstream README lists OTP 27, 28, and 29 support.
- Upstream Ra license is dual Apache-2.0 / MPL-2.0. IMBoy Journal remains MPL-2.0; retain upstream notices and license texts.

## 3. Original gate records / 早期门禁记录（后续核销见 §7）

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

### PG30 v51 接力候选

Journal 与 Backend 的声明均固定 Ra 3.3.0。实测 v51 源码通过 OTP 28、29 各 129 项 EUnit 和 xref。
第八轮隔离演练记录 PostgreSQL 实际停机 1815.195 秒、业务全绿观测下界 1810.011 秒。
V-05 和 V-09 的当前发布证据仍缺可复现的固定依赖。Backend 现有固定版本可获取，但其机器版本为 v48，
实测 v51 含接力工作树改动。V-08 的历史三成员证据按对应候选保留。

OTP 28、29 的三成员隔离演练均从固定 v48 源码逐个替换到实测 v51。混合阶段有效版本保持 v48，
包括 v51 成员当选 leader 时。普通 WAL 追加继续可用，新授权命令被拒。全部成员达到 v51 后，
原节点身份和 WAL 序号保留，同 ID 重试返回原序号。主动停止 leader 后，重选节点可读写授权并继续追加。
该演练覆盖通用 WAL 与短期授权命令。企业直发和频道在混合版本阶段的完整业务链路仍待验。
接力证据见 Backend `docs/engineering/pg30-status.json`。

滚动补验还直接提交了企业直发和频道的新 Ra 命令。混合期有效版本为 v48，
即使 v51 成员担任 leader，新命令也返回 `unsupported_command`。全员 v51 并重选
leader 后，缺少可信授权的同一命令返回 `invalid_enterprise_authority`。
Backend HTTP 层的混合版本与全升级正向验收仍需独立证据。
本组三成员证据覆盖 v48 直接滚动至 v51。单成员真实 v50 WAL 的 v51 重放证据覆盖
原事件、原回执及原序号。逐台经 v49、v50、v51 的组合升级尚未演练。
集群有效机器版本推进后，没有以旧 BEAM 降级的恢复证据。
新版 Backend 的企业绑定写入入口应在集群有效机器版本确认达到 v51 后接管流量，
混合期的新命令会明确拒绝。
