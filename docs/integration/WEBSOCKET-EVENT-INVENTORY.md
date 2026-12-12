# WebSocket 业务事件清单 / WebSocket Business Event Inventory

## PG30 本地候选 / PG30 local candidate · 2026-12-12

本节记录本地验收范围。以下 MVP03 表格和 §5 是历史收据。当前可靠写入由 WAL
受理，禁止以业务开关切回旧写入路径。协议 Ping/Pong 仅保活，不能用来证明业务心跳或租约续期。

| 范围 | 当前证据与边界 |
|---|---|
| C2C、C2G | 双向单聊、群正文与已读、编辑、撤回有协议短停证据。裁剪、慢设备、真实终端及旧租约仍需在统一窗口对账。 |
| ACK、NACK | 已验证按设备持久回执。NACK 表示拒绝，不计入成功。提交、投递、客户端确认、可见性和投影分别取证。 |
| C2S | 停库时依赖 PG 的同步请求可关联到可重试错误。拒绝结果不能计作同步成功。 |
| S2C | 小米断线后自动应用单聊及群聊全员删除，设备确认与恢复后投影已逐条匹配。其他持久通知按 action 独立核销。 |
| RTC | 小米与 macOS 双向 relay 实测覆盖停库至少 20.148 秒，不能推及冷呼叫、全部终态或 1800 秒窗口。 |
| 授权 | 已签发且有效的设备租约支持重连。新登录、缺可信授权、过期和撤权分别验证，禁止绕过签名或密钥检查。 |

Evidence is scoped to short isolated runs. WebSocket liveness, durable acceptance,
device acknowledgement and final visibility are separate checks. See Backend
`docs/engineering/pg30-status.json` for candidate fingerprints and per-run results.
The original pilot records below do not describe the current routing policy.

## 中文

### 1. MVP03 试点历史范围

本清单对应 MVP 0.3 的显式启用、已有连接、有效授权租约、C2C 普通文本试点，不代表全部 WebSocket 业务已经迁移。实测证据以 Backend 的 `docs/architecture/imboy-journal-integration-contract.md` 和 PR 锁定提交为准。**（2026-12-07 状态回填：30 分钟演练结果与 M08A 设备 ACK 通道见文末「§5 状态回填」；表中状态对应 MVP03 试点。扩展范围的验收状态见文末说明。）**


服务端支持不透明加密载荷，不等于 Flutter 加密发送已通过停库验收：客户端逐次发送的设备目录/密钥检查仍依赖 PostgreSQL，禁止绕过这些安全检查。

### 2. 迁移状态

| 业务入口 | 当前路径或限制 | 状态 |
|---|---|---|
| C2C 普通文本 | route/6 → chat_journal_logic → 授权 DS/租约 → Journal 提交并回读 → 实时投递；Projector 异步投影 PG | IMPLEMENTED；真实单节点/三节点 60 秒停库专项通过；30 分钟结果见集成合同 |
| C2C 不透明加密正文 | 同一提交路径，保留 imboy_policy:validate_message_write/6 策略验证 | IMPLEMENTED；Flutter 端到端停库 BLOCKED |
| C2G 普通消息 | route/6 → 群授权 → c2g:/c2gctl: 投影 | IMPLEMENTED（2026-12-08 回填）：journal bda68e9 群授权 + Backend f6e97c5ad C2G 面——群 90001 590s 真停库 drill PASS、T10 1811s 全类型窗停机中 commit |
| C2C/C2G 编辑、撤回、已读、操作确认、房间密钥转发 | 非 action 通道（message.c2c.action.v1 经 act: 分区） | IMPLEMENTED（2026-12-08 终回填，PG30-ACTIONS-24H）：撤回/编辑（受理时点 journal 出生时戳回扫验真 + 融合守卫 commit_action_tx/9 judged_at 锚复核 + 排空判据）；已读/操作确认（WAL 动作通道+投影落读模型，通知腿所有权拒绝=sanctioned skip、游标为已读权威）——短停库窗实测受理+投影 ✓，撤回目标永久缺失活体实证 checkpoint 自愈至 journal 头。残余：房间密钥转发未含（随 E2EE TODO） |
| C2C 输入状态 | journal_allowed_action 白名单 → 心跳门内存中继（无 WAL/无 PG 依赖，离线静默） | IMPLEMENTED（2026-12-08 回填，PG30-ACTIONS-24H）：白名单实测 ✓；coalesce 参数化合同已落地（min_interval/event_ttl 配置驱动，fail-open）——msg_c2c_input_tests 8/8 两遍绿（基线 boot 取消脸复绿）；throttle 分层单窗收敛（refreshtoken_minute/_second，生产语义零变化） |
| C2C 引用、阅后即焚及其他消息类型 | reply_to/expire_secs 已入白名单与 WAL body（additive 兼容） | IMPLEMENTED（2026-12-08 回填，PG30-ACTIONS-24H）：投影端 expire_at=accepted_at+expire_secs 时点保真、ReplyMeta 三列透传——17 例聚焦 ✓。停库期 realtime 投递面已落地（投影排水补投+时间窗判重，宁重投不漏投）——backlog 套件 12/12 + journal delivery drill（4 放行脸+6 保留拒脸）+ msg_store_worker 回归 46/46 + eqWAlizer 零新增 |
| C2C CLIENT_ACK | websocket_handler → chat_journal_logic:client_ack/4；验证当前身份和原事件后持久化送达事件；Projector 清理离线暂存 | IMPLEMENTED；真实停库及恢复专项覆盖 |
| CLIENT_NACK、其他类型的客户端 ACK | 否定确认无持久化语义，重投由投递层负责 | NOT_INTEGRATED（设计范围外：无可靠写收益） |
| C2S 请求及离线同步 | msg_c2s_logic；PG 查询/游标仍为原合同 | NOT_INTEGRATED（设计范围外：停库期读模型冻结，拉取走 PG 原合同——WAL 只保写可靠性） |
| S2C 客户端操作 | msg_s2c_logic | NOT_INTEGRATED（设计范围外：服务端下行通知面，非客户端可靠写） |
| RTC 信令 | webrtc_ws_logic；需逐 action 判定持久化等级 | AUDIT_REQUIRED →（2026-12-08 回填）已锚定：Backend f6e97c5ad webrtc_journal_transition 状态机 + journal bda68e9 rtc 专用 append 面（rtc: 分区、租据围栏、回收保留面）；停机中 append/readback/守卫实证；双会话信令级探针（PG up/down）——逐帧 PASS（rtc:42 seq1-4：offer/answer/candidate/bye，read_rtc_call 读回 entries 1..4）；PG down 腿：停库中 candidate seq7/8 双 committed（缓存租约 Ra-proof 无 PG 读）、新呼叫 fail-closed、恢复 bye seq9 + readback head_seq=9 无缝零杂散（receipt: rtc-dual-session-probe-receipt.json，Backend 仓）；真机 LiveKit 媒体=正式卡片 rtc-device-media-card.md 待属主持真机执行 |
| 已有连接心跳/会话有效性 | 使用有界租约；失效后拒绝，不在停库时延长权限 | IMPLEMENTED；真实停库专项覆盖 |
| 新登录、新连接、冷授权 | 仍需 PG，不能从已有连接试验推导可用性 | BLOCKED（架构性 fail-closed：安全边界，非欠账） |
| HTTP 发送结果查询 | 仅精确 GET message_result 使用签名验证、设备/会话租约和 Journal 提交证明 | IMPLEMENTED；真实签名请求停库专项覆盖 |

### 3. 已实现路径的合同

1. Backend 根据账号、设备、会话版本、好友/拒绝关系和加密策略签发有界授权租约。缓存同步控制面必须先 ready；真实撤权/版本失效会取消租约。部署实例标识不是租户授权数据库。
2. PG 健康时显式保留 `j<8 个小写十六进制字符>_` 消息前缀；迁移 298 阻止旧写入方使用保留前缀。Manifest 只在保留关系验证后下发合同。Flutter 在本地持久化/E2EE 绑定前创建 ID，重试保持原 ID。
3. 服务端生成稳定事件键及规范化请求指纹。Journal 提交且回读指纹匹配后才返回 `durability: journal_committed`。超时意味着结果未知。
4. `journal_seq`/`partition_seq` 是 Journal 坐标；PG 投影独立分配 `conv_seq`。两者不能混用，历史游标/跨阶段对账仍是发布门槛。
5. 消息、幂等收据、checkpoint 在同一个 PG 事务提交。未知提交结果通过重读持久 checkpoint 解决。CLIENT_ACK 幂等投影，不能复活已送达离线消息。
6. 磁盘容量、未投影事件、租约、投影并发及 deadline 均有上限。容量不足、权限失效或多数派不可用时拒绝可靠成功，不使用无界内存缓冲。

### 4. 状态及新增 action 要求

- NOT_INTEGRATED：未接入 Journal。
- AUDIT_REQUIRED：调用链/持久化语义尚未审计完成。
- IMPLEMENTED：代码已接入，测试范围须另外说明。
- BLOCKED：存在明确且尚未解决的合同/依赖问题。
- RESIDUAL：已落地但留有显式登记的残余（见行内）；2026-12-08 四项残余处置全部回填完毕，占位符已清零。

新增 action 必须记录 handler → logic → DS → Repo 调用链、每项 PG 依赖、服务端 durability 分类、授权/撤权语义、幂等键/分片键，以及 COMMITTED、DELIVERED、CLIENT_ACK、PROJECTED 的独立状态，提供真实故障及恢复证据。Ping/Pong 和协议传输控制帧本身不写入 Journal；业务送达 ACK 按离线恢复合同单独处理。

## English

### 1. Historical MVP03 pilot scope

This inventory describes the opt-in MVP 0.3 ordinary-C2C-text pilot on existing connections with valid authorization leases. It does not claim that every WebSocket business action has migrated. Measured evidence is recorded in Backend's `docs/architecture/imboy-journal-integration-contract.md` and the commits pinned by the PRs. **(2026-12-07 status backfill: the 30-minute drill results and the M08A device-ACK channel are documented in "§5 Status backfill" at the end of this file; table statuses reflect the MVP03 pilot. Acceptance status of the extended scope is described in the closing notes.)**


Server-side opaque encrypted-payload support does not establish Flutter encrypted-send outage availability: per-send device-directory/key checks still require PostgreSQL. Bypassing those security checks is prohibited.

### 2. Migration status

| Business entry | Current path or restriction | Status |
|---|---|---|
| Ordinary C2C text | route/6 → chat_journal_logic → authorization DS/lease → Journal commit/readback → realtime delivery; asynchronous PG projection | IMPLEMENTED; real single-node/three-node 60-second outage checks passed; see integration contract for 30-minute result |
| Opaque C2C encrypted body | Same commit path, retaining imboy_policy:validate_message_write/6 policy validation | IMPLEMENTED; Flutter end-to-end outage BLOCKED |
| Ordinary C2G messages | route/6 → group authorization → c2g:/c2gctl: projection | IMPLEMENTED (backfilled 2026-12-08): Journal bda68e9 group authorization + Backend f6e97c5ad C2G surfaces — group 90001 590s real-outage drill PASS, T10 1811s all-type window mid-outage commits |
| C2C/C2G edits, recalls, read receipts, action acknowledgements, room-key relay | Action channel (message.c2c.action.v1 via act: partitions) | IMPLEMENTED (final backfill 2026-12-08, PG30-ACTIONS-24H): revoke/edit (admission journal birth-time scan + fused guard commit_action_tx/9 judged_at anchor + drain verdict); read/ack (WAL action lane + projection, notice-leg ownership refusal = sanctioned skip, cursor is read authority) — short-outage acceptance + projection proven live, permanently missing revoke targets no longer wedge the act: partition. Residual: room-key relay excluded (E2EE TODO) |
| C2C typing | journal_allowed_action allowlist → heartbeat-gate in-memory relay (no WAL/PG dependency, silent when offline) | IMPLEMENTED (backfilled 2026-12-08, PG30-ACTIONS-24H): allowlist proven; coalesce parameterized contract landed (min_interval/event_ttl config-driven, fail-open) — msg_c2c_input_tests 8/8 twice-green (baseline boot-cancelled face recovered); throttle layered single-window convergence (refreshtoken_minute/_second, zero production semantic change) |
| C2C quotes, burn-after-reading, other message types | reply_to/expire_secs allowlisted + WAL body (additive) | IMPLEMENTED (backfilled 2026-12-08, PG30-ACTIONS-24H): projection expire_at=accepted_at+expire_secs point-faithful, ReplyMeta three-column passthrough — 17 focused cases; outage-period realtime delivery surface landed (projection-drain re-delivery + time-window dedup, favoring re-delivery over loss) — backlog suite 12/12 + journal delivery drill (4 allow faces + 6 retained refusals) + msg_store_worker regression 46/46 + eqWAlizer zero new |
| C2C CLIENT_ACK | websocket_handler → chat_journal_logic:client_ack/4; validates identity and original event, persists delivery event; Projector clears offline staging | IMPLEMENTED; real outage/recovery checks cover this path |
| CLIENT_NACK, other client ACK types | Negative acks carry no persistence semantics; re-delivery is the delivery layer's job | NOT_INTEGRATED (out of scope by design: no reliable-write benefit) |
| C2S requests and offline sync | msg_c2s_logic; PG queries/cursors retain original contract | NOT_INTEGRATED (out of scope by design: read model is frozen during outage; pulls use the original PG contract — WAL covers reliable writes only) |
| Client-triggered S2C operations | msg_s2c_logic | NOT_INTEGRATED (out of scope by design: server-push notification surface, not client reliable writes) |
| RTC signaling | webrtc_ws_logic; durability requires per-action review | AUDIT_REQUIRED → (backfilled 2026-12-08) anchored: Backend f6e97c5ad webrtc_journal_transition state machine + Journal bda68e9 rtc-specific append surface (rtc: partition, lease fence, reclaim retention); mid-outage append/readback/guard proven; dual-session signaling-level probe (PG up/down) — all-frame PASS (rtc:42 seq1-4: offer/answer/candidate/bye, read_rtc_call entries 1..4); PG-down leg: mid-outage candidates seq7/8 both committed (cached-lease Ra-proof, no PG read), new-call fail-closed, recovery bye seq9 + readback head_seq=9 gapless (receipt: rtc-dual-session-probe-receipt.json, Backend repo); on-device LiveKit media = formal card rtc-device-media-card.md awaiting owner execution on real devices |
| Existing-connection heartbeat/session validity | Bounded leases; expiration denies access, outages do not extend authority | IMPLEMENTED; real outage checks cover this path |
| New login, new connections, cold authorization | Still needs PG; existing-connection tests do not establish availability | BLOCKED (architectural fail-closed: security boundary, not debt) |
| HTTP send-result lookup | Only exact GET message_result uses signature checks, device/session leases, and Journal commit proof | IMPLEMENTED; real signed requests tested during outage |

### 3. Implemented contracts

1. Backend issues bounded leases based on account, device, session epoch, friendship/deny relations, and encryption policy. The cache-sync control plane must be ready first. Actual revocation/epoch invalidation cancels leases. A deployment instance identifier is not a tenant-authorization database.
2. Healthy PG explicitly reserves a `j<8 lowercase hexadecimal characters>_` message prefix. Migration 298 fences legacy writers from reserved prefixes. Manifest advertises the contract only after reservation verification. Flutter creates IDs before local persistence/E2EE binding; retries preserve them.
3. Backend derives stable event keys and canonical request fingerprints. It returns `durability: journal_committed` only after Journal commit and matching readback. Timeout means unknown outcome.
4. `journal_seq`/`partition_seq` are Journal coordinates. PG independently allocates `conv_seq` during projection. They are not interchangeable; historical cursors and cross-phase reconciliation remain release gates.
5. Messages, idempotency receipts, and checkpoints commit in one PG transaction. Unknown commit outcomes are resolved by rereading durable checkpoints. Idempotent CLIENT_ACK projection must not resurrect delivered offline messages.
6. Disk usage, unprojected events, leases, projector concurrency, and deadlines are bounded. Insufficient capacity, expired authority, or lost quorum denies durable success instead of buffering in unbounded memory.

### 4. Status definitions and additional-action requirements

- NOT_INTEGRATED: No Journal integration.
- AUDIT_REQUIRED: Call-chain/durability audit remains incomplete.
- IMPLEMENTED: Code is integrated; tested scope must be stated separately.
- BLOCKED: An explicit contract/dependency gap remains unresolved.
- RESIDUAL: Landed with an explicitly registered residual (see inline notes); all four residual disposals backfilled on 2026-12-08, placeholders cleared.

Every additional action must document handler → logic → DS → Repo, each PG dependency, server-selected durability, authorization/revocation, idempotency/partition keys, and independent COMMITTED, DELIVERED, CLIENT_ACK, and PROJECTED states, backed by real fault/recovery evidence. Ping/pong and protocol transport controls themselves are not Journal events; business delivery ACK is handled separately under the offline-recovery contract.

### 5. 状态回填 / Status backfill（2026-12-07，MVP03 车道收口后）

> §2 的状态表是 **2026-12-04 时点**的范围声明，写于 PG 30 分钟正式演练与 M08A 设备 ACK
> 通道落地之前。回填两件事：

**① 30 分钟演练结果（§2 表中「30 分钟结果见集成合同」的回填）**：
M10 正式演练达标（2026-12-06，receipt=Backend 仓 `docs/engineering/receipts/m10-1800s-drill-receipt.json`；2026-12-08 路径修正——Backend 仓无 `reports/reliability/`）：PG 停机 **1815s ≥ 1800s**，
**15123/15123** `C2C_SERVER_ACK`，ack_seq 5→15127 **连续零断档零丢失**；三成员 journal
集群（leader=fd1）全程受理；projector 恢复后精确收敛 15127；REST 离线补拉排空。
表中 IMPLEMENTED 各行（C2C 普通文本 / CLIENT_ACK / 心跳租约 / HTTP message_result）
即该演练覆盖的路径。

**② M08A 设备 ACK 通道（本文未及收录的新增集成）**：
Backend main `364f419f9`（M08A，C-04 方案A）已激活设备游标 ACK 通道，作为 §2
「C2C CLIENT_ACK」之外的序号级 ACK 面独立通道：事件 `sync.device_ack.v1` @
`devack:{uid}:{did}` 分区（journal 通用 append 摄入，零 journal 代码改动）、Backend
迁移 316 `device_sync_cursor` CAS 投影、WS 帧 `device_ack` / `device_ack_confirm` /
`device_ack_rejected`（AHEAD / TRANSIENT fail-closed）、flutter schema v42 活路径
（合同门 `journal_device_cursor` 之后启用）。合同真源=Backend 仓
`reports/m08a/C04-A-contract-freeze.md`（FROZEN）。

**③ 试点范围与后续验收**：

§2 原始矩阵的 6 个 BLOCKED 已于 2026-12-08 全部回填落地（残余见各行）；3 个 NOT_INTEGRATED 为设计范围裁决（各行已注明理由）；1 个 AUDIT_REQUIRED（RTC）已锚定，ws 双端/媒体面待验。M10 的 1815 秒 PostgreSQL 停机回执覆盖已有连接下 C2C 普通文本的写入确认。
超载后的客户端自动补拉和最终可见账目仍待核销。

后续全范围验收按 action 核对 C2C、C2G、C2S、S2C、WebRTC 和后台系统消息。
以 Backend 接力工作树的 `docs/engineering/pg30-t0-inventory.md` 与
`docs/engineering/pg30-status.json` 为准，逐项绑定当前候选和故障证据。
授权无法安全判定时保留明确拒绝，并在可用性验收中记录受影响的操作。

### PG30 v51 接力候选

第八轮停库样本覆盖个人及企业的单聊、群聊和频道正文，各三条，共 18 条。
逐条复核提交、投递、设备确认、最终可见及恢复投影。C2S 归档同步在停库时明确返回可重试错误。
同窗小米和 macOS 通过双端 relay 音视频样本。该样本覆盖一次呼叫，完整信令状态矩阵另验。
仍按 Backend 的逐 action 矩阵核销未覆盖的 ACK 和 Action。第八轮原始驱动退出码与独立时钟区间复核
均见 Backend `docs/engineering/pg30-status.json`，记录键为 `pg30_native20x8_evidence_20261213`。

第九轮原始驱动退出 0。隔离 PostgreSQL 停机 1815.270 秒，业务全绿观测下界
1810.031 秒。已有有效设备租约的客户端可重连；同窗另验了真实撤权和到期拒绝。
首次登录与缺少预授权的新会话仍需 PostgreSQL。

C2C 峰值补拉修复的第四轮在 PostgreSQL 恢复前补齐 7,780 条，余 120 条在恢复后补齐。
第五轮保留已确认历史，清空旧待补积压后，在隔离 PostgreSQL 停机约 346 秒期间，小米
自动补齐本轮 7,900 条。恢复后正文与本设备 ACK 逐条投影一致。正式发布候选的
全消息统一窗口仍待验收。见 Backend `docs/engineering/pg30-status.json` 中
`pg30_t1_scan512_r4_projected_r5_started_20261213` 和
`pg30_t1_scan512_r5_exact_pass_20261213`。
