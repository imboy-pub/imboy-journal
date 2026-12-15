# 幂等与围栏容量审计 / Idempotency and fence capacity audit

> 状态：事实记录，2026-12-14。基线为 Journal `44816b9`（机器 v58，Ra 3.3.0）与 Backend `9ceac174d`
> （`include/deps.mk:49` 钉同一 Journal 提交）。设计、取舍和待决事项见
> [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md)。
>
> Status: factual record, 2026-12-14. Baseline: Journal `44816b9` (machine v58, Ra 3.3.0) and Backend
> `9ceac174d` (`include/deps.mk:49` pins the same Journal commit). Design, trade-offs and open decisions
> are in [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md).
>
> 更正（2026-12-15，实施 ADR-0006 时发现）：第 5、8、10 节的结构清单漏了 `group_action_targets`，
> 已在表中补上。每条被受理的单聊与群聊消息都登记一个删除源见证，所以见证数与消息数同阶，
> 这也是 ADR-0006 把见证保留窗设为启用必填项的原因。本文其余内容是 v58 基线上的事实，未改动。
>
> Corrections (2026-12-15, found while implementing ADR-0006): the lists of structures in sections 5, 8
> and 10 missed `group_action_targets`; the tables now include it. Every accepted C2C and group message
> registers a delete source witness, so witnesses grow with the message count, which is why ADR-0006 makes
> the witness retention window mandatory for enabling. Everything else is the v58 baseline and is unchanged.

## 中文

### 1. 结论

1. **`max_dedup_entries` 只增不减是结构性的。** 每条被受理的事件在 `idempotency` 表写入一条墓碑；
   整台机器只有 RTC 到期回收会删除墓碑。checkpoint 回收正文，不回收墓碑；snapshot 保存整个状态，包括墓碑。
2. **耗尽后所有事件类写入一起失败。** 单聊、群聊、各类回执、S2C 通知与删除、客服、企业频道、群管理动作
   共用同一个容量门。HTTP 登录、刷新 token、登出不写 Journal，不受影响。但在配置了
   `journal_lease_tenant` 的实例上，WebSocket 接入依赖另一张同样只增不减的表 `lease_fences`。
3. **后端没有专门处理容量错误。** Backend `src/` 中没有任何位置匹配 `dedup_capacity_exceeded`、
   `partition_capacity_exceeded` 或 `{capacity_exceeded, _}`。它们落入通用的 `{error, _}` 分支，
   表现为 `service_unavailable`、HTTP 503 或 `ACT_REJECTED_TRANSIENT`；S2C 删除被归类为终态 `invalid`，
   客户端被告知不要重试。
4. **没有水位可观测，也没有恢复路径。** `overview/1` 不报告幂等条目数。API 文档写明耗尽后需要人工容量处置，
   但仓库里没有任何能释放墓碑的命令。
5. **Revision Fence 是独立的容量问题。** 上限 100,000 个键，没有回收，耗尽后需要新键的业务变更全部失败。
   它的值同时是 Journal 做前置条件判定时要读的状态快照，因此不能按时间一刀切删除。
6. **状态机里只增不减的存储不止这两张。** 还有 `lease_fences`（100 万）、`lease_partitions`（10 万）、
   `partition_seq`（10 万）、`delete_source_witnesses`、`c2c_wire_ack_targets`、`cs_legacy_seeds`、
   `group_members`，在源码中都没有删除路径。
7. **规模成本已实测。** 每条墓碑连同 `event_ids` 条目占 443.5 字节，默认上限满表 423 MB；
   达到上限时一次快照交接的状态复制约 0.19 秒（本机）。

### 2. 方法与范围

| 手段 | 内容 |
|---|---|
| 阅读 | `src/` 全部 21 个模块中与幂等、围栏、见证、checkpoint、snapshot、reclaim 相关的代码；`docs/architecture/ADR-0004`、`ADR-0005`；`docs/api/API.md`；Backend `deps/ra` 3.3.0 中命令元数据、快照与版本升级的实现 |
| 运行 | 把 Journal 源码编译到临时目录，不经集群直接驱动 `imboy_journal_wal_machine:apply/3` 与 `tick/2`（OTP 29，Apple 笔记本）。可重复的用例在 `test/imboy_journal_capacity_audit_tests.erl` |
| Backend | 以 `9ceac174d` 为准全仓检索 Journal 调用面并逐条抽检；文中行号均已核对 |
| Flutter | 只读查看 `lib/service/message_retry.dart` 的重试策略 |

未做的事：没有在真实 Ra 集群上做容量耗尽演练；没有接触任何生产配置或数据；
Backend 各围栏键族的读取方缓存行为没有逐一盘点。绝对耗时与内存是单机数字，只用来说明量级。

### 3. 容量门与增长来源

#### 3.1 容量门

`append_within_global_capacity/4`（`src/imboy_journal_wal_machine.erl:3280`）是所有事件类命令共用的入口，
按以下顺序拒绝：

1. `pending_count >= max_events` → `{capacity_exceeded, event_count}`
2. 字节超过 `max_pending_payload_bytes` → `{capacity_exceeded, payload_bytes}`
3. `map_size(idempotency) >= max_dedup_entries` → `dedup_capacity_exceeded`（3293、3305）
4. 新分区且分区数达到 `max_partitions` → `partition_capacity_exceeded`

墓碑查找发生在容量门之前（`append_valid_event/3`，2973）。所以容量满时新事件被拒，
已受理事件的原样重试仍然返回 `duplicate`。

`max_dedup_entries` 默认 1,000,000（`src/imboy_journal_cluster.erl:657`）。Backend 没有在任何配置里设置它；
`config/sys.config.example:936–949` 只设置了 `required_consumers`、`max_pending_payload_bytes` 和
`snapshot_interval`。

#### 3.2 墓碑的插入点

| 插入点 | 位置 | 说明 |
|---|---|---|
| 事件受理 | `wal_machine.erl:3334` | 所有事件类命令 |
| RTC 信令 | `append_indexed_rtc` | RTC 车道自有保留期 |
| 客服切换预占 | `src/imboy_journal_cs_legacy.erl:100` | 为 WAL 之前已处理的请求键预占墓碑，形状 `{Id, {cs_legacy_v54, Cutover}, Partition, 0}`；没有对应事件，也没有受理时间 |

唯一的删除点是 RTC 回收 `rtc_remove_metadata/2`（3266–3278）。

#### 3.3 每类业务命令消耗一条

| 业务操作 | Backend 调用点（`9ceac174d`） | Journal 命令 | 分区 |
|---|---|---|---|
| 单聊发送 | `src/msg_journal_writer.erl:115` | `append_if_owner_and_lease` | `c2c:{min}:{max}` |
| 群聊发送 | `src/msg_journal_writer.erl:202` | `append_group_with_sequence` | `c2g:{gid}` |
| 单聊撤回、编辑 | `src/msg_journal_c2c_mutation_ingress.erl:119` | `append_c2c_mutation` | `c2cmut:` |
| 群动作（已读、撤回、编辑） | `src/msg_journal_c2g_action.erl:238` | `append_group_action` | `c2gact:{gid}` |
| 设备回执（`c2c/device_ack`） | `src/msg_journal_device_ack.erl:231` | `append` | `devack:` |
| 单聊离线回执 | `src/msg_journal_c2c_device_ack.erl:44` | `append_c2c_message_ack` | 机器按目标解析 |
| 群设备回执 | `src/msg_journal_c2g_device_ack.erl:99` | `append_group_device_ack` | `c2g:{gid}` |
| S2C 设备回执 | `src/msg_journal_s2c_device_ack.erl:77` | `append_s2c_device_ack` | 目标事件所在分区 |
| S2C 通知（好友申请、群通知等） | `src/msg_journal_s2c_notice.erl:1076` | `append_recipient` | `s2cnotice:` |
| 定时提醒 | `src/msg_journal_s2c_reminder.erl:159` | `append_recipient_at` | `s2cnotice:` |
| S2C 删除 | `src/msg_journal_s2c_delete.erl:150` | `append_s2c_delete` | `s2cdel:{source}` |
| 客服坐席消息、访客消息 | `src/msg_journal_cs_send.erl:282` | `append_fenced_event` | `fenced:` |
| 客服设备回执 | `src/msg_journal_cs_seat_ack.erl:66` | `append_cs_device_ack` | `fenced:` |
| 企业单聊直发 | `src/msg_journal_writer.erl:64` | `append_enterprise_c2c` | `c2c:` |
| 企业群直发 | `src/msg_journal_enterprise_direct_send.erl:398` | `append_enterprise_group` | `c2g:` |
| RTC 信令 | `src/logic/webrtc_journal_transition.erl:243` | `append_rtc_signal` | `rtc:{0..63}` |

增长来源就是这些业务的累计量：每条消息、每个回执、每次群动作、每条通知各占一条，直到集群 WAL 被清空。

#### 3.4 墓碑形状与时间

| 形状 | 车道 | 墓碑里带 Ra 受理时间 |
|---|---|---|
| `{Id, {canonical_etf_v1, Hash}, Partition, Seq}` | 单聊、群聊、群管理动作、devack 等默认追加 | 否 |
| `{Id, {guarded_delete_v27, Hash}, P, Seq}` | S2C 删除 | 否 |
| `{Id, {guarded_c2c_ack_v29, Hash}, P, Seq}` | 单聊回执 | 否 |
| `{Id, {guarded_s2c_ack_v30, Hash}, P, Seq}` | S2C 设备回执 | 否 |
| `{Id, {guarded_recipient_v31, Hash}, P, Seq}` | S2C 通知 | 否 |
| `{Id, {guarded_fenced_append_v44, Hash, Time}, P, Seq}` | fenced 事件 | 是 |
| `{Id, {guarded_c2c_mutation_v34, Hash, Time}, P, Seq}` | 单聊变更 | 是 |
| `{Id, {fenced_receipt_v52, …, Receipt}, P, Seq}` 等 5 种 | fenced、客服、企业回执 | 是 |
| `{Id, {guarded_cs_device_ack_v58, Hash, Accepted, …}, P, Seq}` | 客服设备回执 | 是 |
| `{Id, {cs_legacy_v54, Cutover}, P, 0}` | 客服切换预占 | 否，且没有事件 |

来源：`stored_fingerprint/4`（`wal_machine.erl:3364–3392`）、`imboy_journal_cs_legacy.erl:110`。
这些形状在 12 处以上的代码里被模式匹配，改动形状的影响面很大。

事件元数据本身带 Ra 受理时间（`accepted_at_ms`、`c2c_replay_until_ms`、`group_replay_until_ms`，
`wal_machine.erl:3395–3471`；3413 行写明保留期从 Ra 受理时刻起算，与客户端时间戳无关），
但这些元数据随正文一起被回收。

### 4. 为什么 checkpoint 和 snapshot 释放不了幂等容量

`checkpoint/5`（3967）在更新 checkpoint 后调用 `reclaim_partition/3`，最终进入 `reclaim_through/3`
（4167–4195）。这个函数只做五件事：从 `partition_index` 删除序号、从 `events` 删除元数据、
从两个重放收件箱和到期提示中删除引用、扣减 `pending_count` 与 `pending_payload_bytes`、
推进 `reclaimed_through`。它不碰 `idempotency`，也不碰 `event_ids`。

实测（`max_dedup_entries => 2`，见 `checkpoint_reclaim_does_not_release_dedup_capacity_test_`）：
所有消费方 checkpoint 之后 `pending_count = 0`、正文为空，`idempotency` 与 `event_ids` 仍是 2；
时钟前进 48 小时后 `tick/2` 没有任何提案，新追加依旧 `dedup_capacity_exceeded`。

snapshot 也不能释放。`maybe_release_cursor/3`（3563）与 `control_result/2`（788）把**整个状态**作为
`release_cursor` 效果交给 Ra，Ra 把它整体写进快照（`ra_log.erl` 的 `suggest_snapshot`）。
快照让旧日志可以截断，但状态里有什么，快照里就有什么。ADR-0004 第 50 行和 `docs/api/API.md:58`
对这一点有明文：去重记录在正文回收后继续保留并占用容量预算，当前没有自动过期策略。

### 5. 交叉引用：哪些记录互相依赖

| 记录 | 依赖方向 | 证据 |
|---|---|---|
| `event_ids` | 与墓碑一对一 | 插入点 3332；RTC 回收时一并删除（3276） |
| `delete_source_witnesses` | 每条源消息一条，靠去重预算间接有界 | `imboy_journal_s2c_delete.erl:53–58`；ADR-0005：`map_size(delete_source_witnesses) <= map_size(idempotency) <= max_dedup_entries` |
| `c2c_wire_ack_targets` | 每条源消息一条，靠去重预算间接有界 | `wal_machine.erl:1648–1660` |
| `group_action_targets` | 每条群消息一条，靠去重预算间接有界（2026-12-15 补记） | `wal_machine.erl:2019–2021`、`2025` |
| 回执查询 | fenced、客服、widget 的回执直接从墓碑读出并返回 `accepted_at_ms`；墓碑缺失时答 `missing`，调用方可以重试 | `imboy_journal_fenced_append.erl:207–218`、`237–266` |
| 投影器校验 | 投影前回查墓碑；查不到就回滚事务 | Backend `src/msg_s2c_delete_projection.erl:10`、`src/repo/msg_journal_channel_projection.erl:20`、`src/repo/msg_journal_c2c_action_revoke_edit_projection.erl:167` 等 12 处以上 |
| 重放引用 | 补拉列表用墓碑标注 `acknowledged` | `wal_machine.erl:1578–1580`、`1627` |
| 设备回执 | 目标正文回收后，回执已被拒绝 | `wal_machine.erl:1514–1523`、`1676–1689` |
| `cs_legacy_seeds` | 每个客服会话一条，无删除 | `imboy_journal_cs_legacy.erl:126–128` |

结论：墓碑一旦可以退役，`event_ids` 和三个按源消息建立的索引必须在同一条命令里一起删除，
否则它们会从"间接受界"变成真正无界；退役又必须晚于正文回收，否则投影器会把合法事件当作不可信。

### 6. 容量耗尽的影响面

| 操作 | Backend 处理 | 用户可见结果 |
|---|---|---|
| 单聊发送 | `src/logic/msg_c2c_logic.erl:88` 起 `journal_c2c_unavailable` | S2C `service_unavailable` |
| 群聊发送 | `src/msg_journal_c2g_send.erl:46`、`49` | S2C `service_unavailable` |
| 群动作、设备回执 | 通用 `{error, _}` → transient | `ACT_REJECTED_TRANSIENT` |
| S2C 删除 | `src/msg_journal_s2c_delete.erl:380–383` `class(_) -> invalid` | 终态拒绝，不重试 |
| 暂存的 S2C 通知 | `src/ds/msg_store_worker.erl:505` 起没有把容量错误列为终态 | 退避重试，用户无感知，通知延迟 |
| 客服、企业频道 | `cs_journal_unavailable`、`security_gate_closed` | HTTP 503 |
| 群解散 | `src/ds/group_ds.erl` 中 Journal 失败即回滚 | 解散失败 |
| HTTP 登录、刷新 token、登出、踢设备 | 不调用 Journal（`passport_handler`、`passport_logic` 无 Journal 引用；踢设备是直接向 socket 进程发消息，`src/logic/user_device_logic.erl:217–228`） | 不受影响 |

`dedup_capacity_exceeded` 本身只是拒新事件：已受理事件的重试仍然得到 `duplicate`，读路径、
checkpoint 和不追加事件的控制命令照常工作。

**WebSocket 接入是另一回事。** 在配置了 `journal_lease_tenant` 的实例上，接入和每次心跳都要签发会话租约，
签发调用 `imboy_journal:ensure_lease_versions`（`src/msg_journal_auth_lease.erl:244`，全仓唯一调用点），
失败即 `error({deny, fence_rejected})`；`src/msg_journal_ws_session.erl:30–47` 把一切错误折成
`{error, unavailable}`，连接被关闭（`src/api/websocket_handler.erl:207`、`293`、`405`，关闭码 1013）。
`lease_fences` 的上限是 1,000,000（`src/imboy_journal_lease.erl:12`），每次新会话至少新增一个
`{session, Tenant, User, SessionId}` 键，没有回收。实测 1,000,000 个会话键占 135.2 MB，
第 1,000,001 个会话得到 `lease_capacity_exceeded`。届时用户能登录，但连不上 WebSocket。
未配置 `journal_lease_tenant` 的实例不走这条路径（`msg_journal_ws_session.erl:297–308`）。

### 7. Revision Fence：独立的容量问题

语义（Backend `src/ds/journal_revision_guard.erl`）：`prepare_tx/4` 在 PostgreSQL 咨询锁下从全局序列
`channel_admin_notice_revision_seq` 取下一个 revision（`src/repo/journal_revision_repo.erl` 的 `next_tx/1`），
向 Journal 发 `prepare`，提交 PG 事务，再 `reconcile` 回写 `resolve`。fenced 追加用 `expected_revisions`
与当前值做精确比较（`imboy_journal_fenced_append.erl:153–171`）。

容量事实：

- 上限 100,000 个键（`src/imboy_journal_revision_fence.erl:5`），没有回收。达到上限后，**需要新键**的变更
  得到 `revision_fence_capacity_exceeded`，已有键照常转移（实测确认）。
- 增长来源是键族，而不是请求次数。多数键族按实体计数（频道、组织、工作区、成员、凭据、绑定），
  但有几族随业务量无界增长：动态帖子每条一个键（`src/ds/moment_notice_revision.erl:13`）、
  每个客服会话一个键（`src/ds/msg_journal_cs_conversation_revision.erl:21`）、每对好友关系一个键
  （`moment_notice_revision.erl:31`、`57`）、客服 widget 的会话与令牌键。

为什么不能简单删除：

1. **值是读模型。** Journal 自己的授权判定要读围栏值，例如 `current_audience/4`
   （`imboy_journal_fenced_append.erl:387–393`）和客服重放的父围栏检查（`116–127`）。
   长期持有者带着当前三元组来做前置条件，围栏被删后会得到 `revision_precondition_failed`。
2. **`pending` 不能删。** 删除后迟到的 `resolve` 会得到 `revision_fence_conflict`，
   Backend 的 `reconcile` 因此抛错并跳过提交后动作（`journal_revision_guard.erl` 的 `resolve_pending/4`）。
3. **安全性来自 revision 号不复用，而不是来自永久保留。** revision 号取自 PG 全局序列，
   键被删除或重建后旧三元组 `{Key, 旧Revision, 旧Value}` 都不可能再匹配：键缺失时比较结果是 `missing`，
   重建后 revision 号不同。所以 `{resolved, …}` 的围栏在**没有活跃读取方**时退役是安全的。
   `prepare` 对 `missing` 键接受任意正 revision（`imboy_journal_revision_fence.erl:43–44`），
   但 revision 由受信任的 Backend 从 PG 取得，不来自客户端。

因此围栏需要的是"按实体生命周期退役"，与幂等墓碑的"按时间退役"是两套规则。

### 8. 相邻发现：其他没有删除路径的存储

| 存储 | 上限 | 增长 | 耗尽表现 |
|---|---|---|---|
| `lease_fences` | 1,000,000 | 每次登录会话 +1，每个设备 +1，每对单聊关系 +2 | `lease_capacity_exceeded`，WebSocket 无法接入 |
| `lease_partitions` | 100,000 | 每个受保护分区一条租户绑定 | `lease_capacity_exceeded` |
| `partition_seq` | 100,000 | 每个分区一条，回收正文时不删除 | `partition_capacity_exceeded`，新会话无法开始 |
| `delete_source_witnesses`、`c2c_wire_ack_targets`、`group_action_targets` | 随去重预算 | 每条源消息一条 | 随幂等表一起耗尽 |
| `cs_legacy_seeds` | `max_partitions` | 每个客服会话一条 | `cs_seed_capacity` |
| `partition_cutovers`、`partition_owners`、`group_members`、`delete_member_since` | 无显式上限 | 随群与分区 | 快照持续变大 |

分区墙已实测（`reclaimed_partitions_never_free_partition_capacity_test_`）：10 万个分区各自回收正文后
`pending_count = 0`，`partition_seq` 仍是 10 万，新会话分区得到 `partition_capacity_exceeded`。
单聊分区按用户对划分，这一上限与消息量无关，只与有过对话的用户对数量有关。

### 9. 实测记录

环境：OTP 29，Apple Silicon 笔记本，Journal `44816b9` 源码直接编译。绝对数字只表示量级。

| 实验 | 结果 |
|---|---|
| 幂等上限 6，通用分区 | 第 7 条 `dedup_capacity_exceeded`；原样重试 `duplicate`；`ensure_lease_versions` 与 `revision_fence` 写入成功；所有消费方 checkpoint 后 `pending_count = 0`，`idempotency = 6`，48 小时后新追加仍被拒 |
| 1,000,000 个登录会话键 | 989 ms 写满；`lease_fences` 17,719,094 words（135.2 MB）；第 1,000,001 个 `lease_capacity_exceeded` |
| 100,000 个围栏键 | 第 100,001 个新键 `revision_fence_capacity_exceeded`；已有键仍可转移；未知键读为 `missing` |
| 100,000 个分区 | 全部回收正文后 `partition_seq = 100,000`；新分区 `partition_capacity_exceeded`；旧分区上的重试仍答 `duplicate` |
| 1,000,000 条墓碑（C2C 尺寸的键） | `idempotency` 37,719,154 words + `event_ids` 17,719,154 words = 423.0 MB，**443.5 字节/条** |
| 100,000 条在库事件（默认 `max_events`） | 整个状态 103.2 MB；复制一次 43 ms；`term_to_binary` 89.7 MB / 99 ms |
| 压缩记录（16 字节键哈希 → 16 字节指纹哈希 + 序号） | 118.2 字节/条；同口径下完整默认墓碑 302.2 字节/条 |

幂等表在四个水位下的稳态成本（只计 `idempotency` 与 `event_ids`）：

| 水位 | 条数 | 堆 | 复制一次 | `term_to_binary` 原始 |
|---|---|---|---|---|
| 70% | 700,000 | 295.6 MB | 123 ms | 245.7 MB / 276 ms |
| 85% | 850,000 | 359.3 MB | 160 ms | 298.3 MB / 347 ms |
| 95% | 950,000 | 401.7 MB | 175 ms | 333.4 MB / 393 ms |
| 100% | 1,000,000 | 423.0 MB | 187 ms | 351.0 MB / 415 ms |

复制成本的口径：把两张映射作为消息发给一个 `off_heap` 邮箱的进程，测量发送方的耗时。
Ra 在 `ra_snapshot:begin_snapshot` 里先在 server 进程内准备机器状态，再把闭包交给单独进程写快照，
这次复制发生在 Ra server 进程里，期间它不处理命令也不发心跳。按本机数字，
默认上限满表时这一停顿在 0.2–0.3 秒量级；小内存虚拟机上会更长，尚未在真实集群上测量。

Ra 时间语义（与回收设计直接相关）：每条命令的 `system_time` 是 leader 创建命令时的墙钟
（`ra_server_proc.erl:2534–2539`），随日志条目复制，各节点与重放看到相同的值；
换主后可能倒退。`tick/2` 拿到的是 leader 本地时钟（`ra_server.erl:1985`），它只能提案，
裁决发生在 `apply/3` 里。

### 10. 分类：可压缩、可删除、必须保留

| 记录 | 可压缩 | 可删除的条件 | 必须保留或等待 |
|---|---|---|---|
| 事件正文 | — | 已有规则：全部消费方追平、重放窗到期、无 hold | 不变 |
| 默认形状墓碑 | 可以，压成键哈希 + 指纹哈希 + 序号 | 保留期到期，且正文已回收，且无 hold | 正文未回收（投影器要回查） |
| 带回执的 guarded 墓碑 | 不可以，回执体本身就是数据 | 保留期到期，且正文已回收 | 回执查询窗口内 |
| `event_ids` | — | 与墓碑同一条命令 | 同墓碑 |
| `c2c_wire_ack_targets` | — | 随源墓碑 | 同源墓碑 |
| `group_action_targets` | — | 随源墓碑 | 同源墓碑 |
| `delete_source_witnesses` | 不可以 | 产品的删除时限到期，且没有存活的删除事件引用它 | 时限未到，或仍有引用 |
| 客服切换预占墓碑 | — | 升级时刻加保留期之后 | — |
| `revision_fences` 的 `resolved` | 只留 revision 号仍占键位，无意义 | 实体生命周期结束（显式命令），或空闲期到且键族已声明可空闲退役 | `pending`；被读取方长期缓存的实体键 |
| `lease_fences` 的 active 键 | — | 超过一个最长租约期没有续租 | 活跃会话 |
| `lease_fences` 的 revoked 键 | — | 撤销后保留期到 | 保留期内 |
| `lease_partitions`、`partition_seq`、`partition_cutovers`、`partition_owners` | — | 本审计没有找到安全删除条件：分区序号必须连续 | 不变，只能调高上限 |

### 11. 现有测试对当前行为的断言

这些用例在实施时逐条对照过，一条没有删除。它们断言的是保留策略关闭时的行为，也就是机器 v60 的默认行为，
所以原样成立；对新合同的断言写在保留套件里（`test/imboy_journal_retention_tests.erl` 与
`test/imboy_journal_retention_cluster_tests.erl`），对应关系如下。

| 既有用例 | 断言的现状 | 新合同的对应断言 |
|---|---|---|
| `imboy_journal_m02_capacity_caps_tests`：`dedup_tombstone_cap_fails_closed_test` | 幂等表满时新写入被拒，不插入新墓碑，已受理的重试仍答 `duplicate` | 100% 时照旧拒绝、不驱逐未到期条目（`critical_watermark_reclaims_inline_before_the_capacity_gate`）；被拒的请求不留痕迹，容量回来后时限内重试恰好提交一次（`refused_request_commits_once_when_capacity_returns`）；到期且正文已回收的墓碑退役后恢复容量（`enabling_backfills_legacy_tombstones_and_recovers_capacity`，真实 Ra 上是 `tick_reclaims_expired_tombstones_and_recovers_capacity`） |
| `imboy_journal_capacity_audit_tests`：`checkpoint_reclaim_does_not_release_dedup_capacity` | checkpoint 回收正文之后幂等名额仍被占用 | checkpoint 之后还要过类别时限加余量，墓碑才退役（`fresh_tombstone_waits_for_checkpoint_and_horizon`，真实 Ra 上是 `lagging_consumer_keeps_its_tombstone_until_it_catches_up`） |
| `imboy_journal_capacity_audit_tests`：`reclaimed_partitions_never_free_partition_capacity` | 分区上限不随回收释放 | 没有对应：分区上限是第 8 节的相邻问题，不在 ADR-0006 范围内 |
| `imboy_journal_capacity_audit_tests`：`overview_reports_dedup_capacity` | 已为机器 v60 改写：水位、条数、利用率、计数都在 `overview` 里 | — |
| `imboy_journal_s2c_delete_tests`：去重名额占满时新源消息与新删除被拒，没有见证的目标答 `delete_source_witness_unavailable` | 策略关闭时名额不会释放 | 源墓碑、见证、删除各自的退役条件满足后名额释放；见证退役之后，同一消息的删除答 `delete_source_witness_unavailable`（`c2c_message_witness_and_delete_retire_in_order`、`c2g_message_witness_and_delete_retire_in_order`） |
| `imboy_journal_s2c_delete_tests`：`ambiguous_source_and_capacity_do_not_create_delete_witness`、`c2c_delete_witness_survives_replay_expiry` | 正文回收后见证仍在，能授权删除；歧义目标不建见证 | 正文回收后见证保留到窗口到期且没有存活的删除引用它；两个消息共用一个线路别名时别名不随事件删除（`ambiguous_wire_alias_outlives_its_events`） |
| `imboy_journal_s2c_delete_tests`：`dedicated_delete_survives_capacity_reclaim_snapshot_and_vm_halt` | 删除见证经容量回收、快照与强制停机后仍在 | 索引、水位、计数与策略经快照重启、节点内 `erlang:halt`、来自另一个进程的 SIGKILL 之后与停机前逐项相等，已退役的墓碑不复活（`snapshot_restart_preserves_retention_state`、`vm_halt_after_reclaims_recovers_consistently`、`sigkill_after_reclaims_recovers_consistently`） |

### 12. 未验证与未决

- 真实 Ra 集群上接近满表时的快照停顿、follower 反应与恢复时间没有测量。
- Backend 每次签发租约证明是否都经过 `ensure_lease_versions`，只确认了全仓唯一调用点，
  HTTP 租约与企业租约的签发路径没有逐一核对。
- S2C 删除在服务端没有找到时限；产品是否允许对任意久远的消息"所有人删除"未确认。
- 各围栏键族的读取方是否长期缓存三元组，没有逐一盘点。
- 生产实例当前距各上限还有多远，没有检查（没有接触生产配置与数据）。

## English

### 1. Conclusions

1. **The monotonic growth of `max_dedup_entries` is structural.** Every accepted event writes one tombstone
   into the `idempotency` map, and RTC expiry is the only path in the whole machine that deletes one.
   Checkpoints reclaim payloads, not tombstones. Snapshots persist the entire state, tombstones included.
2. **When it is exhausted, every event append fails together.** Direct messages, group messages, every kind
   of receipt, S2C notices and deletes, customer service, enterprise channels and group administration share
   one capacity gate. HTTP login, token refresh and logout do not write to the Journal and are unaffected.
   On an instance with `journal_lease_tenant` configured, however, the WebSocket attach depends on
   `lease_fences`, a second map that only ever grows.
3. **The Backend does not handle capacity errors specifically.** Nothing under Backend `src/` matches
   `dedup_capacity_exceeded`, `partition_capacity_exceeded` or `{capacity_exceeded, _}`. They fall into
   generic `{error, _}` clauses and surface as `service_unavailable`, HTTP 503 or `ACT_REJECTED_TRANSIENT`;
   an S2C delete is classified as a final `invalid`, telling the client not to retry.
4. **There is no watermark to observe and no recovery path.** `overview/1` does not report the number of
   idempotency entries. The API document says exhaustion needs manual capacity work, but the repository
   contains no command that can release a tombstone.
5. **Revision fences are a separate capacity problem.** The cap is 100,000 keys, nothing is reclaimed, and
   once it is reached every mutation that needs a new key fails. A fence value is also the state snapshot
   the Journal reads when it evaluates preconditions, so fences cannot simply be deleted by age.
6. **These two maps are not the only ones that only grow.** `lease_fences` (1,000,000), `lease_partitions`
   (100,000), `partition_seq` (100,000), `delete_source_witnesses`, `c2c_wire_ack_targets`,
   `cs_legacy_seeds` and `group_members` have no removal path in the source either.
7. **The cost at scale is measured.** A tombstone with its `event_ids` entry takes 443.5 bytes, so the
   default cap is 423 MB when full. Copying the state once for a snapshot hand-off takes about 0.19 s
   at the cap on the test machine.

### 2. Method and scope

| Means | Content |
|---|---|
| Reading | All idempotency, fence, witness, checkpoint, snapshot and reclaim code across the 21 modules under `src/`; `docs/architecture/ADR-0004` and `ADR-0005`; `docs/api/API.md`; command metadata, snapshot and version-upgrade code in Backend `deps/ra` 3.3.0 |
| Running | Journal sources compiled to a temporary directory and `imboy_journal_wal_machine:apply/3` and `tick/2` driven without a cluster (OTP 29, Apple laptop). The repeatable cases live in `test/imboy_journal_capacity_audit_tests.erl` |
| Backend | Full-repository search of the Journal call surface at `9ceac174d` with every cited line checked |
| Flutter | Read-only look at the retry policy in `lib/service/message_retry.dart` |

Not done: no capacity-exhaustion drill on a real Ra cluster; no production configuration or data was touched;
the reader caching behaviour of each Backend fence key family was not inventoried. Absolute timings and
memory are single-machine numbers and only indicate magnitude.

### 3. The capacity gate and the sources of growth

#### 3.1 The gate

`append_within_global_capacity/4` (`src/imboy_journal_wal_machine.erl:3280`) is the shared entry of every
event command. It rejects in this order:

1. `pending_count >= max_events` → `{capacity_exceeded, event_count}`
2. bytes above `max_pending_payload_bytes` → `{capacity_exceeded, payload_bytes}`
3. `map_size(idempotency) >= max_dedup_entries` → `dedup_capacity_exceeded` (3293, 3305)
4. a new partition when the partition count has reached `max_partitions` → `partition_capacity_exceeded`

The tombstone lookup runs before the gate (`append_valid_event/3`, 2973). At the cap, new events are
rejected while an exact retry of an accepted event still answers `duplicate`.

`max_dedup_entries` defaults to 1,000,000 (`src/imboy_journal_cluster.erl:657`). The Backend sets it nowhere;
`config/sys.config.example:936–949` only sets `required_consumers`, `max_pending_payload_bytes` and
`snapshot_interval`.

#### 3.2 Insertion points

| Insertion point | Location | Note |
|---|---|---|
| Event admission | `wal_machine.erl:3334` | every event command |
| RTC signalling | `append_indexed_rtc` | the RTC lane keeps its own retention |
| Customer-service cutover reservation | `src/imboy_journal_cs_legacy.erl:100` | reserves tombstones for request keys handled before the WAL, shaped `{Id, {cs_legacy_v54, Cutover}, Partition, 0}`; there is no event and no admission time |

The only removal is the RTC reclaimer, `rtc_remove_metadata/2` (3266–3278).

#### 3.3 One entry per business command

| Business operation | Backend call site (`9ceac174d`) | Journal command | Partition |
|---|---|---|---|
| Direct message send | `src/msg_journal_writer.erl:115` | `append_if_owner_and_lease` | `c2c:{min}:{max}` |
| Group message send | `src/msg_journal_writer.erl:202` | `append_group_with_sequence` | `c2g:{gid}` |
| Direct message revoke and edit | `src/msg_journal_c2c_mutation_ingress.erl:119` | `append_c2c_mutation` | `c2cmut:` |
| Group actions (read, revoke, edit) | `src/msg_journal_c2g_action.erl:238` | `append_group_action` | `c2gact:{gid}` |
| Device receipt (`c2c/device_ack`) | `src/msg_journal_device_ack.erl:231` | `append` | `devack:` |
| Direct message offline receipt | `src/msg_journal_c2c_device_ack.erl:44` | `append_c2c_message_ack` | resolved by the machine |
| Group device receipt | `src/msg_journal_c2g_device_ack.erl:99` | `append_group_device_ack` | `c2g:{gid}` |
| S2C device receipt | `src/msg_journal_s2c_device_ack.erl:77` | `append_s2c_device_ack` | the target's partition |
| S2C notices (friend requests, group notices, …) | `src/msg_journal_s2c_notice.erl:1076` | `append_recipient` | `s2cnotice:` |
| Scheduled reminders | `src/msg_journal_s2c_reminder.erl:159` | `append_recipient_at` | `s2cnotice:` |
| S2C delete | `src/msg_journal_s2c_delete.erl:150` | `append_s2c_delete` | `s2cdel:{source}` |
| Customer-service agent and visitor messages | `src/msg_journal_cs_send.erl:282` | `append_fenced_event` | `fenced:` |
| Customer-service device receipt | `src/msg_journal_cs_seat_ack.erl:66` | `append_cs_device_ack` | `fenced:` |
| Enterprise direct message | `src/msg_journal_writer.erl:64` | `append_enterprise_c2c` | `c2c:` |
| Enterprise group message | `src/msg_journal_enterprise_direct_send.erl:398` | `append_enterprise_group` | `c2g:` |
| RTC signalling | `src/logic/webrtc_journal_transition.erl:243` | `append_rtc_signal` | `rtc:{0..63}` |

The growth source is simply the cumulative volume of these operations: every message, receipt, group action
and notice takes one entry, until the cluster's WAL is wiped.

#### 3.4 Tombstone shapes and time

| Shape | Lane | Carries Ra admission time |
|---|---|---|
| `{Id, {canonical_etf_v1, Hash}, Partition, Seq}` | default appends: direct and group messages, group administration, `devack`, … | no |
| `{Id, {guarded_delete_v27, Hash}, P, Seq}` | S2C delete | no |
| `{Id, {guarded_c2c_ack_v29, Hash}, P, Seq}` | direct message receipt | no |
| `{Id, {guarded_s2c_ack_v30, Hash}, P, Seq}` | S2C device receipt | no |
| `{Id, {guarded_recipient_v31, Hash}, P, Seq}` | S2C notices | no |
| `{Id, {guarded_fenced_append_v44, Hash, Time}, P, Seq}` | fenced events | yes |
| `{Id, {guarded_c2c_mutation_v34, Hash, Time}, P, Seq}` | direct message mutations | yes |
| `{Id, {fenced_receipt_v52, …, Receipt}, P, Seq}` and four more | fenced, customer-service and enterprise receipts | yes |
| `{Id, {guarded_cs_device_ack_v58, Hash, Accepted, …}, P, Seq}` | customer-service device receipt | yes |
| `{Id, {cs_legacy_v54, Cutover}, P, 0}` | cutover reservation | no, and no event |

Sources: `stored_fingerprint/4` (`wal_machine.erl:3364–3392`) and `imboy_journal_cs_legacy.erl:110`.
These shapes are pattern-matched in more than twelve places, so changing a shape has a wide blast radius.

The event metadata itself does carry Ra admission time (`accepted_at_ms`, `c2c_replay_until_ms`,
`group_replay_until_ms`, `wal_machine.erl:3395–3471`; line 3413 states that retention starts at Ra admission
and is independent of client timestamps), but that metadata is reclaimed together with the payload.

### 4. Why checkpoints and snapshots cannot release idempotency capacity

`checkpoint/5` (3967) updates the checkpoint and calls `reclaim_partition/3`, which ends in
`reclaim_through/3` (4167–4195). That function does five things: it drops sequence numbers from
`partition_index`, drops metadata from `events`, drops references from the two replay inboxes and the due
hints, decreases `pending_count` and `pending_payload_bytes`, and advances `reclaimed_through`.
It does not touch `idempotency`, and it does not touch `event_ids`.

Measured with `max_dedup_entries => 2` (`checkpoint_reclaim_does_not_release_dedup_capacity_test_`):
after every consumer has checkpointed, `pending_count = 0` and the payload map is empty, while
`idempotency` and `event_ids` still hold 2; 48 hours later `tick/2` proposes nothing and a new append
still gets `dedup_capacity_exceeded`.

Snapshots cannot release it either. `maybe_release_cursor/3` (3563) and `control_result/2` (788) hand the
**whole state** to Ra as a `release_cursor` effect, and Ra writes it as one snapshot (`suggest_snapshot`
in `ra_log.erl`). A snapshot lets the old log be truncated; whatever is in the state is in the snapshot.
ADR-0004 line 50 and `docs/api/API.md:58` say so explicitly: dedup records stay after payload reclamation,
occupy the budget, and have no automatic expiry today.

### 5. Cross-references: which records depend on which

| Record | Dependency | Evidence |
|---|---|---|
| `event_ids` | one-to-one with tombstones | inserted at 3332; removed together by the RTC reclaimer (3276) |
| `delete_source_witnesses` | one per source message, bounded only through the dedup budget | `imboy_journal_s2c_delete.erl:53–58`; ADR-0005: `map_size(delete_source_witnesses) <= map_size(idempotency) <= max_dedup_entries` |
| `c2c_wire_ack_targets` | one per source message, bounded only through the dedup budget | `wal_machine.erl:1648–1660` |
| `group_action_targets` | one per group message, bounded only through the dedup budget (added 2026-12-15) | `wal_machine.erl:2019–2021`, `2025` |
| Receipt queries | fenced, customer-service and widget receipts are read straight from the tombstone and return `accepted_at_ms`; a missing tombstone answers `missing`, and the caller may retry | `imboy_journal_fenced_append.erl:207–218`, `237–266` |
| Projector verification | the projector looks the tombstone up before projecting and aborts the transaction when it is missing | Backend `src/msg_s2c_delete_projection.erl:10`, `src/repo/msg_journal_channel_projection.erl:20`, `src/repo/msg_journal_c2c_action_revoke_edit_projection.erl:167` and twelve or more sites |
| Replay references | offline pull lists mark `acknowledged` from tombstones | `wal_machine.erl:1578–1580`, `1627` |
| Device receipts | once the target payload is reclaimed, the receipt is already denied | `wal_machine.erl:1514–1523`, `1676–1689` |
| `cs_legacy_seeds` | one per customer-service conversation, never removed | `imboy_journal_cs_legacy.erl:126–128` |

Conclusion: as soon as a tombstone can be retired, `event_ids` and the three per-source-message indexes must
be deleted in the same command, or they turn from "bounded indirectly" into genuinely unbounded. And
retirement must come after payload reclamation, or the projector will treat a legitimate event as untrusted.

### 6. Blast radius of exhaustion

| Operation | Backend handling | User-visible result |
|---|---|---|
| Direct message send | `journal_c2c_unavailable` from `src/logic/msg_c2c_logic.erl:88` | S2C `service_unavailable` |
| Group message send | `src/msg_journal_c2g_send.erl:46`, `49` | S2C `service_unavailable` |
| Group actions, device receipts | generic `{error, _}` → transient | `ACT_REJECTED_TRANSIENT` |
| S2C delete | `class(_) -> invalid`, `src/msg_journal_s2c_delete.erl:380–383` | final rejection, no retry |
| Staged S2C notices | capacity is not listed as terminal from `src/ds/msg_store_worker.erl:505` | retried with backoff, silent to the user, notice delayed |
| Customer service, enterprise channels | `cs_journal_unavailable`, `security_gate_closed` | HTTP 503 |
| Group dissolution | a Journal failure rolls the PG transaction back in `src/ds/group_ds.erl` | dissolution fails |
| HTTP login, token refresh, logout, device kick | no Journal call (`passport_handler` and `passport_logic` have no Journal reference; the kick is a direct message to the socket process, `src/logic/user_device_logic.erl:217–228`) | unaffected |

`dedup_capacity_exceeded` on its own only refuses new events: an exact retry of an accepted event still
gets `duplicate`, and reads, checkpoints and control commands that append nothing keep working.

**The WebSocket attach is a different matter.** On an instance with `journal_lease_tenant` configured,
every attach and every heartbeat issue a session lease. Issuing calls
`imboy_journal:ensure_lease_versions` (`src/msg_journal_auth_lease.erl:244`, the only call site in the
repository); any failure becomes `error({deny, fence_rejected})`, and `src/msg_journal_ws_session.erl:30–47`
folds every error into `{error, unavailable}`. The connection is closed (`src/api/websocket_handler.erl:207`,
`293`, `405`, close code 1013). The `lease_fences` cap is 1,000,000 (`src/imboy_journal_lease.erl:12`);
each new session adds at least one `{session, Tenant, User, SessionId}` key and nothing is reclaimed.
Measured: 1,000,000 session keys take 135.2 MB, and the 1,000,001st session gets
`lease_capacity_exceeded`. At that point users can log in but cannot connect a WebSocket.
Instances without `journal_lease_tenant` do not take this path (`msg_journal_ws_session.erl:297–308`).

### 7. Revision fences: a separate capacity problem

Semantics (Backend `src/ds/journal_revision_guard.erl`): `prepare_tx/4` takes the next revision from the
global PostgreSQL sequence `channel_admin_notice_revision_seq` (`next_tx/1` in
`src/repo/journal_revision_repo.erl`) while holding a PostgreSQL advisory lock, sends `prepare` to the
Journal, commits the PG transaction, then `reconcile` writes `resolve`. Fenced appends compare
`expected_revisions` against the current values exactly (`imboy_journal_fenced_append.erl:153–171`).

Capacity facts:

- The cap is 100,000 keys (`src/imboy_journal_revision_fence.erl:5`) and nothing is reclaimed. At the cap
  every mutation that **needs a new key** gets `revision_fence_capacity_exceeded`; existing keys still
  transition (confirmed by measurement).
- Growth comes from key families, not from request counts. Most families are per entity (channels,
  organizations, workspaces, members, credentials, bindings), but a few grow without bound with business
  volume: one key per moment post (`src/ds/moment_notice_revision.erl:13`), one per customer-service
  conversation (`src/ds/msg_journal_cs_conversation_revision.erl:21`), one per friend pair
  (`moment_notice_revision.erl:31`, `57`), and customer-service widget session and token keys.

Why they cannot simply be deleted:

1. **The value is a read model.** The Journal's own authorization reads fence values, for example
   `current_audience/4` (`imboy_journal_fenced_append.erl:387–393`) and the parent-fence check for
   customer-service replay (`116–127`). A long-lived holder that presents the current triple gets
   `revision_precondition_failed` once the fence is gone.
2. **`pending` must not be removed.** A late `resolve` would get `revision_fence_conflict`, and the Backend's
   `reconcile` then throws and skips the after-commit action (`resolve_pending/4` in
   `journal_revision_guard.erl`).
3. **Safety comes from revisions never being reused, not from keeping fences forever.** Revisions come from
   a global PG sequence, so after a key is removed or re-created an old triple `{Key, OldRevision, OldValue}`
   can never match again: with the key missing the comparison yields `missing`, and a re-created key has a
   different revision. Retiring a `{resolved, …}` fence is therefore safe once **no active reader** needs it.
   `prepare` accepts any positive revision for a `missing` key (`imboy_journal_revision_fence.erl:43–44`),
   but the revision is taken from PG by the trusted Backend and never comes from a client.

Fences therefore need retirement by entity lifecycle, while idempotency tombstones need retirement by time.
They are two different rule sets.

### 8. Adjacent findings: other stores without a removal path

| Store | Cap | Growth | Symptom at the cap |
|---|---|---|---|
| `lease_fences` | 1,000,000 | +1 per login session, +1 per device, +2 per direct-message pair | `lease_capacity_exceeded`; WebSocket attach impossible |
| `lease_partitions` | 100,000 | one tenant binding per protected partition | `lease_capacity_exceeded` |
| `partition_seq` | 100,000 | one per partition; not deleted when payloads are reclaimed | `partition_capacity_exceeded`; no new conversation can start |
| `delete_source_witnesses`, `c2c_wire_ack_targets`, `group_action_targets` | through the dedup budget | one per source message | exhausted together with the idempotency map |
| `cs_legacy_seeds` | `max_partitions` | one per customer-service conversation | `cs_seed_capacity` |
| `partition_cutovers`, `partition_owners`, `group_members`, `delete_member_since` | no explicit cap | with groups and partitions | snapshots keep growing |

The partition wall was measured (`reclaimed_partitions_never_free_partition_capacity_test_`): after the
payloads of 100,000 partitions were reclaimed, `pending_count = 0` and `partition_seq` still held 100,000
entries; a new conversation partition got `partition_capacity_exceeded`. Direct-message partitions are per
user pair, so this limit depends on how many pairs have ever conversed, not on message volume.

### 9. Measurements

Environment: OTP 29, Apple Silicon laptop, Journal `44816b9` compiled directly. Absolute numbers only
indicate magnitude.

| Experiment | Result |
|---|---|
| dedup cap 6, generic partition | the 7th append gets `dedup_capacity_exceeded`; an exact retry gets `duplicate`; `ensure_lease_versions` and `revision_fence` writes succeed; after every consumer checkpointed `pending_count = 0` and `idempotency = 6`; a new append is still rejected 48 hours later |
| 1,000,000 login session keys | filled in 989 ms; `lease_fences` 17,719,094 words (135.2 MB); the 1,000,001st gets `lease_capacity_exceeded` |
| 100,000 fence keys | the 100,001st new key gets `revision_fence_capacity_exceeded`; existing keys still transition; an unknown key reads `missing` |
| 100,000 partitions | after every payload was reclaimed `partition_seq = 100,000`; a new partition gets `partition_capacity_exceeded`; a retry on an old partition still answers `duplicate` |
| 1,000,000 tombstones with C2C-sized keys | `idempotency` 37,719,154 words + `event_ids` 17,719,154 words = 423.0 MB, **443.5 bytes per entry** |
| 100,000 live events (default `max_events`) | whole state 103.2 MB; one copy 43 ms; `term_to_binary` 89.7 MB / 99 ms |
| compact record (16-byte key hash → 16-byte fingerprint hash + sequence) | 118.2 bytes per entry; a full default-shape tombstone alone is 302.2 bytes per entry |

Steady-state cost of the two maps at four watermarks (`idempotency` and `event_ids` only):

| Watermark | Entries | Heap | One copy | `term_to_binary` raw |
|---|---|---|---|---|
| 70% | 700,000 | 295.6 MB | 123 ms | 245.7 MB / 276 ms |
| 85% | 850,000 | 359.3 MB | 160 ms | 298.3 MB / 347 ms |
| 95% | 950,000 | 401.7 MB | 175 ms | 333.4 MB / 393 ms |
| 100% | 1,000,000 | 423.0 MB | 187 ms | 351.0 MB / 415 ms |

How the copy was measured: the two maps were sent as one message to a process with an `off_heap` mailbox
and the sender's elapsed time was taken. In `ra_snapshot:begin_snapshot`, Ra prepares the machine state in
the server process and then hands a closure to a separate process that writes the snapshot, so this copy
runs inside the Ra server process, which applies no commands and sends no heartbeats meanwhile. On the test
machine the pause at a full default cap is in the 0.2–0.3 s range; it will be longer on a small virtual
machine and has not been measured on a real cluster.

Ra time semantics (directly relevant to any reclamation design): a command's `system_time` is the leader's
wall clock when it created the command (`ra_server_proc.erl:2534–2539`); it is replicated inside the log
entry, so every node and every replay sees the same value, but it can go backwards after a leader change.
`tick/2` receives the leader's local clock (`ra_server.erl:1985`) and may only propose; the decision is
made in `apply/3`.

### 10. Classification: compactable, deletable, must stay

| Record | Compactable | Deletable when | Must stay, or wait for |
|---|---|---|---|
| event payloads | — | existing rule: every consumer past it, replay window expired, no hold | unchanged |
| default-shape tombstones | yes, into key hash + fingerprint hash + sequence | the retention horizon has passed, the payload is reclaimed and nothing holds it | payload not yet reclaimed (the projector looks it up) |
| receipt-carrying guarded tombstones | no, the receipt body is the data | the retention horizon has passed and the payload is reclaimed | inside the receipt query window |
| `event_ids` | — | in the same command as the tombstone | same as the tombstone |
| `c2c_wire_ack_targets` | — | together with the source tombstone | same as the source tombstone |
| `group_action_targets` | — | together with the source tombstone | same as the source tombstone |
| `delete_source_witnesses` | no | the product's delete window has passed and no live delete event references it | window not passed, or still referenced |
| cutover reservation tombstones | — | after the upgrade time plus the retention horizon | — |
| `resolved` revision fences | keeping only the revision still occupies the key, so there is nothing to gain | the entity's lifecycle ended (explicit command), or the idle period passed and the key family opted into idle retirement | `pending`; entity keys cached for long by readers |
| active `lease_fences` keys | — | no renewal for longer than one maximum lease lifetime | sessions that are active |
| revoked `lease_fences` keys | — | after the post-revocation retention | within that retention |
| `lease_partitions`, `partition_seq`, `partition_cutovers`, `partition_owners` | — | this audit found no safe deletion condition: partition sequences must stay continuous | unchanged; only the cap can be raised |

### 11. Existing tests that assert the current behaviour

These cases were each revisited during implementation and none was deleted. They assert the behaviour with the retention
policy disabled, which is the default of machine v60, so they hold unchanged. The assertions on the new contract are in
the retention suites (`test/imboy_journal_retention_tests.erl` and `test/imboy_journal_retention_cluster_tests.erl`);
the mapping is:

| Existing case | What it asserts today | Its counterpart on the new contract |
|---|---|---|
| `imboy_journal_m02_capacity_caps_tests`: `dedup_tombstone_cap_fails_closed_test` | a full table refuses new writes, inserts no tombstone, and still answers a retry of an admitted request with `duplicate` | at 100% writes are still refused and no unexpired entry is evicted (`critical_watermark_reclaims_inline_before_the_capacity_gate`); a refused request leaves nothing behind and commits exactly once when retried inside its horizon after capacity returns (`refused_request_commits_once_when_capacity_returns`); capacity comes back once due tombstones with reclaimed bodies retire (`enabling_backfills_legacy_tombstones_and_recovers_capacity`, `tick_reclaims_expired_tombstones_and_recovers_capacity` on real Ra) |
| `imboy_journal_capacity_audit_tests`: `checkpoint_reclaim_does_not_release_dedup_capacity` | the budget stays consumed after the checkpoint reclaimed the bodies | a tombstone retires only after the checkpoint and the class horizon plus margin (`fresh_tombstone_waits_for_checkpoint_and_horizon`, `lagging_consumer_keeps_its_tombstone_until_it_catches_up` on real Ra) |
| `imboy_journal_capacity_audit_tests`: `reclaimed_partitions_never_free_partition_capacity` | the partition cap is not released by reclamation | no counterpart: the partition cap is the adjacent problem of section 8, outside ADR-0006 |
| `imboy_journal_capacity_audit_tests`: `overview_reports_dedup_capacity` | rewritten for machine v60: watermark, entries, utilisation and counters are in `overview` | — |
| `imboy_journal_s2c_delete_tests`: new sources and new deletes refused while the budget is full; a target without a witness answers `delete_source_witness_unavailable` | with the policy off the budget is never released | the budget is released once the source tombstone, the witness and the delete each meet their own conditions; after the witness retired, a delete for the same message answers `delete_source_witness_unavailable` (`c2c_message_witness_and_delete_retire_in_order`, `c2g_message_witness_and_delete_retire_in_order`) |
| `imboy_journal_s2c_delete_tests`: `ambiguous_source_and_capacity_do_not_create_delete_witness`, `c2c_delete_witness_survives_replay_expiry` | the witness outlives the body and authorises a delete; no witness for an ambiguous target | after the body is reclaimed the witness stays until its window has passed and no live delete references it; a wire alias shared by two messages outlives its events (`ambiguous_wire_alias_outlives_its_events`) |
| `imboy_journal_s2c_delete_tests`: `dedicated_delete_survives_capacity_reclaim_snapshot_and_vm_halt` | the delete witness survives capacity reclamation, a snapshot and an abrupt stop | index, floor, counters and policy equal the values before a snapshot restart, an `erlang:halt` inside the node and a SIGKILL from another process, and a retired tombstone does not come back (`snapshot_restart_preserves_retention_state`, `vm_halt_after_reclaims_recovers_consistently`, `sigkill_after_reclaims_recovers_consistently`) |

### 12. Not verified, not decided

- The snapshot pause, follower reaction and recovery time near a full map were not measured on a real Ra cluster.
- Whether every Backend lease-proof issuance passes through `ensure_lease_versions` was confirmed only at the
  single call site; the HTTP lease and enterprise lease issuance paths were not checked one by one.
- No server-side time limit for S2C delete was found; whether the product allows "delete for everyone" of an
  arbitrarily old message is unconfirmed.
- Whether readers of each fence key family cache triples for long periods was not inventoried.
- How far production is from each cap was not checked (no production configuration or data was touched).
