# ADR-0006 幂等墓碑与围栏的容量安全回收 / Safe capacity reclamation for idempotency tombstones and fences

> 状态：**已按本设计在 Journal 机器 v60 实现，待属主验收与合并；Backend 一侧未动。** 设计基线 Journal `44816b9`
> （机器 v58）、Backend `9ceac174d`。机器版本 59 已由普通租约上限 2040 秒占用（`d8a3e77`），
> 本设计在 v60 落地。实现与设计的差异、被实测更正的数字见文末[实施记录](#实施记录--implementation-record)，
> 证据见[验收报告](../testing/ADR-0006-acceptance-report.md)。
> 事实依据见 [容量审计](../engineering/CAPACITY-GOVERNANCE-AUDIT.md)。本文延续 ADR-0004 的待办
> "Dedup tombstone 容量上限和后续安全治理"与 ADR-0005 的"墓碑压缩必须连同见证及重试合同共同设计"。
>
> Status: **Implemented in the Journal machine v60 as designed, awaiting the owner's acceptance and merge;
> the Backend side is untouched.** Design baseline Journal `44816b9` (machine v58), Backend `9ceac174d`;
> machine version 59 is already taken by the ordinary lease ceiling of 2040 s (`d8a3e77`), so this design
> lands at v60.
> Deviations from the design and numbers corrected by measurement are in the
> [implementation record](#实施记录--implementation-record) at the end; the evidence is in the
> [acceptance report](../testing/ADR-0006-acceptance-report.md).
> The facts are in the
> [capacity audit](../engineering/CAPACITY-GOVERNANCE-AUDIT.md). This continues the ADR-0004 item
> "dedup tombstone capacity and its safe governance" and the ADR-0005 requirement that "tombstone compaction
> must account for witnesses and the retry contract together".

## 中文

### 背景

机器 v58 的幂等表只增不减，默认上限 1,000,000 条；达到上限后所有事件类写入被拒，且没有任何命令能释放
容量。审计确认了三件决定设计走向的事：

1. **客户端会无限期重发。** Flutter 的 `MessageRetry`（`lib/service/message_retry.dart`）启动时把本地库里
   所有失败或发送中的消息加入队列，每 5 秒重发，没有次数上限也没有时间上限，帧里带原始 `id` 与 `created_at`。
   一条其实已被受理但没收到回执的消息，几天后设备联网时会被重发。今天靠永久墓碑答 `duplicate` 挡住；
   墓碑一旦退役，如果没有别的机制，它会被当作新消息再执行一遍。
2. **墓碑被多条路径反向依赖。** 投影器投影前回查墓碑，查不到就回滚；fenced 与客服的回执直接从墓碑读出；
   `event_ids`、`c2c_wire_ack_targets`、`delete_source_witnesses` 都按源消息各有一条，只靠去重预算间接有界。
3. **仓库里已有两个可复用的先例。** `imboy_journal_expiring_grant` 的到期索引、批量回收、单调时间水位和
   nonce 窗口；RTC 的"正文 + 墓碑 + `event_ids` 同命令联合回收"。

### 目标与非目标

目标：

- 长时运行下 `max_dedup_entries` 不再是一个迟早撞上的硬墙。
- 任何历史请求不会因为回收而被重新执行；ACK、Action、C2C、C2G、S2C 删除见证的幂等语义不变。
- PostgreSQL 停机 30 分钟期间 Journal 的可靠性不受影响。
- 兼容旧快照与旧 Ra 日志；单成员与三成员同一合同；默认行为与 v58 完全一致，直到显式启用。
- 给 Revision Fence、Lease fence 各自一套独立、可论证的退役规则。

非目标：不改变现有墓碑形状；不引入 Redis、第二个业务库或以 PostgreSQL 作幂等权威；不在本 ADR 内设计
分区上限的解决方案（只记录）；不改动与容量无关的模块。

### 不变量

| 编号 | 不变量 |
|---|---|
| I1 | 权威状态只通过 Ra 命令改变。`tick/2` 只提案，裁决在 `apply/3`。 |
| I2 | 退役判定只用随日志复制的时间和状态内的单调水位，不读本地时钟，不在 `apply/3` 里读本地配置。 |
| I3 | 正文尚未被全部必需消费方回收的墓碑永不退役。 |
| I4 | 未到保留期的墓碑永不因容量压力被驱逐或覆盖。 |
| I5 | 退役在同一条命令内删除墓碑、`event_ids` 条目和该事件的关联索引。 |
| I6 | 只有精确匹配才判定"已执行"。不使用任何概率结构作为判定依据。 |
| I7 | Revision Fence 只退役 `{resolved, …}`；`pending` 永不退役。 |
| I8 | 保留策略关闭时，机器的外部行为与 v58 逐项一致。 |

### 一、幂等墓碑

#### 1.1 保留类别与默认时限

每条 v60 起写入的墓碑归入一个类别，类别在受理时由命令与墓碑形状确定。时限从 Ra 受理时刻起算，
沿用 `wal_machine.erl:3413` 的既定原则：与客户端时间戳无关。

| 类别 | 车道 | 默认时限 | 依据 |
|---|---|---|---|
| `rtc` | RTC 信令 | 保持现状（35 秒） | 已有实现，不改 |
| `ack` | 单聊回执、S2C 设备回执、群设备回执、客服设备回执、`devack` | 6 小时 | 目标正文只保留 60 分钟，此后回执本来就被拒（`wal_machine.erl:1520`、`1688`） |
| `message` | 单聊与群聊消息的默认追加 | 24 小时 | 客户端重试窗口，属主决定（D-1） |
| `action` | 群动作（`c2gact:`）、单聊动作通道、群管理事件 | 24 小时 | 编辑窗为 24 小时（Backend `src/msg_journal_c2c_action_revoke_edit.erl:78`） |
| `mutation` | `guarded_c2c_mutation_v34` | 24 小时 | 同上 |
| `notice` | `guarded_recipient_v31` | `max(受理时刻, not_before_ms)` + 60 分钟 + 24 小时 | 定时事件到期前有 hold |
| `delete` | `guarded_delete_v27` | 24 小时 | 与消息一致 |
| `fenced` | 通用 fenced 事件与其回执 | 7 天 | 回执查询窗口；流量小 |
| `cs` | 客服会话回执、坐席回执、widget 回执 | 7 天 | 同上 |
| `enterprise` | `enterprise_source_v51` | 24 小时 | nonce 窗口 5 分钟，另有 authority revision 守卫 |
| `legacy` | v60 之前写入的全部墓碑，以及客服切换预占墓碑 | 升级时刻起 30 天 | 它们没有自己的受理时间，或受理时间早于升级 |

所有时限另加余量 `margin_ms`，默认 1 小时，用于吸收换主后的时钟倒退。

#### 1.2 新增状态

| 键 | 类型 | 用途 |
|---|---|---|
| `idem_expiry` | `gb_sets`，元素 `{RetireAt, IdemKey}` | 按到期时刻排序的退役索引 |
| `idem_links` | map，`EventId => 关联索引的键` | 该事件在 `c2c_wire_ack_targets`、`delete_source_witnesses` 里的键；没有关联记录的事件不占条目 |
| `idem_reclaim_floor` | 整数 | 单调时间水位 |
| `retention_policy` | map | 保留策略，只经 Ra 命令修改 |
| `retention_upgrade_time` | 整数 | v60 升级命令的 `system_time` |
| `capacity_counters` | map | 被拒、已回收、跳过、时钟倒退、无时间戳追加的计数 |

现有墓碑形状一个都不改。存量形状在 12 处以上被模式匹配，改形状的回归面远大于收益。
新增键在旧快照里缺省为空，v58 的快照可以被 v60 直接读入。

#### 1.3 退役判定

一条墓碑可以退役，当且仅当以下四条同时成立：

1. **到期。** `RetireAt <= T`，其中 `T = max(命令的 system_time, idem_reclaim_floor)`。
2. **正文已回收。** `Seq =< reclaimed_through[Partition]`。这蕴含全部必需消费方已越过它、重放窗已到期、
   没有 hold，因此投影器不再需要回查它。客服切换预占墓碑没有事件（`Seq = 0`），改用
   `retention_upgrade_time + legacy 时限 <= T`。
3. **无 hold。** 带有 `s2c_delete_scope.hold` 或未到期的定时事件不会进入到期索引，直到 hold 解除或到期。
4. **时钟没有倒退超出容限。** 若命令的 `system_time < idem_reclaim_floor - clock_tolerance`
   （默认 5 分钟），本次命令不回收，只累加计数并告警。

`idem_reclaim_floor` 在每次成功回收的命令后更新为 `T`，与 RTC 的 `rtc_reclaim_floor` 同一做法。

#### 1.4 联合回收

退役一条墓碑时，同一条命令内：

1. 从 `idempotency` 删除 `IdemKey`，从 `event_ids` 删除 `EventId`，从 `idem_expiry` 删除索引项。
2. 按 `idem_links[EventId]` 删除对应的 `c2c_wire_ack_targets` 条目（值不是 `ambiguous` 时）。
3. 见证不在这里删除，按第二节的独立规则处理。

这样 ADR-0005 的方向性约束 "`delete_source_witnesses` 不大于 `idempotency`" 继续成立：
见证只在源墓碑已退役之后才有资格退役。

#### 1.5 回收命令与批量

- 新命令 `{reclaim_expired_idempotency, Limit}`，由 `tick/2` 在 `idem_expiry` 最小到期时刻不晚于
  leader 本地时间时提案，每个 tick 至多一条，与现有三类回收并列（`wal_machine.erl:3182`）。
- 命令从 `idem_expiry` 最小端取最多 `Limit` 条逐条判定。满足四条的退役；不满足第 2 条（正文仍在）的
  重新排到 `max(RetireAt, T + recheck_interval)`，避免队头阻塞。
- `Limit`：常态 256；利用率不低于 85% 时 1024；单命令上限 4096，用来约束一次 `apply/3` 的时长。
- Ra 的 `tick_timeout` 默认 1000 ms（`ra_server_proc.erl:68`），所以常态回收吞吐是每秒 256 条。
  稳态下回收速率必须等于追加速率，默认参数能支撑每秒 256 条的持续追加；更高的速率靠压力档，
  再高就会触顶（见 1.9）。

#### 1.6 水位与容量耗尽行为

利用率定义为 `map_size(idempotency) / max_dedup_entries`。

| 水位 | 行为 |
|---|---|
| 低于 70% | 常态回收 |
| 70% | 记录级告警：预计触顶时间 = 剩余条数 / 近期净增速率 |
| 85% | 警告：批量提到 1024 |
| 95% | 严重：每条经过容量门的追加命令先同步执行一步批量回收，再判定容量；24 小时内处置 |
| 100% | `dedup_capacity_exceeded` 照旧拒绝；**不驱逐任何未到期条目**。已受理事件的重试仍答 `duplicate` |

可选的容量预留（策略项，默认关闭）：预留 `reserve_entries` 条，只允许 `reserve_classes` 中的类别在
预留区内追加，其余类别在触顶前提前得到 `dedup_capacity_exceeded`。建议预留 5% 给
`message`、`mutation`、`delete`，让回执和通知先让路、聊天不断。属主决定（D-6）。

**登录与认证不需要幂等预留。** 审计确认 HTTP 登录、刷新 token、登出、踢设备都不写 Journal；
需要保护的是 Lease fence（第四节）。

#### 1.7 过期请求拒绝协议

保留期内的重试得到精确回答：指纹一致答 `duplicate` 并带原位置，不一致答 `idempotency_conflict`。
保留期之后墓碑不再存在，系统无法再区分"旧请求的重试"与"新请求"。为了让历史请求不被重新执行，
引入请求时刻：

- 事件顶层可选字段 `request_time_ms`（整数毫秒），表示发起方创建这个请求的时刻。它是事件的一部分，
  因此进入规范指纹；重试必须携带同一个值。
- 机器先查墓碑：命中则按现有规则回答。未命中时再判：
  - `request_time_ms > T + future_skew`（默认 5 分钟）→ `{error, request_time_in_future}`
  - `T - request_time_ms > 该类别的时限` → `{error, request_expired}`
- 来源：客户端帧已有的 `created_at`（Flutter 发送帧带此字段，`MessageRetry` 重发时保持不变）；
  Backend 暂存的 S2C 通知用暂存行的创建时间；Backend 自发事件在首次提交时打服务端时间，重试复用同一事件项。

**充分性。** 设某请求在 `t_accept` 受理，其墓碑保留到 `RetireAt = t_accept + H + margin`。
受理时必有 `request_time =< t_accept + future_skew`，否则已被拒绝。于是在墓碑仍存在的整个区间，
重试都命中墓碑得到精确回答；而在 `T >= RetireAt` 时有
`T - request_time >= H + margin - future_skew > H`，重试必然被判 `request_expired`。
两条路径覆盖全部时刻，不存在"墓碑已删而请求仍被当作新请求"的窗口。

这个协议与 `imboy_journal_expiring_grant` 的 nonce 窗口是同一个结构：请求带自己的时间，
出窗即拒，墓碑保留到出窗之后。

**产品影响（属主决定，D-2）。** 创建后超过时限仍未被受理的消息也会被拒绝。
客户端需要为 `request_expired` 增加处理：标记为失败并提示重新发送，重新发送时生成新的消息标识与时间。

**没有 `request_time_ms` 的事件。** 策略项 `untimed`：`allow`（默认）时按类别时限回收并计数，
残余风险是这类请求的晚到重试无法被拒绝；`reject` 时直接答 `{error, request_time_required}`。
建议的上线顺序是先 `allow` 上线，Backend 全部调用点带上时间后再切 `reject`。

#### 1.8 存量迁移

v58 的墓碑没有退役索引项，也没有可以直接使用的受理时间。规则：

1. v60 的升级命令 `{machine_version, 58, 60}` 到来时，把其 `Meta.system_time` 记为 `retention_upgrade_time`。
   Ra 在最高支持版本高于生效版本时提出带 `ts` 的 noop（`ra_server.erl:4266–4283`），升级命令的时间取自它
   （`ra_server.erl:3422`），所以这个时刻是复制的、确定的。以 v60 代码打开 v58 快照时走的也是这条路。
   若该命令没有时间，则取其后第一条带时间的命令。
2. 存量墓碑在首次回收命令时按批补建索引项，`RetireAt = retention_upgrade_time + 类别时限 + margin`。
   类别由墓碑形状推断；自身带时间的 guarded 形状用其自己的时间。
3. 依据是：存量墓碑全部受理于升级之前，所以它们的真实年龄只会比这条规则算出的更大，不会更小。

结果是升级后最迟 `30 天 + margin`，全部存量都可回收。升级前写入的存量不会因迁移而被提前退役。

#### 1.9 容量公式

稳态条数约等于事件速率乘以时限。按实测 443.5 字节每条：

| 时限 | 默认上限 1,000,000 条能支撑的持续速率 | 满表内存 |
|---|---|---|
| 6 小时 | 约 46 条/秒 | 423 MB |
| 24 小时 | 约 11.6 条/秒 | 423 MB |
| 72 小时 | 约 3.9 条/秒 | 423 MB |

持续速率更高的部署需要调高上限（内存线性增长），或者启用第五节的压缩层（118 字节每条）。
新增的退役索引实测每条约多占 120 字节（`gb_sets` 每条约 15 个字），满表约 120 MB。

### 二、删除见证

见证（`delete_source_witnesses`）按自己的规则退役，与源墓碑解耦：

- 新增 `witness_refs[K]`：追加一条引用该见证的 S2C 删除事件时加一，该删除事件正文被回收时减一。
- 见证可以退役，当且仅当：源消息受理时间加 `witness_retention_ms` 不晚于 `T`；`witness_refs[K]` 为 0；
  源墓碑已经退役。
- 退役后对该源消息的新删除请求得到既有的 `delete_source_witness_unavailable`，不是错误状态。

`witness_retention_ms` 是产品决定（D-3）。审计没有在服务端找到 S2C 删除的时限；在产品确定之前，
见证不自动退役，保持现状。

### 三、Revision Fence

围栏的问题不是时间，是实体生命周期。规则：

| 编号 | 规则 |
|---|---|
| R1 | 只退役 `{resolved, Revision, Value}`。`pending` 永不退役。 |
| R2 | 新操作 `{revision_fence, Tenant, {retire, Key}}`，由 Backend 在实体生命周期结束时调用。幂等：对不存在的键答 `ok`。 |
| R3 | 空闲退役只对策略里显式列出的键族开启，默认清单为空。判定为 `resolved` 且最后转移时间加该键族的空闲期不晚于 `T`。 |
| R4 | 容量达到 80% 警告、95% 严重；到达上限时 `revision_fence_capacity_exceeded` 照旧，不做预留。 |

**安全性。** revision 号取自 PostgreSQL 全局序列（`src/repo/journal_revision_repo.erl` 的 `next_tx/1`），
永不复用。围栏退役后，持有旧三元组的前置条件得到 `revision_precondition_failed`：键缺失时比较结果是
`missing`，键被重建后 revision 号不同。所以旧 Revision 的请求不可能重新生效。
需要保护的是可用性：仍被读取方长期缓存的实体键不能退役，这就是 R3 默认为空的原因。

**Backend 依赖。** 在实体的生命周期终点发出 `retire`；盘点各键族的读取方是否长期缓存三元组。
审计列出了随业务量增长的键族（动态帖子、客服会话、好友关系对、widget 会话与令牌），
它们是优先候选。这部分工作不在 Journal 仓库内。

### 四、Lease fence 与认证容量预留

事实：WebSocket 接入与心跳续租都要 `ensure_lease_versions`；每次新会话至少新增一个键；上限 1,000,000；
没有回收；触顶后用户能登录但连不上。

| 编号 | 设计 |
|---|---|
| L1 | **预留。** `map_size(lease_fences) >= MAX_SCOPES - lease_reserve` 之后，只允许 `user`、`session`、`device` 三类键新增，`relation` 类键得到 `lease_capacity_exceeded`。认证路径因此最后一个才受影响。建议 `lease_reserve` 为 5%。 |
| L2 | **续租时间。** `ensure_versions` 每次经过时，把该会话键的 `system_time` 记入 `lease_touch` 索引。接入与每次心跳续租都会走到这里，所以不需要新增命令。 |
| L3 | **active 键退役。** 最后一次续租加该键种类的最长租约期加余量不晚于 `T`。依据是 `imboy_journal_lease:check/4`：证明在 `expires_at_ms` 之后必然 `lease_expired`，而证明的有效期不超过 `MAX_LEASE_MS`。 |
| L4 | **revoked 键退役。** 撤销时刻加 `revoked_retention_ms` 不晚于 `T`，默认 30 天。残余风险是 PostgreSQL 回档到撤销之前的状态；保留期内该风险不存在。`user` 类的撤销（封禁）默认不自动退役。 |
| L5 | 水位 70% / 85% / 95%，阈值触发告警。 |

**实施前必须核实的前提。** 每一次签发租约证明都经过 `ensure_lease_versions`。审计只确认了它是全仓唯一
调用点（`src/msg_journal_auth_lease.erl:244`）；HTTP 租约与企业租约的签发路径要逐条核对。
任何一条不经过它的签发路径都会让 L3 不成立。

这一节改动的是授权基础，建议作为独立切片、独立评审。

### 五、相邻问题与本 ADR 不解决的事

- **分区上限 100,000。** `partition_seq` 必须保持分区序号连续，审计没有找到安全删除条件。
  单聊分区按用户对划分，触顶后新会话无法开始。建议调高上限并单独评估内存（每分区约 150–250 字节的量级，
  未精确测量）。属主决定（D-8）。
- **压缩层。** 把默认形状墓碑压成"128 位键哈希 → 128 位指纹哈希 + 序号"，实测 118 字节每条，
  现有完整记录 443 字节。重复判定的合同可以保持不变：键哈希比对身份，指纹哈希比对内容，
  分区与序号足以重建 `duplicate` 回复。它能把保留期拉长到 7–30 天而内存可控，但要在 12 处以上的
  读取点增加一层查找，并且以极小概率的哈希碰撞换取密度。不在第一阶段实施，属主决定是否立项（D-7）。
- **`lease_partitions`、`partition_cutovers`、`partition_owners`、`cs_legacy_seeds`、`group_members`。**
  只记录，不设计。

### 六、监控与告警

`overview/1` 新增字段：`idempotency_entries`、`max_dedup_entries`、`idempotency_utilisation`、
`reclaimable_idempotency`、`idempotency_watermark`、`lease_fence_scopes`、`revision_fence_keys`、
`partitions`、`retention_policy`、`capacity_counters`。

计数：按车道分类的 `dedup_rejected`、`idempotency_reclaimed`、`reclaim_skipped_body_live`、
`request_expired`、`untimed_appends`、`clock_regression`。

Journal 没有指标导出模块。Backend 需要定期读取 `imboy_journal:overview()` 并暴露给 Prometheus；
这是 Backend 的改动。告警建议：

| 条件 | 级别 |
|---|---|
| 幂等利用率不低于 70% | 记录，附预计触顶时间 |
| 不低于 85% | 警告 |
| 不低于 95% | 严重 |
| 已到期但未回收的条数持续 10 分钟高于阈值 | 警告：回收跟不上 |
| `clock_regression` 增长 | 警告 |
| `request_expired` 突增 | 警告：客户端或 Backend 的时间戳有问题 |
| 租约不低于 85% / 95% | 警告 / 严重 |
| 围栏不低于 80% / 95% | 警告 / 严重 |

### 七、Ra 快照、重放、换主与崩溃恢复

| 场景 | 保持确定性的原因 |
|---|---|
| 日志重放 | 时间来自日志条目的 `system_time`，水位与索引都是状态的一部分，重放得到相同结果 |
| 旧日志 | v58 及更早的条目走原有子句，不产生索引项；它们造成的墓碑按存量规则处理 |
| 快照安装 | 索引随快照持久化；旧快照缺的新键取缺省值 |
| 换主 | 新 leader 的时钟可能落后，`idem_reclaim_floor` 保证到期判定只前进不后退 |
| 崩溃恢复 | 回收命令是一条日志条目：要么被应用要么没有，不存在"删了一半"的状态 |
| 快照成本 | 幂等表满表约 423 MB，本机测得一次交接复制约 0.19 秒；默认上限的在库事件部分最多约 103 MB、约 0.04 秒。新增索引按实测每条 120 字节计，满表约增加 28%。真实集群上的停顿需要在测试阶段测量 |

**升级与降级限制。** v58 的节点看到 v60 的升级 noop 后会停止应用后续条目，直到以新代码重启
（`ra_server.erl` 对未知机器版本的处理），所以滚动升级期间全部成员必须尽快运行 v60。
反向不行：v58 的节点读不懂 v60 的快照。关闭保留策略能让行为回到 v58，但不能把二进制直接降级；
回滚必须恢复到 v60 之前的快照。

### 八、测试计划

下表是第四阶段的验收清单。免集群用例直接驱动 `apply/3`；集群用例用真实 Ra，单成员与三成员各跑一遍。

| 要求 | 用例 | 层级 |
|---|---|---|
| 容量 70 / 85 / 100% | 各水位下 `overview` 级别、批量大小、预留行为正确 | 免集群 |
| 自动与批量回收 | 索引在受理时写入；到期后 `tick/2` 提案；单命令不超过 `Limit`；水位单调 | 免集群 |
| 历史请求重发 | 时限内重发得到原序号的 `duplicate`；退役后重发带 `request_time_ms` 得到 `request_expired`；全程只提交一次 | 免集群 + 集群 |
| 过期请求重发 | 超时判 `request_expired`；未来时间判 `request_time_in_future`；指纹不同的重试仍判 `idempotency_conflict` | 免集群 |
| ACK、Action 重复执行 | 同一回执与同一群动作重发两次只产生一条事件 | 免集群 + 集群 |
| C2C、C2G 消息回收 | checkpoint 加时限之后，墓碑、`event_ids`、`c2c_wire_ack_targets` 同命令删除；`delete_source_witnesses` 按自己的规则 | 免集群 |
| S2C 删除见证关联 | 仍有存活删除事件引用的见证不退役；引用释放且窗口到期后退役；此后答 `delete_source_witness_unavailable` | 免集群 |
| 滞后的消费方 checkpoint | 消费方落后时正文不回收，时限过了墓碑也不退役；追平后才退役 | 免集群 + 集群 |
| Leader 切换 | 三成员换主且新 leader 时钟落后，水位不倒退，不多删一条 | 集群 |
| 快照恢复 | 索引与水位经快照安装后保持；v58 快照可读 | 集群 |
| 强制结束 VM 后恢复 | 回收进行中 `kill -9`，同盘恢复后计数一致，没有墓碑复活或重复删除 | 集群 |
| 围栏退役与旧版本重放 | 退役 `resolved` 后旧三元组判 `revision_precondition_failed`；`pending` 不可退役；旧 revision 不生效 | 免集群 |
| PostgreSQL 停机 30 分钟 | 启用回收的 Journal 在停库期间持续受理；恢复后追平，无丢失、无重复 | 集群（Backend 集成） |
| 容量压力下的登录与认证 | 租约表达到上限减一，预留生效：会话键仍可新增，关系键被拒 | 免集群 |

另需更新 `test/imboy_journal_capacity_audit_tests.erl` 与审计第 11 节列出的既有用例：逐条改写成对新合同的
断言，不删除。

### 九、发布与回滚

1. Journal 合入机器 v60，保留策略默认关闭。此时行为与 v58 一致，只多了 `overview` 字段。
2. Backend 读取并暴露新的 `overview` 字段；各追加调用点带上 `request_time_ms`；处理
   `request_expired` 等新错误码。
3. 观察 `untimed_appends` 归零后，经 Ra 命令 `{set_retention_policy, …}` 启用回收，先把 `untimed`
   设为 `allow`，再视情况切到 `reject`。
4. 回滚：关闭策略即恢复 v58 行为。二进制降级受第七节的限制。

### 十、备选方案与否决理由

| 方案 | 否决理由 |
|---|---|
| 只调高上限 | 把触顶时间推后，不消除硬墙；内存线性增长；没有恢复路径 |
| 按时间直接删幂等键（TTL） | 正文未回收时投影器会回查墓碑；客户端无限期重试会被重新执行 |
| 仅凭 checkpoint 追平删墓碑 | 同上，且没有时间上限就无法界定"历史请求" |
| Bloom 过滤或布谷过滤器 | 假阳性会把新请求误判为已执行，违反 I6 |
| 以 PostgreSQL 作幂等权威 | 停库 30 分钟期间不可用，违反既定架构 |
| 节点本地定时器清理 | 各节点状态分叉，违反 I1 |
| 容量满时驱逐最旧的未到期条目 | 静默丢弃未过期的幂等保护，违反 I4 |
| 围栏按时间统一退役 | 被长期缓存的实体键会让合法前置条件失败 |

### 十一、需要属主决定的事项

| 编号 | 事项 | 建议 |
|---|---|---|
| D-1 | 各类别的默认时限 | 采用 1.1 的表；消息 24 小时是主要取舍 |
| D-2 | 创建超过时限仍未被受理的消息是否拒绝 | 拒绝并提示重新发送；客户端需新增错误码处理 |
| D-3 | S2C 删除的产品时限，决定见证保留期 | 审计未找到现有时限；未确定前见证不自动退役 |
| D-4 | revoked 租约键的保留期与残余风险 | 30 天 |
| D-5 | 哪些围栏键族开启空闲退役 | 第一阶段只提供显式退役命令，清单为空 |
| D-6 | 幂等表与租约表的容量预留 | 幂等预留 5% 给 `message`、`mutation`、`delete`；租约预留 5% |
| D-7 | 是否立项压缩层 | 第一阶段不做 |
| D-8 | 分区上限是否调高 | 单独立项 |
| D-9 | 实施顺序与推送授权 | 先做第一、六节，再第二、三节，第四节独立评审 |

## English

### Background

The idempotency map of machine v58 only grows. Its default cap is 1,000,000 entries; at the cap every event
append is rejected, and no command can release capacity. The audit established three facts that shape the design:

1. **Clients retry indefinitely.** Flutter's `MessageRetry` (`lib/service/message_retry.dart`) adds every
   failed or sending message in the local store to a queue at start-up and resends every 5 seconds, with
   neither an attempt limit nor a time limit, carrying the original `id` and `created_at`. A message that was
   in fact accepted but whose receipt never arrived is resent days later when the device comes back online.
   Today the permanent tombstone answers `duplicate`. Once the tombstone is retired, nothing else stops it
   from being executed again as a new message.
2. **Several paths depend on tombstones in reverse.** The projector looks the tombstone up before projecting
   and aborts when it is missing; fenced and customer-service receipts are read from the tombstone; and
   `event_ids`, `c2c_wire_ack_targets` and `delete_source_witnesses` hold one record per source message,
   bounded only through the dedup budget.
3. **The repository already contains two reusable precedents.** `imboy_journal_expiring_grant` has an expiry
   index, batched reclamation, a monotonic time floor and the nonce window; RTC already reclaims the payload,
   the tombstone and the `event_ids` entry in one command.

### Goals and non-goals

Goals:

- `max_dedup_entries` stops being a wall that a long-running cluster is bound to hit.
- No historical request is ever executed again because of reclamation; the idempotency semantics of ACKs,
  actions, direct messages, group messages and S2C delete witnesses are unchanged.
- Journal reliability is unaffected during a 30-minute PostgreSQL outage.
- Old snapshots and old Ra logs stay compatible; single-member and multi-member share one contract; the
  default behaviour is identical to v58 until reclamation is enabled explicitly.
- Revision fences and lease fences each get their own retirement rules with their own safety argument.

Non-goals: no change to existing tombstone shapes; no Redis, no second business database, no PostgreSQL as the
idempotency authority; no design for the partition cap in this ADR (recorded only); no change to modules that
are unrelated to capacity.

### Invariants

| No. | Invariant |
|---|---|
| I1 | Authoritative state changes only through Ra commands. `tick/2` proposes; `apply/3` decides. |
| I2 | Retirement decisions use only the time replicated inside the log and a monotonic floor kept in the state. They read no local clock and no local configuration inside `apply/3`. |
| I3 | A tombstone is never retired while its payload has not been reclaimed by every required consumer. |
| I4 | A tombstone inside its retention horizon is never evicted or overwritten because of capacity pressure. |
| I5 | Retirement deletes the tombstone, its `event_ids` entry and the event's associated indexes in one command. |
| I6 | "Already executed" is decided only by an exact match. No probabilistic structure is used as the basis of that decision. |
| I7 | Revision fences retire `{resolved, …}` only; `pending` is never retired. |
| I8 | While the retention policy is disabled, the machine's external behaviour is item for item the same as v58. |

### 1. Idempotency tombstones

#### 1.1 Retention classes and default horizons

Every tombstone written from v60 on belongs to a class, determined at admission from the command and the
tombstone shape. The horizon starts at Ra admission, following the existing principle at
`wal_machine.erl:3413`: it is independent of client timestamps.

| Class | Lane | Default horizon | Basis |
|---|---|---|---|
| `rtc` | RTC signalling | unchanged (35 s) | existing implementation, untouched |
| `ack` | direct message receipts, S2C device receipts, group device receipts, customer-service device receipts, `devack` | 6 h | the target payload lives for 60 minutes, after which the receipt is already denied (`wal_machine.erl:1520`, `1688`) |
| `message` | default appends of direct and group messages | 24 h | the client retry window; owner decision (D-1) |
| `action` | group actions (`c2gact:`), the direct message action channel, group administration events | 24 h | the edit window is 24 h (Backend `src/msg_journal_c2c_action_revoke_edit.erl:78`) |
| `mutation` | `guarded_c2c_mutation_v34` | 24 h | same |
| `notice` | `guarded_recipient_v31` | `max(admission, not_before_ms)` + 60 min + 24 h | scheduled events are held until due |
| `delete` | `guarded_delete_v27` | 24 h | aligned with messages |
| `fenced` | generic fenced events and their receipts | 7 d | the receipt query window; low volume |
| `cs` | customer-service conversation, seat and widget receipts | 7 d | same |
| `enterprise` | `enterprise_source_v51` | 24 h | the nonce window is 5 minutes and authority revisions guard as well |
| `legacy` | every tombstone written before v60, and the customer-service cutover reservations | 30 days from the upgrade time | they have no admission time of their own, or were admitted before the upgrade |

A margin `margin_ms`, default 1 hour, is added to every horizon to absorb a clock step backwards after a
leader change.

#### 1.2 New state

| Key | Type | Purpose |
|---|---|---|
| `idem_expiry` | `gb_sets` of `{RetireAt, IdemKey}` | the retirement index, ordered by expiry time |
| `idem_links` | map, `EventId => keys of associated indexes` | the event's keys in `c2c_wire_ack_targets` and `delete_source_witnesses`; events without associated records take no entry |
| `idem_reclaim_floor` | integer | monotonic time floor |
| `retention_policy` | map | the retention policy, modified only through a Ra command |
| `retention_upgrade_time` | integer | the `system_time` of the v60 upgrade command |
| `capacity_counters` | map | rejections, reclamation, skips, clock regressions, appends without a request time |

No existing tombstone shape changes. The existing shapes are pattern-matched in more than twelve places, so
changing them has a far larger regression surface than benefit. New keys default to empty in an old snapshot,
so a v58 snapshot is read by v60 as it is.

#### 1.3 Retirement predicate

A tombstone may be retired if and only if all four hold:

1. **Expired.** `RetireAt <= T`, where `T = max(the command's system_time, idem_reclaim_floor)`.
2. **Payload reclaimed.** `Seq =< reclaimed_through[Partition]`. That implies every required consumer is past
   it, the replay window has expired and nothing holds it, so the projector no longer needs to look it up.
   A cutover reservation has no event (`Seq = 0`); it uses
   `retention_upgrade_time + the legacy horizon <= T` instead.
3. **Not held.** An event with `s2c_delete_scope.hold`, or a scheduled event that is not yet due, does not
   enter the expiry index until the hold is released or the event is due.
4. **No clock regression beyond tolerance.** If the command's `system_time < idem_reclaim_floor - clock_tolerance`
   (default 5 minutes), the command reclaims nothing, increments a counter and raises an alert.

`idem_reclaim_floor` is advanced to `T` after every command that reclaimed, the same way RTC's
`rtc_reclaim_floor` works.

#### 1.4 Joint reclamation

When a tombstone is retired, the same command:

1. removes `IdemKey` from `idempotency`, `EventId` from `event_ids` and the entry from `idem_expiry`;
2. removes the matching `c2c_wire_ack_targets` entries listed in `idem_links[EventId]`, unless the value is
   `ambiguous`;
3. does not remove witnesses here; they follow their own rules in section 2.

The directional constraint of ADR-0005, "`delete_source_witnesses` is never larger than `idempotency`", keeps
holding: a witness only becomes eligible after its source tombstone has been retired.

#### 1.5 Reclaim command and batching

- A new command `{reclaim_expired_idempotency, Limit}` is proposed by `tick/2` when the earliest expiry in
  `idem_expiry` is not later than the leader's local time, at most one per tick, alongside the three existing
  reclaim kinds (`wal_machine.erl:3182`).
- The command takes at most `Limit` entries from the small end of `idem_expiry` and evaluates each one.
  Entries that pass all four conditions are retired. Entries that fail condition 2 (payload still live) are
  re-queued at `max(RetireAt, T + recheck_interval)` so that they cannot block the queue.
- `Limit`: 256 normally; 1024 at 85% utilisation or above; 4096 at most per command, to bound the length of
  one `apply/3`.
- Ra's `tick_timeout` defaults to 1000 ms (`ra_server_proc.erl:68`), so normal reclamation sustains 256 entries
  per second. In steady state the reclamation rate must equal the append rate, so the defaults sustain up to
  256 appends per second; higher rates rely on the pressure tiers, and beyond them the cap is reached (see 1.9).

#### 1.6 Watermarks and behaviour at exhaustion

Utilisation is `map_size(idempotency) / max_dedup_entries`.

| Watermark | Behaviour |
|---|---|
| below 70% | normal reclamation |
| 70% | informational alert with the estimated time to full: remaining entries divided by the recent net growth rate |
| 85% | warning; batch raised to 1024 |
| 95% | critical; every append that reaches the capacity gate first runs one synchronous reclamation step and is then checked; act within 24 hours |
| 100% | `dedup_capacity_exceeded` rejects as before; **no entry inside its horizon is evicted**. An exact retry of an accepted event still answers `duplicate` |

Optional reservation (a policy item, off by default): reserve `reserve_entries` entries for the classes in
`reserve_classes` only; the other classes get `dedup_capacity_exceeded` before the cap is reached. The
suggestion is 5% for `message`, `mutation` and `delete`, so that receipts and notices yield first and chat
keeps working. Owner decision (D-6).

**Login and authentication need no idempotency reservation.** The audit confirmed that HTTP login, token
refresh, logout and device kick write nothing to the Journal. What needs protection is the lease fence map
(section 4).

#### 1.7 Expired-request rejection protocol

Inside the horizon a retry gets an exact answer: `duplicate` with the original position when the fingerprint
matches, `idempotency_conflict` when it does not. After the horizon the tombstone is gone and the system can
no longer tell a retry of an old request from a new request. To keep historical requests from being executed
again, a request time is introduced:

- An optional top-level event field `request_time_ms` (integer milliseconds): the moment the originator
  created the request. It is part of the event and therefore part of the canonical fingerprint; a retry must
  carry the same value.
- The machine looks the tombstone up first and answers by the existing rules when it finds one. Only when it
  finds none does it check:
  - `request_time_ms > T + future_skew` (default 5 minutes) → `{error, request_time_in_future}`
  - `T - request_time_ms > the class horizon` → `{error, request_expired}`
- Sources: the `created_at` that client frames already carry (Flutter send frames have it and `MessageRetry`
  resends it unchanged); the creation time of the staged row for Backend-staged S2C notices; the server time
  at first submission for Backend-originated events, reusing the same event term on retry.

**Sufficiency.** Let a request be admitted at `t_accept`; its tombstone lives until
`RetireAt = t_accept + H + margin`. At admission `request_time =< t_accept + future_skew` holds, otherwise
the request was rejected. So for as long as the tombstone exists, every retry hits it and gets an exact
answer. And at `T >= RetireAt`,
`T - request_time >= H + margin - future_skew > H`, so a retry is bound to be rejected as `request_expired`.
The two paths cover every moment; there is no window in which the tombstone is gone and the request is still
treated as new.

This protocol has the same structure as the nonce window in `imboy_journal_expiring_grant`: a request carries
its own time, is rejected once outside the window, and its tombstone outlives the window.

**Product impact (owner decision, D-2).** A message created more than the horizon ago that was never admitted
is rejected too. The client needs to handle `request_expired`: mark the message as failed and ask the user to
send it again, creating a new message identity and time.

**Events without `request_time_ms`.** The policy item `untimed`: with `allow` (default) their tombstones are
reclaimed by class and counted, and the residual risk is that a late retry of such a request cannot be
rejected; with `reject` they answer `{error, request_time_required}` at once. The suggested rollout is to start
with `allow`, and to switch to `reject` once every Backend call site carries the time.

#### 1.8 Migrating existing tombstones

Tombstones written by v58 have no index entry and no readily usable admission time. The rule:

1. When the v60 upgrade command `{machine_version, 58, 60}` arrives, record its `Meta.system_time` as
   `retention_upgrade_time`. Ra proposes a `noop` carrying `ts` when the highest supported version is above
   the effective one (`ra_server.erl:4266–4283`), and the upgrade command takes its time from it
   (`ra_server.erl:3422`), so this moment is replicated and deterministic. Opening a v58 snapshot with v60
   code takes the same path. If the command has no time, take the first later command that has one.
2. Existing tombstones get their index entries in batches during the first reclamation commands, with
   `RetireAt = retention_upgrade_time + the class horizon + margin`. The class is inferred from the tombstone
   shape; guarded shapes that carry their own time use that time.
3. The justification: every existing tombstone was admitted before the upgrade, so its true age is only ever
   greater than what this rule computes, never less.

The result is that at most `30 days + margin` after the upgrade every existing tombstone is reclaimable.
Migration never retires a pre-upgrade tombstone early.

#### 1.9 Capacity formula

The steady-state number of entries is approximately the event rate times the horizon. At the measured
443.5 bytes per entry:

| Horizon | Sustained rate supported by the default cap of 1,000,000 | Memory at the cap |
|---|---|---|
| 6 h | about 46 entries per second | 423 MB |
| 24 h | about 11.6 entries per second | 423 MB |
| 72 h | about 3.9 entries per second | 423 MB |

A deployment with a higher sustained rate needs a higher cap (memory grows linearly) or the compact tier of
section 5 (118 bytes per entry). The new retirement index was measured at about 120 bytes per entry (about
15 words in a `gb_sets`), about 120 MB for a full table.

### 2. Delete witnesses

Witnesses (`delete_source_witnesses`) retire by their own rule, decoupled from the source tombstone:

- A new `witness_refs[K]` counter: incremented when an S2C delete event that cites the witness is appended,
  decremented when that delete event's payload is reclaimed.
- A witness may be retired if and only if the source message's admission time plus `witness_retention_ms` is
  not later than `T`; `witness_refs[K]` is 0; and the source tombstone has been retired.
- A new delete request for that source afterwards gets the existing `delete_source_witness_unavailable`,
  which is not an error state.

`witness_retention_ms` is a product decision (D-3). The audit found no server-side time limit for S2C delete.
Until the product sets one, witnesses are not retired automatically and behave as today.

### 3. Revision fences

A fence's problem is not time but entity lifecycle. The rules:

| No. | Rule |
|---|---|
| R1 | Only `{resolved, Revision, Value}` is retired. `pending` is never retired. |
| R2 | A new operation `{revision_fence, Tenant, {retire, Key}}`, called by the Backend when an entity's lifecycle ends. Idempotent: an unknown key answers `ok`. |
| R3 | Idle retirement applies only to key families listed explicitly in the policy; the default list is empty. A key qualifies when it is `resolved` and its last transition plus the family's idle period is not later than `T`. |
| R4 | Warn at 80% of the cap and critical at 95%; at the cap `revision_fence_capacity_exceeded` stays as it is; no reservation. |

**Safety.** Revisions come from a global PostgreSQL sequence (`next_tx/1` in
`src/repo/journal_revision_repo.erl`) and are never reused. After a fence is retired, a precondition that
presents an old triple gets `revision_precondition_failed`: with the key missing the comparison yields
`missing`, and a re-created key has a different revision. An old-revision request therefore cannot become
effective again. What needs protection is availability: entity keys that readers cache for long periods must
not be retired, which is why R3 defaults to empty.

**Backend dependency.** Emit `retire` at the end of an entity's lifecycle, and inventory whether readers of
each key family cache triples for long periods. The audit lists the families that grow with business volume
(moment posts, customer-service conversations, friend pairs, widget sessions and tokens); they are the first
candidates. That work is outside the Journal repository.

### 4. Lease fences and capacity reservation for authentication

Facts: the WebSocket attach and every heartbeat renewal call `ensure_lease_versions`; each new session adds at
least one key; the cap is 1,000,000; nothing is reclaimed; at the cap users can log in but cannot connect.

| No. | Design |
|---|---|
| L1 | **Reservation.** Once `map_size(lease_fences) >= MAX_SCOPES - lease_reserve`, only `user`, `session` and `device` keys may be added; `relation` keys get `lease_capacity_exceeded`. The authentication path is therefore the last to suffer. Suggested `lease_reserve`: 5%. |
| L2 | **Renewal time.** Each time `ensure_versions` passes, record the command's `system_time` for the session keys in a `lease_touch` index. Attach and every heartbeat renewal pass through here, so no new command is needed. |
| L3 | **Retiring active keys.** The last renewal plus the longest lease lifetime of the key's kind plus the margin is not later than `T`. The justification is `imboy_journal_lease:check/4`: a proof is necessarily `lease_expired` once `expires_at_ms` has passed, and a proof lives at most `MAX_LEASE_MS`. |
| L4 | **Retiring revoked keys.** The revocation time plus `revoked_retention_ms` is not later than `T`, default 30 days. The residual risk is PostgreSQL being restored to a state from before the revocation; inside the retention that risk does not exist. A revoked `user` key (an account ban) is not retired automatically by default. |
| L5 | Watermarks at 70% / 85% / 95% with alerts. |

**A precondition to verify before implementation.** Every lease-proof issuance passes through
`ensure_lease_versions`. The audit confirmed only that it is the single call site in the repository
(`src/msg_journal_auth_lease.erl:244`); the HTTP lease and enterprise lease issuance paths must be checked one
by one. Any issuance path that bypasses it makes L3 unsound.

This section changes the foundation of authorization and is best delivered and reviewed as its own slice.

### 5. Adjacent problems this ADR does not solve

- **The partition cap of 100,000.** `partition_seq` must keep partition sequences continuous, and the audit
  found no safe deletion condition. Direct-message partitions are per user pair, so at the cap no new
  conversation can start. Raise the cap and evaluate the memory separately (on the order of 150–250 bytes per
  partition; not measured precisely). Owner decision (D-8).
- **The compact tier.** Compact a default-shape tombstone into "128-bit key hash → 128-bit fingerprint hash +
  sequence", measured at 118 bytes against 443 bytes for the full record. The duplicate contract can stay the
  same: the key hash compares identity, the fingerprint hash compares content, and the partition and sequence
  rebuild the `duplicate` reply. It would stretch the horizon to 7–30 days at a manageable memory cost, but it
  adds a second lookup to more than twelve read sites and trades a negligible collision probability for
  density. Not in the first stage; owner decision (D-7).
- **`lease_partitions`, `partition_cutovers`, `partition_owners`, `cs_legacy_seeds`, `group_members`.**
  Recorded, not designed.

### 6. Monitoring and alerting

`overview/1` gains: `idempotency_entries`, `max_dedup_entries`, `idempotency_utilisation`,
`reclaimable_idempotency`, `idempotency_watermark`, `lease_fence_scopes`, `revision_fence_keys`,
`partitions`, `retention_policy`, `capacity_counters`.

Counters, by lane: `dedup_rejected`, `idempotency_reclaimed`, `reclaim_skipped_body_live`, `request_expired`,
`untimed_appends`, `clock_regression`.

The Journal has no metrics-export module. The Backend needs to read `imboy_journal:overview()` periodically and
expose it to Prometheus; that is a Backend change. Suggested alerts:

| Condition | Level |
|---|---|
| idempotency utilisation at or above 70% | informational, with the estimated time to full |
| at or above 85% | warning |
| at or above 95% | critical |
| expired-but-not-reclaimed entries above a threshold for 10 minutes | warning: reclamation cannot keep up |
| `clock_regression` growing | warning |
| a spike in `request_expired` | warning: a client or Backend timestamp problem |
| lease utilisation at or above 85% / 95% | warning / critical |
| fence utilisation at or above 80% / 95% | warning / critical |

### 7. Ra snapshots, replay, leader changes and crash recovery

| Scenario | Why determinism holds |
|---|---|
| Log replay | the time comes from the log entry's `system_time`; the floor and the indexes are part of the state; a replay produces the same result |
| Old log entries | entries from v58 and earlier take their original clauses and create no index entries; the tombstones they produced follow the migration rule |
| Snapshot install | the indexes persist with the snapshot; keys missing from an old snapshot take their defaults |
| Leader change | the new leader's clock may be behind; `idem_reclaim_floor` keeps the expiry decision from moving backwards |
| Crash recovery | a reclaim command is one log entry: it is either applied or not; there is no half-deleted state |
| Snapshot cost | about 423 MB for a full idempotency map, copied in about 0.19 s on the test machine; the live events allowed by the default `max_events` add at most about 103 MB and about 0.04 s. The new index adds about 28% for a full table at the measured 120 bytes per entry. The pause on a real cluster is to be measured in the test stage |

**Upgrade and downgrade limits.** A v58 node stops applying further entries once it sees the v60 upgrade noop,
until it is restarted with the new code (Ra's handling of an unknown machine version in `ra_server.erl`), so
every member must move to v60 promptly during a rolling upgrade. The reverse is not possible: a v58 node cannot
read a v60 snapshot. Disabling the retention policy restores v58 behaviour but does not allow a binary
downgrade; a rollback must restore a snapshot from before v60.

### 8. Test plan

The table is the acceptance list for phase 4. Cluster-free cases drive `apply/3` directly; cluster cases use
real Ra, once with one member and once with three.

| Requirement | Case | Level |
|---|---|---|
| capacity at 70 / 85 / 100% | correct `overview` level, batch size and reservation behaviour at each watermark | cluster-free |
| automatic, batched reclamation | the index is written at admission; `tick/2` proposes once due; no command exceeds `Limit`; the floor is monotonic | cluster-free |
| resubmission of a historical request | inside the horizon a resubmission gets `duplicate` with the original sequence; after retirement a resubmission carrying `request_time_ms` gets `request_expired`; exactly one commit throughout | cluster-free + cluster |
| resubmission of an expired request | past the horizon → `request_expired`; in the future → `request_time_in_future`; a retry with a different fingerprint still gets `idempotency_conflict` | cluster-free |
| duplicate ACK and action execution | the same receipt and the same group action submitted twice produce one event | cluster-free + cluster |
| C2C and C2G message reclamation | after checkpoint and horizon, the tombstone, the `event_ids` entry and `c2c_wire_ack_targets` are removed in one command; `delete_source_witnesses` follows its own rule | cluster-free |
| S2C delete witness association | a witness with a live delete reference is not retired; after the reference is released and the window passes it is retired; afterwards `delete_source_witness_unavailable` | cluster-free |
| lagging consumer checkpoint | while a consumer lags the payload stays, and the tombstone stays past the horizon; it retires only after the consumer catches up | cluster-free + cluster |
| leader change | three members, leader change with the new leader's clock behind: the floor does not regress and not one entry too many is removed | cluster |
| snapshot restore | index and floor survive a snapshot install; a v58 snapshot can be read | cluster |
| recovery after a forced VM kill | `kill -9` during reclamation, reopen the same store: counts agree, no tombstone resurrected, none removed twice | cluster |
| fence retirement and old-revision replay | after a `resolved` fence is retired an old triple gets `revision_precondition_failed`; `pending` cannot be retired; an old revision does not take effect | cluster-free |
| 30-minute PostgreSQL outage | the Journal with reclamation enabled keeps admitting during the outage; after recovery it catches up with nothing lost and nothing duplicated | cluster (Backend integration) |
| login and authentication under capacity pressure | the lease map one entry below the cap with reservation on: session keys are still added, relation keys are rejected | cluster-free |

`test/imboy_journal_capacity_audit_tests.erl` and the existing cases listed in section 11 of the audit are to be
rewritten against the new contract one by one, not deleted.

### 9. Rollout and rollback

1. Journal merges machine v60 with the retention policy disabled by default. Behaviour is that of v58; only
   the `overview` fields are added.
2. The Backend reads and exposes the new `overview` fields; every append call site carries `request_time_ms`;
   the new error codes such as `request_expired` are handled.
3. Once `untimed_appends` has reached zero, enable reclamation through the Ra command
   `{set_retention_policy, …}`, with `untimed` set to `allow` first and switched to `reject` when appropriate.
4. Rollback: disabling the policy restores v58 behaviour. A binary downgrade is subject to the limit in
   section 7.

### 10. Alternatives and why they are rejected

| Alternative | Reason for rejection |
|---|---|
| only raise the cap | postpones the wall without removing it; memory grows linearly; no recovery path |
| delete idempotency keys by TTL | the projector looks tombstones up while the payload is live, and indefinite client retries would be executed again |
| delete tombstones as soon as checkpoints catch up | same, and without a time bound "historical request" cannot be defined |
| a Bloom filter or cuckoo filter | a false positive would report a new request as already executed, violating I6 |
| PostgreSQL as the idempotency authority | unavailable during a 30-minute outage; contradicts the architecture |
| cleanup by a node-local timer | nodes diverge, violating I1 |
| evicting the oldest entries inside their horizon at the cap | silently drops idempotency protection that has not expired, violating I4 |
| retiring all fences by age | entity keys cached for long periods would make legitimate preconditions fail |

### 11. Decisions for the owner

| No. | Decision | Suggestion |
|---|---|---|
| D-1 | default horizon per class | the table in 1.1; 24 hours for messages is the main trade-off |
| D-2 | whether a message created more than the horizon ago and never admitted is rejected | reject and ask the user to send again; the client needs the new error handling |
| D-3 | the product time limit for S2C delete, which sets witness retention | no existing limit was found; until it is set, witnesses are not retired automatically |
| D-4 | retention of revoked lease keys and the residual risk | 30 days |
| D-5 | which fence key families opt into idle retirement | explicit retirement only in the first stage; the list stays empty |
| D-6 | capacity reservation for the idempotency map and the lease map | 5% of idempotency for `message`, `mutation`, `delete`; 5% of lease scopes |
| D-7 | whether to start the compact tier | not in the first stage |
| D-8 | whether to raise the partition cap | a separate item |
| D-9 | implementation order and push authorization | sections 1 and 6 first, then 2 and 3, with section 4 reviewed separately |

---

## 实施记录 / Implementation record

本节记录机器 v60 的实现相对上文设计的差异，以及被实测更正的数字。判定逻辑在 `src/imboy_journal_retention.erl`
（纯函数，只读复制状态与命令自带的 `system_time`），接线在 `src/imboy_journal_wal_machine.erl`。
保留策略默认关闭；关闭时不产生任何索引项，行为与 v58 一致。

### 范围

| 节 | 状态 |
|---|---|
| 一、幂等墓碑（1.1–1.9） | 已实施 |
| 二、删除见证 | 已实施，启用条件比设计更严（P-9） |
| 三、Revision Fence | R1、R2、R4 已实施；R3（空闲退役）未实施，清单为空，未加命令面 |
| 四、Lease fence | 未实施（D-9：独立评审）。`overview` 只多了租约水位字段，既有的容量判定不变 |
| 六、监控与告警 | `overview` 字段与计数已实施；导出指标属于 Backend |
| 九、发布与回滚 | Journal 一侧就绪。Backend 的四项未动：读取并暴露新字段、给调用点打 `request_time_ms`、处理新错误码、在实体生命周期终点发 `retire` |

### 与设计的差异

| 编号 | 设计 | 实现 | 原因 |
|---|---|---|---|
| P-1 | 1.2 索引元素 `{RetireAt, IdemKey}`；`retention_upgrade_time` 取自版本升级命令 | 元素 `{RetireAt, idem \| witness, Key}`，见证与墓碑共用一个索引；`idem_epoch_time` 取自**启用策略的命令** | 策略显式启用。升级到 v60 本身不改变行为，所以纪元不能取在升级命令上 |
| P-2 | 1.8 存量在首次回收命令时按批补建索引 | 每条回收命令（每个 tick）补一个桶。桶数按存量条数自适应，约 15,625 条一桶，最多 64 桶；空表不补建；补建完成前不退役任何条目；`horizons_ms`、`margin_ms`、`witness_retention_ms` 任一变更时清空索引并以该命令的时间重新开始 | 实测一次建满 100 万条的 `gb_sets` 索引约 5 秒（按 20 万条 741 毫秒推算），单条命令不可接受；固定 64 桶又让小表在启用后白等一分钟 |
| P-3 | 1.5 重查间隔是常量 | 策略项 `recheck_interval_ms`，默认 60000，范围 1000 毫秒到 1 天；变更它不重排索引 | 真实集群用例等不了 60 秒。默认值不变 |
| P-4 | 1.7 未来容差是 `future_skew`（5 分钟） | 未来容差 = `margin_ms − future_skew_ms`，默认 55 分钟 | `request_time_ms` 来自客户端时钟，快几分钟的手机不该发不出消息。充分性证明只要求容差小于余量。**属主已确认（2026-12-15）** |
| P-5 | 1.3 第 3 条：带 hold 或未到期的事件不进入索引 | 定时事件按 `max(受理时刻, not_before_ms) + 1 小时 + 时限 + 余量` 入索引；带 hold 的删除事件因正文未回收而不退役 | 效果相同，不需要在索引之外另设状态 |
| P-6 | 1.4 联合回收只列两项 | 另删 `idem_links[EventId]` 与 `group_action_targets[EventId]` | 审计漏掉了群动作目标表，它同样只靠去重预算间接有界 |
| P-7 | 1.1 `ack` 类 6 小时 | 时限不变，另加条件：回执墓碑还须等它的目标正文回收 | 目标仍可重放时，重发的回执会被再执行一次 |
| P-8 | 二、见证退役要求"源墓碑已经退役" | 判定为：窗口到期、`witness_refs[K] = 0`、源消息正文已回收 | 两者等价；按正文判定不依赖退役顺序 |
| P-9 | 二、D-3 未确定前见证不退役 | 启用策略**必须**给出 `witness_retention_ms`，且不小于 `mutation` 时限加余量，否则整条策略被拒 | 每条被受理的消息（单聊与群聊）都登记一个源见证，没有窗口时见证无界；窗口短于编辑窗会破坏编辑 |
| P-10 | 1.6 利用率不低于 95% 时每条追加命令先同步回收一步 | 这一步最多 256 条 | 与设计一致，写明批量 |
| P-11 | 1.1 各类别时限 | 单聊、群聊、删除分区的事件体在 checkpoint 之后还有固定的 1 小时重放窗，所以这些车道的墓碑与见证最早在 checkpoint 后 1 小时退役 | 既有的重放窗，不在本 ADR 的改动范围 |

### 策略项（实现）

| 项 | 默认 | 取值 | 说明 |
|---|---|---|---|
| `enabled` | `false` | 布尔 | 只能经 Ra 命令修改 |
| `horizons_ms` | 1.1 的表 | 每类 1 毫秒到 366 天，十类必须齐全 | |
| `margin_ms` | 1 小时 | 1 毫秒到 30 天 | |
| `future_skew_ms` | 5 分钟 | 0 到 `margin_ms − 1` | 见 P-4 |
| `clock_tolerance_ms` | 5 分钟 | 0 到 30 天 | |
| `untimed` | `allow` | `allow`、`reject` | |
| `reserve_entries` | 0 | 0 到 `max_dedup_entries − 1` | |
| `reserve_classes` | `[]` | 除 `rtc`、`legacy` 外的类别 | |
| `witness_retention_ms` | 无 | `mutation` 时限加余量到 366 天 | 启用时必填（P-9） |
| `recheck_interval_ms` | 60000 | 1000 到 86,400,000 | 见 P-3 |

策略可以只给一部分，其余取默认。`request_time_ms` 目前由通用追加、fenced 追加和单聊变更请求携带；
收件人通知、S2C 删除、群控制与群动作、客服 widget 与坐席车道还没有。所以 `untimed => reject`
在 Backend 补齐之前不能开启。

### 新增的接口

- `imboy_journal:set_retention_policy/1,2`：策略不是 map 或校验不过时答 `{error, invalid_retention_policy}`。
- Ra 命令 `{reclaim_expired_idempotency, Limit}`：只由 leader 的 `tick` 提案，`Limit` 上限 4096。
- Ra 命令 `{revision_fence, Tenant, {retire, Key}}`：只退役 `resolved`；`pending` 答
  `{error, revision_fence_pending}`；键不存在答 `ok`。
- 事件顶层可选字段 `request_time_ms`。新增错误 `request_expired`、`request_time_in_future`、`request_time_required`。
- `overview/1` 新增字段：`idempotency_entries`、`max_dedup_entries`、`idempotency_utilisation`、
  `idempotency_watermark`、`reclaimable_idempotency`、`reclaimable_count_capped`、`idempotency_index_entries`、
  `retention_enabled`、`retention_backfill_buckets_left`、`capacity_counters`、`delete_source_witnesses`、
  `lease_fence_scopes`、`lease_fence_capacity`、`lease_fence_watermark`、`revision_fence_keys`、
  `revision_fence_capacity`、`revision_fence_watermark`。
- `capacity_counters`：`dedup_rejected`、`dedup_rejected_by_class`、`idempotency_reclaimed`、
  `reclaim_skipped_body_live`、`reclaim_skipped_witness_referenced`、`delete_witnesses_reclaimed`、
  `untimed_appends`、`request_time_required`、`request_time_in_future`、`request_expired`、`clock_regression`。

### 被实测更正的数字

- 退役索引每条约 120 字节（`gb_sets` 约 15 个字），不是 56 字节。满表 100 万条约 120 MB。
- 空闲时的回收吞吐只由 tick 决定：低于 85% 每 tick 256 条，不低于 85% 每 tick 1024 条。
  不低于 95% 时每条追加命令先回收 256 条，所以有流量时恢复更快。实测数字见验收报告。
- 第二道墙：`max_events`（待消费事件体，默认 100,000）。消费方停摆期间事件体按设计不能回收，
  按 `max_events / 追加速率` 触顶，与幂等表无关。运维文档给出停摆预算的算法。

### 实施中发现的既有问题（不属于本 ADR）

三成员集群上调用 `ra:consistent_query` 会让 leader 以 `exit:badarg` 终止并重启，客户端收到
`{error, badarg}`；不设保留策略同样复现。仓库里既有一致性读全部在单成员上，所以此前没有暴露。
一致性读的查询函数抛异常时 Ra 进程同样终止。三成员用例因此改走 `imboy_journal:overview/0`。

### English

This section records how the machine v60 implementation differs from the design above, and the numbers
that measurement corrected. The decisions are pure functions in `src/imboy_journal_retention.erl` over the
replicated state and the command's own `system_time`; the wiring is in `src/imboy_journal_wal_machine.erl`.
The policy is disabled by default, and while it is disabled no index entry is created and behaviour equals v58.

**Scope.** Section 1 (1.1–1.9) is implemented. Section 2 is implemented with a stricter enabling condition
(P-9). For revision fences R1, R2 and R4 are implemented; R3 (idle retirement) is not, the list stays empty
and no command surface was added. Section 4 (lease fences) is not implemented (D-9: reviewed separately);
`overview` only gained lease watermark fields and the existing capacity check is unchanged. The `overview`
fields and counters of section 6 are implemented; exporting metrics belongs to the Backend. On the Journal
side the rollout of section 9 is ready. Four Backend items are untouched: reading and exposing the new
fields, stamping `request_time_ms` at every call site, handling the new errors, and sending `retire` at
the end of an entity's life.

**Deviations from the design.**

| No. | Design | Implementation | Why |
|---|---|---|---|
| P-1 | 1.2 index elements `{RetireAt, IdemKey}`; `retention_upgrade_time` from the version upgrade command | elements `{RetireAt, idem \| witness, Key}`, one index for tombstones and witnesses; `idem_epoch_time` from **the command that enables the policy** | The policy is enabled explicitly. Upgrading to v60 changes nothing, so the epoch cannot be the upgrade command |
| P-2 | 1.8 legacy entries indexed in batches by the first reclaim command | one bucket per reclaim command (per tick). The bucket count follows the table size, about 15,625 entries per bucket and at most 64; an empty table skips the pass; nothing retires until the pass completes; a change to `horizons_ms`, `margin_ms` or `witness_retention_ms` empties the index and restarts from that command's time | building a full 1,000,000-entry `gb_sets` index takes about 5 s (741 ms measured at 200,000), too long for one command; a fixed 64 buckets made a small table wait a minute for nothing |
| P-3 | 1.5 a constant recheck interval | the policy item `recheck_interval_ms`, default 60000, range 1000 ms to 1 day; changing it does not reschedule the index | real-cluster cases cannot wait 60 s. The default is unchanged |
| P-4 | 1.7 the future tolerance is `future_skew` (5 minutes) | tolerance = `margin_ms − future_skew_ms`, 55 minutes by default | `request_time_ms` comes from client clocks and a phone a few minutes fast must still be able to send. The sufficiency proof only needs the tolerance below the margin. **Confirmed by the owner (2026-12-15)** |
| P-5 | 1.3 item 3: held or not-yet-due events never enter the index | scheduled events are indexed at `max(admission, not_before_ms) + 1 hour + horizon + margin`; a held delete is not retired because its body is not reclaimed | same effect without state outside the index |
| P-6 | 1.4 joint reclamation lists two removals | it also removes `idem_links[EventId]` and `group_action_targets[EventId]` | the audit missed the group action target table, which was bounded only by the dedup budget too |
| P-7 | 1.1 the `ack` class at 6 hours | same horizon, plus a receipt tombstone also waits for its target's body to be reclaimed | while the target is still replayable, a retried receipt would be executed again |
| P-8 | section 2: a witness retires once "the source tombstone has retired" | the predicate is: window passed, `witness_refs[K] = 0`, source body reclaimed | equivalent, and independent of retirement order |
| P-9 | section 2 and D-3: witnesses are not retired until the product decides | enabling the policy **requires** `witness_retention_ms`, at least the `mutation` horizon plus the margin, or the whole policy is refused | every accepted message (C2C and group) registers a source witness, so without a window they are unbounded; a window shorter than the edit window breaks edits |
| P-10 | 1.6 at 95% each append runs one synchronous reclaim step first | the step is at most 256 entries | as designed, with the batch stated |
| P-11 | 1.1 horizons | bodies on C2C, group and delete partitions stay for a fixed hour after their checkpoint, so tombstones and witnesses of those lanes retire no earlier than one hour after the checkpoint | the existing replay window, outside this ADR's changes |

**Policy items as implemented.** `enabled` (default `false`), `horizons_ms` (the 1.1 table; every class from 1 ms
to 366 days, all ten required), `margin_ms` (1 hour; 1 ms to 30 days), `future_skew_ms` (5 minutes; 0 to
`margin_ms − 1`, see P-4), `clock_tolerance_ms` (5 minutes; 0 to 30 days), `untimed` (`allow` or `reject`),
`reserve_entries` (0; up to `max_dedup_entries − 1`), `reserve_classes` (any class except `rtc` and `legacy`),
`witness_retention_ms` (none; from the `mutation` horizon plus the margin to 366 days; required to enable, P-9)
and `recheck_interval_ms` (60000; 1000 to 86,400,000, P-3). A partial policy takes the defaults for the rest.
`request_time_ms` is stamped today by the generic appends, the fenced append and the C2C mutation request.
Recipient notices, S2C deletes, group control and actions, and the customer-service widget and seat lanes
are still untimed, so `untimed => reject` cannot be switched on before the Backend stamps every lane.

**New interfaces.** `imboy_journal:set_retention_policy/1,2` answers `{error, invalid_retention_policy}` for
a non-map or an invalid policy. The Ra command `{reclaim_expired_idempotency, Limit}` is proposed only by the
leader's `tick`, with `Limit` at most 4096. The Ra command `{revision_fence, Tenant, {retire, Key}}` retires
only a `resolved` fence, answers `{error, revision_fence_pending}` for `pending` and `ok` for a missing key.
The optional top-level event field `request_time_ms` adds the errors `request_expired`,
`request_time_in_future` and `request_time_required`. `overview/1` gained the fields and counters listed above.

**Numbers corrected by measurement.** The retirement index takes about 120 bytes per entry (about 15 words in a
`gb_sets`), not 56, so about 120 MB for a full table. An idle member reclaims only what the tick proposes:
256 entries per tick below 85% utilisation and 1024 at or above it; at or above 95% each append first reclaims
256 entries, so recovery is faster while traffic flows. Measured values are in the acceptance report.
A second wall exists: `max_events` (bodies waiting for consumers, default 100,000). During a consumer outage
bodies cannot be reclaimed by design, so it is reached after `max_events / append rate`; the operations guide
gives the outage budget. On a three-member cluster `ra:consistent_query` makes the leader terminate with
`exit:badarg` and restart, whether or not the policy is set; existing consistent queries all ran on single
members. A consistent query whose function raises also terminates the Ra process, so the three-member case
reads through `imboy_journal:overview/0` instead.
