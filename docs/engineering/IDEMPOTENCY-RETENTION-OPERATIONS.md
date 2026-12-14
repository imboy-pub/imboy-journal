# 幂等保留运维手册 / Idempotency retention operations

> 适用 Journal 机器 v60。设计与证明见 [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md)，
> 接口见 [API 参考](../api/API.md) 的"幂等保留与容量回收"，实测数字见
> [验收报告](../testing/ADR-0006-acceptance-report.md)。
>
> Applies to Journal machine v60. Design and proof are in
> [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md), the interface is in the
> [API reference](../api/API.md) under "Idempotency retention and capacity reclamation", and measured values
> are in the [acceptance report](../testing/ADR-0006-acceptance-report.md).

## 中文

### 1. 两道容量墙

| 墙 | 配置项 | 默认 | 触顶表现 | 恢复 |
|---|---|---:|---|---|
| 待消费事件体 | `max_events` | 100,000 | 新写入答 `{error, {capacity_exceeded, event_count}}` | 只能靠消费方追平。按设计没有自动回收 |
| 幂等表 | `max_dedup_entries` | 1,000,000 | 新写入答 `{error, dedup_capacity_exceeded}`；已受理请求的重试照旧答 `duplicate` | 策略启用后，leader 的 tick 自动退役到期且正文已回收的墓碑 |

登录、刷新 token、登出、踢设备不写幂等表，不受第二道墙影响。集群用例
`login_and_lease_operations_do_not_depend_on_the_idempotency_table_test_` 在表满时签发、校验并撤销租约。

### 2. 容量规划

1. **稳态幂等条数**约等于事件速率乘以最长时限加余量。默认时限 24 小时加余量 1 小时，每秒 1 条事件约 90,000 条，
   默认上限对应约 11 条/秒的持续速率。速率更高的部署要先调高 `max_dedup_entries`。
2. **重放窗内的正文。** 单聊、群聊、删除、通知分区的事件体在 checkpoint 之后还保留 1 小时，期间计入 `max_events`。
   默认 100,000 对应这些车道合计约 27 条/秒的持续速率。
3. **停摆预算。** 消费方停摆期间，停摆后写入的正文不能回收，对应的墓碑也不能退役；停摆前已经回收了正文的墓碑
   照常到期退役。两道墙因此不同：
   - 事件体：`(max_events − 停摆开始时的占用) / 事件速率` 之后触顶。
   - 幂等表（策略启用）：表在停摆后的前"时限 + 余量"内保持不变，之后才增长，触顶时间要再加上这一段。
     默认时限下是 25 小时，所以只要消费方在停摆开始时已经追平，30 分钟的停摆不会让幂等表增长；
     触顶时间约为 `(max_dedup_entries − 稳态条数) / 事件速率 + 25 小时`。
   - 幂等表（策略未启用）：没有退役，`(上限 − 占用) / 事件速率` 之后触顶，且不会自行恢复。
   
   实测（时限 180 秒加余量 30 秒，上限 50,000，每秒 50 条，稳态 10,500 条）：210 + (50,000 − 10,500) / 50 = 1,000 秒，
   实测 1,001 秒；同一速率下关闭策略是 700 秒。数字见验收报告第 5 节。
4. **恢复。** 消费方恢复后，积压的到期墓碑按 tick 排空：利用率低于 85% 时每秒 256 条，不低于 85% 时每秒 1,024 条。
   实测从 90,000 条回到稳态 10,500 条用了约 379 秒（每秒 50 条新写入，净排空约 206 条/秒），期间没有拒绝。
   这些实测用的是没有重放窗的普通分区。按默认上限、从空载起步时，这类分区度过 30 分钟停摆的事件速率上限约为
   55 条/秒（`100,000 / 1800`）；有重放窗的车道在稳态下就受第 2 条的 27 条/秒约束，停摆对它们的额外影响没有实测。

内存：墓碑加 `event_ids` 每条约 443 字节，退役索引另加约 120 字节，满表约 560 MB。

### 3. 指标

Journal 不导出指标。Backend 定期读取 `imboy_journal:overview/0`，把下列字段暴露给监控系统：

| 字段 | 用途 |
|---|---|
| `idempotency_entries`、`idempotency_utilisation`、`idempotency_watermark` | 条数、利用率、水位 |
| `reclaimable_idempotency`、`reclaimable_count_capped` | 已到期但未回收的条数；为 `true` 表示计数在 65536 处截断 |
| `pending_count` | 待消费事件体，对照 `max_events` |
| `retention_enabled`、`retention_backfill_buckets_left` | 策略是否启用、存量补建进度 |
| `capacity_counters.idempotency_reclaimed`、`delete_witnesses_reclaimed` | 累计退役 |
| `capacity_counters.reclaim_skipped_body_live` | 到期但正文仍在：消费方滞后，或正文还在重放窗内 |
| `capacity_counters.reclaim_skipped_witness_referenced` | 仍被删除事件引用的见证 |
| `capacity_counters.dedup_rejected`、`dedup_rejected_by_class` | 容量拒绝，按类别 |
| `capacity_counters.request_expired`、`request_time_in_future`、`request_time_required` | 请求时间相关的拒绝 |
| `capacity_counters.untimed_appends` | 未带 `request_time_ms` 的事件 |
| `capacity_counters.clock_regression` | leader 时钟落后于回收水位，回收暂停 |
| `lease_fence_scopes`、`lease_fence_watermark`、`revision_fence_keys`、`revision_fence_watermark` | 另两张表的条数与水位 |

### 4. 告警

| 条件 | 级别 | 处置 |
|---|---|---|
| `idempotency_watermark` 为 `notice` | 记录 | 估算触顶时间：剩余条数除以净增速率 |
| 为 `warning` | 警告 | 确认 `retention_enabled`；看 `reclaimable_idempotency` 是否在增长 |
| 为 `critical` 或 `full` | 严重 | 见第 5 节；`reclaim_skipped_body_live` 增长说明消费方滞后 |
| `retention_enabled` 为 `true`，且 `reclaimable_idempotency` 持续 10 分钟增长 | 警告 | 回收跟不上，通常是消费方滞后 |
| 出现 `{capacity_exceeded, event_count}` | 严重 | 消费方停摆：恢复 PostgreSQL 与投影器 |
| `clock_regression` 增长 | 警告 | leader 时钟落后；回收暂停，直到追上水位减容限 |
| `request_expired` 突增 | 警告 | 客户端或 Backend 的时间戳有问题 |
| `untimed_appends` 停止之前切换到 `untimed => reject` | 提醒 | 还有调用点没带 `request_time_ms`，这些车道会被拒 |
| `lease_fence_watermark` 为 `warning` 或 `critical` | 警告或严重 | 租约表没有回收路径，需要另行处理（ADR-0006 第四节未实施） |
| `revision_fence_watermark` 为 `warning` 或 `critical` | 警告或严重 | 让 Backend 在实体生命周期终点发出 `retire` |

### 5. 启用顺序

1. 全部成员运行机器 v60（见第 6 节）。策略保持关闭，确认第 3 节的字段已经采集。
2. Backend 给每个会写幂等表的调用点带上 `request_time_ms`，并处理 `request_expired`、
   `request_time_in_future`、`request_time_required`。观察 `untimed_appends` 停止增长。
3. 与产品确认 S2C 删除的时限，得到 `witness_retention_ms`。它必须不小于 `mutation` 时限加余量，否则策略被拒。
4. 下发策略。示例：默认时限，见证窗 25 小时，预留 5% 给消息、变更与删除：

   ```erlang
   imboy_journal:set_retention_policy(#{
       enabled => true,
       witness_retention_ms => 25 * 60 * 60 * 1000,
       reserve_entries => 50000,
       reserve_classes => [message, mutation, delete]
   }).
   ```

5. 存量不为空时，`retention_backfill_buckets_left` 每个 tick 减一，归零之前不退役任何条目。
   存量的退役时刻从下发命令的时间起算，所以最迟一个 `legacy` 时限（30 天）加余量之后，下发前的墓碑全部可回收。
6. `untimed => reject` 只在所有车道都带上时间之后才切换。目前收件人通知、S2C 删除、群控制与群动作、
   客服 widget 与坐席车道还没有 `request_time_ms`。
7. 回滚：`imboy_journal:set_retention_policy(#{enabled => false})` 立即恢复旧行为，索引被丢弃。
   **已退役的墓碑不会回来。** 回滚之后，策略期间退役的请求若再被重发，已经无法与从未受理的请求区分，
   所以回滚之前要确认没有超过时限的待重发请求，或者接受这一点。

### 6. 快照、日志与升级

- 旧快照、旧日志：v58 及更早的快照可以直接读入，缺少的新键取缺省值；v58 及更早的日志条目按原有子句重放，
  不产生索引项。
- 机器版本 59 已用于普通租约上限 2040 秒（`d8a3e77`）；本手册的容量回收集成在它之上，从有效机器版本 60 开始生效。
- 回收命令与策略命令只在有效机器版本不低于 60 时生效。在此之前（例如集群里还有成员运行 v58 或 v59），
  `set_retention_policy` 在回复里答 `{error, unsupported_command}`，状态不变。
- 滚动升级（三成员 v58 → v60；若此前已发布 v59 租约版本，则为 v59 → v60）：
  - Ra 3.3.0 默认 `machine_upgrade_strategy = all`。leader 只有在集群里**所有**成员都上报机器版本不低于 60 之后，
    才会追加 `{machine_version, 58, 60}` 或 `{machine_version, 59, 60}` 升级条目并切到 v60 语义（`ra_server.erl` 的
    `get_max_supported_machine_version/1` 取全体成员支持版本的最小值；leader 的 tick 会重新询问版本落后的成员）。
    只要还有成员运行低于 60 的版本，有效版本就停在较低值，命令照原语义应用：逐个把成员重启为 v60，**全部成员运行 v60
    且升级生效之后**再启用保留策略。
  - 确认方式：`ra:member_overview(Server, Timeout)` 的 `effective_machine_version` 为 60
    （`imboy_journal:overview/0` 不输出该字段）；或 `set_retention_policy` 的回复不再是 `unsupported_command`。
  - 如果低于 v60 的成员因故收到了 v60 的升级条目（例如它下线期间集群完成了升级，或把策略改成了 `quorum`），
    Ra 会把它的有效版本置为 60 并停止应用该条目之后的任何条目：状态冻结在升级条目之前，写入只进日志、调用超时，
    直到以 v60 代码重启后从日志追平（`ra_server.erl`："unknown machine version ... cannot apply any further
    entries"）。v60 成员也不会向机器版本低于 60 的节点发 v60 快照（`ra_server_proc.erl` 的 `send_snapshots`），
    所以落后的成员必须先升级。Ra 层的滚动升级行为用 v58 构建打开一份含更新升级条目的存储实测过，见验收报告第 6 节第 5 条。
- 不能二进制降级：v58/v59 读不懂 v60 的快照。回退二进制必须同时恢复到 v60 之前的快照与日志。
- 快照大小：满表时幂等表约 423 MB，退役索引另加约 120 MB。真实集群满表时的快照停顿**尚未测量**。
- 崩溃恢复：一次回收是一条日志条目，要么被应用要么没有，不存在删了一半的状态。

### 7. 已知限制

- 围栏只提供显式 `retire`，空闲退役（ADR-0006 的 R3）未实施。租约表没有回收路径，只加了水位字段。
- 三成员集群上不要调用 `ra:consistent_query`。本仓库的测试里它让 leader 以 `exit:badarg` 终止并重启，
  与保留策略无关。读状态用 `imboy_journal:overview/0`。
- 分区上限 100,000（`max_partitions`）仍然只能调高，见审计第 8 节。

## English

### 1. Two capacity walls

| Wall | Config | Default | At the wall | Recovery |
|---|---|---:|---|---|
| Pending event bodies | `max_events` | 100,000 | new writes answer `{error, {capacity_exceeded, event_count}}` | only when the consumers catch up. There is no automatic reclamation by design |
| Idempotency table | `max_dedup_entries` | 1,000,000 | new writes answer `{error, dedup_capacity_exceeded}`; retries of admitted requests still answer `duplicate` | once the policy is enabled, the leader's tick retires tombstones that are due and whose body was reclaimed |

Signing in, refreshing a token, signing out and kicking a device never write an idempotency entry, so the second
wall does not affect them. The cluster case
`login_and_lease_operations_do_not_depend_on_the_idempotency_table_test_` issues, checks and revokes a lease
while the table is full.

### 2. Capacity planning

1. **Steady-state idempotency entries** are about the event rate times the longest horizon plus the margin.
   With the default 24-hour horizon and 1-hour margin, 1 event per second is about 90,000 entries, and the default
   cap supports about 11 events per second. A faster deployment has to raise `max_dedup_entries` first.
2. **Bodies inside the replay window.** Bodies on C2C, group, delete and notice partitions stay for one hour after
   their checkpoint and count against `max_events` meanwhile. The default 100,000 supports about 27 events per
   second across those lanes.
3. **Outage budget.** While the consumers are stalled, bodies written after the stall cannot be reclaimed and their
   tombstones cannot retire; tombstones whose bodies were reclaimed before the stall keep retiring when they are due.
   The two walls therefore differ:
   - Bodies: the wall is reached after `(max_events − occupied at the start of the outage) / event rate`.
   - Idempotency table (policy enabled): the table stays unchanged for the first "horizon + margin" of the outage and
     grows only afterwards, so that time is added. With the default horizons that is 25 hours, so a 30-minute outage does
     not grow the table at all provided the consumers were caught up when it began; the wall is reached after about
     `(max_dedup_entries − steady-state entries) / event rate + 25 hours`.
   - Idempotency table (policy disabled): nothing retires, the wall is reached after `(cap − occupied) / event rate`,
     and it does not recover by itself.
   
   Measured (180 s horizon plus a 30 s margin, cap 50,000, 50 events a second, 10,500 entries at steady state):
   210 + (50,000 − 10,500) / 50 = 1,000 s, measured 1,001 s; with the policy off at the same rate it is 700 s.
   The numbers are in section 5 of the acceptance report.
4. **Recovery.** Once the consumers return, the backlog of due tombstones drains at the tick's pace: 256 entries a second
   below 85% utilisation, 1,024 from 85%. Measured, 90,000 entries went back to the steady 10,500 in about 379 s with 50
   new events a second (about 206 entries a second net), and nothing was refused meanwhile.
   These measurements used ordinary partitions without a replay window. With the default caps and an empty store, such a
   partition survives a 30-minute outage up to about 55 events a second (`100,000 / 1800`). Lanes with a replay window are
   bound by the 27 events a second of item 2 even at steady state; the extra effect of an outage on them was not measured.

Memory: about 443 bytes per tombstone with its `event_ids` entry, plus about 120 bytes for the retirement index,
about 560 MB for a full table.

### 3. Metrics

Journal does not export metrics. The Backend reads `imboy_journal:overview/0` periodically and exposes:

| Field | Use |
|---|---|
| `idempotency_entries`, `idempotency_utilisation`, `idempotency_watermark` | entries, utilisation, watermark |
| `reclaimable_idempotency`, `reclaimable_count_capped` | due but not yet reclaimed; `true` means the count stopped at 65536 |
| `pending_count` | bodies waiting for consumers, against `max_events` |
| `retention_enabled`, `retention_backfill_buckets_left` | whether the policy is on, progress of the legacy backfill |
| `capacity_counters.idempotency_reclaimed`, `delete_witnesses_reclaimed` | retired so far |
| `capacity_counters.reclaim_skipped_body_live` | due but the body is still there: a lagging consumer, or a body inside its replay window |
| `capacity_counters.reclaim_skipped_witness_referenced` | witnesses still referenced by a delete |
| `capacity_counters.dedup_rejected`, `dedup_rejected_by_class` | capacity rejections, by class |
| `capacity_counters.request_expired`, `request_time_in_future`, `request_time_required` | request-time rejections |
| `capacity_counters.untimed_appends` | events without `request_time_ms` |
| `capacity_counters.clock_regression` | the leader's clock is behind the reclaim floor; reclamation pauses |
| `lease_fence_scopes`, `lease_fence_watermark`, `revision_fence_keys`, `revision_fence_watermark` | counts and watermarks of the other two tables |

### 4. Alerts

| Condition | Level | Action |
|---|---|---|
| `idempotency_watermark` is `notice` | info | estimate the time to the wall: free entries over the net growth rate |
| `warning` | warning | confirm `retention_enabled`; check whether `reclaimable_idempotency` grows |
| `critical` or `full` | critical | see section 5; a growing `reclaim_skipped_body_live` means a lagging consumer |
| `retention_enabled` is `true` and `reclaimable_idempotency` grows for 10 minutes | warning | reclamation cannot keep up, usually because the consumer lags |
| `{capacity_exceeded, event_count}` appears | critical | the consumers are stalled: restore PostgreSQL and the projectors |
| `clock_regression` grows | warning | the leader's clock is behind; reclamation pauses until it passes the floor minus the tolerance |
| a spike of `request_expired` | warning | client or Backend timestamps are wrong |
| switching to `untimed => reject` before `untimed_appends` has stopped | reminder | call sites without `request_time_ms` remain, and those lanes will be refused |
| `lease_fence_watermark` is `warning` or `critical` | warning or critical | the lease table has no reclamation path and needs separate work (ADR-0006 section 4 is not implemented) |
| `revision_fence_watermark` is `warning` or `critical` | warning or critical | have the Backend send `retire` at the end of an entity's life |

### 5. Enabling sequence

1. Every member runs machine v60 (see section 6). Keep the policy off and confirm the fields of section 3 are collected.
2. The Backend stamps `request_time_ms` at every call site that writes an idempotency entry and handles
   `request_expired`, `request_time_in_future` and `request_time_required`. Watch `untimed_appends` stop growing.
3. Agree the S2C delete time limit with the product owner to get `witness_retention_ms`. It must be at least the
   `mutation` horizon plus the margin, or the policy is refused.
4. Set the policy. Example: default horizons, a 25-hour witness window, 5% reserved for messages, mutations and deletes:

   ```erlang
   imboy_journal:set_retention_policy(#{
       enabled => true,
       witness_retention_ms => 25 * 60 * 60 * 1000,
       reserve_entries => 50000,
       reserve_classes => [message, mutation, delete]
   }).
   ```

5. With legacy entries present, `retention_backfill_buckets_left` drops by one per tick and nothing retires before it
   reaches zero. Legacy entries are scheduled from the time of this command, so at the latest one `legacy` horizon
   (30 days) plus the margin later everything that predates the command is reclaimable.
6. Switch to `untimed => reject` only once every lane carries a time. Recipient notices, S2C deletes, group control
   and actions, and the customer-service widget and seat lanes do not carry `request_time_ms` yet.
7. Rollback: `imboy_journal:set_retention_policy(#{enabled => false})` restores the old behaviour at once and drops
   the index. **Retired tombstones do not come back.** After the rollback a retry of a request that was retired
   while the policy was on can no longer be told apart from a request that was never admitted, so confirm that no
   request older than the horizon is still waiting to be retried, or accept that.

### 6. Snapshots, logs and upgrades

- Old snapshots and logs: a v58 or earlier snapshot is read directly and the missing keys take their defaults;
  v58 or earlier log entries replay through their original clauses and create no index entry.
- Machine version 59 is used by the ordinary lease ceiling of 2040 s (`d8a3e77`); this guide's retention work sits
  on top of it and takes effect from effective machine version 60.
- The reclaim and policy commands take effect only when the effective machine version is at least 60. Before that
  (for example while a member still runs v58 or v59), `set_retention_policy` answers `{error, unsupported_command}`
  in its reply and changes nothing.
- Rolling upgrade (three members, v58 → v60; or v59 → v60 when the v59 lease release is already deployed):
  - Ra 3.3.0 defaults to `machine_upgrade_strategy = all`. The leader appends the `{machine_version, 58, 60}` or
    `{machine_version, 59, 60}` upgrade entry and switches to v60 semantics only once **every** member in the cluster
    reports machine version 60 or higher (`ra_server.erl`, `get_max_supported_machine_version/1`, takes the minimum
    supported version over all members; the leader's tick asks again about peers whose version is behind). While any
    member runs a version below 60 the effective version stays at that lower value and commands keep applying with its
    semantics: restart the members one by one, and enable the retention policy only after every member runs v60 and
    the upgrade has taken effect.
  - How to confirm: `effective_machine_version` in `ra:member_overview(Server, Timeout)` is 60
    (`imboy_journal:overview/0` does not expose the field); or the reply to `set_retention_policy` is no longer
    `unsupported_command`.
  - If a member below v60 does see the v60 upgrade entry (for example the cluster upgraded while it was down, or the
    strategy was changed to `quorum`), Ra sets its effective version to 60 and stops applying any entry after it:
    the state freezes before the upgrade entry, writes only reach the log and callers time out, until the member is
    restarted with v60 code and catches up from the log (`ra_server.erl`, "unknown machine version ... cannot apply
    any further entries"). A v60 member also does not send a v60 snapshot to a node whose machine version is below
    60 (`ra_server_proc.erl`, `send_snapshots`), so a lagging member has to be upgraded first. The Ra-level rolling
    upgrade behaviour was measured with a v58 build opening a store holding a newer upgrade entry; see item 5 of
    section 6 of the acceptance report.
- No binary downgrade: v58/v59 cannot read a v60 snapshot. Reverting the binary requires restoring a pre-v60 snapshot
  and log as well.
- Snapshot size: about 423 MB for a full idempotency table plus about 120 MB for the retirement index. The snapshot
  pause on a real cluster with a full table **has not been measured**.
- Crash recovery: one reclamation is one log entry, applied or not applied; there is no half-deleted state.

### 7. Known limits

- Fences only have the explicit `retire`; idle retirement (R3 of ADR-0006) is not implemented. The lease table has no
  reclamation path and only gained watermark fields.
- Do not call `ra:consistent_query` on a three-member cluster. In this repository's tests it made the leader
  terminate with `exit:badarg` and restart, whether or not the retention policy was set. Read state through
  `imboy_journal:overview/0`.
- The partition cap of 100,000 (`max_partitions`) can still only be raised; see section 8 of the capacity audit.
