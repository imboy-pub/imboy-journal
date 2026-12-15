# ADR-0006 验收报告 / ADR-0006 acceptance report

- **日期 / Date：** 2026-12-15
- **分支 / Branch：** `feat/idempotency-capacity-reclaim-v60`（本地提交，未推送 / local commits, not pushed），
  基于租约上限 v59 的 `d8a3e77`（设计基线 `main` `44816b9`）；提交清单见 `git log`
- **范围 / Scope：** 机器 v60 的幂等墓碑、删除见证与围栏退役，对照 [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md)
  第八节的验收清单与文末的实施记录 / the acceptance list in section 8 of ADR-0006 and the implementation record at its end
- **设计 / Design：** [ADR-0006](../architecture/ADR-0006-idempotency-capacity-safe-reclaim.md)；
  根因审计 / root-cause audit：[CAPACITY-GOVERNANCE-AUDIT](../engineering/CAPACITY-GOVERNANCE-AUDIT.md)；
  运维 / operations：[IDEMPOTENCY-RETENTION-OPERATIONS](../engineering/IDEMPOTENCY-RETENTION-OPERATIONS.md)

## 中文

### 1. 结论

1. **本机测试通过。** `rebar3 eunit` 183 例 0 失败，`rebar3 xref` 无告警。其中 ADR-0006 新增 38 例：
   免集群 28 例（`test/imboy_journal_retention_tests.erl`），真实 Ra 10 例
   （`test/imboy_journal_retention_cluster_tests.erl`，9 例单成员、1 例三成员）。
   另做了一次性滚动升级实测（用单独的 v58 构建打开含升级条目的存储，第 6 节第 5 条），不在 CI 套件里。
2. **30 分钟消费方停摆浸泡没有丢失、没有重复执行、没有旧请求复活。** 这是 Journal 级的结论：PostgreSQL
   投影器用替身，不是 Backend 加 PostgreSQL 的端到端测试。
3. **ADR 第八节 14 行中，11 行有直接证据，3 行只有部分证据**（第 4 节逐行列出：第 9 行新 leader 时钟落后只在机器级，
   第 13 行停库缺 Backend 端到端，第 14 行租约表预留属第四节未实施）。不是发现了缺陷。
4. **没有执行**：CI（分支未推送）、Backend 的四项接入、ADR 第四节（租约）、围栏空闲退役（R3）。
   保留策略默认关闭，合入后行为与 v58 一致。
5. 本报告不能替代 Backend 与 PostgreSQL 的端到端验收，也不能替代生产启用前的确认（第 8 节）。

### 2. 环境

| 项 | 值 |
|---|---|
| 操作系统 | macOS 27.2.1（26B131），arm64 |
| 文件系统 | APFS（数据目录在 `/tmp` 下） |
| Erlang/OTP | 29，ERTS 17.1.2（Homebrew） |
| Ra | 3.3.0（`rebar.config` 锁定） |
| rebar3 | 3.28.0 |
| CI | **未运行。** CI 用 ubuntu-24.04、OTP 28 与 29；本机只有 OTP 29 |

三次全程浸泡运行期间，`os_mon` 报了 `disk_almost_full`（数据卷已用约 83%，剩余约 75 GiB）。没有观察到影响：
追加没有超时，没有抛错。

### 3. 命令与结果

在本报告对应的提交树上执行（`src/` 自 `a4c8ff5` 起没有改动；测试与夹具见提交清单）：

| 命令 | 结果 |
|---|---|
| `rebar3 compile` | 通过 |
| `rebar3 eunit` | **183 tests, 0 failures**（55.1 秒） |
| `rebar3 xref` | 无输出，无告警 |
| `rebar3 eunit --module=imboy_journal_retention_tests` | 28 tests, 0 failures |
| `rebar3 eunit --module=imboy_journal_retention_cluster_tests` | 10 tests, 0 failures（约 30 秒） |

新增用例里的关键断言做过一次反向检查：把 `refused_request_commits_once_when_capacity_returns_test` 中"时限内重试
得到 `committed`"的期望改成 `duplicate`，用例在该行失败。断言是活的。

### 4. 逐行证据

状态含义：**直接** = 在 ADR 第八节规定的层级上执行并通过；**部分** = 规定层级的一部分通过，缺口写在"说明"里。
下表"用例"一列省略模块名：`retention_tests` 指 `imboy_journal_retention_tests`，
`cluster_tests` 指 `imboy_journal_retention_cluster_tests`。

| # | 要求（任务书第四阶段 / ADR 第八节） | 用例 | 状态 | 证据与说明 |
|---|---|---|---|---|
| 1 | 容量 70 / 85 / 95 / 100% | `retention_tests`：`watermarks_and_batch_sizes`、`reserved_headroom_stays_open_for_chat_only`、`critical_watermark_reclaims_inline_before_the_capacity_gate`；`cluster_tests`：`reserved_headroom_is_spent_only_by_its_classes` | 直接 | 20 条上限：13 条 `ok`，14 条（70%）`notice`，17 条（85%）`warning`，19 条（95%）`critical`，20 条 `full`；批量在 85% 以下 256、以上 1024。95% 时追加命令先回收 19 条到期条目再提交，没有驱逐任何未到期条目。100% 时新请求 `dedup_capacity_exceeded`，已受理请求仍答 `duplicate`。预留 2 条给 `message` 时，第 8 条之后通知类被拒、消息类第 9、10 条提交。真实 Ra 上预留 4 条给 `notice`，同样只允许该类别使用 |
| 2 | 自动与批量回收 | `retention_tests`：`enabling_backfills_legacy_tombstones_and_recovers_capacity`、`one_command_examines_at_most_limit_entries`、`fresh_tombstone_waits_for_checkpoint_and_horizon`、`backfill_pass_is_sized_from_the_table`、`recheck_interval_is_a_policy_item`、`leader_clock_regression_deletes_nothing`；`cluster_tests`：`tick_reclaims_expired_tombstones_and_recovers_capacity` | 直接 | 索引在受理时写入。`tick/2` 只提案，满表时提案 1024 的批量；`Limit` 为 1 时一条命令只退役 1 条；水位 `idem_reclaim_floor` 只在退役之后前移，时钟落后于水位时一条也不删。真实 Ra 上 leader 的 tick 自动把 6 条全部退役，`idempotency_reclaimed` 为 6 |
| 3 | 历史请求重发 | `retention_tests`：`historical_request_is_never_executed_twice`、`refused_request_commits_once_when_capacity_returns`；`cluster_tests`：`tick_reclaims…`；第 5 节浸泡 | 直接 | 时限内重发得到原序号的 `duplicate`；退役后重发 `request_expired`，分区序号不变，leader 时钟倒退时也一样。被墙拒绝的请求没有留下墓碑：时限内重试恰好提交一次，再重试是 `duplicate`，超过时限后是 `request_expired`。浸泡里 5 次运行共 34,355 次已受理请求的重试，全部是 `duplicate` 或 `request_expired`，重新执行 0 次。**残余风险**：不带 `request_time_ms` 的请求在墓碑退役后重发会再次提交（`historical_request…` 最后三行断言了这一点），所以 Backend 必须给所有写幂等表的调用点带上时间 |
| 4 | 过期请求重发 | `retention_tests`：`expired_and_future_requests_are_refused`、`untimed_reject_policy_spares_device_receipts` | 直接 | 超过时限 1 毫秒 `request_expired`，恰好等于时限可受理；超过 `margin − future_skew` 1 毫秒 `request_time_in_future`；同一标识换了内容 `idempotency_conflict`，不是新事件 |
| 5 | ACK、Action 重复执行 | `cluster_tests`：`c2c_and_delete_lanes_are_tracked_through_the_public_api`；`retention_tests`：`joint_reclamation…`、`ambiguous_wire_alias_outlives_its_events` | 直接 | 策略开启、真实 Ra：同一设备回执重发两次，先 `committed` 后 `duplicate`，序号相同；同一群动作（编辑）重发两次同样；S2C 删除重发两次同样。索引里每个墓碑、每个见证恰好一项，重试不新增；`group_action_targets` 只有源消息那一项 |
| 6 | C2C、C2G 消息回收 | `retention_tests`：`c2c_message_witness_and_delete_retire_in_order`、`c2g_message_witness_and_delete_retire_in_order`、`joint_reclamation_removes_related_indexes_in_the_same_command`、`ambiguous_wire_alias_outlives_its_events`、`tombstone_shapes_keep_their_own_admission_time`；`cluster_tests`：`c2c_and_delete_lanes…` | 直接 | 走公开的机器命令（`append_if_owner_and_lease` 的规范 C2C 信封、群 `append_group`）写两条消息并 checkpoint，时限内重试得到 `duplicate`。到期后回收命令退役消息墓碑，同时删除事件体、`event_ids`、`c2c_wire_ack_targets`、`group_action_targets` 与 `idem_links`；仍被删除事件引用（或正文还在重放窗）时见证不退役，引用释放且窗口到期后由同车道回收命令退役。两条消息共用一个线路别名时，别名比事件活得久。见第 6 节第 4 条：这些车道在真实时间下观察不到退役 |
| 7 | S2C 删除见证关联 | `retention_tests`：`witness_waits_for_its_source_body_and_for_live_delete_events`、`c2c_message_witness_and_delete_retire_in_order`、`c2g_message_witness_and_delete_retire_in_order`；`cluster_tests`：`c2c_and_delete_lanes…` | 直接 | 源正文未回收时不退役（`reclaim_skipped_body_live`）；仍有存活删除事件引用时不退役（`reclaim_skipped_witness_referenced`）；引用释放且窗口到期后退役。真实机器上见证与引用由公开接口产生。两条完整生命周期用例里，见证退役后对该源消息的删除命令真实执行并答 `delete_source_witness_unavailable`（单聊与群聊各一次），随后在库的删除事件墓碑也退役 |
| 8 | 滞后的消费方 checkpoint | `retention_tests`：`lagging_consumer_keeps_tombstone_until_it_catches_up`、`fresh_tombstone_waits_for_checkpoint_and_horizon`；`cluster_tests`：`lagging_consumer_keeps_its_tombstone_until_it_catches_up`；第 5 节浸泡 | 直接 | 真实 Ra：时限已过而正文仍可重放，墓碑不退役，重发仍答 `duplicate`；消费方追平后退役，重发 `request_expired`，`read_partition_page` 答 `{sequence_reclaimed, 1}`。浸泡里消费方停摆 1,800 秒 |
| 9 | Leader 切换 | `cluster_tests`：`leader_transfer_and_leader_crash_keep_retention_state`；`retention_tests`：`leader_clock_regression_deletes_nothing` | **部分** | 三成员真实 Ra：主动转让 leadership 之后 `overview` 与转让前相同，已退役的请求仍 `request_expired`，已受理的仍 `duplicate`，新 leader 的 tick 继续回收；再停掉 leader 节点，选出新 leader，计数不变，回收继续。**缺口**：新 leader 时钟落后只在机器级用显式时间验证，没有在真实集群上拨动时钟 |
| 10 | 快照恢复 | `cluster_tests`：`snapshot_restart_preserves_retention_state`、`previous_release_store_reopens`；`retention_tests`：`old_log_entries_and_old_snapshots_add_no_new_state`、`disabling_the_policy_restores_v58_behaviour` | 直接 | 快照并压缩之后日志只剩快照；重启后幂等表、水位、策略、`idempotency_reclaimed` 与重启前逐项相等，已退役的仍 `request_expired`，在库的 `duplicate`，回收继续。v58 日志条目由 v60 重放得到与 v58 逐项相同的状态，不产生新键。`test/fixtures/v58/` 的两份存储由 v58 构建写出（生成脚本 `test/upgrade/previous_store.escript`）：只有日志的一份和“快照 + 日志”的一份，v60 重开时追加升级条目（`machine_versions` 分别为 `[{15,60},{1,58},{0,0}]` 与 `[{21,60},{15,58}]`），旧请求全部 `duplicate`，序号接续，启用策略后补建并退役全部存量墓碑（日志夹具 12 条，快照夹具 17 条）。v58 成员遇到 v60 升级条目的行为另用 v58 构建实测（第 6 节第 5 条） |
| 11 | 强制结束 VM 后恢复 | `cluster_tests`：`vm_halt_after_reclaims_recovers_consistently`、`sigkill_after_reclaims_recovers_consistently` | 直接 | 三次回收之后、一条墓碑在库时，两次运行分别以节点内 `erlang:halt(77)` 和另一进程发 `kill -9`（SIGKILL）结束节点，同一数据目录重新打开：索引、水位、计数、策略与停机前一致，没有墓碑复活，没有重复删除，回收继续。两次都不执行监督树的终止回调 |
| 12 | 围栏退役与旧版本重放 | `retention_tests`：`only_a_resolved_revision_fence_retires`、`retired_fence_refuses_the_command_with_the_old_revision`、`revision_fence_watermarks` | 直接 | `pending` 的键退役答 `{error, revision_fence_pending}`，键保留；`resolved` 之后可退役，读答 `missing`；旧三元组不再匹配（判定函数 `imboy_journal_fenced_append:matches/3` 返回 `false`）；重复退役答 `ok`；退役后新 revision 可用。命令级重放：围栏退役后带旧三元组的 `append_fenced_event` 答 `{error, revision_precondition_failed}`，状态与分区序号逐项不变；prepare/resolve 新 revision 后同一命令提交。水位 80% `warning`、95% `critical`、满表 `full`，满表时新键被拒且不驱逐。**说明**：围栏退役仍是显式命令，由 Backend 在实体生命周期终点发出（R3 未实施）；对已退役的键 `prepare` 接受任意正 revision，这一点不变 |
| 13 | PostgreSQL 停机 30 分钟 | 第 5 节浸泡 | **部分** | Journal 级：开启回收后，30 分钟停摆期间持续受理（S1）或撞墙后自动恢复（S2），恢复后追平，无丢失、无重复。**缺口**：Backend 接入与真实 PostgreSQL 的端到端没有做 |
| 14 | 容量压力下的登录与认证 | `cluster_tests`：`login_and_lease_operations_do_not_depend_on_the_idempotency_table` | **部分** | 幂等表满表（`full`）时签发租约版本、校验租约、把设备租约置为 `revoked` 后校验答 `lease_fence_mismatch`、新建会话作用域，全部正常，幂等表保持 10 条。**缺口**：ADR 第八节这一行描述的是租约表自身的预留（第四节），未实施；租约表仍然没有回收路径 |

ADR 第八节另要求"把 `test/imboy_journal_capacity_audit_tests.erl` 与审计第 11 节列出的既有用例逐条改写成对新合同的断言"。
**这一条没有照做**：既有用例一条没有删除，也没有改写，全部原样通过——保留策略默认关闭时行为与 v58 一致，
所以它们断言的现状仍然成立；对新合同的断言写在上面的新套件里。审计第 11 节有一张逐用例的对应表，
把每条既有用例与合同上的对应新用例列在一起。

### 5. 30 分钟停摆浸泡

**方法。** `test/soak/retention_soak.escript` 启动单成员 Journal，10 个生产者进程每秒共追加 50 条带
`request_time_ms` 的消息到 4 个普通分区；一个消费方进程扮演 PostgreSQL 投影器，每页 1,000 条，读完即 checkpoint；
每秒另有 5 次随机重发已受理的请求（原事件原样重发，保留最初的 `request_time_ms`）。三个阶段：正常、消费方停摆、
消费方恢复。消费方按分区校验序号连续，记录缺口与重复。`max_events` 设为 400,000，第一道墙不参与。

全程三次（03:40–04:22，各 2,520 秒）用的是提交 `533c090` 的脚本；之后修了脚本的两个记录问题（`341c614`，
见第 6 节第 1 条），修复后的脚本跑了两次短冒烟。五次运行的 `src/` 相同。

```text
rebar3 compile && escript test/soak/retention_soak.escript _build/default/lib <数据目录> <报告文件> \
    <max_dedup_entries> 50 300 1800 420 1 [off]          # S1 110000，S2 50000，S3 50000 off
escript test/soak/retention_soak.escript <lib 目录> <数据目录> <报告文件> 2000 50 30 60 60 10 [off]   # S4，S5 off
```

策略：十个类别时限都是 180 秒，余量 30 秒，见证窗 210 秒，重查间隔 60 秒（冒烟按时间比例 10 缩小为 18 / 3 / 21 秒）。
稳态条数 = 50 × (180 + 30) = 10,500。

| | S1 开回收 | S2 开回收 | S3 对照，关回收 | S4 开回收（冒烟） | S5 对照（冒烟） |
|---|---:|---:|---:|---:|---:|
| 时长：正常 / 停摆 / 恢复（秒） | 300 / 1800 / 420 | 同左 | 同左 | 30 / 60 / 60 | 同左 |
| `max_dedup_entries` | 110,000 | 50,000 | 50,000 | 2,000 | 2,000 |
| 提交 | 126,000 | 85,900 | 50,000 | 6,450 | 2,000 |
| 被墙拒绝 | 0 | 40,100 | 76,000 | 1,050 | 5,500 |
| 首次 / 末次拒绝（秒） | — | 1301 / 2101 | 1001 / 2519 | 71 / 91 | 41 / 149 |
| 峰值条数 | 90,000 | 50,000 | 50,000 | 2,000 | 2,000 |
| 消费方恢复后重新受理 | 从未中断 | 第 2103 秒，约 2 秒后 | **没有恢复** | 第 91 秒 | **没有恢复** |
| 回到稳态条数 | 第 2479 秒 | 第 2255 秒 | **没有** | 第 94 秒 | **没有** |
| 已受理请求的重试：`duplicate` / `request_expired` | 8,651 / 3,938 | 7,231 / 3,748 | 9,662 / 0 | 349 / 325 | 451 / 0 |
| 其中重新执行 / 其他回答 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| 被拒请求重试抽样 | 无被拒请求 | 223 过期、76 再拒、0 提交、0 异常 | 278 再拒、0 异常 | **207 提交**、53 过期、0 再拒、0 异常 | 278 再拒、0 异常 |
| 消费方看到的缺口 / 重复 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| 交付（4 个分区的头序号之和 = 消费数之和） | 126,000 | 85,900 | 50,000 | 6,657 | 2,000 |
| 退役总数 + 期末在库 = 提交 | 115,500 + 10,500 = 126,000 | 75,450 + 10,450 = 85,900 | — | 5,657 + 1,000 = 6,657 | — |
| 追加时延峰值 p99 / 最大（毫秒） | 50.7 / 54.0 | 33.3 / 38.9 | 29.6 / 30.0 | 11.8 / 11.8 | 13.5 / 13.5 |

**读法。**

1. **没有丢失、没有重复。** 五次运行里，每个分区的头序号都等于消费数，没有缺口也没有重复；提交数等于交付数
   （S4 多出的 207 条是抽样重试提交的，已计入）。
2. **没有旧请求复活。** 34,355 次已受理请求的重试全部得到 `duplicate` 或 `request_expired`。
3. **对照成立。** 关闭回收的两次运行撞墙之后一直到运行结束都在拒绝，S3 有 60% 的请求被拒，恢复不了；
   开启回收的 S2 撞墙后，消费方恢复约 2 秒内重新受理，约 154 秒后回到稳态。
4. **S2 的抽样只在追平的那一秒做一次。** 当时表还是满的，所以时限内的被拒请求得到的是再次拒绝；
   "时限内重试、容量回来后恰好提交一次"由新增单元用例和时限更短的 S4（207 次）覆盖。
5. **撞墙时刻符合一个简单模型**，四次撞墙的运行误差都不超过 1 秒（S1 没有撞墙）。设停摆开始时在库 E₀ 条、
   速率 r 条/秒：关闭回收时 `(上限 − E₀) / r` 后撞墙；开启回收时停摆前受理的条目在停摆后的第一个"时限 + 余量"里继续退役，
   表保持不变，之后才增长，所以要再加上"时限 + 余量"。S2：210 + (50,000 − 10,500) / 50 = 1,000 秒，
   实测 1,001 秒（从 t=300 起算）。按默认时限（时限加余量 25 小时，`legacy` 类更长），只要消费方在停摆开始时
   已经追平，不到 25 小时的停摆不会让幂等表增长。
6. **恢复后的排空速度由 tick 决定。** 低于 85% 每个 tick 256 条，所以 S1 从 90,000 条回到稳态用了约 379 秒
   （净速率约 206 条/秒），S2 在 85% 以上每个 tick 1,024 条、之后 256 条，共约 154 秒。期间没有再拒绝。

**适用范围。** 单成员、通用分区、单一消费方、只有 `message` 一个类别。没有覆盖多成员、混合车道
（单聊、群聊、删除、通知分区有 1 小时重放窗）和 85% 以上的长时间运行（S2 只在满表的 800 秒里经过压力档）。

### 6. 测试过程中发现的问题

1. **浸泡脚本的两个记录问题（已修，`341c614`）。** `recovered` 字段永远写不进去：它在同一秒内先覆盖再比较
   已受理计数。三次全程运行的这一列是从逐秒日志读出来的。另外，被拒请求抽样的注释写的是"都应被判过期"，
   对停摆末尾被拒的请求不成立，注释已改成三种合法回答。`FINAL run` 里的 `ok` 与 `rejected` 比最终计数少最后
   一秒（生产者是异步的），以 `FINAL outcomes` 与 `FINAL errors` 为准。
2. **既有问题：三成员集群上调用 `ra:consistent_query` 会让 leader 以 `exit:badarg` 终止并重启**，客户端收到
   `{error, badarg}`。不设保留策略同样复现，与本 ADR 无关。仓库里既有一致性读都在单成员上。三成员用例改走
   `imboy_journal:overview/0`。
3. **既有问题：第一道墙。** 单聊、群聊、删除、通知分区的事件体在 checkpoint 之后还保留 1 小时，期间计入
   `max_events`（默认 100,000），相当于这些车道合计约 27 条/秒的持续速率上限。消费方停摆期间这道墙不会回收，
   也不在本 ADR 的范围内。
4. **既有重放窗限制了真实用例的观察范围。** 因为同一个 1 小时窗口，这些车道的墓碑与见证最早在 checkpoint
   后 1 小时退役，秒级的真实用例观察不到，只能靠显式时间的机器级用例证明。
5. **滚动升级行为用 v58 构建实测。** Ra 3.3.0 默认 `machine_upgrade_strategy = all`，leader 只在全体成员都上报
   机器版本不低于 60 之后才追加 `{machine_version, 58, 60}`（或 `{machine_version, 59, 60}`）升级条目（`ra_server.erl`）；
   只要还有低于 v60 的成员在集群里，有效版本就停在较低值，`set_retention_policy` 等 v60 命令答
   `{error, unsupported_command}`。另用单独的 v58 构建（`main` 的 `44816b9`）打开一份含更新升级条目的存储
   （当时容量分支的 v59 存储，Ra 的版本升级路径与 v60 相同）：`effective_machine_version` 变为 59，`last_applied`
   停在快照索引 14，日志已到 22；冻结期间一次写入只进日志、调用超时；换回该版本重启后该写入被应用，重试得到
   `duplicate`。原始记录在证据目录的 `rolling-upgrade-probe.txt`。这条不在 CI 套件里，因为套件只含 v60 代码。

### 7. 没有覆盖的范围

- CI（ubuntu-24.04，OTP 28 与 29）：分支没有推送，没有运行。
- Backend 的四项接入及其测试：读取并暴露新的 `overview` 字段、给每个写幂等表的调用点带上 `request_time_ms`、
  处理 `request_expired` 等新错误、在实体生命周期终点发 `retire`。
- Backend 加 PostgreSQL 的 30 分钟端到端。
- ADR 第四节（租约表的回收与认证容量预留）与 R3（围栏空闲退役）。
- 真实集群上新 leader 的时钟落后（只做了机器级）。
- 真实集群满表（100 万条）时的快照停顿；索引按每条约 120 字节估算。
- 单聊、群聊、删除、通知车道在真实时间下的退役；多成员浸泡；混合车道浸泡。
- `untimed => reject` 只有单元用例。

### 8. 生产启用前必须满足的条件

保留策略默认关闭。开启之前：

1. Backend 给**每一个**写幂等表的调用点带上 `request_time_ms`，并处理 `request_expired`、`request_time_in_future`、
   `request_time_required`。否则被退役的不带时间的请求，晚到的重试会再次提交（第 4 节第 3 行）。
2. 与产品确认 S2C 删除的时限，得到 `witness_retention_ms`；它必须不小于 `mutation` 时限加余量。
3. P-4 已由属主确认（2026-12-15）：未来容差保持 `margin_ms − future_skew_ms`（默认 55 分钟；设计原文是 5 分钟）。
4. 确认 D-2：创建后超过时限仍未被受理的消息会被拒绝，客户端需要处理 `request_expired`。
5. 全部成员升级到机器 v60、确认 `effective_machine_version` 为 60 之后再下发策略；v58 读不懂 v60 的快照，
   不能只回退二进制。

操作顺序、指标与告警见运维手册。

## English

### 1. Verdict

1. **The local test run passes.** `rebar3 eunit` ran 183 tests with 0 failures; `rebar3 xref` reports nothing.
   38 of them are new for ADR-0006: 28 without a cluster (`test/imboy_journal_retention_tests.erl`) and 10 on real Ra
   (`test/imboy_journal_retention_cluster_tests.erl`: 9 single-member, 1 three-member). A one-off rolling-upgrade
   probe (a separate v58 build opening a store with the upgrade entry, section 6 item 5) is not part of the CI suite.
2. **The 30-minute consumer-outage soaks lost nothing, executed nothing twice and revived no old request.** This is a
   Journal-level result: the PostgreSQL projector is a stand-in, not the Backend with PostgreSQL.
3. **Of the 14 rows in section 8 of ADR-0006, 11 have direct evidence and 3 have partial evidence** (row by row in
   section 4: row 9 has the new leader's clock behind only at machine level, row 13 lacks the Backend end to end,
   and row 14's lease-table reservation belongs to section 4 and is not implemented). No defect was found.
4. **Not executed:** CI (the branch is not pushed), the four Backend items, section 4 of ADR-0006 (lease fences) and
   idle retirement of revision fences (R3). The retention policy is disabled by default, so merging changes no behaviour
   compared with v58.
5. This report does not replace an end-to-end acceptance with the Backend and PostgreSQL, nor the confirmations listed
   in section 8 before the policy is enabled in production.

### 2. Environment

| Item | Value |
|---|---|
| Operating system | macOS 27.2.1 (26B131), arm64 |
| File system | APFS (data directories under `/tmp`) |
| Erlang/OTP | 29, ERTS 17.1.2 (Homebrew) |
| Ra | 3.3.0 (locked in `rebar.config`) |
| rebar3 | 3.28.0 |
| CI | **not run.** CI uses ubuntu-24.04 with OTP 28 and 29; only OTP 29 is installed here |

During the three full soaks `os_mon` raised `disk_almost_full` (the data volume is about 83% used, about 75 GiB free).
No effect was observed: no append timed out and none threw.

### 3. Commands and results

Run on the tree of the commits this report belongs to (`src/` is unchanged since `a4c8ff5`; tests and fixtures are in
`git log`):

| Command | Result |
|---|---|
| `rebar3 compile` | passes |
| `rebar3 eunit` | **183 tests, 0 failures** (55.1 s) |
| `rebar3 xref` | no output, no warning |
| `rebar3 eunit --module=imboy_journal_retention_tests` | 28 tests, 0 failures |
| `rebar3 eunit --module=imboy_journal_retention_cluster_tests` | 10 tests, 0 failures (about 30 s) |

One key assertion of the new cases was checked in reverse: with the expectation "the retry inside the horizon is
`committed`" in `refused_request_commits_once_when_capacity_returns_test` changed to `duplicate`, the case fails at
that line. The assertion is live.

### 4. Evidence, row by row

**Direct** means executed and passing at the level section 8 of ADR-0006 specifies. **Partial** means part of that level
passes and the gap is stated. In the "Cases" column `retention_tests` is `imboy_journal_retention_tests` and
`cluster_tests` is `imboy_journal_retention_cluster_tests`.

| # | Requirement (task phase 4 / ADR-0006 section 8) | Cases | Status | Evidence and notes |
|---|---|---|---|---|
| 1 | Capacity at 70 / 85 / 95 / 100% | `retention_tests`: `watermarks_and_batch_sizes`, `reserved_headroom_stays_open_for_chat_only`, `critical_watermark_reclaims_inline_before_the_capacity_gate`; `cluster_tests`: `reserved_headroom_is_spent_only_by_its_classes` | Direct | Cap of 20: 13 entries `ok`, 14 (70%) `notice`, 17 (85%) `warning`, 19 (95%) `critical`, 20 `full`; batch 256 below 85% and 1024 from 85%. At 95% the append first retires 19 due entries and then commits; no unexpired entry is evicted. At 100% a new request gets `dedup_capacity_exceeded` and an admitted request still gets `duplicate`. With 2 entries reserved for `message`, notice-class requests are refused from the 8th entry while message requests 9 and 10 commit. On real Ra 4 entries reserved for `notice` are likewise spent by that class only |
| 2 | Automatic and batched reclamation | `retention_tests`: `enabling_backfills_legacy_tombstones_and_recovers_capacity`, `one_command_examines_at_most_limit_entries`, `fresh_tombstone_waits_for_checkpoint_and_horizon`, `backfill_pass_is_sized_from_the_table`, `recheck_interval_is_a_policy_item`, `leader_clock_regression_deletes_nothing`; `cluster_tests`: `tick_reclaims_expired_tombstones_and_recovers_capacity` | Direct | The index is written at admission. `tick/2` only proposes, the pressure batch of 1024 when the table is full; with `Limit` 1 one command retires 1 entry; the floor `idem_reclaim_floor` moves only after a retirement, and a clock behind it deletes nothing. On real Ra the leader's tick retires all 6 entries without any caller asking, `idempotency_reclaimed` is 6 |
| 3 | Historical request resubmitted | `retention_tests`: `historical_request_is_never_executed_twice`, `refused_request_commits_once_when_capacity_returns`; `cluster_tests`: `tick_reclaims…`; the soaks in section 5 | Direct | Inside the horizon a retry gets `duplicate` with the original sequence; after retirement `request_expired` with the partition sequence unchanged, also on a leader whose clock stepped back. A request the wall refused leaves no tombstone: its retry inside the horizon commits exactly once, the next retry is `duplicate`, after the horizon `request_expired`. Across the five soaks 34,355 retries of admitted requests were all answered `duplicate` or `request_expired`; 0 were executed again. **Residual risk:** an event without `request_time_ms` commits again when retried after its tombstone retired (the last lines of `historical_request…` assert it), so the Backend has to stamp every call site that writes the table |
| 4 | Expired request resubmitted | `retention_tests`: `expired_and_future_requests_are_refused`, `untimed_reject_policy_spares_device_receipts` | Direct | 1 ms past the horizon `request_expired`, exactly at the horizon admitted; 1 ms past `margin − future_skew` `request_time_in_future`; the same identity with other content `idempotency_conflict`, not a new event |
| 5 | ACK and Action executed twice | `cluster_tests`: `c2c_and_delete_lanes_are_tracked_through_the_public_api`; `retention_tests`: `joint_reclamation…`, `ambiguous_wire_alias_outlives_its_events` | Direct | Policy on, real Ra: the same device receipt sent twice answers `committed` then `duplicate` with the same sequence; the same group action (an edit) likewise; the same S2C delete likewise. Exactly one index entry per tombstone and per witness, retries add none; `group_action_targets` holds the one entry of the source message |
| 6 | C2C and C2G message reclamation | `retention_tests`: `c2c_message_witness_and_delete_retire_in_order`, `c2g_message_witness_and_delete_retire_in_order`, `joint_reclamation_removes_related_indexes_in_the_same_command`, `ambiguous_wire_alias_outlives_its_events`, `tombstone_shapes_keep_their_own_admission_time`; `cluster_tests`: `c2c_and_delete_lanes…` | Direct | Two messages are written through the public machine commands (the canonical C2C envelope of `append_if_owner_and_lease`, the group `append_group`) and checkpointed; retries inside the horizon answer `duplicate`. Once due, a reclaim command retires the message tombstones and with them the event bodies, `event_ids`, `c2c_wire_ack_targets`, `group_action_targets` and `idem_links`; a witness still referenced by a delete event (or whose body is inside the replay window) is not retired, and once the reference is released and the window passes the same lane's reclaim command retires it. A wire alias shared by two messages outlives its events. See item 4 of section 6: retirement of these lanes cannot be observed in real time |
| 7 | S2C delete witness association | `retention_tests`: `witness_waits_for_its_source_body_and_for_live_delete_events`, `c2c_message_witness_and_delete_retire_in_order`, `c2g_message_witness_and_delete_retire_in_order`; `cluster_tests`: `c2c_and_delete_lanes…` | Direct | Not retired while the source body is retained (`reclaim_skipped_body_live`); not retired while a live delete event references it (`reclaim_skipped_witness_referenced`); retired once the reference is released and the window has passed. On the real machine the witness and the reference are created through the public API. In both full-lane cases a delete of that source is executed after the witness retired and answers `delete_source_witness_unavailable` (C2C and C2G once each); the stored delete tombstone also retires afterwards |
| 8 | Lagging consumer checkpoint | `retention_tests`: `lagging_consumer_keeps_tombstone_until_it_catches_up`, `fresh_tombstone_waits_for_checkpoint_and_horizon`; `cluster_tests`: `lagging_consumer_keeps_its_tombstone_until_it_catches_up`; the soaks in section 5 | Direct | Real Ra: the horizon has passed but the body is still replayable, so the tombstone stays and a retry still gets `duplicate`; once the consumer catches up the tombstone retires, a retry gets `request_expired` and `read_partition_page` answers `{sequence_reclaimed, 1}`. The soaks stalled the consumer for 1,800 s |
| 9 | Leader change | `cluster_tests`: `leader_transfer_and_leader_crash_keep_retention_state`; `retention_tests`: `leader_clock_regression_deletes_nothing` | **Partial** | Three members, real Ra: after a deliberate leadership transfer `overview` equals the value before it, a retired request still gets `request_expired`, an admitted one still `duplicate`, and the new leader's tick keeps reclaiming; after the leader node is stopped a new leader is elected, the counters are unchanged and reclamation continues. **Gap:** a new leader with a clock behind the old one is verified only at machine level with explicit times, not by moving a clock on a real cluster |
| 10 | Snapshot restore | `cluster_tests`: `snapshot_restart_preserves_retention_state`, `previous_release_store_reopens`; `retention_tests`: `old_log_entries_and_old_snapshots_add_no_new_state`, `disabling_the_policy_restores_v58_behaviour` | Direct | After a snapshot and compaction the log starts at the snapshot; after the restart the idempotency map, the floor, the policy and `idempotency_reclaimed` equal the values before it, retired requests still get `request_expired`, the live tombstone `duplicate`, and reclamation continues. v58 log entries replayed by v60 give exactly the v58 state with no new key. The two stores under `test/fixtures/v58/` were written by the v58 build (generator `test/upgrade/previous_store.escript`): one holds only a log and one a snapshot followed by log entries; reopening them with v60 appends the upgrade entry (`machine_versions` `[{15,60},{1,58},{0,0}]` and `[{21,60},{15,58}]` respectively), every old request answers `duplicate`, the sequence continues, and enabling the policy backfills and retires all legacy tombstones (12 in the log fixture, 17 in the snapshot fixture). What a v58 member does on seeing the v60 upgrade entry was measured separately with a v58 build (section 6 item 5) |
| 11 | Recovery after the VM is killed | `cluster_tests`: `vm_halt_after_reclaims_recovers_consistently`, `sigkill_after_reclaims_recovers_consistently` | Direct | After three retirements and with one tombstone live, two runs end the node respectively with `erlang:halt(77)` inside it and with `kill -9` (SIGKILL) from another process; the same data directory is reopened: index, floor, counters and policy equal the values before the halt, no tombstone came back, nothing was deleted twice, reclamation continues. Neither run executes the supervisor tree's terminate callbacks |
| 12 | Revision fence retirement and old-version replay | `retention_tests`: `only_a_resolved_revision_fence_retires`, `retired_fence_refuses_the_command_with_the_old_revision`, `revision_fence_watermarks` | Direct | Retiring a `pending` key answers `{error, revision_fence_pending}` and keeps the key; after `resolve` it retires and a read answers `missing`; the old triple no longer matches (the predicate `imboy_journal_fenced_append:matches/3` returns `false`); retiring again answers `ok`; a new revision works after retirement. At the command level: after a fence retired, an `append_fenced_event` carrying the old triple answers `{error, revision_precondition_failed}`, with the state and partition sequence unchanged; after prepare/resolve of a new revision the same command commits. Watermarks: 80% `warning`, 95% `critical`, full `full`; at the cap a new key is refused and nothing is evicted. **Note:** fences still retire only by explicit command, sent by the Backend at the end of an entity's life (R3 is not implemented); `prepare` keeps accepting any positive revision for a retired key |
| 13 | 30-minute PostgreSQL outage | The soaks in section 5 | **Partial** | Journal level: with reclamation on, a 30-minute outage is absorbed (S1) or recovered from automatically after the wall (S2); the consumer catches up with no loss and no duplicate. **Gap:** no end-to-end run with the Backend and a real PostgreSQL |
| 14 | Login and authentication under capacity pressure | `cluster_tests`: `login_and_lease_operations_do_not_depend_on_the_idempotency_table` | **Partial** | With the idempotency table `full`: lease versions are issued, a lease checks, a device lease set to `revoked` makes the check answer `lease_fence_mismatch`, a new session scope is created, and the idempotency table stays at 10 entries. **Gap:** this row of ADR-0006 section 8 describes a reservation inside the lease table itself (section 4), which is not implemented; the lease table still has no reclamation path |

Section 8 of ADR-0006 also asks for the existing cases in `test/imboy_journal_capacity_audit_tests.erl` and in section 11 of
the audit to be rewritten one by one into assertions on the new contract. **That was not done as written**: no existing case
was deleted and none was rewritten; all pass unchanged, because with the policy disabled by default the behaviour is v58's
and what they assert still holds. The assertions on the new contract are in the new suites above. Section 11 of the audit
holds a case-by-case table mapping each existing case to its counterpart on the new contract.

### 5. The 30-minute outage soaks

**Method.** `test/soak/retention_soak.escript` starts a single-member Journal. Ten producer processes append 50 messages a
second in total, each stamped with `request_time_ms`, to 4 ordinary partitions. One consumer process stands in for the
PostgreSQL projector: 1,000 events per page, checkpoint after each page. Five random retries of admitted requests are sent
each second (the stored event verbatim, with its original `request_time_ms`). Three phases: normal, consumer outage,
consumer recovery. The consumer checks that sequence numbers are contiguous per partition and records gaps and repeats.
`max_events` is 400,000 so the first wall takes no part.

The three full runs (03:40–04:22, 2,520 s each) used the script at commit `533c090`. Two reporting defects of the script
were fixed afterwards (`341c614`, item 1 of section 6) and the fixed script was run twice as short smokes. `src/` is the same
in all five runs.

```text
rebar3 compile && escript test/soak/retention_soak.escript _build/default/lib <data dir> <report file> \
    <max_dedup_entries> 50 300 1800 420 1 [off]          # S1 110000, S2 50000, S3 50000 off
escript test/soak/retention_soak.escript <lib dir> <data dir> <report file> 2000 50 30 60 60 10 [off]   # S4, S5 off
```

Policy: every class at a 180 s horizon, margin 30 s, witness window 210 s, recheck interval 60 s (the smokes divide the
times by 10: 18 / 3 / 21 s). Steady state is 50 × (180 + 30) = 10,500 entries.

| | S1 retention on | S2 retention on | S3 control, off | S4 retention on (smoke) | S5 control (smoke) |
|---|---:|---:|---:|---:|---:|
| Seconds: normal / outage / recovery | 300 / 1800 / 420 | same | same | 30 / 60 / 60 | same |
| `max_dedup_entries` | 110,000 | 50,000 | 50,000 | 2,000 | 2,000 |
| Committed | 126,000 | 85,900 | 50,000 | 6,450 | 2,000 |
| Refused by the wall | 0 | 40,100 | 76,000 | 1,050 | 5,500 |
| First / last refusal (s) | — | 1301 / 2101 | 1001 / 2519 | 71 / 91 | 41 / 149 |
| Peak entries | 90,000 | 50,000 | 50,000 | 2,000 | 2,000 |
| Accepted again after the consumer returned | never interrupted | second 2103, about 2 s later | **never** | second 91 | **never** |
| Back at the steady size | second 2479 | second 2255 | **never** | second 94 | **never** |
| Retries of admitted requests: `duplicate` / `request_expired` | 8,651 / 3,938 | 7,231 / 3,748 | 9,662 / 0 | 349 / 325 | 451 / 0 |
| of which executed again / other answers | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Sample of refused requests, retried | none refused | 223 expired, 76 refused again, 0 committed, 0 anomalies | 278 refused again, 0 anomalies | **207 committed**, 53 expired, 0 refused again, 0 anomalies | 278 refused again, 0 anomalies |
| Gaps / repeats seen by the consumer | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Delivered (sum of the 4 partition heads = sum consumed) | 126,000 | 85,900 | 50,000 | 6,657 | 2,000 |
| Retired in total + entries at the end = committed | 115,500 + 10,500 = 126,000 | 75,450 + 10,450 = 85,900 | — | 5,657 + 1,000 = 6,657 | — |
| Peak append latency p99 / max (ms) | 50.7 / 54.0 | 33.3 / 38.9 | 29.6 / 30.0 | 11.8 / 11.8 | 13.5 / 13.5 |

**How to read it.**

1. **Nothing lost, nothing twice.** In all five runs every partition head equals the number consumed, with no gap and no
   repeat; committed equals delivered (the 207 extra in S4 are the sample's retries that committed, and are counted).
2. **No old request revived.** All 34,355 retries of admitted requests were answered `duplicate` or `request_expired`.
3. **The control holds.** With reclamation off, both runs kept refusing until the end once they hit the wall; in S3 60% of
   the requests were refused and it never recovered. With reclamation on, S2 was accepting again within about 2 seconds of
   the consumer's return and back at its steady size about 154 seconds later.
4. **The S2 sample was taken once, in the second the consumer caught up.** The table was still full at that instant, so the
   young refused requests were refused again. "Retried inside the horizon once capacity is back, it commits exactly once"
   is covered by the new machine-level case and by S4, whose shorter horizon let 207 of them commit.
5. **The moment of the wall follows a simple model**, within one second in the four runs that hit it (S1 never did).
   Let E₀ be the entries at the start of the outage and r the rate. With reclamation off the wall comes after
   `(cap − E₀) / r`. With reclamation on the entries admitted before the outage keep retiring during the first
   "horizon + margin" of the outage, the table stays flat, and growth starts only afterwards, so that time is added.
   S2: 210 + (50,000 − 10,500) / 50 = 1,000 s, measured 1,001 s (counted from t = 300). With the default horizons
   (horizon plus margin 25 hours, longer for the `legacy` class) an outage shorter than 25 hours does not grow the
   idempotency table at all, provided the consumer was caught up when the outage began.
6. **After recovery the backlog drains at the tick's pace.** Below 85% that is 256 entries per tick, so S1 took about
   379 s to go from 90,000 entries back to the steady size (about 206 entries a second net); S2 had 1,024 per tick above
   85% and 256 below, about 154 s in all. Neither refused a request during that time.

**Scope.** One member, ordinary partitions, one consumer, the `message` class only. Not covered: several members, mixed
lanes (the C2C, group, delete and notice partitions have a one-hour replay window) and a long run above 85% (S2 passed
through the pressure band only during the 800 s its table was full).

### 6. Problems found while testing

1. **Two reporting defects in the soak script (fixed, `341c614`).** The `recovered` field could never be set: it compared
   the accepted count with a value overwritten in the same second. For the three full runs that column was read from the
   per-second log lines. The comment on the sample of refused requests said every one "must now be refused as expired",
   which is false for requests refused near the end of the outage; it now states the three legitimate answers. `ok` and
   `rejected` in `FINAL run` are one second short of the final counts (the producers are asynchronous); `FINAL outcomes`
   and `FINAL errors` are authoritative.
2. **Existing problem: on a three-member cluster `ra:consistent_query` makes the leader terminate with `exit:badarg` and
   restart**, and the caller gets `{error, badarg}`. It reproduces without the retention policy and is unrelated to this
   ADR. The existing consistent reads in the repository are all on a single member. The three-member case reads through
   `imboy_journal:overview/0` instead.
3. **Existing problem: the first wall.** Bodies on the C2C, group, delete and notice partitions stay for one hour after
   their checkpoint and count against `max_events` (100,000 by default) meanwhile, which is a ceiling of about 27 events a
   second across those lanes. It is not reclaimed during a consumer outage and is outside this ADR.
4. **The same replay window limits what a real-time case can observe.** Tombstones and witnesses of those lanes retire no
   earlier than one hour after the checkpoint, so a case that runs in seconds cannot watch it; machine-level cases with
   explicit times stand in.
5. **The rolling-upgrade behaviour was measured with a v58 build.** Ra 3.3.0 defaults to
   `machine_upgrade_strategy = all`, so the leader appends the `{machine_version, 58, 60}` (or `{machine_version, 59, 60}`)
   upgrade entry only after every member reports machine version 60 or higher (`ra_server.erl`); while a member below v60
   is in the cluster the effective version stays at that lower value and v60-only commands such as
   `set_retention_policy` answer `{error, unsupported_command}`. A separate v58 build (`main` `44816b9`) was also used
   to open a store holding a newer upgrade entry (a v59 store from the retention branch; the Ra version-upgrade path
   is the same as for v60): `effective_machine_version` became 59, `last_applied` stayed at snapshot index 14 while the
   log reached 22, one write made while frozen only reached the log and the call timed out, and after reopening with
   that version the write was applied and its retry answered `duplicate`. The raw record is `rolling-upgrade-probe.txt`
   in the evidence directory. It is not in the CI suite because the suite contains v60 code only.

### 7. What is not covered

- CI (ubuntu-24.04, OTP 28 and 29): the branch is not pushed, so it was not run.
- The four Backend items and their tests: reading and exposing the new `overview` fields, stamping `request_time_ms` at
  every call site that writes the idempotency table, handling `request_expired` and the other new errors, and sending
  `retire` at the end of an entity's life.
- The 30-minute end to end with the Backend and PostgreSQL.
- Section 4 of ADR-0006 (lease table reclamation and the authentication reserve) and R3 (idle retirement of fences).
- A new leader whose clock is behind, on a real cluster (machine level only).
- The snapshot pause of a real cluster with a full table (1,000,000 entries); the index is estimated at about 120 bytes an entry.
- Retirement of the C2C, group, delete and notice lanes in real time; a multi-member soak; a mixed-lane soak.
- `untimed => reject` has machine-level cases only.

### 8. Conditions before the policy is enabled in production

The retention policy is disabled by default. Before enabling it:

1. The Backend stamps **every** call site that writes the idempotency table with `request_time_ms` and handles
   `request_expired`, `request_time_in_future` and `request_time_required`. Otherwise a late retry of an untimed request
   whose tombstone was retired commits again (row 3 of section 4).
2. The S2C delete time limit is agreed with the product owner to give `witness_retention_ms`, which must be at least the
   `mutation` horizon plus the margin.
3. P-4 of the implementation record is confirmed by the owner (2026-12-15): the future tolerance is
   `margin_ms − future_skew_ms` (55 minutes by default); the design text says 5 minutes.
4. D-2 is confirmed: a message created more than one horizon ago and still not admitted is refused, and the client has to
   handle `request_expired`.
5. Every member runs machine v60 and `effective_machine_version` is 60 before the policy is set; v58 cannot read a
   v60 snapshot, so reverting the binary alone is not possible.

The operating sequence, the metrics and the alerts are in the operations guide.
