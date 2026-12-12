# ADR-0005 S2C 删除见证与保留 / S2C delete witnesses and retention

## 中文

状态为提议，随 Backend #223 的配套 PR 评审。基线为 Journal
`6d80d231900f4e3be03116e5c012a8e5e35db87f`，沿用 ADR-0004 的 WAL-only 存储。

该设计原在上游以机器版本 v18 引入（Journal PR #15）。本分支在其上建立 C2G
动作车道，机器版本推进到 v27，删除的门控、指纹标签与见证重建随之整体重定标
到 v27。v27 只识别 `guarded_delete_v27` 指纹、且只在 v27 起重建见证；启用前
需确认集群未以 v18 受理过删除动作，或已完成迁移。

原消息正文 checkpoint 回收后，删除请求仍需要绑定原作者、目标和原消息序号。
v27 在既有 C2C/C2G 受保护消息提交中保留最小见证
`{Tenant, Epoch, SourcePartition, MsgId} => {Author, SourceSeq, RaIndex}`。
同一业务标识对应不同源事件时存为 `ambiguous`。Backend 继续提供已验证的租约，
删除命令在 Ra 同一提交位置复核租约、源见证和已有群成员状态。

`append_s2c_delete/6` 支持 `C2C_DEL_EVERYONE`、`C2G_DEL_EVERYONE`、
`C2G_DEL_FOR_ME`，以 tenant、epoch、动作、操作者、范围及原消息 ID 派生稳定身份。
准备返回候选信封，真正提交再次核对。群收件人取原发送资格与现时资格的交集，
使用成员入群 Ra 索引排除后来加入及退群重入者。删除事件保存冻结收件人、
原分区及序号，消费端负责等候原件投影完成并原子提交删除、通知与自身 checkpoint。
`verify_s2c_delete/2` 验证专用受理命令留下的完整指纹。
群投递通过 `s2c_group_recipient_status/6` 或带会话租约的
`check_s2c_group_recipient/5` 再核对连续成员资格。

`C2C_DEL_EVERYONE` 的收件集合包含操作者与对端；`C2G_DEL_EVERYONE`
包含仍符合原件资格的操作者与群成员。操作者的即时回复不能替代其其他设备的持久通知。
`C2G_DEL_FOR_ME` 仍只包含操作者。消费端按接收 UID 派生稳定通知，沿用逐设备 ACK；
API、业务身份、租约和容量规则不变。已受理事件保留原冻结集合，重复调用不改写旧事件。

### 通用引擎的边界

删除动作白名单、源见证、成员代际和收件人冻结属于 IMBoy 策略。
当前由 `imboy_journal_s2c_delete` 实现，Ra 状态机仍直接分派专用命令并
在受保护源事件提交时写入见证。项目目前完成了存储复用，业务策略仍与机器版本绑定。

删除受理和通用 `append/2` 使用同一 WAL 写入、分区读、checkpoint、容量和
幂等收据。真实 Ra 回归在同一日志交错写入删除和不透明的
`customer.invoice.recorded`，并在 checkpoint、快照和 VM 强制退出后
用原 ID 验证两类收据。通用 append 无法提交专用删除信封。

后续抽取策略时，保留上述原子授权，按持久化命令及机器版本绑定确定性策略，
保留旧命令、指纹与快照兼容。旧版 Ra 回放依赖稳定的策略实现；
Backend 负责签发证明、投影和设备投递。

### 容量与恢复不变量

* `remember/5` 只在 `append_within_global_capacity/4` 通过全部容量检查后调用。
  每个新见证至少对应一条成功受理且仍保留的原件幂等墓碑。普通重复受理和拒绝写入均不增加见证。
* 普通 checkpoint 回收正文、live metadata 和分区 live index，保留原件幂等墓碑及见证。
  因而 `map_size(delete_source_witnesses) <= map_size(idempotency) <= max_dedup_entries`。
  RTC 独立的到期回收只移除其 RTC 记录，受保护的 C2C/C2G 原件进入各自分区。
* 删除收据使用同一个 `idempotency` 表，指纹标签为 `guarded_delete_v27`。
  去重容量满时，新原件和新删除动作返回 `dedup_capacity_exceeded`。
  已受理动作在授权有效时仍返回原 `duplicate` 收据。
* Snapshot 保存见证、墓碑和容量配置。回收或重启不会释放这些去重名额。
  容量耗尽沿用已有运维边界，后续墓碑压缩必须连同见证及重试合同共同设计。
  成员任期索引的键受既有群成员数量上限约束。

旧版原件缺少见证时返回 `delete_source_witness_unavailable`，有歧义时返回
`ambiguous_delete_target`。升级前普通事件若仍占用删除保留分区，返回
`delete_legacy_partition_pending`，避免接受一条无法越过旧记录投影的新动作。

回归用例 `dedicated_delete_survives_capacity_reclaim_snapshot_and_vm_halt_test_`
将容量设为六，提交两个原件、三个删除收据和一个不透明事件。v29 保留两个源正文
供离线重放，删除及通用事件按 checkpoint 回收正文。去重名额继续占满，新写入被拒。
测试等待真实 Ra snapshot 写成，再强制终止 VM 并以同盘恢复，复核预算、见证及原收据。
运行 `rebar3 eunit --module=imboy_journal_s2c_delete_tests`。该测试的故障范围是
单成员同盘恢复；真实设备和 PostgreSQL 30 分钟停机仍由 Backend 集成验收。

## English

The status is proposed for review with the companion PR for Backend #223.
The baseline is Journal `6d80d231900f4e3be03116e5c012a8e5e35db87f`.
Storage follows the WAL-only decision in ADR-0004.

This design first landed upstream at machine version 18 (Journal PR #15). This
branch builds the C2G action lane on top of it and advances the machine version
to 27, so deletion gating, the fingerprint tag and witness rebuilding were
re-baselined to 27 as a whole. v27 recognises only the `guarded_delete_v27`
fingerprint and rebuilds witnesses only from v27 on; before enabling it, confirm
that no cluster accepted deletion actions at v18, or that they were migrated.

Deletion still needs the original author, target and sequence after checkpoint
reclamation of the source payload. Version 27 records a minimal witness during
the existing guarded C2C/C2G append,
`{Tenant, Epoch, SourcePartition, MsgId} => {Author, SourceSeq, RaIndex}`.
Different source events sharing a business identity produce `ambiguous`.
Backend continues to supply verified leases. The delete command rechecks the
lease, source witness and existing membership state at its Ra commit position.

`append_s2c_delete/6` supports `C2C_DEL_EVERYONE`, `C2G_DEL_EVERYONE` and
`C2G_DEL_FOR_ME`. Its stable identity includes tenant, epoch, action, actor,
scope and original message ID. Preparation returns a candidate envelope which
is checked again at commit. The group audience is the intersection of original
and current eligibility. Member admission Ra indexes exclude later joins and
leave/rejoin cycles. The event stores the frozen audience and source partition
and sequence. The consumer waits for source projection, then commits deletion,
notification obligations and its checkpoint atomically.
`verify_s2c_delete/2` checks the complete fingerprint recorded by guarded
admission. Group replay rechecks continuous membership through
`s2c_group_recipient_status/6` or the session-lease-bearing
`check_s2c_group_recipient/5`.

`C2C_DEL_EVERYONE` includes both the actor and peer. `C2G_DEL_EVERYONE`
includes the actor and group members who retain eligibility for the original.
The immediate operator reply does not replace durable delivery to the actor's
other devices. `C2G_DEL_FOR_ME` still includes only the actor. Consumers derive
stable notices by recipient UID and use the existing per-device ACK contract;
the API, business identity, lease and capacity rules remain unchanged. Accepted
events keep their original frozen audience; retries do not rewrite old events.

### Capacity and recovery invariants

* `remember/5` runs only after every limit in `append_within_global_capacity/4`
  passes. Each new witness has at least one successfully accepted, retained
  source idempotency tombstone. Duplicates and rejected appends add no witness.
* Ordinary checkpoints reclaim payloads, live metadata and live partition
  indexes while retaining source tombstones and witnesses. Therefore
  `map_size(delete_source_witnesses) <= map_size(idempotency) <= max_dedup_entries`.
  RTC expiry removes its own RTC records. Guarded C2C/C2G source messages use
  their respective partitions.
* Delete receipts occupy the existing `idempotency` table and use the
  `guarded_delete_v27` fingerprint tag. At the dedup cap, new sources and new
  deletions return `dedup_capacity_exceeded`. An authorized retry of an accepted
  action still returns the original `duplicate` receipt.
* Snapshots preserve witnesses, tombstones and capacity configuration.
  Reclamation and restart retain that dedup usage. Capacity exhaustion follows
  the existing operational boundary. Future tombstone compaction must account
  for witnesses and the retry contract together. Membership-tenure keys are
  bounded by the existing group-member count limit.

Sources without an upgrade-era witness return
`delete_source_witness_unavailable`; ambiguous sources return
`ambiguous_delete_target`. If an older ordinary event remains in the reserved
delete partition, admission returns `delete_legacy_partition_pending` so it
cannot accept a new obligation behind an unprojectable old entry.

The regression
`dedicated_delete_survives_capacity_reclaim_snapshot_and_vm_halt_test_` sets the
cap to six and accepts two sources, three deletion receipts, and one opaque
event. Version 29 retains both source bodies for offline replay and reclaims
delete and generic event bodies at their checkpoint. The dedup budget stays
full, so new appends are rejected. It waits for an actual Ra
snapshot, abruptly terminates the VM, reopens the same store and checks capacity,
witnesses and the original receipt again. Run
`rebar3 eunit --module=imboy_journal_s2c_delete_tests`. Its failure model is
single-member recovery from the same disk. Real-device and 30-minute PostgreSQL
outage acceptance belongs to Backend integration.

## v30 删除通知正文保留 / Delete notice payload retention

v30 生效后，受控删除事件从 Ra 受理起保留正文 60 分钟，并沿用消费方
checkpoint 和容量限制。全部必需消费方追平且保留期到期后，空闲分区
也会通过已有定时回收机制释放正文。v29 已回收的正文无法从升级中恢复。

From the effective v30 onward, guarded delete payloads are retained for 60
minutes from Ra admission, subject to existing capacity limits. Idle partitions
reclaim payloads after the retention deadline and all required checkpoints.
Upgrading cannot recover payloads already reclaimed under v29.

`s2c_delete_replay_refs/4` 按租户和收件人分页返回仍保留的事件引用。
会话租约与群成员代际由 Ra 复核。全页均被过滤时，继续使用返回的扫描
游标。该游标记录读取位置，设备应用成功仍需单独确认。

`append_s2c_device_ack/3` 将回执绑定到租户、收件人、设备和确切的删除事件。
Ra 复核会话租约及该收件人的当前授权。同一设备重试沿用原回执，
同账号的其他设备仍可补拉。通用追加入口拒绝该保留事件类型。

## v34 单聊原消息受理时间 / Direct message admission time

v34 生效后，新受控单聊原消息的见证增加 Ra 受理时间，正文回收后仍保留。
原见证键及去重容量限制保持一致。删除路径接受两种见证形态，旧日志
重放沿用原版本的形态。升级本身无法补齐历史见证的时间。

For guarded direct messages admitted under v34, the source witness also
stores the ordered Ra admission time. The timestamp survives payload
reclamation and uses the existing deduplication capacity bound. Deletion
accepts both witness shapes. Replaying an older entry preserves its original
shape, so upgrading does not recover admission times for older witnesses.
