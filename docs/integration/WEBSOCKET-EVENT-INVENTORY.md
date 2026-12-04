# WebSocket 业务事件清单 / WebSocket Business Event Inventory

- **状态 / Status：** 初步静态盘点；尚未完成逐 action 调用链审计 / Initial static inventory; per-action call-chain audit is incomplete
- **Backend 基线 / Backend baseline：** branch feat/message-journal-mvp-02
- **用途 / Purpose：** 为 MVP 0.3 迁移建立可追踪清单；本文件不是已完成接入的证明 / Track MVP 0.3 migration; this document is not proof of completed Journal integration

## 1. 当前入口 / Current ingress

**中文：** 当前文本、Protobuf 和 v2 WebSocket 帧最终进入 websocket_handler 的解码/校验流程，并由 message_router_logic:route/5 根据 type/action 分发。客户端 ACK/NACK 与业务消息走不同处理路径。Ping/Pong、心跳和传输控制帧不是业务事件。

**English:** Current text, Protobuf, and v2 WebSocket frames enter websocket_handler decoding/validation and are dispatched by message_router_logic:route/5 according to type/action. Client ACK/NACK follows a distinct path from business messages. Ping/Pong, heartbeat, and transport control frames are not business events.

## 2. 静态识别的业务入口 / Statically identified business entry points

| 当前入口 / Current entry | 当前模块 / Current module | 初步类别 / Initial class | Journal 迁移状态 / Migration status |
|---|---|---|---|
| C2C 普通消息 / C2C normal message | msg_c2c_logic:c2c/3 | durable | NOT_INTEGRATED |
| C2G 普通消息 / C2G normal message | msg_c2g_logic:c2g/3 | durable | NOT_INTEGRATED |
| C2S 请求与服务调用 / C2S request/service call | msg_c2s_logic:c2s/3 | action-specific; audit required | NOT_INTEGRATED |
| S2C 客户端触发操作 / Client-triggered S2C action | msg_s2c_logic:s2c/4 | action-specific; audit required | NOT_INTEGRATED |
| WebRTC signaling / WebRTC 信令 | webrtc_ws_logic:event/4 | ephemeral by default; audit durable control events | NOT_INTEGRATED |
| C2C message_revoke / 单聊撤回 | msg_c2c_logic:c2c_revoke/3 | durable | NOT_INTEGRATED |
| C2C message_edit / 单聊编辑 | msg_c2c_logic:c2c_edit/3 | durable | NOT_INTEGRATED |
| C2C message_read / 单聊已读 | msg_c2c_logic:c2c_read/3 | durable or coalesced durable cursor; decide | NOT_INTEGRATED |
| C2C message_input / 单聊输入状态 | msg_c2c_logic:c2c_input/3 | ephemeral/coalescible | NOT_INTEGRATED |
| C2G message_revoke / 群聊撤回 | msg_c2g_logic:c2g_revoke/3 | durable | NOT_INTEGRATED |
| C2G message_edit / 群聊编辑 | msg_c2g_logic:c2g_edit/3 | durable | NOT_INTEGRATED |
| C2G message_read / 群聊已读游标 | msg_c2g_logic:c2g_read/3 | durable or coalesced durable cursor; decide | NOT_INTEGRATED |
| C2C/C2G e2ee_room_key / E2EE 房间密钥转发 | msg_c2c_logic:c2c/3, msg_c2g_logic:c2g/3 | durable opaque relay event | NOT_INTEGRATED |
| C2C/C2G action ACK / 操作确认 | msg_c2c_logic, msg_c2g_logic | acknowledgement/control; audit semantics | NOT_INTEGRATED |
| CLIENT_ACK / CLIENT_NACK | websocket_handler -> c2c/c2g/s2c/c2s logic | delivery state; persist only if required by offline guarantees | NOT_INTEGRATED |
| C2S sync / 离线同步游标 | msg_c2s_logic:handle_sync/3 | query/control; checkpoint contract required | NOT_INTEGRATED |

## 3. 注册 action / Registered actions

当前 imboy_ws_action_registry 内置注册项包括 / The current imboy_ws_action_registry built-ins include:

- C2C: message_revoke, message_revoke_ack, message_edit, message_edit_ack, message_read, message_read_ack, message_input, e2ee_room_key.
- C2G: message_revoke, message_revoke_ack, message_edit, message_edit_ack, message_read, e2ee_room_key.
- 其他类型由 message_router_logic 的普通路由或插件注册表处理，必须进一步盘点 / Other types are handled by normal routing or plugin registration and require further inventory.

## 4. 每个 action 必须补充的证据 / Evidence required per action

每个 action 在被标记为 MIGRATED 前，必须记录 / Before an action can be marked MIGRATED, record:

1. handler、logic、DS、Repo 的完整调用链 / Complete handler, logic, DS, and Repo call chain.
2. 所有 PostgreSQL 读取/写入及停机时的替代路径 / Every PostgreSQL read/write and its outage alternative.
3. 服务端确定的 durable/ephemeral 分类与原因 / Server-defined durability class and rationale.
4. 授权租约要求、租户边界和撤权行为 / Authorization lease requirements, tenant boundary, and revocation behaviour.
5. 稳定幂等键、分片键、顺序约束 / Stable idempotency key, partition key, and ordering constraint.
6. Journal COMMITTED、实时投递、客户端 ACK、PG PROJECTED 的独立状态 / Independent Journal COMMITTED, realtime delivery, client ACK, and PG PROJECTED states.
7. 重试、超时未知结果、离线补拉语义 / Retry, unknown timeout outcome, and offline backfill semantics.
8. 对应 EUnit/CT、真实 PG 故障和 WS E2E 用例 / Corresponding EUnit/CT, real PostgreSQL outage, and WebSocket E2E cases.

## 5. 状态定义 / Status definitions

- NOT_INTEGRATED：尚未接入 Journal / Not integrated.
- AUDIT_REQUIRED：静态入口已识别，但调用链或持久化语义未完成审计 / Entry identified; call-chain or durability audit incomplete.
- CONTRACT_READY：事件合同与错误语义已评审 / Event contract and error semantics reviewed.
- IMPLEMENTED：代码已接入 / Code integrated.
- TESTED：对应定向及故障测试通过 / Focused and fault tests passed.
- BLOCKED：存在明确阻塞 / Blocked by a documented issue.

## 6. 明确排除项 / Explicit exclusions

**中文：** WebSocket Ping/Pong、协议心跳、传输层 ACK 帧本身不作为业务事件写入 Journal。客户端消息送达 ACK 的业务状态是否持久化，必须按离线同步和重试合同决定，不能将传输层 ACK 自动等同于业务事件。

**English:** WebSocket Ping/Pong, protocol heartbeats, and transport-level ACK frames are not business events and are not written to the Journal. Whether client delivery-ACK business state is persisted must be decided by the offline-sync and retry contract; transport ACK must not automatically be treated as a business event.

## 7. 当前结论 / Current conclusion

**中文：** 已确认存在统一 WebSocket 路由入口和 C2C/C2G/C2S/S2C/RTC 路径，但当前静态审计不能证明全部业务 action 已经接入 Journal。必须逐项追踪 PG 依赖、事件授权、持久化等级和投递状态后再迁移。

**English:** A unified WebSocket router and C2C/C2G/C2S/S2C/RTC paths have been identified, but this static audit does not prove that all business actions are Journal-integrated. Each action must be traced for PostgreSQL dependencies, authorization, durability class, and delivery state before migration.