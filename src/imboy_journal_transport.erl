-module(imboy_journal_transport).
-moduledoc """
窄传输 MVP（ADR-0001 §2.2 Dedicated 模式的 Transport Adapter）。

在独立 Journal BEAM 内监听 127.0.0.1 mTLS，仅接受白名单操作的显式版本化
JSON 请求；不暴露任意 Erlang RPC 或 Ra 调用。身份来自客户端证书 SHA-256
指纹 -> 角色的静态映射（配置），角色不符一律拒绝。每个操作在服务端重建
精确的参数项（原子/整数边界 fail-closed），超时/断链对调用方是"结果未知"，
必须携带原幂等键重试。

Narrow transport MVP: the Transport Adapter for ADR-0001 §2.2 dedicated mode.
Listens on loopback mTLS inside the dedicated Journal BEAM and accepts only
whitelisted operations with an explicit versioned JSON contract. No arbitrary
Erlang RPC and no Ra surface. Identity is a static config map of client-certificate
SHA-256 fingerprint to role; any other peer is refused. Each operation rebuilds
exact argument terms server-side (atoms/integer bounds fail closed); timeout or
dropped connection means "result unknown" to the caller, which must retry with
the original idempotency key.

线协议 / Wire protocol (line-delimited JSON over TLS):
  请求 / Request : {"v":1,"req":"<request-id>","op":"<name>","args":{...}}\n
  成功 / Success : {"v":1,"req":"<id>","ok":true,"result":{...}}\n
  失败 / Failure : {"v":1,"req":"<id>","ok":false,"error":"<code>","result_unknown":false}

帧读前提 / Framing precondition: 监听与连接套接字必须 `{active, false}`——
ssl 的 passive recv 在 active=/=false 时一律返回 `{error, einval}`
（ssl_gen_statem handle_call {recv,...}），这也是 A1 探针"TLS 握手成功
后连接即静默关闭"的根因。行帧由 `{packet, line}` 完成，recv(S, 0, T)
返回完整一行。

配置 / Config (imboy_journal app env `transport`):
  #{enabled => true, port => 9443, listen_ip => {127,0,0,1},
    certfile => string(), keyfile => string(), cacertfile => string(),
    roles => #{<<"<sha256-hex-lowercase>">> => <<"backend">>},
    max_request_bytes => 1048576,       % 缺省 / default
    deadline_max_ms => 5000,            % 缺省 / default
    rate_limit => #{window_ms => 1000, max_requests => 100}}
    %% % 缺省 / default；窗口按连接计（每连接每角色一个固定窗口），
    %% 跨连接全局 per-role 预算在 A2。/ per connection (one fixed window
    %% per role per connection); a global cross-connection per-role budget
    %% is an A2 item.
缺省 disabled；缺证书/角色映射时启动即拒（fail-closed）。
Disabled by default; refuses to start without certs and a role map (fail-closed).

A1 白名单 / A1 whitelist (ordinary native C2C chain + projector surface):
  health, check_c2c_lease, check_session_lease, current_lease_versions,
  ensure_lease_versions, ensure_enterprise_lease_versions_at, append_owned_c2c, activate_partition_cutover,
  partition_cutover, c2c_replay_refs, confirmed_c2c_devices,
  append_c2c_message_ack, append_device_ack, append_recipient,
  append_c2c_action, append_c2c_mutation, c2c_mutation_accepted_at,
  verify_c2c_mutation, c2c_projected_read_source_positions,
  verify_recipient, get_event,
  overview, list_partitions, partition_head, read_partition_page,
  checkpoint_position, checkpoint

append_device_ack 是类型受限追加：事件类型固定 sync.device_ack.v1，
分区/事件 id 由会话 proof 身份推导，通用 append 不上 wire。
append_device_ack is a type-restricted append: the event type is pinned to
sync.device_ack.v1 and the partition/event id are derived from the session
proof identity; the generic append is never exposed on the wire.

append_recipient 是系统侧类型受限追加（无用户 proof）：事件由服务端纯函数
派生，机器端保留 s2cnotice 前缀防伪造。
append_recipient is a system-side type-restricted append (no user proof):
the event derives server-side and the machine reserves the s2cnotice prefix
against forgery through other paths.

append_c2c_action 是类型受限追加：分区 act:{uid}:{peer}、确定性事件 id 与
message.c2c.action.v1 类型由 imboy_journal_c2c_action 按会话 proof 身份重建。
append_c2c_action is a type-restricted append: the act:{uid}:{peer}
partition, the deterministic event id and the message.c2c.action.v1 type are
rebuilt by imboy_journal_c2c_action from the session proof identity.

append_c2c_mutation / c2c_mutation_accepted_at / verify_c2c_mutation /
c2c_projected_read_source_positions 覆盖 C2C 撤回/编辑/已读的运行时耐久通道
（c2cmut: 分区）：wire 只带 c2c_send proof 与 request 标量，事件由机器端按
proof 派生并做租约授权，写、回执、投影校验、源位置读两侧齐全。
append_c2c_mutation / c2c_mutation_accepted_at / verify_c2c_mutation /
c2c_projected_read_source_positions cover the runtime durable C2C
revoke/edit/read channel (c2cmut: partitions): the wire carries only the
c2c_send proof and request scalars, the machine derives the event from the
proof and authorizes the lease, and write, receipt, projection verification
and source-position reads are all on the wire.
""".
-behaviour(gen_server).

-export([start_link/0, install_reader_floor/4, install_system_reader_floor/4, reader_floor_inventory/0, active_reader/0, active_reader/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-export([
    parse_request/1,
    decode_op/3,
    role_for_cert/2,
    check_rate/3,
    child_spec/1,
    op_allowed/3
]).

-ifdef(TEST).
-export([
    build_ssl_opts/1,
    jsonable/1,
    dispatch/3,
    check_global_rate/2,
    take_line/2,
    encode_reply_line/2,
    etf_success/2
]).
-endif.

-define(PROTOCOL_VERSION, 1).
-define(DEFAULT_MAX_REQUEST_BYTES, 1048576).
-define(DEFAULT_MAX_RESPONSE_BYTES, 8388608).
-define(DEFAULT_DEADLINE_MAX_MS, 5000).
-define(DEFAULT_RATE_WINDOW_MS, 1000).
-define(DEFAULT_RATE_MAX_REQUESTS, 100).
-define(DEFAULT_GLOBAL_RATE_WINDOW_MS, 1000).
-define(DEFAULT_GLOBAL_RATE_MAX_REQUESTS, 2000).
-define(GLOBAL_RATE_TABLE, imboy_journal_transport_global_rate).
-define(HANDSHAKE_TIMEOUT_MS, 5000).
-define(MAX_PAGE_LIMIT, 200).
%% facade c2c_replay_refs guard: Limit =< 64.
-define(MAX_REPLAY_PAGE_LIMIT, 64).
%% Journal machine's max_read_page_size default (hard ceiling for read ops).
-define(MAX_READ_PAGE_LIMIT, 1000).
-define(OPS, [
    <<"health">>,
    <<"check_c2c_lease">>,
    <<"check_session_lease">>,
    <<"current_lease_versions">>,
    <<"ensure_lease_versions">>,
    <<"ensure_enterprise_lease_versions_at">>,
    <<"append_owned_c2c">>,
    <<"append_owned_c2c_with_revisions">>,
    <<"activate_partition_cutover">>,
    <<"partition_cutover">>,
    <<"c2c_replay_refs">>,
    <<"confirmed_c2c_devices">>,
    <<"append_c2c_message_ack">>,
    <<"append_device_ack">>,
    <<"append_recipient">>,
    <<"append_c2c_action">>,
    <<"append_c2c_mutation">>,
    <<"c2c_mutation_accepted_at">>,
    <<"verify_c2c_mutation">>,
    <<"c2c_projected_read_source_positions">>,
    <<"verify_recipient">>,
    <<"get_event">>,
    <<"overview">>,
    <<"list_partitions">>,
    <<"partition_head">>,
    <<"read_partition_page">>,
    <<"checkpoint_position">>,
    <<"checkpoint">>,
    <<"due_recipient_hints">>,
    <<"complete_recipient_hint">>,
    <<"append_recipient_at">>,
    <<"scheduled_recipient_mutation">>,
    <<"scheduled_recipient_holds">>,
    <<"group_member_status">>,
    <<"append_group_action">>,
    <<"group_action_recipients">>,
    <<"set_lease_fence">>,
    <<"partition_owner">>,
    <<"expiring_grant">>,
    <<"group_send_context">>,
    <<"append_group_with_sequence">>,
    <<"c2g_attachment_write_ready">>,
    <<"c2g_attachment_reader_identity">>,
    <<"group_member_status_batch">>,
    <<"append_group_device_ack">>,
    <<"append_s2c_device_ack">>,
    <<"verify_s2c_device_ack">>,
    <<"append_s2c_delete">>,
    <<"verify_s2c_delete">>,
    <<"append_fenced_event">>,
    <<"fenced_event_receipt">>,
    <<"verify_fenced_event">>,
    <<"channel_audience">>,
    <<"fenced_partition_progress">>,
    <<"activate_group_baseline">>,
    <<"activate_parent_group_baseline">>,
    <<"bind_group_moderation_roles">>,
    <<"bind_parent_group_moderation_roles">>,
    <<"supports_personal_group_activation">>,
    <<"supports_workspace_group_activation">>,
    <<"admit_channel_group_member">>,
    <<"append">>,
    <<"append_authorized_group_mute">>,
    <<"append_cs_device_ack">>,
    <<"append_cs_widget_event">>,
    <<"append_enterprise_c2c">>,
    <<"append_enterprise_channel">>,
    <<"append_enterprise_group">>,
    <<"append_enterprise_system_group">>,
    <<"enterprise_system_group_member_context">>,
    <<"mutate_enterprise_system_group_members">>,
    <<"enterprise_system_group_member_receipt">>,
    <<"enterprise_system_group_member_publication">>,
    <<"settle_enterprise_system_group_member_receipt">>,
    <<"append_group_alias">>,
    <<"append_group_mute">>,
    <<"append_group_role_change">>,
    <<"append_rtc_signal">>,
    <<"c2c_mutation_replay_refs">>,
    <<"c2c_read_source_positions">>,
    <<"check_group_action_replay">>,
    <<"check_group_alias_notice">>,
    <<"check_group_mute_notice">>,
    <<"check_group_parent_authority">>,
    <<"check_group_replay_tenure">>,
    <<"check_group_role_notice">>,
    <<"check_rtc_delivery_leases">>,
    <<"check_rtc_sender_at_head">>,
    <<"check_rtc_sibling_leases">>,
    <<"check_s2c_group_recipient">>,
    <<"claim_external_enterprise_receipt">>,
    <<"cs_conversation_replay">>,
    <<"cs_conversation_response">>,
    <<"cs_legacy_reservation">>,
    <<"cs_widget_receipt">>,
    <<"cs_widget_replay">>,
    <<"cs_widget_response">>,
    <<"dissolve_group">>,
    <<"enable_group_encryption">>,
    <<"enterprise_group_send_context">>,
    <<"enterprise_system_group_send_context">>,
    <<"enterprise_nonce_cutover">>,
    <<"enterprise_receipt_cutover">>,
    <<"group_action_replay_ranges">>,
    <<"group_alias_member_context">>,
    <<"group_parent_departure_ready">>,
    <<"group_parent_departure_snapshot">>,
    <<"group_rejoin_context">>,
    <<"group_replay_ranges">>,
    <<"group_role_receipt">>,
    <<"hold_group_parent_authority">>,
    <<"leave_group">>,
    <<"remove_group_member">>,
    <<"parent_group_moderation_roles_ready">>,
    <<"peer_leave_status">>,
    <<"personal_group_scope_ready">>,
    <<"publish_enterprise_resource">>,
    <<"publish_group_parent_authority">>,
    <<"read_rtc_call">>,
    <<"record_personal_group_scope">>,
    <<"rejoin_group">>,
    <<"reserve_enterprise_nonce">>,
    <<"revision_fence">>,
    <<"revoke_group_parent_member">>,
    <<"s2c_group_recipient_status">>,
    <<"s2c_replay_refs">>,
    <<"set_group_member">>,
    <<"settle_external_enterprise_receipt">>,
    <<"supports_channel_admission">>,
    <<"supports_read_only_group_parent">>,
    <<"verify_cs_device_ack">>
]).

%% 回复含多层普通元组/原子词且要求与 facade term 级相等的 op：
%% 用确定性 ETF + base64 单键标记返回，避免 JSON list/binary 扁平化失真。
-define(ETF_REPLY_OPS, [
    <<"append_owned_c2c_with_revisions">>,
    <<"group_send_context">>,
    <<"append_group_with_sequence">>,
    <<"c2g_attachment_write_ready">>,
    <<"c2g_attachment_reader_identity">>,
    <<"group_member_status_batch">>,
    <<"append_group_device_ack">>,
    <<"append_s2c_device_ack">>,
    <<"verify_s2c_device_ack">>,
    <<"append_s2c_delete">>,
    <<"verify_s2c_delete">>,
    <<"append_fenced_event">>,
    <<"fenced_event_receipt">>,
    <<"verify_fenced_event">>,
    <<"channel_audience">>,
    <<"fenced_partition_progress">>,
    <<"activate_group_baseline">>,
    <<"activate_parent_group_baseline">>,
    <<"bind_group_moderation_roles">>,
    <<"bind_parent_group_moderation_roles">>,
    <<"supports_personal_group_activation">>,
    <<"supports_workspace_group_activation">>,
    <<"admit_channel_group_member">>,
    <<"append">>,
    <<"append_authorized_group_mute">>,
    <<"append_cs_device_ack">>,
    <<"append_cs_widget_event">>,
    <<"append_enterprise_c2c">>,
    <<"append_enterprise_channel">>,
    <<"append_enterprise_group">>,
    <<"append_enterprise_system_group">>,
    <<"enterprise_system_group_member_context">>,
    <<"mutate_enterprise_system_group_members">>,
    <<"enterprise_system_group_member_receipt">>,
    <<"enterprise_system_group_member_publication">>,
    <<"settle_enterprise_system_group_member_receipt">>,
    <<"append_group_alias">>,
    <<"append_group_mute">>,
    <<"append_group_role_change">>,
    <<"append_rtc_signal">>,
    <<"c2c_mutation_replay_refs">>,
    <<"c2c_read_source_positions">>,
    <<"check_group_action_replay">>,
    <<"check_group_alias_notice">>,
    <<"check_group_mute_notice">>,
    <<"check_group_parent_authority">>,
    <<"check_group_replay_tenure">>,
    <<"check_group_role_notice">>,
    <<"check_rtc_delivery_leases">>,
    <<"check_rtc_sender_at_head">>,
    <<"check_rtc_sibling_leases">>,
    <<"check_s2c_group_recipient">>,
    <<"claim_external_enterprise_receipt">>,
    <<"cs_conversation_replay">>,
    <<"cs_conversation_response">>,
    <<"cs_legacy_reservation">>,
    <<"cs_widget_receipt">>,
    <<"cs_widget_replay">>,
    <<"cs_widget_response">>,
    <<"dissolve_group">>,
    <<"enable_group_encryption">>,
    <<"enterprise_group_send_context">>,
    <<"enterprise_system_group_send_context">>,
    <<"enterprise_nonce_cutover">>,
    <<"enterprise_receipt_cutover">>,
    <<"group_action_replay_ranges">>,
    <<"group_alias_member_context">>,
    <<"group_parent_departure_ready">>,
    <<"group_parent_departure_snapshot">>,
    <<"group_rejoin_context">>,
    <<"group_replay_ranges">>,
    <<"group_role_receipt">>,
    <<"hold_group_parent_authority">>,
    <<"leave_group">>,
    <<"remove_group_member">>,
    <<"parent_group_moderation_roles_ready">>,
    <<"peer_leave_status">>,
    <<"personal_group_scope_ready">>,
    <<"publish_enterprise_resource">>,
    <<"publish_group_parent_authority">>,
    <<"read_rtc_call">>,
    <<"record_personal_group_scope">>,
    <<"rejoin_group">>,
    <<"reserve_enterprise_nonce">>,
    <<"revision_fence">>,
    <<"revoke_group_parent_member">>,
    <<"s2c_group_recipient_status">>,
    <<"s2c_replay_refs">>,
    <<"set_group_member">>,
    <<"settle_external_enterprise_receipt">>,
    <<"supports_channel_admission">>,
    <<"supports_read_only_group_parent">>,
    <<"verify_cs_device_ack">>
]).

%% 内置只读诊断角色：仅放行不推进写状态/切区/租约/提醒变更的只读与校验 op。
-define(READ_ONLY_OPS, [
    <<"health">>,
    <<"overview">>,
    <<"list_partitions">>,
    <<"partition_cutover">>,
    <<"partition_head">>,
    <<"read_partition_page">>,
    <<"checkpoint_position">>,
    <<"get_event">>,
    <<"current_lease_versions">>,
    <<"check_c2c_lease">>,
    <<"check_session_lease">>,
    <<"verify_c2c_mutation">>,
    <<"c2c_projected_read_source_positions">>,
    <<"verify_recipient">>,
    <<"verify_s2c_device_ack">>,
    <<"verify_s2c_delete">>,
    <<"fenced_partition_progress">>,
    <<"c2c_read_source_positions">>,
    <<"peer_leave_status">>
]).

%% ===================================================================
%% Supervision
%% ===================================================================

-spec child_spec(term()) -> supervisor:child_spec().
child_spec(_) ->
    #{
        id => ?MODULE,
        start => {?MODULE, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [?MODULE]
    }.

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    case transport_config() of
        {ok, _Config} -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        disabled -> ignore
    end.

%% ===================================================================
%% gen_server: owns the listener; a linked acceptor process delivers sockets
%% ===================================================================

init([]) ->
    process_flag(trap_exit, true),
    {ok, Config} = transport_config(),
    _ = ensure_global_rate_table(),
    SslOpts = build_ssl_opts(Config),
    Port = maps:get(port, Config),
    case ssl:listen(Port, SslOpts) of
        {ok, Listener} ->
            %% acceptor 持有已 accept 的原始 socket 并完成 controlling_process
            %% 交接（ssl 要求当前 owner 调用）；gen_server 只持有 listener。
            Acceptor = spawn_link(fun() -> acceptor_loop(Listener, Config) end),
            {ok, #{listener => Listener, acceptor => Acceptor, config => Config,
                   inflight => #{}, reader_floor => unknown, observed_readers => #{}}};
        {error, Reason} ->
            {stop, {transport_listen_failed, Port, Reason}}
    end.

%% Local deployment-admin RPC; deliberately absent from the wire op registry.
%% The controller must first prove all old Backend slots and workers drained.
%% We also require the local transport to have no in-flight requests and a
%% single dedicated Journal member, so a competing reader cannot cross the
%% durable commit boundary. Multi-member transport fleets require a separate
%% distributed drain protocol and remain refused.
-spec install_reader_floor(pos_integer(), [binary()], [binary()], binary()) -> term().
install_reader_floor(Epoch, Cohort, Retiring, ReceiptDigest) ->
    gen_server:call(?MODULE, {install_reader_floor, Epoch, Cohort, Retiring, ReceiptDigest}, 15000).

%% Local trusted controller only, no web/mTLS op. Fingerprints are public
%% identity hashes, never private keys or certificate contents.
%% Local deployment controller only; never expose as transport op.
-spec install_system_reader_floor(pos_integer(), [binary()], [binary()], binary()) -> term().
install_system_reader_floor(Epoch, Cohort, Retiring, ReceiptDigest) ->
    gen_server:call(?MODULE, {install_system_reader_floor, Epoch, Cohort, Retiring, ReceiptDigest}, 15000).

-spec reader_floor_inventory() -> term().
reader_floor_inventory() ->
    gen_server:call(?MODULE, reader_floor_inventory, 6000).

%% Current caller must own a live mTLS reader ledger entry. Local Erlang
%% code is trusted; this admission query is not a wire operation.
active_reader() -> active_reader_check(any).
active_reader(Fingerprint,Epoch) -> active_reader_check({Fingerprint,Epoch}).
active_reader_check(Expected) ->
    try gen_server:call(?MODULE,{active_reader,Expected},1000) =:= true
    catch _:_ -> false end.

handle_call(reader_floor_inventory, _From, #{config := Config, observed_readers := Observed} = State) ->
    RoleMap = maps:get(roles,Config,#{}),
    Backend = lists:sort([Fp || {Fp,<<"backend">>} <- maps:to_list(RoleMap)]),
    {Floor, Updated} = current_reader_floor(State),
    {reply, #{floor=>Floor,backend_fingerprints=>Backend,
              observed_backend=>lists:sort([Fp || Fp <- maps:keys(Observed),lists:member(Fp,Backend)])},
     Updated};
handle_call({install_reader_floor, Epoch, Cohort, Retiring, ReceiptDigest}, _From,
            #{config := Config, inflight := Inflight} = State) ->
    Result = case {map_size(Inflight), imboy_journal_reader_floor:valid_cohort(Cohort) andalso
            imboy_journal_reader_floor:valid_retired(Retiring)} of
        {0, true} ->
            case {imboy_journal:health(), lists:all(fun(Fp) ->
                       role_for_cert(Fp, Config) =:= {ok, <<"backend">>} andalso
                       op_allowed(<<"backend">>, <<"c2g_attachment_write_ready">>, Config) andalso
                       op_allowed(<<"backend">>, <<"c2g_attachment_reader_identity">>, Config) andalso
                       op_allowed(<<"backend">>, <<"append_group_with_sequence">>, Config)
                   end, Cohort)} of
                {{ok, [Member], Member}, true} when element(2, Member) =:= node() ->
                    imboy_journal:install_c2g_reader_floor(Epoch, Cohort, Retiring, ReceiptDigest, 5000);
                _ -> {error, reader_floor_topology_or_cohort_unverified}
            end;
        {0, false} -> {error, invalid_reader_floor};
        _ -> {error, readers_inflight}
    end,
    %% A timeout is an unknown outcome. Drop the cached floor even on failure;
    %% subsequent requests must read the committed state again.
    {reply, Result, State#{reader_floor := unknown}};
handle_call({install_system_reader_floor, Epoch, Cohort, Retiring, ReceiptDigest}, _From,
            #{config := Config, inflight := Inflight} = State) ->
    Result = case {map_size(Inflight), imboy_journal_reader_floor:valid_cohort(Cohort) andalso
            imboy_journal_reader_floor:valid_retired(Retiring)} of
        {0, true} ->
            case {imboy_journal:health(), lists:all(fun(Fp) ->
                       role_for_cert(Fp, Config) =:= {ok, <<"backend">>} andalso
                       op_allowed(<<"backend">>, <<"enterprise_system_group_send_context">>, Config) andalso
                       op_allowed(<<"backend">>, <<"append_enterprise_system_group">>, Config) andalso
                       op_allowed(<<"backend">>, <<"enterprise_system_group_member_context">>, Config) andalso
                       op_allowed(<<"backend">>, <<"mutate_enterprise_system_group_members">>, Config) andalso
                       op_allowed(<<"backend">>, <<"enterprise_system_group_member_receipt">>,Config) andalso
                       op_allowed(<<"backend">>, <<"enterprise_system_group_member_publication">>,Config) andalso
                       op_allowed(<<"backend">>, <<"settle_enterprise_system_group_member_receipt">>,Config) andalso
                       op_allowed(<<"backend">>, <<"append_group_with_sequence">>, Config)
                   end, Cohort)} of
                {{ok, [Member], Member}, true} when element(2, Member) =:= node() ->
                    case imboy_journal:install_c2g_system_reader_floor(Epoch,Cohort,Retiring,ReceiptDigest,5000) of
                        {ok,ok,_}=Success ->
                            case imboy_journal:install_enterprise_group_member_control_floor(Epoch,ReceiptDigest,5000) of
                                {ok,ok,_}->Success;
                                MarkerError->MarkerError
                            end;
                        FloorError->FloorError
                    end;
                _ -> {error, reader_floor_topology_or_cohort_unverified}
            end;
        {0, false} -> {error, invalid_reader_floor};
        _ -> {error, readers_inflight}
    end,
    {reply, Result, State#{reader_floor := unknown}};
handle_call({active_reader,Expected},{Pid,_},#{inflight:=Inflight}=State) ->
    {Floor,Updated}=current_reader_floor(State),
    Allowed = case {maps:get(Pid,Inflight,undefined),Floor} of
        {{_,Fp,{active,Epoch}},#{schema:=5,epoch:=Epoch,cohort:=Cohort,retired:=Retired}} ->
            lists:member(Fp,Cohort) andalso not lists:member(Fp,Retired) andalso
            (Expected=:=any orelse Expected=:={Fp,Epoch});
        _ -> false
    end,
    {reply,Allowed,Updated};
handle_call({begin_reader, Fingerprint}, From, State) ->
    handle_call({begin_reader, Fingerprint, ordinary},From,State);
handle_call({begin_reader, Fingerprint, Purpose}, {Pid, _}, #{inflight := Inflight} = State) ->
    {Floor, FloorState} = current_reader_floor(State),
    Observed = maps:get(observed_readers,FloorState),
    Updated = FloorState#{observed_readers := Observed#{Fingerprint=>true}},
    case {maps:is_key(Pid, Inflight), Floor} of
        {false, legacy} ->
            Ref = erlang:monitor(process, Pid),
            {reply, {ok, legacy}, Updated#{inflight := Inflight#{Pid => {Ref,Fingerprint,legacy}}}};
        {false, #{epoch := Epoch, cohort := Cohort, retired := Retired}} ->
            case {lists:member(Fingerprint, Cohort), Purpose,lists:member(Fingerprint,Retired)} of
                {true,_,false} ->
                    Ref = erlang:monitor(process, Pid),
                    {reply, {ok, {active, Epoch}}, Updated#{inflight := Inflight#{Pid => {Ref,Fingerprint,{active, Epoch}}}}};
                {false,diagnostic,false} ->
                    Ref = erlang:monitor(process, Pid),
                    {reply, {ok, {diagnostic, Epoch}}, Updated#{inflight := Inflight#{Pid => {Ref,Fingerprint,{diagnostic, Epoch}}}}};
                {false,identity,false} ->
                    Ref = erlang:monitor(process, Pid),
                    {reply, {ok, {inactive, Epoch}}, Updated#{inflight := Inflight#{Pid => {Ref,Fingerprint,{inactive, Epoch}}}}};
                _ -> {reply, {error, <<"reader_admission_required">>}, Updated}
            end;
        _ -> {reply, {error, <<"reader_admission_unavailable">>}, Updated}
    end;
handle_call(_Request, _From, State) ->
    {reply, {error, bad_call}, State}.

handle_cast({end_reader, Pid}, State) ->
    {noreply, release_reader(Pid, State)};
handle_cast(_Msg, State) ->
    {noreply, State}.

%% Only the single dedicated local transport can commit floor changes. Cache
%% that monotone state in its owner process; never cache a multi-member view
%% and never convert unknown to legacy.
current_reader_floor(#{reader_floor := Cached} = State) ->
    case {application:get_env(imboy_journal, mode, single), Cached} of
        {single, legacy} -> {legacy, State};
        {single, #{epoch := _}} -> {Cached, State};
        _ ->
            case imboy_journal:c2g_reader_floor_status(1000) of
                {ok, Floor, _} ->
                    {Floor, State#{reader_floor := Floor}};
                _ -> {unknown, State#{reader_floor := unknown}}
            end
    end.

release_reader(Pid, #{inflight := Inflight} = State) ->
    case maps:take(Pid, Inflight) of
        {{Ref,_,_}, Next} ->
            erlang:demonitor(Ref, [flush]),
            State#{inflight := Next};
        error -> State
    end.

handle_info({'EXIT', Acceptor, Reason}, #{acceptor := Acceptor, listener := Listener} = State) ->
    logger:warning("imboy_journal_transport acceptor exited: ~p", [Reason]),
    NewAcceptor = spawn_link(fun() -> acceptor_loop(Listener, maps:get(config, State)) end),
    {noreply, State#{acceptor => NewAcceptor}};
handle_info({'DOWN', Ref, process, Pid, _}, #{inflight := Inflight} = State) ->
    case maps:get(Pid, Inflight, undefined) of
        {Ref,_,_} -> {noreply, release_reader(Pid, State)};
        _ -> {noreply, State}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{listener := Listener}) ->
    _ =
        try
            ssl:close(Listener)
        catch
            _:_ -> ok
        end,
    ok;
terminate(_Reason, _State) ->
    ok.

acceptor_loop(Listener, Config) ->
    case ssl:transport_accept(Listener) of
        {ok, Socket} ->
            Pid = spawn(fun() -> serve_connection(Socket, Config) end),
            case ssl:controlling_process(Socket, Pid) of
                ok ->
                    Pid ! go;
                {error, NotOwner} ->
                    logger:warning(
                        "imboy_journal_transport controlling_process failed: ~p", [NotOwner]
                    ),
                    _ =
                        try
                            ssl:close(Socket)
                        catch
                            _:_ -> ok
                        end
            end,
            acceptor_loop(Listener, Config);
        {error, closed} ->
            ok;
        {error, Reason} ->
            logger:warning("imboy_journal_transport accept error: ~p", [Reason]),
            timer:sleep(200),
            acceptor_loop(Listener, Config)
    end.

%% ===================================================================
%% Connection serving (spawned per connection)
%% ===================================================================

serve_connection(Socket, Config) ->
    try
        serve_connection1(Socket, Config)
    catch
        Class:Reason:Stack ->
            logger:warning(
                "imboy_journal_transport connection crashed class=~ts reason=~200P at=~200P",
                [atom_to_binary(Class, utf8), Reason, Stack, 5]
            ),
            _ =
                try
                    ssl:close(Socket)
                catch
                    _:_ -> ok
                end
    end.

serve_connection1(Socket, Config) ->
    receive
        go -> ok
    after 5000 -> ok
    end,
    case ssl:handshake(Socket, ?HANDSHAKE_TIMEOUT_MS) of
        {ok, Conn} ->
            case peer_role(Conn, Config) of
                {ok, Role, Fingerprint} ->
                    serve_loop(Conn, Config, Role, Fingerprint, #{}, <<>>);
                {error, Code} ->
                    reply_raw(Conn, #{
                        v => ?PROTOCOL_VERSION,
                        req => <<>>,
                        ok => false,
                        error => Code,
                        result_unknown => false
                    }),
                    ssl:close(Conn)
            end;
        {error, Handshake} ->
            logger:warning("imboy_journal_transport server handshake failed: ~200P", [Handshake, 10]),
            ssl:close(Socket)
    end.

%% 限流窗口状态（Buckets）必须贯穿 serve_loop 递归，否则固定窗口计数每
%% 请求清零、deny 分支不可达（review R1）。先在单连接预算检查，再查跨连接
%% 共享的 ETS 全局 per-role 预算，任一超限即拒绝且执行前拦截。
%% Rate-limit bucket state must thread through serve_loop recursion. The
%% per-connection budget is checked first, then the cross-connection global
%% per-role budget in ETS; either limit rejects before the op executes.
serve_loop(Conn, Config, Role, Fingerprint, Buckets, Buf) ->
    MaxBytes = erlang:max(1024, maps:get(max_request_bytes, Config, ?DEFAULT_MAX_REQUEST_BYTES)),
    MaxRespBytes = erlang:max(
        1024, maps:get(max_response_bytes, Config, ?DEFAULT_MAX_RESPONSE_BYTES)
    ),
    case request_line(Conn, Buf, MaxBytes) of
        {ok, Line, RestBuf} ->
            {LocalVerdict, NextBuckets} = check_rate(Role, Buckets, Config),
            Verdict =
                case LocalVerdict of
                    allow -> check_global_rate(Role, Config);
                    {deny, _} = Deny -> Deny
                end,
            case Verdict of
                allow ->
                    serve_reader_request(Conn, Line, Config, Role, Fingerprint, MaxRespBytes);
                {deny, RetryAfterMs} ->
                    reply_raw(Conn, #{
                        v => ?PROTOCOL_VERSION,
                        req => request_id(Line),
                        ok => false,
                        error => <<"rate_limited">>,
                        result_unknown => false,
                        retry_after_ms => RetryAfterMs
                    }, MaxRespBytes)
            end,
            serve_loop(Conn, Config, Role, Fingerprint, NextBuckets, RestBuf);
        {error, too_large} ->
            reply_raw(
                Conn,
                #{
                    v => ?PROTOCOL_VERSION,
                    req => <<>>,
                    ok => false,
                    error => <<"too_large">>,
                    result_unknown => false
                },
                MaxRespBytes
            ),
            ssl:close(Conn);
        {error, _Other} ->
            ssl:close(Conn)
    end.

%% 行读前提：套接字 {active, false} 且 {packet, raw}。在自有缓冲区里增量找
%% 换行符，未遇换行累计字节一旦超过 MaxBytes 立即拒绝（不再像 packet=line
%% 那样先把整行无界读进内存）。缓冲跨请求保留以支持同帧多行流水请求。
%% Socket is {active, false} and {packet, raw}: scan our own bounded buffer
%% incrementally and reject as soon as buffered bytes without a newline
%% exceed MaxBytes. Leftover bytes are threaded to the next request.
request_line(Conn, Buf, MaxBytes) ->
    case take_line(Buf, MaxBytes) of
        {ok, Line, Rest} ->
            {ok, Line, Rest};
        too_large ->
            {error, too_large};
        need_more ->
            case ssl:recv(Conn, 0, ?HANDSHAKE_TIMEOUT_MS) of
                {ok, Chunk} when is_binary(Chunk), byte_size(Chunk) > 0 ->
                    request_line(Conn, <<Buf/binary, Chunk/binary>>, MaxBytes);
                {ok, <<>>} ->
                    {error, closed};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

take_line(Buf, MaxBytes) ->
    case binary:match(Buf, <<"\n">>) of
        {Pos, _} when Pos + 1 =< MaxBytes ->
            <<Line:Pos/binary, _Nl:1/binary, Rest/binary>> = Buf,
            {ok, Line, Rest};
        {_Pos, _} ->
            %% 首行（含换行符）已超 MaxBytes —— 立即拒绝，不再继续读。
            too_large;
        nomatch ->
            case byte_size(Buf) > MaxBytes of
                true -> too_large;
                false -> need_more
            end
    end.

request_id(Line) ->
    try json:decode(Line) of
        #{<<"req">> := Id} when is_binary(Id) -> Id;
        _ -> <<>>
    catch
        _:_ -> <<>>
    end.

reply_raw(Conn, Map) ->
    reply_raw(Conn, Map, ?DEFAULT_MAX_RESPONSE_BYTES).

reply_raw(Conn, Map, MaxRespBytes) ->
    _ = ssl:send(Conn, [encode_reply_line(Map, MaxRespBytes), <<"\n">>]),
    ok.

%% 回包编码兜底与响应行尺寸硬上限：任何未预料的不可编码 term 或超大响应都
%% 不能崩掉连接进程或把超大帧塞进共享链路。response_too_large 发生在 op
%% 已执行之后，必须标 result_unknown=true（客户端按 timeout/未知结果处理，
%% 绝不误判为未提交）。
%% Encode boundary backstop and hard response line cap. response_too_large
%% is emitted after the op ran, so it carries result_unknown=true and the
%% client settles it as unknown outcome rather than not-committed.
encode_reply_line(Map, MaxRespBytes) ->
    Bin =
        try
            iolist_to_binary(json:encode(Map))
        catch
            _:_ ->
                iolist_to_binary(
                    json:encode(
                        response_failure(
                            Map,
                            <<"response_encode_failed">>,
                            false
                        )
                    )
                )
        end,
    Limit = erlang:max(1024, MaxRespBytes),
    case byte_size(Bin) =< Limit of
        true ->
            Bin;
        false ->
            iolist_to_binary(
                json:encode(response_failure(Map, <<"response_too_large">>, true))
            )
    end.

response_failure(Map, Code, ResultUnknown) ->
    ReqId =
        case maps:get(req, Map, undefined) of
            R when is_binary(R) -> R;
            _ -> <<>>
        end,
    #{
        v => ?PROTOCOL_VERSION,
        req => ReqId,
        ok => false,
        error => Code,
        result_unknown => ResultUnknown
    }.

%% Keep the admission lease until the response has been sent. The controller
%% refuses to change the floor while any such request remains outstanding.
serve_reader_request(Conn, Line, Config, Role, Fingerprint, MaxRespBytes) ->
    Owner = whereis(?MODULE),
    Purpose = case {Role,parse_request(Line)} of
        {<<"read_only">>,{ok,_,Op,_}} when Op =:= <<"health">>; Op =:= <<"overview">> -> diagnostic;
        {_,{ok,_,<<"c2g_attachment_reader_identity">>,_}} -> identity;
        _ -> ordinary
    end,
    case gen_server:call(Owner, {begin_reader, Fingerprint, Purpose}, 6000) of
        {ok, Admission} ->
            try
                Response = dispatch_reader(Line, Config, Role, Fingerprint, Admission),
                %% If the transport owner died/restarted during this request,
                %% its drain ledger was lost; suppress the result rather than
                %% releasing a potentially incompatible response.
                case whereis(?MODULE) =:= Owner of
                    true -> reply_raw(Conn, Response, MaxRespBytes);
                    false -> ssl:close(Conn), exit(transport_owner_changed)
                end
            after
                gen_server:cast(Owner, {end_reader, self()})
            end;
        {error, Code} ->
            reply_raw(Conn, failure(request_id(Line), Code), MaxRespBytes)
    end.

peer_role(Conn, Config) ->
    case ssl:peercert(Conn) of
        {ok, Der} ->
            Fingerprint = binary:encode_hex(crypto:hash(sha256, Der), lowercase),
            case role_for_cert(Fingerprint, Config) of
                {ok, Role} -> {ok, Role, Fingerprint};
                Error -> Error
            end;
        {error, no_peercert} ->
            {error, <<"no_client_cert">>};
        {error, _} ->
            {error, <<"peer_cert_unavailable">>}
    end.

%% ===================================================================
%% Identity
%% ===================================================================

%% Static config lookup: lowercase sha256 hex fingerprint -> role binary.
-spec role_for_cert(binary(), map()) -> {ok, binary()} | {error, binary()}.
role_for_cert(Fingerprint, Config) when is_binary(Fingerprint), byte_size(Fingerprint) =:= 64 ->
    Roles = maps:get(roles, Config, #{}),
    case maps:find(Fingerprint, Roles) of
        {ok, Role} when is_binary(Role), byte_size(Role) > 0 -> {ok, Role};
        _ -> {error, <<"role_refused">>}
    end;
role_for_cert(_, _) ->
    {error, <<"role_refused">>}.

%% ===================================================================
%% Rate limit (per role per connection, in-process fixed window, MVP scope)
%% ===================================================================

%% {allow, NewBuckets} | {{deny, RetryAfterMs}, NewBuckets}
-spec check_rate(binary(), map(), map()) -> {allow, map()} | {{deny, pos_integer()}, map()}.
check_rate(Role, Buckets, _Config) when is_binary(Role), is_map(Buckets) ->
    %% OTP 28+：application:get_env/3 的缺省值直接返回（不包 {ok, _}），
    %% 与本仓其他消费点（imboy_journal_disk_guard 等）同一用法。
    Limit = application:get_env(
        imboy_journal,
        transport_rate_limit,
        #{
            window_ms => ?DEFAULT_RATE_WINDOW_MS,
            max_requests => ?DEFAULT_RATE_MAX_REQUESTS
        }
    ),
    WindowMs = maps:get(window_ms, Limit, ?DEFAULT_RATE_WINDOW_MS),
    Max = maps:get(max_requests, Limit, ?DEFAULT_RATE_MAX_REQUESTS),
    Now = erlang:monotonic_time(millisecond),
    {WindowStart, Count} =
        case maps:find(Role, Buckets) of
            {ok, {Start, C}} -> {Start, C};
            error -> {Now, 0}
        end,
    if
        Now - WindowStart >= WindowMs ->
            {allow, maps:put(Role, {Now, 1}, prune(Buckets, Now, WindowMs * 8))};
        Count < Max ->
            {allow, maps:put(Role, {WindowStart, Count + 1}, Buckets)};
        true ->
            {{deny, WindowMs - (Now - WindowStart) + 1}, Buckets}
    end;
check_rate(_, Buckets, _Config) ->
    {{deny, ?DEFAULT_RATE_WINDOW_MS}, Buckets}.

prune(Buckets, Now, StaleMs) when map_size(Buckets) > 64 ->
    maps:filter(fun(_, {Start, _}) -> Now - Start =< StaleMs end, Buckets);
prune(Buckets, _Now, _StaleMs) ->
    Buckets.

%% ===================================================================
%% Cross-connection global per-role rate budget (ETS fixed window)
%% ===================================================================

%% 固定窗口键 {Role, WindowIndex}，用 ets:update_counter 原子递增，无需跨
%% 进程锁。表由长生命周期的 transport listener gen_server 在 init 创建并
%% 持有（连接进程退出不影响表存活）；单测直接调用时惰性兜底创建。
%% Fixed-window keys {Role, WindowIndex} are incremented atomically via
%% ets:update_counter. The table is owned by the long-lived listener
%% gen_server (created in init/1); lazy creation here only backstops tests.
-spec check_global_rate(binary(), map()) -> allow | {deny, pos_integer()}.
check_global_rate(Role, _Config) when is_binary(Role) ->
    Limit = application:get_env(imboy_journal, transport_global_rate_limit, #{}),
    WindowMs = maps:get(window_ms, Limit, ?DEFAULT_GLOBAL_RATE_WINDOW_MS),
    Max = maps:get(max_requests, Limit, ?DEFAULT_GLOBAL_RATE_MAX_REQUESTS),
    case Max of
        infinity ->
            allow;
        _ when is_integer(Max), Max >= 0, is_integer(WindowMs), WindowMs > 0 ->
            Now = erlang:monotonic_time(millisecond),
            BucketIdx = Now div WindowMs,
            IntoWindow = Now - BucketIdx * WindowMs,
            Tab = ensure_global_rate_table(),
            Key = {Role, BucketIdx},
            Count = ets:update_counter(Tab, Key, {2, 1}, {Key, 0}),
            case Count of
                1 -> prune_global_buckets(Tab, Role, BucketIdx);
                _ -> ok
            end,
            case Count =< Max of
                true -> allow;
                false -> {deny, erlang:max(1, WindowMs - IntoWindow + 1)}
            end;
        _ ->
            %% 非法限流配置 fail-closed，与连接内 check_rate 一致。
            {deny, ?DEFAULT_GLOBAL_RATE_WINDOW_MS}
    end;
check_global_rate(_, _Config) ->
    {deny, ?DEFAULT_GLOBAL_RATE_WINDOW_MS}.

prune_global_buckets(Tab, Role, BucketIdx) ->
    _ = ets:select_delete(Tab, [
        {{{Role, '$1'}, '$2'}, [{'<', '$1', BucketIdx - 1}], [true]}
    ]),
    ok.

ensure_global_rate_table() ->
    case ets:whereis(?GLOBAL_RATE_TABLE) of
        undefined ->
            try
                ets:new(?GLOBAL_RATE_TABLE, [
                    named_table,
                    public,
                    set,
                    {read_concurrency, true},
                    {write_concurrency, true}
                ])
            catch
                error:badarg -> ?GLOBAL_RATE_TABLE
            end;
        _Tid ->
            ?GLOBAL_RATE_TABLE
    end.

%% ===================================================================
%% Request parsing and dispatch
%% ===================================================================

%% Parse one request line into {ok, RequestId, Op, Args} | {error, Code}.
-spec parse_request(binary()) ->
    {ok, binary(), binary(), map()} | {error, binary()}.
parse_request(Line) when is_binary(Line) ->
    try json:decode(Line) of
        #{<<"v">> := ?PROTOCOL_VERSION, <<"req">> := ReqId, <<"op">> := Op, <<"args">> := Args} when
            is_binary(ReqId), byte_size(ReqId) =< 128, is_binary(Op), is_map(Args)
        ->
            case lists:member(Op, [<<"projection_witness">>, <<"projection_binding">>, <<"projection_progress">>, <<"projection_submit">> | ?OPS]) of
                true -> {ok, ReqId, Op, Args};
                false -> {error, <<"unknown_op">>}
            end;
        #{<<"v">> := Other} when is_integer(Other), Other =/= ?PROTOCOL_VERSION ->
            {error, <<"bad_version">>};
        _ ->
            {error, <<"bad_request">>}
    catch
        _:_ -> {error, <<"bad_request">>}
    end;
parse_request(_) ->
    {error, <<"bad_request">>}.

%% 单次解析 / parse once：成功路径不需要预先 request_id（parse_request 已
%% 返回）；仅解析失败时尽力取回请求 ID 供客户端关联。
%% Review R5: parse the line once; the request id is only recovered
%% best-effort on the failure path for client-side correlation.
dispatch(Line, Config, Role) ->
    DeadlineMax = maps:get(deadline_max_ms, Config, ?DEFAULT_DEADLINE_MAX_MS),
    case parse_request(Line) of
        {ok, ReqId, Op, Args} ->
            case op_allowed(Role, Op, Config) of
                false ->
                    failure(ReqId, <<"forbidden_for_role">>);
                true ->
                    case decode_op(Op, Args, DeadlineMax) of
                        {ok, Call} -> run_op(ReqId, Op, Call);
                        {error, Code} -> failure(ReqId, Code)
                    end
            end;
        {error, Code} ->
            failure(request_id(Line), Code)
    end.

%% Fingerprint and reader epoch are never accepted from the wire.
dispatch_reader(Line, Config, Role, Fingerprint, Admission) ->
    case parse_request(Line) of
        {ok, ReqId, <<"c2g_attachment_reader_identity">> = Op, Args} ->
            case op_allowed(Role, Op, Config) andalso valid_reader_probe(Args) of
                true -> etf_success(ReqId, {ok,Fingerprint,Admission});
                false -> failure(ReqId, <<"forbidden_for_role">>)
            end;
        {ok, ReqId, <<"c2g_attachment_write_ready">> = Op, Args} ->
            case op_allowed(Role, Op, Config) andalso valid_reader_probe(Args) of
                true -> etf_success(ReqId, case Admission of {active,_}->true; _->false end);
                false -> failure(ReqId, <<"forbidden_for_role">>)
            end;
        {ok, ReqId, <<"enterprise_system_group_member_context">> = Op, Args} ->
            case {Role =:= <<"backend">> andalso op_allowed(Role,Op,Config),Admission,
                  decode_op(Op,Args,maps:get(deadline_max_ms,Config,?DEFAULT_DEADLINE_MAX_MS))} of
                {true,{active,ReaderEpoch},{ok,{enterprise_system_group_member_context,Command,Timeout}}}->
                    run_op(ReqId,Op,{enterprise_system_group_member_context_with_reader_epoch,
                        Command,Fingerprint,ReaderEpoch,Timeout});
                {false,_,_}->failure(ReqId,<<"forbidden_for_role">>);
                {true,_,{error,Code}}->failure(ReqId,Code);
                _->failure(ReqId,<<"reader_admission_required">>)
            end;
        {ok, ReqId, <<"mutate_enterprise_system_group_members">> = Op, Args} ->
            case {Role =:= <<"backend">> andalso op_allowed(Role,Op,Config),Admission,
                  decode_op(Op,Args,maps:get(deadline_max_ms,Config,?DEFAULT_DEADLINE_MAX_MS))} of
                {true,{active,ReaderEpoch},{ok,{mutate_enterprise_system_group_members,Command,Receipt,Events,Timeout}}}->
                    run_op(ReqId,Op,{mutate_enterprise_system_group_members_with_reader_epoch,
                        Command,Receipt,Events,Fingerprint,ReaderEpoch,Timeout});
                {false,_,_}->failure(ReqId,<<"forbidden_for_role">>);
                {true,_,{error,Code}}->failure(ReqId,Code);
                _->failure(ReqId,<<"reader_admission_required">>)
            end;
        {ok, ReqId, <<"enterprise_system_group_send_context">> = Op, Args} ->
            case {Role =:= <<"backend">> andalso op_allowed(Role, Op, Config), Admission} of
                {true,{active,_}} ->
                    case decode_op(Op, Args, maps:get(deadline_max_ms, Config, ?DEFAULT_DEADLINE_MAX_MS)) of
                        {ok, Call} -> run_op(ReqId, Op, Call);
                        {error, Code} -> failure(ReqId, Code)
                    end;
                {false,_} -> failure(ReqId, <<"forbidden_for_role">>);
                _ -> failure(ReqId, <<"reader_admission_required">>)
            end;
        {ok, ReqId, <<"append_enterprise_system_group">> = Op, Args} ->
            case {Role =:= <<"backend">> andalso op_allowed(Role, Op, Config),
                  decode_op(Op, Args, maps:get(deadline_max_ms, Config, ?DEFAULT_DEADLINE_MAX_MS))} of
                {true, {ok, {append_enterprise_system_group, Event, Group, Epoch, Proof, Authority, Timeout}}} ->
                    case Admission of
                        {active, ReaderEpoch} ->
                            run_op(ReqId, Op, {append_enterprise_system_group_with_reader_epoch,
                                Event, Group, Epoch, Proof, Authority, Fingerprint, ReaderEpoch, Timeout});
                        _ -> failure(ReqId, <<"reader_admission_required">>)
                    end;
                {false,_} -> failure(ReqId, <<"forbidden_for_role">>);
                {true,{error,Code}} -> failure(ReqId, Code)
            end;
        {ok, ReqId, <<"append_group_with_sequence">> = Op, Args} ->
            case {op_allowed(Role, Op, Config),
                  decode_op(Op, Args, maps:get(deadline_max_ms, Config, ?DEFAULT_DEADLINE_MAX_MS))} of
                {false, _} -> failure(ReqId, <<"forbidden_for_role">>);
                {true, {ok, {append_group_with_sequence, #{schema_version := 4}=Event,
                             Group, Epoch, MV, Proof, Timeout}}} ->
                    case Admission of
                        {active, ReaderEpoch} ->
                            run_op(ReqId, Op, {append_group_with_reader_epoch, Event, Group,
                                Epoch, MV, Proof, Fingerprint, ReaderEpoch, Timeout});
                        _ -> failure(ReqId, <<"reader_admission_required">>)
                    end;
                {true, {ok, Call}} -> run_op(ReqId, Op, Call);
                {true, {error, Code}} -> failure(ReqId, Code)
            end;
        _ -> dispatch(Line, Config, Role)
    end.

valid_reader_probe(Args) when is_map(Args) ->
    case Args of
        #{} when map_size(Args) =:= 0 -> true;
        #{<<"timeout_ms">> := N} when map_size(Args) =:= 1, is_integer(N), N > 0 -> true;
        _ -> false
    end;
valid_reader_probe(_) -> false.

%% Per-role op authorization. Config supports:
%%   role_ops:     #{RoleBin => [OpBin...]}  — explicit allowlist override
%%   role_deny_ops: #{RoleBin => [OpBin...]} — additional per-role denylist
%% Defaults when role_ops has no entry:
%%   backend   -> ?OPS (all ops audited as called by Backend runtime)
%%   read_only -> ?READ_ONLY_OPS
%%   any other -> [] (fail-closed; cert role must be provisioned explicitly)
-spec op_allowed(term(), term(), term()) -> boolean().
op_allowed(Role,Op,_Config) when Role=/=<<"backend">>,
    (Op=:=<<"ensure_enterprise_lease_versions_at">> orelse
     Op=:=<<"enterprise_system_group_member_context">> orelse
     Op=:=<<"mutate_enterprise_system_group_members">> orelse
     Op=:=<<"enterprise_system_group_member_receipt">> orelse
     Op=:=<<"enterprise_system_group_member_publication">> orelse Op=:=<<"settle_enterprise_system_group_member_receipt">>)->false;
op_allowed(Role, Op, Config) when
    is_binary(Role), is_binary(Op), is_map(Config)
->
    RoleOps =
        case maps:get(role_ops, Config, #{}) of
            M when is_map(M) -> M;
            _ -> #{}
        end,
    BaseAllow =
        case maps:find(Role, RoleOps) of
            {ok, List} when is_list(List) -> lists:member(Op, List);
            {ok, _} -> false;
            error -> lists:member(Op, default_role_ops(Role))
        end,
    DenyOps =
        case maps:get(role_deny_ops, Config, #{}) of
            DM when is_map(DM) -> DM;
            _ -> #{}
        end,
    Denied =
        case maps:find(Role, DenyOps) of
            {ok, DList} when is_list(DList) -> lists:member(Op, DList);
            _ -> false
        end,
    BaseAllow andalso not Denied andalso activation_prerequisites_allowed(Role, Op, Config);
op_allowed(_, _, _) ->
    false.

%% Advertising a capability must not conceal a per-certificate/config denial
%% of any operation in the actual strict activation sequence.
%% The typed issuance operation may not bypass an existing lease-control deny.
activation_prerequisites_allowed(Role, <<"ensure_enterprise_lease_versions_at">>, Config) ->
    op_allowed(Role, <<"ensure_lease_versions">>, Config);
activation_prerequisites_allowed(Role, <<"append_owned_c2c_with_revisions">>, Config) ->
    op_allowed(Role,<<"append_owned_c2c">>,Config);
activation_prerequisites_allowed(Role, <<"supports_personal_group_activation">>, Config) ->
    lists:all(fun(Op) -> op_allowed(Role, Op, Config) end, [
        <<"activate_group_baseline">>, <<"record_personal_group_scope">>,
        <<"bind_group_moderation_roles">>
    ]);
activation_prerequisites_allowed(Role, <<"supports_workspace_group_activation">>, Config) ->
    lists:all(fun(Op) -> op_allowed(Role, Op, Config) end, [
        <<"supports_read_only_group_parent">>,
        <<"activate_parent_group_baseline">>,
        <<"publish_group_parent_authority">>,
        <<"partition_cutover">>,
        <<"group_parent_departure_ready">>,
        <<"check_group_parent_authority">>,
        <<"parent_group_moderation_roles_ready">>,
        <<"bind_parent_group_moderation_roles">>
    ]);
activation_prerequisites_allowed(_, _, _) ->
    true.

default_role_ops(<<"backend">>) -> ?OPS;
default_role_ops(<<"read_only">>) -> ?READ_ONLY_OPS;
default_role_ops(_) -> [].

%% ===================================================================
%% Contract codec: JSON args -> exact facade terms (fail-closed)
%% ===================================================================

%% Rebuild the exact call shape for each whitelisted op. Unknown keys are
%% dropped by construction (never forwarded to the facade).
-spec decode_op(binary(), map(), pos_integer()) -> {ok, term()} | {error, binary()}.
decode_op(Op, Args, Max) when Op =:= <<"projection_witness">>; Op =:= <<"projection_binding">>; Op =:= <<"projection_progress">>; Op =:= <<"projection_submit">> ->
    case imboy_journal_projection_wire:decode(Op, Args) of
        {ok, Call} -> {ok, {projection_wire, Call, min(5000, Max)}};
        Error -> Error
    end;
decode_op(<<"health">>, _Args, _DeadlineMax) ->
    {ok, {health}};
decode_op(<<"overview">>, _Args, _DeadlineMax) ->
    {ok, {overview}};
decode_op(<<"list_partitions">>, _Args, _DeadlineMax) ->
    {ok, {list_partitions}};
decode_op(<<"check_c2c_lease">>, Args, DeadlineMax) ->
    case proof_arg(c2c_send, Args) of
        {ok, Proof} -> {ok, {check_c2c_lease, Proof, deadline_arg(Args, DeadlineMax)}};
        {error, _} = E -> E
    end;
decode_op(<<"check_session_lease">>, Args, DeadlineMax) ->
    case proof_arg(session, Args) of
        {ok, Proof} -> {ok, {check_session_lease, Proof, deadline_arg(Args, DeadlineMax)}};
        {error, _} = E -> E
    end;
decode_op(<<"current_lease_versions">>, Args, DeadlineMax) ->
    case identity_arg(Args) of
        {ok, {Aud, Identity}} ->
            {ok, {current_lease_versions, Aud, Identity, deadline_arg(Args, DeadlineMax)}};
        {error, _} = E ->
            E
    end;
decode_op(<<"ensure_lease_versions">>, Args, DeadlineMax) ->
    case identity_arg(Args) of
        {ok, {Aud, Identity}} ->
            {ok, {ensure_lease_versions, Aud, Identity, deadline_arg(Args, DeadlineMax)}};
        {error, _} = E ->
            E
    end;
decode_op(<<"ensure_enterprise_lease_versions_at">>, Args, DeadlineMax) ->
    case {maps:keys(Args) -- [<<"aud">>, <<"identity">>, <<"timeout_ms">>], identity_arg(Args)} of
        {[], {ok, {Aud, #{device := <<"enterprise-http:v1">>} = Identity}}} ->
            Wire = maps:get(<<"identity">>, Args),
            case map_size(Wire) =:= map_size(Identity) andalso imboy_journal_lease:valid_identity(Aud, Identity) of
                true -> {ok, {ensure_enterprise_lease_versions_at, Aud, Identity, deadline_arg(Args, DeadlineMax)}};
                false -> {error, <<"bad_request">>}
            end;
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"activate_partition_cutover">>, Args, DeadlineMax) ->
    Key = bin_arg(Args, <<"partition_key">>),
    Tenant = bin_arg(Args, <<"tenant">>),
    Epoch = epoch_value_arg(Args, <<"epoch">>),
    JournalStart = seq_arg(Args, <<"journal_start_seq">>),
    ConvStart = seq_arg(Args, <<"conv_start_seq">>),
    HighWater = seq_arg(Args, <<"legacy_high_water_seq">>),
    case {Key, Tenant, Epoch} of
        {<<>>, _, _} ->
            {error, <<"bad_request">>};
        {_, <<>>, _} ->
            {error, <<"bad_request">>};
        {_, _, 0} ->
            {error, <<"bad_request">>};
        _ ->
            {ok,
                {activate_partition_cutover, Key, Tenant, Epoch, JournalStart, ConvStart, HighWater,
                    deadline_arg(Args, DeadlineMax)}}
    end;
decode_op(<<"partition_cutover">>, Args, DeadlineMax) ->
    case bin_arg(Args, <<"partition_key">>) of
        <<>> -> {error, <<"bad_request">>};
        Key -> {ok, {partition_cutover, Key, deadline_arg(Args, DeadlineMax)}}
    end;
decode_op(<<"partition_head">>, Args, DeadlineMax) ->
    case bin_arg(Args, <<"partition_key">>) of
        <<>> -> {error, <<"bad_request">>};
        Key -> {ok, {partition_head, Key, deadline_arg(Args, DeadlineMax)}}
    end;
decode_op(<<"read_partition_page">>, Args, DeadlineMax) ->
    Key = bin_arg(Args, <<"partition_key">>),
    From = seq_arg(Args, <<"from_seq">>),
    Limit0 = seq_arg(Args, <<"limit">>),
    Limit = max(1, min(Limit0, ?MAX_READ_PAGE_LIMIT)),
    case Key of
        <<>> -> {error, <<"bad_request">>};
        _ -> {ok, {read_partition_page, Key, From, Limit, deadline_arg(Args, DeadlineMax)}}
    end;
decode_op(<<"checkpoint_position">>, Args, _DeadlineMax) ->
    Consumer = bin_arg(Args, <<"consumer">>),
    Key = bin_arg(Args, <<"partition_key">>),
    case {Consumer, Key} of
        {<<>>, _} -> {error, <<"bad_request">>};
        {_, <<>>} -> {error, <<"bad_request">>};
        _ -> {ok, {checkpoint_position, Consumer, Key}}
    end;
decode_op(<<"checkpoint">>, Args, DeadlineMax) ->
    Consumer = bin_arg(Args, <<"consumer">>),
    Key = bin_arg(Args, <<"partition_key">>),
    Through = seq_arg(Args, <<"through_seq">>),
    case {Consumer, Key} of
        {<<>>, _} -> {error, <<"bad_request">>};
        {_, <<>>} -> {error, <<"bad_request">>};
        _ -> {ok, {checkpoint, Consumer, Key, Through, deadline_arg(Args, DeadlineMax)}}
    end;
decode_op(<<"append_owned_c2c_with_revisions">>, Args, DeadlineMax) ->
    Marked=maps:get(<<"event">>,Args,#{}),
    case {event_arg(Args),epoch_arg(Args),proof_arg(c2c_send,Args),
          etf_term_arg(Args,<<"expected_revisions_b64">>),Marked} of
        {{ok,E},{ok,Epoch},{ok,Proof},{ok,Expected},#{<<"revision_preconditions_required">>:=true}}
            when not is_map_key(<<"revision_precondition_digest">>,Marked) ->
            case imboy_journal_revision_fence:valid_expected(Expected) of
                true -> {ok,{append_owned_c2c_with_revisions,E#{revision_preconditions_required=>true},
                    Epoch,Proof,Expected,deadline_arg(Args,DeadlineMax)}};
                false -> {error,<<"bad_request">>}
            end;
        _ -> {error,<<"bad_request">>}
    end;
decode_op(<<"append_owned_c2c">>, #{<<"event">>:=E}, _)
    when is_map_key(<<"revision_preconditions_required">>,E);
         is_map_key(<<"revision_precondition_digest">>,E) ->
    {error,<<"bad_request">>};
decode_op(<<"append_owned_c2c">>, Args, DeadlineMax) ->
    case {event_arg(Args), epoch_arg(Args), proof_arg(c2c_send, Args)} of
        {{ok, Event}, {ok, Epoch}, {ok, Proof}} ->
            {ok, {append_owned_c2c, Event, Epoch, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
%% facade 的 guard 是 valid_proof(session, Proof) 且 Limit =< 64：
%% 补拉以设备会话身份回放、并返回该设备的确认态。
%% The facade guard is valid_proof(session, Proof) with Limit =< 64: replay
%% runs under the device's session lease and returns that device's
%% confirmation state.
decode_op(<<"c2c_replay_refs">>, Args, DeadlineMax) ->
    case proof_arg(session, Args) of
        {ok, Proof} ->
            After = non_neg_int_arg(Args, <<"after">>),
            Limit = min(non_neg_int_arg(Args, <<"limit">>), ?MAX_REPLAY_PAGE_LIMIT),
            {ok, {c2c_replay_refs, Proof, After, max(1, Limit), deadline_arg(Args, DeadlineMax)}};
        {error, _} = E ->
            E
    end;
decode_op(<<"confirmed_c2c_devices">>, Args, DeadlineMax) ->
    Target = bin_arg(Args, <<"target">>),
    Tenant = bin_arg(Args, <<"tenant">>),
    %% facade guard: is_integer(Actor), Actor > 0 —— 接收方是 TSID 整数，不是 binary。
    %% Facade guard: is_integer(Actor), Actor > 0 — the recipient is a TSID.
    To = epoch_value_arg(Args, <<"to">>),
    Devices = bin_list_arg(Args, <<"devices">>),
    case {Target, Tenant, To, Devices} of
        {<<>>, _, _, _} ->
            {error, <<"bad_request">>};
        {_, <<>>, _, _} ->
            {error, <<"bad_request">>};
        {_, _, 0, _} ->
            {error, <<"bad_request">>};
        {_, _, _, []} ->
            {error, <<"bad_request">>};
        _ ->
            {ok,
                {confirmed_c2c_devices, Target, Tenant, To, Devices,
                    deadline_arg(Args, DeadlineMax)}}
    end;
%% facade guard 是 valid_proof(session, Proof)：设备 ACK 以会话租约提交。
%% Facade guard is valid_proof(session, Proof): device ACKs commit under the session lease.
decode_op(<<"append_c2c_message_ack">>, Args, DeadlineMax) ->
    Target = bin_arg(Args, <<"target_id">>),
    case {Target, proof_arg(session, Args)} of
        {<<>>, _} ->
            {error, <<"bad_request">>};
        {T, {ok, Proof}} when byte_size(T) > 0, byte_size(T) =< 40 ->
            {ok, {append_c2c_message_ack, T, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
%% 设备 ACK 持久化（类型受限追加）：wire 只带会话 proof 与 payload 标量。
%% devack 分区、确定性事件 id、事件类型/生产者/schema 版本全部由本端从
%% proof 身份（actor=uid、device=did）推导；payload 里的 uid/did 必须与
%% proof 身份一致。通用 append/2 永远不上 wire。
%% Device-ACK persistence (type-restricted append): the wire carries only a
%% session proof and the payload scalars. The devack partition, the
%% deterministic event id, the event type/producer/schema version are all
%% derived here from the proof identity (actor=uid, device=did); the
%% payload's uid/did must agree with that identity. The generic append/2
%% is never exposed on the wire.
decode_op(<<"append_device_ack">>, Args, DeadlineMax) ->
    case {proof_arg(session, Args), device_ack_scalars(Args)} of
        {{ok, Proof}, {ok, Scalars}} ->
            case device_ack_event(Proof, Scalars) of
                {ok, Event} ->
                    {ok, {append_device_ack, Proof, Event, deadline_arg(Args, DeadlineMax)}};
                {error, Code} ->
                    {error, Code}
            end;
        _ ->
            {error, <<"bad_request">>}
    end;
%% S2C 收件人通知（系统侧写入，无用户会话 proof）：授权 = backend 证书角色 +
%% 严格参数形状。事件由 imboy_journal_recipient:event/4 在服务端派生（幂等键
%% sha256(tenant, recipient, source)、分区固定分片、类型 delivery.recipient.v1），
%% 机器端 reserved/1 禁止其它路径伪造该前缀，payload 只是 opaque binary。
%% S2C recipient notices (system-side write, no user-session proof):
%% authorization = the backend cert role + strict argument shapes. The event is
%% derived server-side by imboy_journal_recipient:event/4 (idempotency key
%% sha256(tenant, recipient, source), fixed-shard partition, type
%% delivery.recipient.v1); the machine's reserved/1 forbids forging this prefix
%% through any other path, and the payload stays an opaque binary.
decode_op(<<"append_recipient">>, Args, DeadlineMax) ->
    Tenant = bin_arg(Args, <<"tenant">>),
    Recipient = strict_int_arg(Args, <<"recipient">>),
    Source = bin_arg(Args, <<"source">>),
    case
        {
            byte_size(Tenant) > 0,
            byte_size(Tenant) =< 128,
            is_integer(Recipient),
            Recipient > 0,
            byte_size(Source) > 0,
            byte_size(Source) =< 256,
            payload_arg(Args)
        }
    of
        {true, true, true, true, true, true, {ok, Payload}} ->
            {ok,
                {append_recipient, Tenant, Recipient, Source, Payload,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
%% 投影前的收件人事件校验（机器一致查询）：wire 带读回来的事件 map（固定
%% 7 键），服务端逐键显式重建——哈希是对 maps:remove(partition_seq, Event)
%% 的确定性 term_to_binary，键集或值类型有任何出入都会以
%% untrusted_recipient_event 暴露，绝不静默通过。
%% Pre-projection recipient event verification (machine consistent query):
%% the wire carries the read-back event map (fixed 7 keys), rebuilt key by
%% key server-side. The machine hashes the deterministic term_to_binary of
%% maps:remove(partition_seq, Event), so any key-set or type drift surfaces
%% as untrusted_recipient_event instead of passing silently.
decode_op(<<"verify_recipient">>, Args, DeadlineMax) ->
    case verify_recipient_event_arg(Args) of
        {ok, Event} ->
            {ok, {verify_recipient, Event, deadline_arg(Args, DeadlineMax)}};
        {error, Code} ->
            {error, Code}
    end;
%% C2C read/ack 动作（类型受限追加）：wire 只带会话 proof 与 payload 标量；
%% 分区 act:{uid}:{peer}、确定性事件 id（单目标直落 / 多目标 batch:sha256）
%% 与 message.c2c.action.v1 类型全部由 imboy_journal_c2c_action 按 proof 身份
%% 重建；payload 的 uid/did 必须与 proof 一致。通用 append/2 永不上 wire。
%% C2C read/ack action (type-restricted append): the wire carries only the
%% session proof and payload scalars; the act:{uid}:{peer} partition, the
%% deterministic event id (plain target or batch:sha256) and the
%% message.c2c.action.v1 type are rebuilt from the proof identity by
%% imboy_journal_c2c_action; the payload's uid/did must agree with the proof.
%% The generic append/2 is never exposed on the wire.
decode_op(<<"append_c2c_action">>, Args, DeadlineMax) ->
    case {proof_arg(session, Args), c2c_action_scalars(Args)} of
        {{ok, Proof}, {ok, Scalars}} ->
            case imboy_journal_c2c_action:event(Proof, Scalars) of
                {ok, Event} ->
                    {ok, {append_c2c_action, Proof, Event, deadline_arg(Args, DeadlineMax)}};
                {error, _} ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end;
%% C2C 撤回/编辑/已读耐久通道（proof-carrying，机器端派生+租约授权）：
%% wire 只带 c2c_send proof（subject = 对端 peer）、cutover epoch 与 request
%% 标量；事件由机器端 imboy_journal_c2c_mutation:event/3 按 proof 派生、机器
%% 重新计算同一事件并校验租约围栏。通用 append/2 永不上 wire。
%% C2C revoke/edit/read durable channel (proof-carrying, machine derivation +
%% lease authorization): the wire carries only the c2c_send proof (subject =
%% peer uid), the cutover epoch and request scalars; the machine derives the
%% event via imboy_journal_c2c_mutation:event/3 from the proof, recomputes the
%% same event and checks lease fences. Generic append/2 is never on the wire.
decode_op(<<"append_c2c_mutation">>, Args, DeadlineMax) ->
    case {proof_arg(c2c_send, Args), epoch_arg(Args), mutation_request_arg(Args)} of
        {{ok, Proof}, {ok, Epoch}, {ok, Request}} ->
            {ok, {append_c2c_mutation, Epoch, Request, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
%% 回执里判定的权威 accepted_at（后端 accepted/6 逐字使用）。
%% The authoritative accepted_at echoed in the receipt (used verbatim by the
%% backend's accepted/6).
decode_op(<<"c2c_mutation_accepted_at">>, Args, DeadlineMax) ->
    case bin_arg(Args, <<"event_id">>) of
        <<"c2cmut:", _:64/binary>> = Id ->
            {ok, {c2c_mutation_accepted_at, Id, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
%% 投影前机器一致校验（防投影伪造事件）——c2cmut: 投影链 verify 侧。
%% Pre-projection machine-consistent verification (anti-forgery) — the verify
%% side of the c2cmut: projection chain.
decode_op(<<"verify_c2c_mutation">>, Args, DeadlineMax) ->
    case c2c_mutation_event_arg(Args) of
        {ok, Event} ->
            {ok, {verify_c2c_mutation, Event, deadline_arg(Args, DeadlineMax)}};
        {error, Code} ->
            {error, Code}
    end;
%% read 类动作投影时回查源消息位置（决定是否可推进 read 处置）。
%% Source-position lookup during read projection (governs read disposition).
decode_op(<<"c2c_projected_read_source_positions">>, Args, DeadlineMax) ->
    case c2c_mutation_event_arg(Args) of
        {ok, Event} ->
            {ok, {c2c_projected_read_source_positions, Event, deadline_arg(Args, DeadlineMax)}};
        {error, Code} ->
            {error, Code}
    end;
decode_op(<<"get_event">>, Args, DeadlineMax) ->
    EventId = bin_arg(Args, <<"event_id">>),
    case EventId of
        <<>> -> {error, <<"bad_request">>};
        _ -> {ok, {get_event, EventId, deadline_arg(Args, DeadlineMax)}}
    end;
%% S2C 定时提醒族（仅 backend 角色默认可用；写/删改/派生事件均由机器端
%% imboy_journal_recipient 与 Ra 命令完成，wire 只传标量与证明之外的调度坐标）。
decode_op(<<"due_recipient_hints">>, Args, DeadlineMax) ->
    Limit = strict_int_arg(Args, <<"limit">>),
    case is_integer(Limit) andalso Limit >= 1 andalso Limit =< 64 of
        true -> {ok, {due_recipient_hints, Limit, deadline_arg(Args, DeadlineMax)}};
        false -> {error, <<"bad_request">>}
    end;
decode_op(<<"complete_recipient_hint">>, Args, DeadlineMax) ->
    Due = strict_int_arg(Args, <<"due">>),
    Id = maps:get(<<"id">>, Args, undefined),
    case
        is_integer(Due) andalso Due > 0 andalso
            is_binary(Id) andalso byte_size(Id) > 0 andalso byte_size(Id) =< 512
    of
        true -> {ok, {complete_recipient_hint, Due, Id, deadline_arg(Args, DeadlineMax)}};
        false -> {error, <<"bad_request">>}
    end;
decode_op(<<"append_recipient_at">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    Recipient = strict_int_arg(Args, <<"recipient">>),
    Source = maps:get(<<"source">>, Args, undefined),
    Due = strict_int_arg(Args, <<"due">>),
    case
        {
            valid_bounded_bin(Tenant, 128),
            is_integer(Recipient) andalso Recipient > 0,
            valid_bounded_bin(Source, 256),
            is_integer(Due) andalso Due > 0,
            payload_arg(Args)
        }
    of
        {true, true, true, true, {ok, Payload}} ->
            {ok,
                {append_recipient_at, Tenant, Recipient, Source, Payload, Due,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"scheduled_recipient_mutation">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    Recipient = strict_int_arg(Args, <<"recipient">>),
    Source = maps:get(<<"source">>, Args, undefined),
    Token = maps:get(<<"token">>, Args, undefined),
    Action = scheduled_mutation_action(maps:get(<<"action">>, Args, undefined)),
    case
        {
            valid_bounded_bin(Tenant, 128),
            is_integer(Recipient) andalso Recipient > 0,
            valid_bounded_bin(Source, 256),
            Action,
            valid_bounded_bin(Token, 64)
        }
    of
        {true, true, true, {ok, ActionTerm}, true} ->
            {ok,
                {scheduled_recipient_mutation, Tenant, Recipient, Source, ActionTerm, Token,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"scheduled_recipient_holds">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    After = maps:get(<<"after">>, Args, undefined),
    Limit = strict_int_arg(Args, <<"limit">>),
    case
        valid_bounded_bin(Tenant, 128) andalso
            is_binary(After) andalso byte_size(After) =< 74 andalso
            is_integer(Limit) andalso Limit >= 1 andalso Limit =< 64
    of
        true ->
            {ok,
                {scheduled_recipient_holds, Tenant, After, Limit, deadline_arg(Args, DeadlineMax)}};
        false ->
            {error, <<"bad_request">>}
    end;
%% C2G action 运行时链（proof-carrying，机器端派生事件并做租约/成员/窗口授权）。
decode_op(<<"group_member_status">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    Actor = strict_int_arg(Args, <<"actor">>),
    case
        is_integer(Group) andalso Group > 0 andalso
            is_integer(Epoch) andalso Epoch > 0 andalso
            valid_bounded_bin(Tenant, 128) andalso
            is_integer(Actor) andalso Actor > 0
    of
        true ->
            {ok,
                {group_member_status, Group, Tenant, Epoch, Actor, deadline_arg(Args, DeadlineMax)}};
        false ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_action">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    case {proof_arg(session, Args), group_action_request_arg(Args)} of
        {{ok, Proof}, {ok, Request}} when
            is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0
        ->
            {ok,
                {append_group_action, Group, Epoch, Request, Proof,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_action_recipients">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    case {proof_arg(session, Args)} of
        {{ok, Proof}} when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0 ->
            {ok, {group_action_recipients, Group, Epoch, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"set_lease_fence">>, Args, DeadlineMax) ->
    Version = strict_int_arg(Args, <<"version">>),
    Status = lease_status_arg(maps:get(<<"status">>, Args, undefined)),
    case lease_key_arg(maps:get(<<"key">>, Args, undefined)) of
        {ok, Key} when
            is_integer(Version), Version > 0, Status =/= invalid
        ->
            case imboy_journal_lease:valid_control(Key, Version, Status) of
                true ->
                    {ok, {set_lease_fence, Key, Version, Status, deadline_arg(Args, DeadlineMax)}};
                false ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"partition_owner">>, Args, DeadlineMax) ->
    Partition = maps:get(<<"partition_key">>, Args, undefined),
    case
        is_binary(Partition) andalso byte_size(Partition) > 0 andalso byte_size(Partition) =< 256
    of
        true ->
            {ok, {partition_owner, Partition, deadline_arg(Args, DeadlineMax)}};
        false ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"expiring_grant">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    case expiring_operation_arg(maps:get(<<"operation">>, Args, undefined)) of
        {ok, Operation} when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128 ->
            {ok, {expiring_grant, Tenant, Operation, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_send_context">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    case {proof_arg(session, Args)} of
        {{ok, Proof}} when is_integer(Group), is_integer(Epoch) ->
            {ok, {group_send_context, Group, Epoch, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"c2g_attachment_reader_identity">>, Args, DeadlineMax) ->
    case valid_reader_probe(Args) of
        true -> {ok, {c2g_attachment_reader_identity, deadline_arg(Args, DeadlineMax)}};
        false -> {error, <<"bad_request">>}
    end;
decode_op(<<"c2g_attachment_write_ready">>, Args, DeadlineMax) ->
    case valid_reader_probe(Args) of
        true -> {ok, {c2g_attachment_write_ready, deadline_arg(Args, DeadlineMax)}};
        false -> {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_with_sequence">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    MV = strict_int_arg(Args, <<"member_version">>),
    case {etf_term_arg(Args, <<"event_b64">>), proof_arg(session, Args)} of
        {{ok, Event}, {ok, Proof}} when
            is_map(Event), is_integer(Group), is_integer(Epoch), is_integer(MV)
        ->
            {ok,
                {append_group_with_sequence, Event, Group, Epoch, MV, Proof,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_member_status_batch">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    Actor = strict_int_arg(Args, <<"actor">>),
    case group_pairs_arg(maps:get(<<"groups">>, Args, undefined)) of
        {ok, Pairs} when is_binary(Tenant), byte_size(Tenant) > 0, is_integer(Actor) ->
            {ok,
                {group_member_status_batch, Tenant, Actor, Pairs, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_device_ack">>, Args, DeadlineMax) ->
    Group = strict_int_arg(Args, <<"group">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    case {etf_term_arg(Args, <<"target_b64">>), proof_arg(session, Args)} of
        {{ok, Target}, {ok, Proof}} when is_map(Target), is_integer(Group), is_integer(Epoch) ->
            {ok,
                {append_group_device_ack, Group, Epoch, Target, Proof,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_s2c_device_ack">>, Args, DeadlineMax) ->
    Target = bin_arg(Args, <<"target">>),
    case {byte_size(Target) > 0, proof_arg(session, Args)} of
        {true, {ok, Proof}} ->
            {ok, {append_s2c_device_ack, Target, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"verify_s2c_device_ack">>, Args, DeadlineMax) ->
    case etf_term_arg(Args, <<"event_b64">>) of
        {ok, Event} when is_map(Event) ->
            {ok, {verify_s2c_device_ack, Event, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_s2c_delete">>, Args, DeadlineMax) ->
    Action = bin_arg(Args, <<"action">>),
    Scope = strict_int_arg(Args, <<"scope">>),
    Target = bin_arg(Args, <<"target">>),
    Epoch = strict_int_arg(Args, <<"epoch">>),
    Aud =
        case Action of
            <<"C2C_DEL_EVERYONE">> -> c2c_send;
            _ -> session
        end,
    case {proof_arg(Aud, Args), byte_size(Target) > 0} of
        {{ok, Proof}, true} when is_integer(Scope), is_integer(Epoch) ->
            {ok,
                {append_s2c_delete, Action, Scope, Target, Epoch, Proof,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"verify_s2c_delete">>, Args, DeadlineMax) ->
    case etf_term_arg(Args, <<"event_b64">>) of
        {ok, Event} when is_map(Event) ->
            {ok, {verify_s2c_delete, Event, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_fenced_event">>, Args, DeadlineMax) ->
    case {etf_term_arg(Args, <<"request_b64">>), proof_arg(session, Args)} of
        {{ok, Request}, {ok, Proof}} ->
            {ok, {append_fenced_event, Request, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"fenced_event_receipt">>, Args, DeadlineMax) ->
    case {etf_term_arg(Args, <<"request_b64">>), proof_arg(session, Args)} of
        {{ok, Request}, {ok, Proof}} ->
            {ok, {fenced_event_receipt, Request, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"verify_fenced_event">>, Args, DeadlineMax) ->
    case etf_term_arg(Args, <<"event_b64">>) of
        {ok, Event} ->
            {ok, {verify_fenced_event, Event, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"channel_audience">>, Args, DeadlineMax) ->
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    case {is_binary(Tenant), etf_term_arg(Args, <<"operation_b64">>)} of
        {true, {ok, Operation}} ->
            {ok, {channel_audience, Tenant, Operation, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"fenced_partition_progress">>, Args, DeadlineMax) ->
    Consumer = maps:get(<<"consumer">>, Args, undefined),
    Partition = maps:get(<<"partition_key">>, Args, undefined),
    case is_binary(Consumer) andalso is_binary(Partition) of
        true ->
            {ok, {fenced_partition_progress, Consumer, Partition, deadline_arg(Args, DeadlineMax)}};
        false ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"supports_personal_group_activation">>, Args, DeadlineMax) ->
    {ok, {supports_personal_group_activation, deadline_arg(Args, DeadlineMax)}};
decode_op(<<"supports_workspace_group_activation">>, Args, DeadlineMax) ->
    {ok, {supports_workspace_group_activation, deadline_arg(Args, DeadlineMax)}};
decode_op(Op, Args, DeadlineMax) when
    Op =:= <<"bind_group_moderation_roles">>; Op =:= <<"bind_parent_group_moderation_roles">> ->
    BindOp = case Op of
        <<"bind_group_moderation_roles">> -> bind_group_moderation_roles;
        <<"bind_parent_group_moderation_roles">> -> bind_parent_group_moderation_roles
    end,
    Tenant = maps:get(<<"tenant">>, Args, undefined),
    Group = maps:get(<<"group">>, Args, undefined),
    Epoch = maps:get(<<"epoch">>, Args, undefined),
    case is_binary(Tenant) andalso byte_size(Tenant) > 0 andalso byte_size(Tenant) =< 128
         andalso moderation_positive(Group) andalso moderation_positive(Epoch) of
        true ->
            case moderation_roles_arg(maps:get(<<"roles">>, Args, undefined)) of
                {ok, Roles} ->
                    {ok, {BindOp, Tenant, Group, Epoch, Roles,
                          deadline_arg(Args, DeadlineMax)}};
                error -> {error, <<"bad_request">>}
            end;
        false -> {error, <<"bad_request">>}
    end;
decode_op(<<"activate_group_baseline">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>, <<"arg5_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}] ->
            {ok, {activate_group_baseline, A1, A2, A3, A4, A5, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"activate_parent_group_baseline">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}] ->
            {ok,
                {activate_parent_group_baseline, A1, A2, A3, A4, A5, A6,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"admit_channel_group_member">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}] ->
            {ok,
                {admit_channel_group_member, A1, A2, A3, A4, A5, A6, A7,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>]] of
        [{ok, A1}] -> {ok, {append, A1, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"append_authorized_group_mute">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {append_authorized_group_mute, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_cs_device_ack">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {append_cs_device_ack, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_cs_widget_event">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {append_cs_widget_event, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_enterprise_c2c">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {append_enterprise_c2c, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_enterprise_channel">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {append_enterprise_channel, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"enterprise_system_group_member_context">>,Args,DeadlineMax) ->
    case member_etf_arg(Args,<<"arg1_b64">>) of
        {ok,Command} when is_map(Command),map_size(Args)=:=2->
            {ok,{enterprise_system_group_member_context,Command,deadline_arg(Args,DeadlineMax)}};
        _->{error,<<"bad_request">>}
    end;
decode_op(<<"mutate_enterprise_system_group_members">>,Args,DeadlineMax) ->
    case [member_etf_arg(Args,K)||K<-[<<"arg1_b64">>,<<"arg2_b64">>,<<"arg3_b64">>]] of
        [{ok,Command},{ok,Receipt},{ok,Events}]
            when is_map(Command),(is_map(Receipt) orelse Receipt=:=undefined),is_list(Events),
                 length(Events)=<200,map_size(Args)=:=4->
            {ok,{mutate_enterprise_system_group_members,Command,Receipt,Events,deadline_arg(Args,DeadlineMax)}};
        _->{error,<<"bad_request">>}
    end;
decode_op(<<"enterprise_system_group_member_receipt">>,Args,DeadlineMax) ->
    case [member_etf_arg(Args,K)||K<-[<<"arg1_b64">>,<<"arg2_b64">>,<<"arg3_b64">>]] of
        [{ok,Group},{ok,Epoch},{ok,Intent}]
            when is_integer(Group),Group>0,is_integer(Epoch),Epoch>0,is_map(Intent),map_size(Args)=:=4->
            {ok,{enterprise_system_group_member_receipt,Group,Epoch,Intent,deadline_arg(Args,DeadlineMax)}};
        _->{error,<<"bad_request">>}
    end;
decode_op(<<"enterprise_system_group_member_publication">>,Args,DeadlineMax) ->
    case [member_etf_arg(Args,K)||K<-[<<"arg1_b64">>,<<"arg2_b64">>]] of
        [{ok,Intent},{ok,<<_:256>>=Digest}] when is_map(Intent),map_size(Args)=:=3->
            {ok,{enterprise_system_group_member_publication,Intent,Digest,deadline_arg(Args,DeadlineMax)}};
        _->{error,<<"bad_request">>}
    end;
decode_op(<<"settle_enterprise_system_group_member_receipt">>,Args,DeadlineMax) ->
    case [member_etf_arg(Args,K)||K<-[<<"arg1_b64">>,<<"arg2_b64">>,<<"arg3_b64">>]] of
        [{ok,Intent},{ok,<<_:256>>=Digest},{ok,Token}]
            when is_map(Intent),is_binary(Token),byte_size(Token)>0,byte_size(Token)=<128,map_size(Args)=:=4->
            {ok,{settle_enterprise_system_group_member_receipt,Intent,Digest,Token,deadline_arg(Args,DeadlineMax)}};
        _->{error,<<"bad_request">>}
    end;
decode_op(<<"append_enterprise_system_group">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>,
                                        <<"arg4_b64">>, <<"arg5_b64">>]] of
        [{ok, #{schema_version := 5}=Event}, {ok, Group}, {ok, Epoch}, {ok, Proof}, {ok, Authority}]
          when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0,
               is_map(Proof), is_map(Authority), map_size(Args) =:= 6 ->
            {ok, {append_enterprise_system_group, Event, Group, Epoch, Proof, Authority, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"append_enterprise_group">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}] ->
            {ok,
                {append_enterprise_group, A1, A2, A3, A4, A5, A6, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_alias">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>, <<"arg5_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}] ->
            {ok, {append_group_alias, A1, A2, A3, A4, A5, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_mute">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {append_group_mute, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_group_role_change">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {append_group_role_change, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"append_rtc_signal">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {append_rtc_signal, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"c2c_mutation_replay_refs">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {c2c_mutation_replay_refs, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"c2c_read_source_positions">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>]] of
        [{ok, A1}] -> {ok, {c2c_read_source_positions, A1, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_action_replay">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {check_group_action_replay, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_alias_notice">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}] ->
            {ok,
                {check_group_alias_notice, A1, A2, A3, A4, A5, A6, A7,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_mute_notice">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}] ->
            {ok,
                {check_group_mute_notice, A1, A2, A3, A4, A5, A6, A7,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_parent_authority">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {check_group_parent_authority, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_replay_tenure">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {check_group_replay_tenure, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_group_role_notice">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {check_group_role_notice, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_rtc_delivery_leases">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {check_rtc_delivery_leases, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_rtc_sender_at_head">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {check_rtc_sender_at_head, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_rtc_sibling_leases">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {check_rtc_sibling_leases, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"check_s2c_group_recipient">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {check_s2c_group_recipient, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"claim_external_enterprise_receipt">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {claim_external_enterprise_receipt, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"cs_conversation_replay">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {cs_conversation_replay, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"cs_conversation_response">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {cs_conversation_response, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"cs_legacy_reservation">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {cs_legacy_reservation, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"cs_widget_receipt">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] -> {ok, {cs_widget_receipt, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"cs_widget_replay">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] -> {ok, {cs_widget_replay, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"cs_widget_response">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] -> {ok, {cs_widget_response, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"dissolve_group">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {dissolve_group, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"enable_group_encryption">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {enable_group_encryption, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"enterprise_system_group_send_context">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>,
                        <<"arg4_b64">>, <<"arg5_b64">>, <<"arg6_b64">>]] of
        [{ok, Group}, {ok, Epoch}, {ok, Proof}, {ok, Source}, {ok, Display}, {ok, Authority}]
          when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0, is_map(Proof),
               is_integer(Source), Source > 0, is_binary(Display), byte_size(Display) > 0,
               byte_size(Display) =< 256, is_map(Authority), map_size(Args) =:= 7 ->
            {ok, {enterprise_system_group_send_context, Group, Epoch, Proof, Source, Display,
                Authority, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"enterprise_group_send_context">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {enterprise_group_send_context, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"enterprise_nonce_cutover">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {enterprise_nonce_cutover, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"enterprise_receipt_cutover">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {enterprise_receipt_cutover, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_action_replay_ranges">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>]] of
        [{ok, A1}] -> {ok, {group_action_replay_ranges, A1, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"group_alias_member_context">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {group_alias_member_context, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_parent_departure_ready">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {group_parent_departure_ready, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_parent_departure_snapshot">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}] ->
            {ok,
                {group_parent_departure_snapshot, A1, A2, A3, A4, A5, A6,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_rejoin_context">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {group_rejoin_context, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"group_replay_ranges">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>]] of
        [{ok, A1}] -> {ok, {group_replay_ranges, A1, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"group_role_receipt">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {group_role_receipt, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"hold_group_parent_authority">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>, <<"arg5_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}] ->
            {ok,
                {hold_group_parent_authority, A1, A2, A3, A4, A5, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"leave_group">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {leave_group, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"remove_group_member">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok, {remove_group_member, A1, A2, A3, A4, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"parent_group_moderation_roles_ready">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}] ->
            {ok,
                {parent_group_moderation_roles_ready, A1, A2, A3, A4,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"peer_leave_status">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}] ->
            {ok, {peer_leave_status, A1, A2, A3, A4, A5, A6, A7, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"personal_group_scope_ready">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {personal_group_scope_ready, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"publish_enterprise_resource">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] ->
            {ok, {publish_enterprise_resource, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"publish_group_parent_authority">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}] ->
            {ok,
                {publish_group_parent_authority, A1, A2, A3, A4, A5, A6,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"read_rtc_call">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] -> {ok, {read_rtc_call, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"record_personal_group_scope">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {record_personal_group_scope, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"rejoin_group">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>,
                <<"arg8_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}, {ok, A8}] ->
            {ok, {rejoin_group, A1, A2, A3, A4, A5, A6, A7, A8, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"reserve_enterprise_nonce">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {reserve_enterprise_nonce, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"revision_fence">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>]] of
        [{ok, A1}, {ok, A2}] -> {ok, {revision_fence, A1, A2, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(<<"revoke_group_parent_member">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [
                <<"arg1_b64">>,
                <<"arg2_b64">>,
                <<"arg3_b64">>,
                <<"arg4_b64">>,
                <<"arg5_b64">>,
                <<"arg6_b64">>,
                <<"arg7_b64">>
            ]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}, {ok, A6}, {ok, A7}] ->
            {ok,
                {revoke_group_parent_member, A1, A2, A3, A4, A5, A6, A7,
                    deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"s2c_group_recipient_status">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>, <<"arg5_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}] ->
            {ok, {s2c_group_recipient_status, A1, A2, A3, A4, A5, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"s2c_replay_refs">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {s2c_replay_refs, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"set_group_member">>, Args, DeadlineMax) ->
    case
        [
            etf_term_arg(Args, K)
         || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>, <<"arg4_b64">>, <<"arg5_b64">>]
        ]
    of
        [{ok, A1}, {ok, A2}, {ok, A3}, {ok, A4}, {ok, A5}] ->
            {ok, {set_group_member, A1, A2, A3, A4, A5, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"settle_external_enterprise_receipt">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>, <<"arg2_b64">>, <<"arg3_b64">>]] of
        [{ok, A1}, {ok, A2}, {ok, A3}] ->
            {ok, {settle_external_enterprise_receipt, A1, A2, A3, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;
decode_op(<<"supports_channel_admission">>, Args, DeadlineMax) ->
    {ok, {supports_channel_admission, deadline_arg(Args, DeadlineMax)}};
decode_op(<<"supports_read_only_group_parent">>, Args, DeadlineMax) ->
    {ok, {supports_read_only_group_parent, deadline_arg(Args, DeadlineMax)}};
decode_op(<<"verify_cs_device_ack">>, Args, DeadlineMax) ->
    case [etf_term_arg(Args, K) || K <- [<<"arg1_b64">>]] of
        [{ok, A1}] -> {ok, {verify_cs_device_ack, A1, deadline_arg(Args, DeadlineMax)}};
        _ -> {error, <<"bad_request">>}
    end;
decode_op(_, _, _) ->
    {error, <<"unknown_op">>}.

%% Explicit bounded JSON tuples: no arbitrary ETF on this write command.
%% Reject duplicate UIDs before conversion to the map consumed by Ra.
moderation_positive(N) ->
    is_integer(N) andalso N > 0 andalso N =< 16#7fffffffffffffff.

moderation_roles_arg(Roles) when is_list(Roles), length(Roles) > 0, length(Roles) =< 5000 ->
    try lists:foldl(
        fun([Uid, Version, Rank], Acc) ->
            case moderation_positive(Uid) andalso moderation_positive(Version) andalso
                 is_integer(Rank) andalso Rank >= 1 andalso Rank =< 5 andalso
                 (Version =:= 1 orelse Rank =:= 1) andalso not maps:is_key(Uid, Acc) of
                true -> Acc#{Uid => {Version, Rank}};
                false -> throw(invalid_moderation_role)
            end;
           (_, _) -> throw(invalid_moderation_role)
        end, #{}, Roles) of
        Map -> {ok, Map}
    catch
        throw:invalid_moderation_role -> error
    end;
moderation_roles_arg(_) ->
    error.

%% Bounded uncompressed ETF for the typed membership command. Arbitrary
%% digest/revision bytes remain binary, never JSON UTF-8. Reject compressed
%% external term bomb before binary_to_term and never create new atoms.
member_etf_arg(Args,Key)->
    case maps:get(Key,Args,undefined) of
        B64 when is_binary(B64),byte_size(B64)>0,byte_size(B64)=<2097152->
            try
                Bin=base64:decode(B64),
                <<131,Tag,_/binary>>=Bin,
                true=Tag=/=80 andalso byte_size(Bin)=<1572864,
                {module,imboy_journal_enterprise_group_member_authority}=
                    code:ensure_loaded(imboy_journal_enterprise_group_member_authority),
                {module,imboy_journal_enterprise_group_member_batch}=
                    code:ensure_loaded(imboy_journal_enterprise_group_member_batch),
                {module,imboy_journal_enterprise_group_member_event}=
                    code:ensure_loaded(imboy_journal_enterprise_group_member_event),
                {ok,binary_to_term(Bin,[safe])}
            catch _:_ -> error end;
        _->error
    end.

etf_term_arg(Args, Key) ->
    case maps:get(Key, Args, undefined) of
        B64 when is_binary(B64), byte_size(B64) > 0, byte_size(B64) =< 2097152 ->
            try
                Bin = base64:decode(B64),
                case byte_size(Bin) =< 1572864 of
                    true ->
                        try binary_to_term(Bin, [safe]) of
                            Term -> {ok, Term}
                        catch
                            _:_ -> error
                        end;
                    false ->
                        error
                end
            catch
                _:_ -> error
            end;
        _ ->
            error
    end.

group_pairs_arg(L) when is_list(L), length(L) =< 1024 ->
    try
        {ok, [
            case E of
                [G, Ep] when is_integer(G), is_integer(Ep) -> {G, Ep};
                _ -> throw(bad_pair)
            end
         || E <- L
        ]}
    catch
        throw:bad_pair -> error
    end;
group_pairs_arg(_) ->
    error.

lease_status_arg(<<"active">>) -> active;
lease_status_arg(<<"revoked">>) -> revoked;
lease_status_arg(_) -> invalid.

lease_key_arg(M) when is_map(M) ->
    Tenant = maps:get(<<"tenant">>, M, undefined),
    User = maps:get(<<"user">>, M, undefined),
    case maps:get(<<"kind">>, M, undefined) of
        <<"user">> ->
            {ok, {user, Tenant, User}};
        Kind when Kind =:= <<"session">>; Kind =:= <<"device">> ->
            Id = opaque_bin_arg(M, <<"id">>, 256),
            KindAtom =
                case Kind of
                    <<"session">> -> session;
                    _ -> device
                end,
            {ok, {KindAtom, Tenant, User, Id}};
        <<"relation">> ->
            Peer = maps:get(<<"peer">>, M, undefined),
            {ok, {relation, Tenant, User, Peer}};
        _ ->
            error
    end;
lease_key_arg(_) ->
    error.

expiring_operation_arg(M) when is_map(M) ->
    case maps:get(<<"op">>, M, undefined) of
        <<"read">> ->
            Key = opaque_bin_arg(M, <<"key">>, 256),
            case valid_grant_bin(Key) of
                true -> {ok, {read, Key}};
                false -> error
            end;
        <<"put">> ->
            Key = opaque_bin_arg(M, <<"key">>, 256),
            Expires = maps:get(<<"expires_at">>, M, undefined),
            ExpiresOk = is_integer(Expires) andalso Expires > 0 andalso Expires < (1 bsl 63),
            case
                {
                    valid_grant_bin(Key),
                    ExpiresOk,
                    grant_expected_arg(maps:get(<<"expected">>, M, undefined)),
                    b64_decode_arg(maps:get(<<"value_b64">>, M, undefined))
                }
            of
                {true, true, {ok, Expected}, {ok, Value}} when byte_size(Value) =< 256 ->
                    case expected_within_limit(Expected, 256) of
                        true -> {ok, {put, Key, Expected, Expires, Value}};
                        false -> error
                    end;
                _ ->
                    error
            end;
        _ ->
            error
    end;
expiring_operation_arg(_) ->
    error.

grant_expected_arg(M) when is_map(M) ->
    case maps:get(<<"kind">>, M, undefined) of
        <<"missing">> ->
            {ok, missing};
        <<"grant">> ->
            Expires = maps:get(<<"expires_at">>, M, undefined),
            case b64_decode_arg(maps:get(<<"value_b64">>, M, undefined)) of
                {ok, Value} when
                    is_integer(Expires), Expires > 0, Expires < (1 bsl 63), byte_size(Value) =< 256
                ->
                    {ok, {grant, Expires, Value}};
                _ ->
                    error
            end;
        _ ->
            error
    end;
grant_expected_arg(_) ->
    error.

expected_within_limit(missing, _Limit) -> true;
expected_within_limit({grant, _E, V}, Limit) -> byte_size(V) > 0 andalso byte_size(V) =< Limit.

%% Exact one-key tagged binary, canonical padded base64 and existing
%% decoded identifier bounds. Valid UTF8 remains the legacy string shape.
%% Reject alternatives rather than derive a different Ra key.
opaque_bin_arg(M, Key, Max) ->
    case maps:get(Key, M, undefined) of
        B when is_binary(B), byte_size(B) > 0, byte_size(B) =< Max ->
            case is_utf8_binary(B) of true -> B; false -> <<>> end;
        #{<<"$et_b64">> := Encoded} = Tag when map_size(Tag) =:= 1, is_binary(Encoded),
                byte_size(Encoded) > 0, byte_size(Encoded) =< ((Max + 2) div 3) * 4 ->
            case b64_decode_arg(Encoded) of
                {ok, B} when byte_size(B) > 0, byte_size(B) =< Max ->
                    case base64:encode(B) =:= Encoded andalso not is_utf8_binary(B) of
                        true -> B;
                        false -> <<>>
                    end;
                _ -> <<>>
            end;
        _ -> <<>>
    end.

valid_grant_bin(B) ->
    is_binary(B) andalso byte_size(B) > 0 andalso byte_size(B) =< 256.

b64_decode_arg(B) when is_binary(B) ->
    try base64:decode(B) of
        Bin when is_binary(Bin) -> {ok, Bin};
        _ -> error
    catch
        _:_ -> error
    end;
b64_decode_arg(_) ->
    error.

valid_bounded_bin(B, Max) ->
    is_binary(B) andalso byte_size(B) > 0 andalso byte_size(B) =< Max.

scheduled_mutation_action(<<"hold">>) -> {ok, hold};
scheduled_mutation_action(<<"release">>) -> {ok, release};
scheduled_mutation_action(<<"cancel">>) -> {ok, cancel};
scheduled_mutation_action(_) -> error.

group_action_kind(<<"read">>) -> {ok, read};
group_action_kind(<<"revoke">>) -> {ok, revoke};
group_action_kind(<<"edit">>) -> {ok, edit};
group_action_kind(_) -> error.

%% Rebuild the exact atom-keyed group action Request on the Journal side so
%% term_to_binary({Group, Epoch, Actor, Request}, [deterministic]) inside
%% imboy_journal_group_auth:action_event/4 is byte-identical to local.
group_action_request_arg(Args) ->
    R = maps:get(<<"request">>, Args, undefined),
    case is_map(R) of
        false ->
            {error, <<"bad_request">>};
        true ->
            Id = maps:get(<<"id">>, R, undefined),
            Target = maps:get(<<"target">>, R, undefined),
            TargetMsgId = maps:get(<<"target_msg_id">>, R, undefined),
            Content = maps:get(<<"content">>, R, undefined),
            Window = strict_int_arg(R, <<"window_ms">>),
            case
                {
                    valid_bounded_bin(Id, 40),
                    valid_bounded_bin(Target, 256),
                    valid_bounded_bin(TargetMsgId, 40),
                    is_binary(Content) andalso byte_size(Content) =< 65535,
                    is_integer(Window),
                    group_action_kind(maps:get(<<"kind">>, R, undefined))
                }
            of
                {true, true, true, true, true, {ok, Kind}} ->
                    group_action_request_keys(Kind, Id, Target, TargetMsgId, Content, Window, R);
                _ ->
                    {error, <<"bad_request">>}
            end
    end.

group_action_request_keys(Kind, Id, Target, TargetMsgId, Content, Window, R) ->
    Base = #{
        id => Id,
        kind => Kind,
        target => Target,
        target_msg_id => TargetMsgId,
        content => Content,
        window_ms => Window
    },
    case {Kind, maps:find(<<"member_version">>, R), maps:find(<<"read_msg_ids">>, R)} of
        {read, {ok, MV}, {ok, Ids}} when
            is_integer(MV), MV > 0, is_list(Ids), length(Ids) >= 1, length(Ids) =< 100
        ->
            case lists:all(fun(I) -> valid_bounded_bin(I, 256) end, Ids) of
                true -> {ok, Base#{member_version => MV, read_msg_ids => Ids}};
                false -> {error, <<"bad_request">>}
            end;
        {read, error, error} ->
            {ok, Base};
        _ when Kind =:= revoke; Kind =:= edit ->
            case maps:is_key(<<"member_version">>, R) orelse maps:is_key(<<"read_msg_ids">>, R) of
                false -> {ok, Base};
                true -> {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

bin_arg(Args, Key) ->
    case maps:get(Key, Args, <<>>) of
        B when is_binary(B), byte_size(B) =< 512 -> B;
        _ -> <<>>
    end.

bin_list_arg(Args, Key) ->
    case maps:get(Key, Args, []) of
        L when is_list(L), length(L) =< 256 ->
            [B || B <- L, is_binary(B), byte_size(B) > 0, byte_size(B) =< 512];
        _ ->
            []
    end.

non_neg_int_arg(Args, Key) ->
    case maps:get(Key, Args, 0) of
        N when is_integer(N), N > 0, N < 1 bsl 63 -> N;
        _ -> 0
    end.

epoch_arg(Args) ->
    case non_neg_int_arg(Args, <<"epoch">>) of
        0 -> {error, <<"bad_request">>};
        N -> {ok, N}
    end.

deadline_arg(Args, DeadlineMax) ->
    case non_neg_int_arg(Args, <<"timeout_ms">>) of
        0 -> DeadlineMax;
        N -> max(1, min(N, DeadlineMax))
    end.

%% 设备 ACK 的 wire 标量（payload map）：逐键显式重建，缺失/类型错即拒。
%% applied_seq 允许 0（与后端 frame gate 的 >=0 对齐），因此不用
%% non_neg_int_arg（它把缺失与 0 混同），改用严格解析。
%% Device-ACK wire scalars (payload map): rebuilt key by key; a missing or
%% mistyped key is refused. applied_seq may be 0 (matches the backend frame
%% gate's >= 0), so a strict parse is used instead of non_neg_int_arg, which
%% conflates missing with 0.
device_ack_scalars(Args) ->
    case maps:get(<<"payload">>, Args, undefined) of
        P when is_map(P) ->
            Scalars = #{
                partition_key => bin_arg(P, <<"partition_key">>),
                last_event_id => bin_arg(P, <<"last_event_id">>),
                env => bin_arg(P, <<"env">>),
                wire_did => bin_arg(P, <<"did">>),
                applied_seq => strict_int_arg(P, <<"applied_seq">>),
                committed_observed => strict_int_arg(P, <<"committed_observed">>),
                protocol_version => strict_int_arg(P, <<"protocol_version">>),
                wire_uid => strict_int_arg(P, <<"uid">>)
            },
            device_ack_scalar_verdict(Scalars);
        _ ->
            {error, <<"bad_request">>}
    end.

device_ack_scalar_verdict(
    #{
        partition_key := Cursor,
        last_event_id := LastEventId,
        env := Env,
        wire_did := WireDid,
        applied_seq := AppliedSeq,
        committed_observed := CommittedObserved,
        protocol_version := ProtocolVersion,
        wire_uid := WireUid
    } = Scalars
) ->
    WellFormed =
        is_binary(Cursor) andalso byte_size(Cursor) > 0 andalso byte_size(Cursor) =< 64 andalso
            is_binary(LastEventId) andalso byte_size(LastEventId) =< 128 andalso
            is_binary(Env) andalso byte_size(Env) > 0 andalso byte_size(Env) =< 64 andalso
            is_binary(WireDid) andalso byte_size(WireDid) > 0 andalso byte_size(WireDid) =< 256 andalso
            is_integer(AppliedSeq) andalso AppliedSeq >= 0 andalso AppliedSeq < 1 bsl 63 andalso
            is_integer(CommittedObserved) andalso
            CommittedObserved >= 0 andalso
            CommittedObserved < 1 bsl 63 andalso
            ProtocolVersion =:= 1 andalso
            is_integer(WireUid) andalso WireUid > 0,
    case WellFormed of
        true -> {ok, Scalars};
        false -> {error, <<"bad_request">>}
    end.

%% 事件推导：身份取自 proof（不可由 wire 伪造），payload 的 uid/did 必须
%% 与之一致；分区与事件 id 用后端 msg_journal_device_ack 的公式逐字节重建。
%% Event derivation: identity comes from the proof (not forgeable over the
%% wire), the payload's uid/did must agree with it; partition and event id
%% rebuild the backend msg_journal_device_ack formulas byte for byte.
device_ack_event(#{actor := Uid, device := Did}, Scalars) ->
    case
        maps:get(wire_uid, Scalars) =:= Uid andalso
            maps:get(wire_did, Scalars) =:= Did andalso
            cursor_key_shape(maps:get(partition_key, Scalars))
    of
        true ->
            {ok, device_ack_event(Uid, Did, Scalars)};
        false ->
            {error, <<"bad_request">>}
    end;
device_ack_event(_, _) ->
    {error, <<"bad_request">>}.

device_ack_event(Uid, Did, Scalars) ->
    Cursor = maps:get(partition_key, Scalars),
    AppliedSeq = maps:get(applied_seq, Scalars),
    DevackPartition = <<"devack:", (integer_to_binary(Uid))/binary, ":", Did/binary>>,
    EventId = iolist_to_binary([
        <<"devack:">>,
        integer_to_binary(Uid),
        <<":">>,
        integer_to_binary(byte_size(Did)),
        <<":">>,
        Did,
        <<":">>,
        Cursor,
        <<":">>,
        integer_to_binary(AppliedSeq)
    ]),
    %% json:encode/1 返回 iolist；payload 以 binary 落盘（wire event_arg 同样要求 is_binary）。
    %% json:encode/1 returns an iolist; the payload is stored as a flat binary
    %% (the wire event_arg requires is_binary as well).
    Payload = iolist_to_binary(
        json:encode(#{
            <<"env">> => maps:get(env, Scalars),
            <<"uid">> => Uid,
            <<"did">> => Did,
            <<"partition_key">> => Cursor,
            <<"applied_seq">> => AppliedSeq,
            <<"last_event_id">> => maps:get(last_event_id, Scalars),
            <<"protocol_version">> => 1,
            <<"committed_observed">> => maps:get(committed_observed, Scalars)
        })
    ),
    #{
        event_id => EventId,
        idempotency_key => EventId,
        partition_key => DevackPartition,
        schema_version => 1,
        event_type => <<"sync.device_ack.v1">>,
        producer_id => <<"device_ack_service">>,
        payload => Payload
    }.

%% 光标键结构校验（与后端 uids_from_cursor_key 同口径）：c2c:min:max、
%% 两端正整数且不相等。所有权由后端入口校验，这里只挡结构垃圾。
%% Cursor key shape check (same rules as the backend uids_from_cursor_key):
%% c2c:min:max with two distinct positive integers. Ownership is checked at
%% the backend entry; this only blocks structural garbage.
cursor_key_shape(Cursor) ->
    case binary:split(Cursor, <<":">>, [global]) of
        [<<"c2c">>, MinBin, MaxBin] ->
            case {decimal_value(MinBin), decimal_value(MaxBin)} of
                {Min, Max} when
                    is_integer(Min), Min > 0, is_integer(Max), Max > 0, Min =/= Max
                ->
                    true;
                _ ->
                    false
            end;
        _ ->
            false
    end.

decimal_value(Bin) ->
    case [C || C <- binary_to_list(Bin), C < $0 orelse C > $9] of
        [] when byte_size(Bin) > 0, byte_size(Bin) =< 19 ->
            binary_to_integer(Bin);
        _ ->
            invalid
    end.

strict_int_arg(Args, Key) ->
    case maps:get(Key, Args, undefined) of
        N when is_integer(N), N >= 0, N < 1 bsl 63 -> N;
        _ -> invalid
    end.

%% 通知正文（opaque binary）：上限对齐单请求上限（bin_arg 的 512 对富通知不够）。
%% The notice body (opaque binary): capped at the per-request limit (bin_arg's
%% 512 is too small for rich payloads).
payload_arg(Args) ->
    case maps:get(<<"payload">>, Args, <<>>) of
        P when is_binary(P), byte_size(P) > 0, byte_size(P) =< ?DEFAULT_MAX_REQUEST_BYTES ->
            {ok, P};
        _ ->
            {error, <<"bad_request">>}
    end.

%% verify_recipient 的事件重建：读回事件的固定 7 键逐键显式重建、多余键
%% 丢弃（与 decode_op 其余 op 同哲学），键集/类型不符即拒。
%% verify_recipient event rebuild: the read-back event's fixed 7 keys are
%% rebuilt explicitly, unknown keys dropped (same philosophy as every other
%% decode_op); any shape drift is refused.
verify_recipient_event_arg(Args) ->
    case maps:get(<<"event">>, Args, undefined) of
        E when is_map(E) ->
            EventId = bin_arg(E, <<"event_id">>),
            Idem = bin_arg(E, <<"idempotency_key">>),
            Partition = bin_arg(E, <<"partition_key">>),
            EventType = bin_arg(E, <<"event_type">>),
            Payload = maps:get(<<"payload">>, E, <<>>),
            Schema = non_neg_int_arg(E, <<"schema_version">>),
            Seq = strict_int_arg(E, <<"partition_seq">>),
            WellFormed =
                byte_size(EventId) > 0 andalso byte_size(Idem) > 0 andalso
                    byte_size(Partition) > 0 andalso byte_size(EventType) > 0 andalso
                    is_binary(Payload) andalso Schema > 0 andalso
                    is_integer(Seq) andalso Seq > 0,
            NotBefore = maps:get(<<"not_before_ms">>, E, 0),
            %% not_before_ms is covered by canonical_hash for scheduled
            %% (append_recipient_at) recipient events; preserve it only when
            %% present as a positive integer, never forward arbitrary keys.
            NotBeforeOk =
                case maps:is_key(<<"not_before_ms">>, E) of
                    true -> is_integer(NotBefore) andalso NotBefore > 0;
                    false -> true
                end,
            case WellFormed andalso NotBeforeOk of
                true ->
                    Base = #{
                        event_id => EventId,
                        idempotency_key => Idem,
                        partition_key => Partition,
                        partition_seq => Seq,
                        schema_version => Schema,
                        event_type => EventType,
                        payload => Payload
                    },
                    Event =
                        case maps:is_key(<<"not_before_ms">>, E) of
                            true -> Base#{not_before_ms => NotBefore};
                            false -> Base
                        end,
                    {ok, Event};
                false ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

%% append_c2c_action 的 wire 标量（payload map）：逐键显式重建；缺失/类型错
%% 以 invalid 哨兵落进派生层校验，最终一律 bad_request（fail-closed）。
%% append_c2c_action wire scalars (payload map): rebuilt key by key; missing
%% or mistyped keys carry an invalid sentinel into the derivation checks and
%% end up as bad_request (fail-closed).
c2c_action_scalars(Args) ->
    case maps:get(<<"payload">>, Args, undefined) of
        P when is_map(P) ->
            {ok, #{
                channel => read_ack,
                wire_uid => strict_int_arg(P, <<"uid">>),
                wire_did => bin_arg(P, <<"did">>),
                peer => strict_int_arg(P, <<"peer">>),
                action => bin_arg(P, <<"action">>),
                msg_ids => c2c_targets_arg(P, <<"msg_ids">>),
                read_at => strict_int_arg(P, <<"read_at">>),
                judged_at => strict_int_arg(P, <<"judged_at">>),
                correlation => optional_bin_arg(P, <<"correlation">>, 256),
                env => bin_arg(P, <<"env">>)
            }};
        _ ->
            {error, <<"bad_request">>}
    end.

%% append_c2c_mutation 的 request 标量：kind 映射为既有原子（不创建新原子），
%% target 形状按 kind 分支（read 为列表、edit/revoke 为单目标 binary），content
%% 上限对齐 imboy_journal_c2c_mutation 的 16384 字节。事件 id/分区/payload 不在
%% wire 上——由机器端按 proof 与 epoch 派生。
%% append_c2c_mutation request scalars: kind maps to existing atoms (no new
%% atom creation), target shape branches on kind (list for read, single binary
%% for edit/revoke), content is capped at imboy_journal_c2c_mutation's 16384
%% bytes. The event id/partition/payload never come from the wire — the machine
%% derives them from the proof and epoch.
mutation_request_arg(Args) ->
    case maps:get(<<"request">>, Args, undefined) of
        R when is_map(R) ->
            Kind = mutation_kind_arg(bin_arg(R, <<"kind">>)),
            Target = mutation_target_arg(Kind, R),
            RequestId = bin_arg(R, <<"request_id">>),
            Content = content_bin_arg(R),
            ValidTarget =
                case Kind of
                    read ->
                        is_list(Target) andalso Target =/= [] andalso
                            length(Target) =< 64 andalso
                            lists:all(
                                fun(T) ->
                                    is_binary(T) andalso byte_size(T) > 0 andalso byte_size(T) =< 40
                                end,
                                Target
                            );
                    _ ->
                        is_binary(Target) andalso byte_size(Target) > 0 andalso
                            byte_size(Target) =< 40
                end,
            case
                Kind =/= invalid andalso ValidTarget andalso
                    is_binary(RequestId) andalso byte_size(RequestId) > 0 andalso
                    byte_size(RequestId) =< 40 andalso is_binary(Content)
            of
                true ->
                    {ok, #{
                        kind => Kind, target => Target, request_id => RequestId, content => Content
                    }};
                false ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

mutation_kind_arg(<<"read">>) -> read;
mutation_kind_arg(<<"edit">>) -> edit;
mutation_kind_arg(<<"revoke">>) -> revoke;
mutation_kind_arg(_) -> invalid.

mutation_target_arg(read, R) ->
    case maps:get(<<"target">>, R, undefined) of
        L when is_list(L) ->
            case
                lists:all(
                    fun(T) ->
                        is_binary(T) andalso byte_size(T) > 0 andalso byte_size(T) =< 40
                    end,
                    L
                )
            of
                true -> L;
                false -> invalid
            end;
        _ ->
            invalid
    end;
mutation_target_arg(_, R) ->
    bin_arg(R, <<"target">>).

content_bin_arg(R) ->
    case maps:get(<<"content">>, R, undefined) of
        B when is_binary(B), byte_size(B) =< 16384 -> B;
        _ -> invalid
    end.

%% verify_c2c_mutation / c2c_projected_read_source_positions 的事件重建：
%% 机器哈希 = term_to_binary(maps:remove([partition_seq, accepted_at_ms], Event))，
%% 因此除这两个元数据键外还必须带上 partition_seq、accepted_at_ms 和全部原始
%% 事件字段（含可选 request_time_ms）——少一个键哈希即不符。payload 是 ETF
%% （非 UTF-8 二进制，read 批可达数 KB），wire 上走显式 payload_b64（base64
%% 纯 ASCII），这里解码还原为原始 ETF binary，不用 bin_arg 的 512 上限。
%% Event rebuild for verify_c2c_mutation / c2c_projected_read_source_positions:
%% the machine digest is term_to_binary(maps:without([partition_seq, accepted_at_ms], Event)),
%% so besides partition_seq and accepted_at_ms every original event field must
%% be present (optional request_time_ms included when present) or the digest
%% mismatches. payload is ETF (non-UTF-8, up to kilobytes), so it crosses the
%% wire as payload_b64 and is decoded here back to exact bytes.
%% payload_b64 解码：输入长度先按 max 预检，再验 base64 合法性与解码后上限；
%% 非法一律返回 invalid（非 binary，使上层 WellFormed=false）。
payload_b64_arg(E) ->
    B64 = maps:get(<<"payload_b64">>, E, undefined),
    MaxBytes = ?DEFAULT_MAX_REQUEST_BYTES,
    case is_binary(B64) andalso byte_size(B64) =< ((MaxBytes * 4) div 3) + 16 of
        true ->
            try base64:decode(B64) of
                D when is_binary(D), byte_size(D) =< MaxBytes -> D;
                _ -> invalid
            catch
                _:_ -> invalid
            end;
        false ->
            invalid
    end.

c2c_mutation_event_arg(Args) ->
    case maps:get(<<"event">>, Args, undefined) of
        E when is_map(E) ->
            EventId = bin_arg(E, <<"event_id">>),
            Idem = bin_arg(E, <<"idempotency_key">>),
            Partition = bin_arg(E, <<"partition_key">>),
            EventType = bin_arg(E, <<"event_type">>),
            Producer = bin_arg(E, <<"producer_id">>),
            Payload = payload_b64_arg(E),
            Schema = non_neg_int_arg(E, <<"schema_version">>),
            Seq = strict_int_arg(E, <<"partition_seq">>),
            Accepted = strict_int_arg(E, <<"accepted_at_ms">>),
            RequestTime = optional_pos_int(E, <<"request_time_ms">>),
            WellFormed =
                byte_size(EventId) > 0 andalso byte_size(Idem) > 0 andalso
                    byte_size(Partition) > 0 andalso byte_size(EventType) > 0 andalso
                    byte_size(Producer) > 0 andalso
                    is_binary(Payload) andalso byte_size(Payload) > 0 andalso
                    byte_size(Payload) =< ?DEFAULT_MAX_REQUEST_BYTES andalso
                    Schema > 0 andalso is_integer(Seq) andalso Seq > 0 andalso
                    is_integer(Accepted) andalso Accepted > 0 andalso RequestTime =/= invalid,
            case WellFormed of
                true ->
                    Base = #{
                        event_id => EventId,
                        idempotency_key => Idem,
                        partition_key => Partition,
                        schema_version => Schema,
                        event_type => EventType,
                        producer_id => Producer,
                        payload => Payload,
                        partition_seq => Seq,
                        accepted_at_ms => Accepted
                    },
                    Event1 =
                        case RequestTime of
                            undefined -> Base;
                            N when is_integer(N) -> Base#{request_time_ms => N}
                        end,
                    {ok, Event1};
                false ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

optional_pos_int(E, Key) ->
    case maps:find(Key, E) of
        error -> undefined;
        {ok, N} when is_integer(N), N > 0, N < 1 bsl 63 -> N;
        _ -> invalid
    end.

c2c_targets_arg(P, Key) ->
    case maps:get(Key, P, undefined) of
        L when is_list(L) ->
            case
                lists:all(
                    fun(Id) ->
                        is_binary(Id) andalso byte_size(Id) > 0 andalso byte_size(Id) =< 64
                    end,
                    L
                )
            of
                true -> L;
                false -> invalid
            end;
        _ ->
            invalid
    end.

%% 缺省 <<>>；存在但不是受限长度 binary 时以 invalid 哨兵拒（不静默降级）。
%% Missing defaults to <<>>; present but not a bounded binary is refused with
%% an invalid sentinel instead of silently degrading.
optional_bin_arg(P, Key, Max) ->
    case maps:find(Key, P) of
        error -> <<>>;
        {ok, B} when is_binary(B), byte_size(B) =< Max -> B;
        _ -> invalid
    end.

%% Proof: exact rebuild of the facade lease proof — imboy_journal_lease 的
%% valid_shape 要求 proof/versions 的键数精确匹配（c2c_send 9/6，session 8/3），
%% 因此这里逐键重建、多键少键都拒绝（fail-closed）。窗口与版本单调性由
%% 机器端 valid_for_command 复核；本层只做类型/边界重建。
%% Proof: exact rebuild of the facade lease proof — valid_shape pins the
%% exact key counts (c2c_send 9/6, session 8/3), so each key is rebuilt
%% explicitly and any extra/missing wire key is refused (fail-closed). The
%% window and version-monotonicity are re-checked machine-side by
%% valid_for_command; this layer only rebuilds types and bounds.
proof_arg(Aud, Args) ->
    case maps:get(<<"proof">>, Args, undefined) of
        P when is_map(P) -> build_proof(Aud, P);
        _ -> {error, <<"bad_request">>}
    end.

build_proof(session, P) ->
    case
        {
            aud_arg(maps:get(<<"aud">>, P, <<>>)),
            identity_keys(P),
            time_window(P),
            versions_arg(session, P)
        }
    of
        {session, {ok, Identity}, {ok, Issued, Expires}, {ok, Versions}} ->
            {ok, Identity#{
                aud => session,
                issued_at_ms => Issued,
                expires_at_ms => Expires,
                versions => Versions
            }};
        _ ->
            {error, <<"bad_request">>}
    end;
build_proof(c2c_send, P) ->
    Subject = non_neg_int_arg(P, <<"subject">>),
    case
        {
            aud_arg(maps:get(<<"aud">>, P, <<>>)),
            identity_keys(P),
            Subject,
            time_window(P),
            versions_arg(c2c_send, P)
        }
    of
        {c2c_send, {ok, Identity}, Subject, {ok, Issued, Expires}, {ok, Versions}} when
            Subject > 0
        ->
            {ok, Identity#{
                aud => c2c_send,
                subject => Subject,
                issued_at_ms => Issued,
                expires_at_ms => Expires,
                versions => Versions
            }};
        _ ->
            {error, <<"bad_request">>}
    end.

aud_arg(<<"c2c_send">>) -> c2c_send;
aud_arg(<<"session">>) -> session;
aud_arg(_) -> <<>>.

%% {ok, #{tenant, actor, device, session}} | {error, bad_request}
identity_keys(P) ->
    Tenant = bin_arg(P, <<"tenant">>),
    Actor = non_neg_int_arg(P, <<"actor">>),
    Device = opaque_bin_arg(P, <<"device">>, 256),
    Session = opaque_bin_arg(P, <<"session">>, 256),
    case {Tenant, Actor, Device, Session} of
        {T, A, D, S} when
            byte_size(T) > 0,
            byte_size(T) =< 128,
            A > 0,
            byte_size(D) > 0,
            byte_size(D) =< 256,
            byte_size(S) > 0,
            byte_size(S) =< 256
        ->
            {ok, #{tenant => T, actor => A, device => D, session => S}};
        _ ->
            {error, <<"bad_request">>}
    end.

%% c2c_send 身份带 subject（机器端 keys(c2c_send, ...) 要求），session 身份 4 键。
identity_keys_with_aud(c2c_send, P) ->
    case identity_keys(P) of
        {ok, Identity} ->
            Subject = non_neg_int_arg(P, <<"subject">>),
            case Subject > 0 of
                true -> {ok, Identity#{subject => Subject}};
                false -> {error, <<"bad_request">>}
            end;
        {error, _} = E ->
            E
    end;
identity_keys_with_aud(session, P) ->
    identity_keys(P);
identity_keys_with_aud(_, _) ->
    {error, <<"bad_request">>}.

%% {ok, Issued, Expires} | {error, bad_request} — 正整数且 Expires > Issued。
time_window(P) ->
    Issued = non_neg_int_arg(P, <<"issued_at_ms">>),
    Expires = non_neg_int_arg(P, <<"expires_at_ms">>),
    case Issued > 0 andalso Expires > Issued of
        true -> {ok, Issued, Expires};
        false -> {error, <<"bad_request">>}
    end.

%% versions 六键（c2c_send）/ 三键（session），全部正整数；嵌套在
%% proof 的 "versions" 键下读取。
versions_arg(c2c_send, P) ->
    case versions_arg(session, P) of
        {ok, V} ->
            VersionsMap = versions_map(P),
            Subject = ver_int(VersionsMap, <<"subject">>),
            Forward = ver_int(VersionsMap, <<"forward">>),
            Reverse = ver_int(VersionsMap, <<"reverse">>),
            case Subject > 0 andalso Forward > 0 andalso Reverse > 0 of
                true -> {ok, V#{subject => Subject, forward => Forward, reverse => Reverse}};
                false -> {error, <<"bad_request">>}
            end;
        E ->
            E
    end;
versions_arg(session, P) ->
    VersionsMap = versions_map(P),
    Actor = ver_int(VersionsMap, <<"actor">>),
    Device = ver_int(VersionsMap, <<"device">>),
    Session = ver_int(VersionsMap, <<"session">>),
    case Actor > 0 andalso Device > 0 andalso Session > 0 of
        true -> {ok, #{actor => Actor, device => Device, session => Session}};
        false -> {error, <<"bad_request">>}
    end.

versions_map(P) ->
    case maps:get(<<"versions">>, P, undefined) of
        V when is_map(V) -> V;
        _ -> #{}
    end.

ver_int(VersionsMap, Key) ->
    case maps:get(Key, VersionsMap, 0) of
        N when is_integer(N), N > 0, N < 1 bsl 63 -> N;
        _ -> 0
    end.

%% {ok, Aud, Identity} | {error, bad_request}
identity_arg(Args) ->
    Aud = aud_arg(bin_arg(Args, <<"aud">>)),
    case {Aud, maps:get(<<"identity">>, Args, undefined)} of
        {Aud0, I} when Aud0 =/= <<>>, is_map(I) ->
            case identity_keys_with_aud(Aud0, I) of
                {ok, Identity} -> {ok, {Aud0, Identity}};
                {error, _} = E -> E
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

seq_arg(Args, Key) ->
    case maps:get(Key, Args, 0) of
        N when is_integer(N), N >= 0, N < 1 bsl 63 -> N;
        _ -> 0
    end.

epoch_value_arg(Args, Key) ->
    case maps:get(Key, Args, 0) of
        N when is_integer(N), N > 0, N < 1 bsl 63 -> N;
        _ -> 0
    end.

%% Event: explicit allowlist of the append_if_owner_and_lease event shape.
event_arg(Args) ->
    case maps:get(<<"event">>, Args, undefined) of
        E when is_map(E) ->
            EventId = bin_arg(E, <<"event_id">>),
            Idem = bin_arg(E, <<"idempotency_key">>),
            Partition = bin_arg(E, <<"partition_key">>),
            Payload = maps:get(<<"payload">>, E, <<>>),
            Schema = non_neg_int_arg(E, <<"schema_version">>),
            EventType = bin_arg(E, <<"event_type">>),
            Producer = bin_arg(E, <<"producer_id">>),
            case {EventId, Idem, Partition, Schema, Payload} of
                {<<>>, _, _, _, _} ->
                    {error, <<"bad_request">>};
                {_, <<>>, _, _, _} ->
                    {error, <<"bad_request">>};
                {_, _, <<>>, _, _} ->
                    {error, <<"bad_request">>};
                {_, _, _, 0, _} ->
                    {error, <<"bad_request">>};
                {_, _, _, _, P} when is_binary(P), byte_size(P) =< ?DEFAULT_MAX_REQUEST_BYTES ->
                    Event0 = #{
                        event_id => EventId,
                        idempotency_key => Idem,
                        partition_key => Partition,
                        schema_version => Schema,
                        payload => P
                    },
                    Event1 =
                        case EventType of
                            <<>> -> Event0;
                            _ -> Event0#{event_type => EventType}
                        end,
                    Event2 =
                        case Producer of
                            <<>> -> Event1;
                            _ -> Event1#{producer_id => Producer}
                        end,
                    {ok, Event2};
                _ ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

%% ===================================================================
%% Op execution
%% ===================================================================

run_op(ReqId, Op, Call) ->
    try execute(Call) of
        Result ->
            case lists:member(Op, ?ETF_REPLY_OPS) of
                true -> etf_success(ReqId, Result);
                false -> success(ReqId, Result)
            end
    catch
        Class:Reason:Stacktrace ->
            logger:warning(
                "imboy_journal_transport op crashed op=~ts class=~ts reason=~200P at=~200P",
                [Op, atom_to_binary(Class, utf8), Reason, Stacktrace, 5]
            ),
            failure(ReqId, <<"op_failed">>)
    end.

execute({projection_wire, Call, Timeout}) ->
    imboy_journal_projection_wire:execute(Call, Timeout);
execute({health}) ->
    imboy_journal:health();
execute({overview}) ->
    imboy_journal:overview();
execute({list_partitions}) ->
    imboy_journal:list_partitions();
execute({check_c2c_lease, Proof, Timeout}) ->
    imboy_journal:check_c2c_lease(Proof, Timeout);
execute({check_session_lease, Proof, Timeout}) ->
    imboy_journal:check_session_lease(Proof, Timeout);
execute({current_lease_versions, Aud, Identity, Timeout}) ->
    imboy_journal:current_lease_versions(Aud, Identity, Timeout);
execute({ensure_lease_versions, Aud, Identity, Timeout}) ->
    imboy_journal:ensure_lease_versions(Aud, Identity, Timeout);
execute({ensure_enterprise_lease_versions_at, Aud, Identity, Timeout}) ->
    imboy_journal:ensure_enterprise_lease_versions_at(Aud, Identity, Timeout);
execute(
    {activate_partition_cutover, Key, Tenant, Epoch, JournalStart, ConvStart, HighWater, Timeout}
) ->
    imboy_journal:activate_partition_cutover(
        Key,
        Tenant,
        Epoch,
        JournalStart,
        ConvStart,
        HighWater,
        Timeout
    );
execute({partition_cutover, Key, Timeout}) ->
    imboy_journal:partition_cutover(Key, Timeout);
execute({partition_head, Key, Timeout}) ->
    imboy_journal:partition_head(Key, Timeout);
execute({read_partition_page, Key, From, Limit, Timeout}) ->
    imboy_journal:read_partition_page(Key, From, Limit, Timeout);
execute({checkpoint_position, Consumer, Key}) ->
    imboy_journal:checkpoint_position(Consumer, Key);
execute({checkpoint, Consumer, Key, Through, Timeout}) ->
    imboy_journal:checkpoint(Consumer, Key, Through, Timeout);
execute({append_owned_c2c, Event, Epoch, Proof, Timeout}) ->
    imboy_journal:append_if_owner_and_lease(Event, Epoch, Proof, Timeout);
execute({append_owned_c2c_with_revisions, Event, Epoch, Proof, Expected, Timeout}) ->
    imboy_journal:append_if_owner_and_revisions(Event, Epoch, Proof, Expected, Timeout);
execute({c2c_replay_refs, Proof, After, Limit, Timeout}) ->
    imboy_journal:c2c_replay_refs(Proof, After, Limit, Timeout);
execute({confirmed_c2c_devices, Target, Tenant, To, Devices, Timeout}) ->
    imboy_journal:confirmed_c2c_devices(Target, Tenant, To, Devices, Timeout);
execute({append_c2c_message_ack, Target, Proof, Timeout}) ->
    imboy_journal:append_c2c_message_ack(Target, Proof, Timeout);
execute({append_device_ack, Proof, Event, Timeout}) ->
    imboy_journal:append_if_session_lease(Proof, Event, Timeout);
execute({append_recipient, Tenant, Recipient, Source, Payload, Timeout}) ->
    imboy_journal:append_recipient(Tenant, Recipient, Source, Payload, Timeout);
execute({append_c2c_action, Proof, Event, Timeout}) ->
    imboy_journal:append_if_session_lease(Proof, Event, Timeout);
execute({due_recipient_hints, Limit, Timeout}) ->
    imboy_journal:due_recipient_hints(Limit, Timeout);
execute({complete_recipient_hint, Due, Id, Timeout}) ->
    imboy_journal:complete_recipient_hint(Due, Id, Timeout);
execute({append_recipient_at, Tenant, Recipient, Source, Payload, Due, Timeout}) ->
    imboy_journal:append_recipient_at(Tenant, Recipient, Source, Payload, Due, Timeout);
execute({scheduled_recipient_mutation, Tenant, Recipient, Source, Action, Token, Timeout}) ->
    imboy_journal:scheduled_recipient_mutation(
        Tenant, Recipient, Source, Action, Token, Timeout
    );
execute({scheduled_recipient_holds, Tenant, After, Limit, Timeout}) ->
    imboy_journal:scheduled_recipient_holds(Tenant, After, Limit, Timeout);
execute({group_member_status, Group, Tenant, Epoch, Actor, Timeout}) ->
    imboy_journal:group_member_status(Group, Tenant, Epoch, Actor, Timeout);
execute({append_group_action, Group, Epoch, Request, Proof, Timeout}) ->
    imboy_journal:append_group_action(Group, Epoch, Request, Proof, Timeout);
execute({group_action_recipients, Group, Epoch, Proof, Timeout}) ->
    imboy_journal:group_action_recipients(Group, Epoch, Proof, Timeout);
execute({set_lease_fence, Key, Version, Status, Timeout}) ->
    imboy_journal:set_lease_fence(Key, Version, Status, Timeout);
execute({partition_owner, Partition, Timeout}) ->
    imboy_journal:partition_owner(Partition, Timeout);
execute({expiring_grant, Tenant, Operation, Timeout}) ->
    imboy_journal:expiring_grant(Tenant, Operation, Timeout);
execute({group_send_context, Group, Epoch, Proof, Timeout}) ->
    imboy_journal:group_send_context(Group, Epoch, Proof, Timeout);
%% Unauthenticated test/local dispatch never confers reader admission.
execute({c2g_attachment_write_ready, _Timeout}) -> false;
execute({c2g_attachment_reader_identity, _Timeout}) -> {error,reader_admission_required};
execute({append_group_with_sequence, Event, Group, Epoch, MV, Proof, Timeout}) ->
    imboy_journal:append_group_with_sequence(Event, Group, Epoch, MV, Proof, Timeout);
execute({append_group_with_reader_epoch, Event, Group, Epoch, MV, Proof, Fingerprint, ReaderEpoch, Timeout}) ->
    imboy_journal:append_group_with_reader_epoch(Event, Group, Epoch, MV, Proof, Fingerprint, ReaderEpoch, Timeout);
execute({group_member_status_batch, Tenant, Actor, Groups, Timeout}) ->
    imboy_journal:group_member_status_batch(Tenant, Actor, Groups, Timeout);
execute({append_group_device_ack, Group, Epoch, Target, Proof, Timeout}) ->
    imboy_journal:append_group_device_ack(Group, Epoch, Target, Proof, Timeout);
execute({append_s2c_device_ack, Target, Proof, Timeout}) ->
    imboy_journal:append_s2c_device_ack(Target, Proof, Timeout);
execute({verify_s2c_device_ack, Event, Timeout}) ->
    imboy_journal:verify_s2c_device_ack(Event, Timeout);
execute({append_s2c_delete, Action, Scope, Target, Epoch, Proof, Timeout}) ->
    imboy_journal:append_s2c_delete(Action, Scope, Target, Epoch, Proof, Timeout);
execute({verify_s2c_delete, Event, Timeout}) ->
    imboy_journal:verify_s2c_delete(Event, Timeout);
execute({append_fenced_event, Request, Proof, Timeout}) ->
    imboy_journal:append_fenced_event(Request, Proof, Timeout);
execute({fenced_event_receipt, Request, Proof, Timeout}) ->
    imboy_journal:fenced_event_receipt(Request, Proof, Timeout);
execute({verify_fenced_event, Event, Timeout}) ->
    imboy_journal:verify_fenced_event(Event, Timeout);
execute({channel_audience, Tenant, Operation, Timeout}) ->
    imboy_journal:channel_audience(Tenant, Operation, Timeout);
execute({fenced_partition_progress, Consumer, Partition, Timeout}) ->
    imboy_journal:fenced_partition_progress(Consumer, Partition, Timeout);
execute({append_c2c_mutation, Epoch, Request, Proof, Timeout}) ->
    imboy_journal:append_c2c_mutation(Epoch, Request, Proof, Timeout);
execute({c2c_mutation_accepted_at, EventId, Timeout}) ->
    imboy_journal:c2c_mutation_accepted_at(EventId, Timeout);
execute({verify_c2c_mutation, Event, Timeout}) ->
    imboy_journal:verify_c2c_mutation(Event, Timeout);
execute({c2c_projected_read_source_positions, Event, Timeout}) ->
    imboy_journal:c2c_projected_read_source_positions(Event, Timeout);
execute({verify_recipient, Event, Timeout}) ->
    imboy_journal:verify_recipient(Event, Timeout);
execute({supports_personal_group_activation, Timeout}) ->
    imboy_journal:supports_personal_group_activation(Timeout);
execute({supports_workspace_group_activation, Timeout}) ->
    imboy_journal:supports_workspace_group_activation(Timeout);
execute({bind_group_moderation_roles, Tenant, Group, Epoch, Roles, Timeout}) ->
    imboy_journal:bind_group_moderation_roles(Tenant, Group, Epoch, Roles, Timeout);
execute({bind_parent_group_moderation_roles, Tenant, Group, Epoch, Roles, Timeout}) ->
    imboy_journal:bind_parent_group_moderation_roles(Tenant, Group, Epoch, Roles, Timeout);
execute({activate_group_baseline, A1, A2, A3, A4, A5, Timeout}) ->
    imboy_journal:activate_group_baseline(A1, A2, A3, A4, A5, Timeout);
execute({activate_parent_group_baseline, A1, A2, A3, A4, A5, A6, Timeout}) ->
    imboy_journal:activate_parent_group_baseline(A1, A2, A3, A4, A5, A6, Timeout);
execute({admit_channel_group_member, A1, A2, A3, A4, A5, A6, A7, Timeout}) ->
    imboy_journal:admit_channel_group_member(A1, A2, A3, A4, A5, A6, A7, Timeout);
execute({append, A1, Timeout}) ->
    imboy_journal:append(A1, Timeout);
execute({append_authorized_group_mute, A1, A2, A3, Timeout}) ->
    imboy_journal:append_authorized_group_mute(A1, A2, A3, Timeout);
execute({append_cs_device_ack, A1, A2, Timeout}) ->
    imboy_journal:append_cs_device_ack(A1, A2, Timeout);
execute({append_cs_widget_event, A1, A2, Timeout}) ->
    imboy_journal:append_cs_widget_event(A1, A2, Timeout);
execute({append_enterprise_c2c, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:append_enterprise_c2c(A1, A2, A3, A4, Timeout);
execute({append_enterprise_channel, A1, A2, A3, Timeout}) ->
    imboy_journal:append_enterprise_channel(A1, A2, A3, Timeout);
execute({append_enterprise_system_group_with_reader_epoch, Event, Group, Epoch,
         Proof, Authority, Fingerprint, ReaderEpoch, Timeout}) ->
    imboy_journal:append_enterprise_system_group_with_reader_epoch(Event, Group, Epoch,
        Proof, Authority, Fingerprint, ReaderEpoch, Timeout);
execute({append_enterprise_system_group, _, _, _, _, _, _}) ->
    {error, reader_admission_required};
execute({append_enterprise_group, A1, A2, A3, A4, A5, A6, Timeout}) ->
    imboy_journal:append_enterprise_group(A1, A2, A3, A4, A5, A6, Timeout);
execute({append_group_alias, A1, A2, A3, A4, A5, Timeout}) ->
    imboy_journal:append_group_alias(A1, A2, A3, A4, A5, Timeout);
execute({append_group_mute, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:append_group_mute(A1, A2, A3, A4, Timeout);
execute({append_group_role_change, A1, A2, A3, Timeout}) ->
    imboy_journal:append_group_role_change(A1, A2, A3, Timeout);
execute({append_rtc_signal, A1, A2, A3, Timeout}) ->
    imboy_journal:append_rtc_signal(A1, A2, A3, Timeout);
execute({c2c_mutation_replay_refs, A1, A2, A3, Timeout}) ->
    imboy_journal:c2c_mutation_replay_refs(A1, A2, A3, Timeout);
execute({c2c_read_source_positions, A1, Timeout}) ->
    imboy_journal:c2c_read_source_positions(A1, Timeout);
execute({check_group_action_replay, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:check_group_action_replay(A1, A2, A3, A4, Timeout);
execute({check_group_alias_notice, A1, A2, A3, A4, A5, A6, A7, Timeout}) ->
    imboy_journal:check_group_alias_notice(A1, A2, A3, A4, A5, A6, A7, Timeout);
execute({check_group_mute_notice, A1, A2, A3, A4, A5, A6, A7, Timeout}) ->
    imboy_journal:check_group_mute_notice(A1, A2, A3, A4, A5, A6, A7, Timeout);
execute({check_group_parent_authority, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:check_group_parent_authority(A1, A2, A3, A4, Timeout);
execute({check_group_replay_tenure, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:check_group_replay_tenure(A1, A2, A3, A4, Timeout);
execute({check_group_role_notice, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:check_group_role_notice(A1, A2, A3, A4, Timeout);
execute({check_rtc_delivery_leases, A1, A2, A3, Timeout}) ->
    imboy_journal:check_rtc_delivery_leases(A1, A2, A3, Timeout);
execute({check_rtc_sender_at_head, A1, A2, Timeout}) ->
    imboy_journal:check_rtc_sender_at_head(A1, A2, Timeout);
execute({check_rtc_sibling_leases, A1, A2, A3, Timeout}) ->
    imboy_journal:check_rtc_sibling_leases(A1, A2, A3, Timeout);
execute({check_s2c_group_recipient, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:check_s2c_group_recipient(A1, A2, A3, A4, Timeout);
execute({claim_external_enterprise_receipt, A1, A2, A3, Timeout}) ->
    imboy_journal:claim_external_enterprise_receipt(A1, A2, A3, Timeout);
execute({cs_conversation_replay, A1, A2, Timeout}) ->
    imboy_journal:cs_conversation_replay(A1, A2, Timeout);
execute({cs_conversation_response, A1, A2, Timeout}) ->
    imboy_journal:cs_conversation_response(A1, A2, Timeout);
execute({cs_legacy_reservation, A1, A2, A3, Timeout}) ->
    imboy_journal:cs_legacy_reservation(A1, A2, A3, Timeout);
execute({cs_widget_receipt, A1, A2, Timeout}) ->
    imboy_journal:cs_widget_receipt(A1, A2, Timeout);
execute({cs_widget_replay, A1, A2, Timeout}) ->
    imboy_journal:cs_widget_replay(A1, A2, Timeout);
execute({cs_widget_response, A1, A2, Timeout}) ->
    imboy_journal:cs_widget_response(A1, A2, Timeout);
execute({dissolve_group, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:dissolve_group(A1, A2, A3, A4, Timeout);
execute({enable_group_encryption, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:enable_group_encryption(A1, A2, A3, A4, Timeout);
execute({enterprise_system_group_member_context,_,_})->{error,reader_admission_required};
execute({mutate_enterprise_system_group_members,_,_,_,_})->{error,reader_admission_required};
execute({enterprise_system_group_member_context_with_reader_epoch,Command,Fingerprint,Epoch,Timeout})->
    imboy_journal:enterprise_system_group_member_context_with_reader_epoch(Command,Fingerprint,Epoch,Timeout);
execute({mutate_enterprise_system_group_members_with_reader_epoch,Command,Receipt,Events,Fingerprint,Epoch,Timeout})->
    imboy_journal:mutate_enterprise_system_group_members_with_reader_epoch(Command,Receipt,Events,Fingerprint,Epoch,Timeout);
execute({enterprise_system_group_member_receipt,Group,Epoch,Intent,Timeout})->
    imboy_journal:enterprise_system_group_member_receipt(Group,Epoch,Intent,Timeout);
execute({enterprise_system_group_member_publication,Intent,Digest,Timeout})->
    imboy_journal:enterprise_system_group_member_publication(Intent,Digest,Timeout);
execute({settle_enterprise_system_group_member_receipt,Intent,Digest,Token,Timeout})->
    imboy_journal:settle_enterprise_system_group_member_receipt(Intent,Digest,Token,Timeout);
execute({enterprise_system_group_send_context, Group, Epoch, Proof, Source, Display, Authority, Timeout}) ->
    imboy_journal:enterprise_system_group_send_context(Group, Epoch, Proof, Source, Display, Authority, Timeout);
execute({enterprise_group_send_context, A1, A2, A3, Timeout}) ->
    imboy_journal:enterprise_group_send_context(A1, A2, A3, Timeout);
execute({enterprise_nonce_cutover, A1, A2, Timeout}) ->
    imboy_journal:enterprise_nonce_cutover(A1, A2, Timeout);
execute({enterprise_receipt_cutover, A1, A2, Timeout}) ->
    imboy_journal:enterprise_receipt_cutover(A1, A2, Timeout);
execute({group_action_replay_ranges, A1, Timeout}) ->
    imboy_journal:group_action_replay_ranges(A1, Timeout);
execute({group_alias_member_context, A1, A2, Timeout}) ->
    imboy_journal:group_alias_member_context(A1, A2, Timeout);
execute({group_parent_departure_ready, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:group_parent_departure_ready(A1, A2, A3, A4, Timeout);
execute({group_parent_departure_snapshot, A1, A2, A3, A4, A5, A6, Timeout}) ->
    imboy_journal:group_parent_departure_snapshot(A1, A2, A3, A4, A5, A6, Timeout);
execute({group_rejoin_context, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:group_rejoin_context(A1, A2, A3, A4, Timeout);
execute({group_replay_ranges, A1, Timeout}) ->
    imboy_journal:group_replay_ranges(A1, Timeout);
execute({group_role_receipt, A1, A2, A3, Timeout}) ->
    imboy_journal:group_role_receipt(A1, A2, A3, Timeout);
execute({hold_group_parent_authority, A1, A2, A3, A4, A5, Timeout}) ->
    imboy_journal:hold_group_parent_authority(A1, A2, A3, A4, A5, Timeout);
execute({leave_group, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:leave_group(A1, A2, A3, A4, Timeout);
execute({remove_group_member, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:remove_group_member(A1, A2, A3, A4, Timeout);
execute({parent_group_moderation_roles_ready, A1, A2, A3, A4, Timeout}) ->
    imboy_journal:parent_group_moderation_roles_ready(A1, A2, A3, A4, Timeout);
execute({peer_leave_status, A1, A2, A3, A4, A5, A6, A7, Timeout}) ->
    imboy_journal:peer_leave_status(A1, A2, A3, A4, A5, A6, A7, Timeout);
execute({personal_group_scope_ready, A1, A2, A3, Timeout}) ->
    imboy_journal:personal_group_scope_ready(A1, A2, A3, Timeout);
execute({publish_enterprise_resource, A1, A2, Timeout}) ->
    imboy_journal:publish_enterprise_resource(A1, A2, Timeout);
execute({publish_group_parent_authority, A1, A2, A3, A4, A5, A6, Timeout}) ->
    imboy_journal:publish_group_parent_authority(A1, A2, A3, A4, A5, A6, Timeout);
execute({read_rtc_call, A1, A2, Timeout}) ->
    imboy_journal:read_rtc_call(A1, A2, Timeout);
execute({record_personal_group_scope, A1, A2, A3, Timeout}) ->
    imboy_journal:record_personal_group_scope(A1, A2, A3, Timeout);
execute({rejoin_group, A1, A2, A3, A4, A5, A6, A7, A8, Timeout}) ->
    imboy_journal:rejoin_group(A1, A2, A3, A4, A5, A6, A7, A8, Timeout);
execute({reserve_enterprise_nonce, A1, A2, A3, Timeout}) ->
    imboy_journal:reserve_enterprise_nonce(A1, A2, A3, Timeout);
execute({revision_fence, A1, A2, Timeout}) ->
    imboy_journal:revision_fence(A1, A2, Timeout);
execute({revoke_group_parent_member, A1, A2, A3, A4, A5, A6, A7, Timeout}) ->
    imboy_journal:revoke_group_parent_member(A1, A2, A3, A4, A5, A6, A7, Timeout);
execute({s2c_group_recipient_status, A1, A2, A3, A4, A5, Timeout}) ->
    imboy_journal:s2c_group_recipient_status(A1, A2, A3, A4, A5, Timeout);
execute({s2c_replay_refs, A1, A2, A3, Timeout}) ->
    imboy_journal:s2c_replay_refs(A1, A2, A3, Timeout);
execute({set_group_member, A1, A2, A3, A4, A5, Timeout}) ->
    imboy_journal:set_group_member(A1, A2, A3, A4, A5, Timeout);
execute({settle_external_enterprise_receipt, A1, A2, A3, Timeout}) ->
    imboy_journal:settle_external_enterprise_receipt(A1, A2, A3, Timeout);
execute({supports_channel_admission, Timeout}) ->
    imboy_journal:supports_channel_admission(Timeout);
execute({supports_read_only_group_parent, Timeout}) ->
    imboy_journal:supports_read_only_group_parent(Timeout);
execute({verify_cs_device_ack, A1, Timeout}) ->
    imboy_journal:verify_cs_device_ack(A1, Timeout);
execute({get_event, EventId, Timeout}) ->
    imboy_journal:get_event(EventId, Timeout).

%% Result envelope: the facade result is returned verbatim inside "result"
%% (JSON-safe stringification). Facade-specific result semantics
%% (committed/duplicate/timeout/unknown) stay opaque here; the backend client
%% interprets them per op. This keeps one wire contract across single/cluster
%% modes (AGENTS.md §3).
success(ReqId, Result) ->
    #{v => ?PROTOCOL_VERSION, req => ReqId, ok => true, result => jsonable(Result)}.

etf_success(ReqId, Result) ->
    Bin = term_to_binary(Result, [deterministic]),
    #{
        v => ?PROTOCOL_VERSION,
        req => ReqId,
        ok => true,
        result => #{<<"$etf_b64">> => base64:encode(Bin)}
    }.

failure(ReqId, Code) ->
    #{
        v => ?PROTOCOL_VERSION,
        req => ReqId,
        ok => false,
        error => Code,
        result_unknown => false
    }.

%% JSON-safety: stringify atoms/tuples; never crash on unexpected shapes.
jsonable(T) when is_integer(T); is_boolean(T) -> T;
%% ETF payload（如 c2cmut: 的 term_to_binary）含非 UTF-8 字节，直接交给
%% json:encode 会抛 badarg；非合法 UTF-8 binary 统一包成 {"$et_b64": base64}
%% 标记对象，客户端按该单键标记还原回原始二进制（UTF-8 文本 binary 保持
%% 普通 JSON 字符串不变，线上契约对既有通道逐字节不变）。
%% ETF payloads (e.g. c2cmut: term_to_binary) are not valid UTF-8 and crash
%% json:encode; non-UTF-8 binaries travel as a {"$et_b64": base64} tag object
%% that the backend codec restores byte-for-byte. UTF-8 binaries stay plain
%% JSON strings (wire shape unchanged for existing text-payload channels).
jsonable(B) when is_binary(B) ->
    case is_utf8_binary(B) of
        true -> B;
        false -> #{<<"$et_b64">> => base64:encode(B)}
    end;
jsonable(null) ->
    null;
jsonable(A) when is_atom(A) -> atom_to_binary(A, utf8);
jsonable(L) when is_list(L) -> [jsonable(E) || E <- L];
jsonable(M) when is_map(M) ->
    maps:fold(
        fun(K, V, Acc) -> Acc#{jsonable_key(K) => jsonable(V)} end,
        #{},
        M
    );
jsonable(T) when is_tuple(T) ->
    [jsonable(E) || E <- tuple_to_list(T)];
jsonable(_) ->
    <<"unrepresentable">>.

jsonable_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
jsonable_key(K) when is_binary(K) -> K;
jsonable_key(K) when is_integer(K) -> integer_to_binary(K);
jsonable_key(_) -> <<"key_unrepresentable">>.

is_utf8_binary(B) ->
    case unicode:characters_to_binary(B, utf8, utf8) of
        U when is_binary(U) -> true;
        _ -> false
    end.

%% ===================================================================
%% TLS options and config
%% ===================================================================

build_ssl_opts(Config) ->
    [
        {verify, verify_peer},
        {fail_if_no_peer_cert, true},
        {versions, ['tlsv1.3', 'tlsv1.2']},
        {certfile, path_arg(Config, certfile)},
        {keyfile, path_arg(Config, keyfile)},
        {cacertfile, path_arg(Config, cacertfile)},
        {ip, maps:get(listen_ip, Config, {127, 0, 0, 1})},
        {backlog, 16},
        %% 监听器崩溃后 Supervisor 重启不能因 TIME_WAIT 撞 eaddrinuse。
        %% A crashed listener must not fail its supervisor restart with
        %% eaddrinuse against a TIME_WAIT socket.
        {reuseaddr, true},
        %% 行读硬前提：ssl passive recv 在 active=/=false 时一律
        %% {error, einval}（ssl_gen_statem handle_call {recv,...}）。
        %% 硬性前提：若未将 active 设为 false，ssl passive recv 总是返回 einval。
        %% 强制前提：当未将 active 设为 false 时，ssl passive recv 总是返回 einval。
        {active, false},
        %% raw 模式由 request_line/take_line 自有有界缓冲按 \n 分帧，
        %% 在读到换行前即强制行尺寸硬上限。
        {packet, raw},
        {mode, binary},
        {nodelay, true}
    ].

path_arg(Config, Key) ->
    case maps:get(Key, Config, <<>>) of
        B when is_binary(B) -> binary_to_list(B);
        L when is_list(L) -> L;
        _ -> ""
    end.

transport_config() ->
    %% OTP 28+：application:get_env/3 的缺省值直接返回（不包 {ok, _}）。
    case application:get_env(imboy_journal, transport, undefined) of
        undefined ->
            disabled;
        {ok, T} when is_map(T) ->
            evaluate_transport_config(T);
        T when is_map(T) ->
            evaluate_transport_config(T);
        _ ->
            disabled
    end.

evaluate_transport_config(T) ->
    case maps:get(enabled, T, false) of
        true ->
            case valid_transport_config(T) of
                ok -> {ok, T};
                {error, Reason} -> erlang:error({invalid_transport_config, Reason})
            end;
        false ->
            disabled
    end.

valid_transport_config(T) ->
    RolesOk = maps:size(maps:get(roles, T, #{})) > 0,
    FilesExist =
        lists:all(
            fun(K) ->
                case maps:get(K, T, undefined) of
                    F when is_list(F) -> filelib:is_regular(F);
                    F when is_binary(F) -> filelib:is_regular(binary_to_list(F));
                    _ -> false
                end
            end,
            [certfile, keyfile, cacertfile]
        ),
    PortOk =
        case maps:get(port, T, 0) of
            P when is_integer(P), P > 0, P < 65536 -> true;
            _ -> false
        end,
    case {RolesOk, FilesExist, PortOk} of
        {true, true, true} -> ok;
        {false, _, _} -> {error, roles_map_empty};
        {_, false, _} -> {error, cert_files_missing_or_not_regular};
        {_, _, false} -> {error, invalid_port}
    end.
