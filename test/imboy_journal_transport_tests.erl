-module(imboy_journal_transport_tests).
-moduledoc """
窄传输 MVP 的契约单测：请求解析（版本/白名单 fail-closed）、操作参数
重建（精确 proof/identity/versions 重建、整数边界、未知键拒绝）、
身份指纹映射、速率限制窗口。不启动真实 TLS 监听（那是集成实验的事）。

Contract unit tests for the narrow transport MVP: request parsing
(version/whitelist fail-closed), operation argument rebuilds (exact
proof/identity/versions reconstruction, integer bounds, unknown keys
refused), identity fingerprint mapping and the rate-limit window.
No real TLS listener is started here.
""".
-include_lib("eunit/include/eunit.hrl").

-import(imboy_journal_transport, [
    parse_request/1, decode_op/3, role_for_cert/2, check_rate/3, op_allowed/3, dispatch/3
]).

%% ===================================================================
%% Proof fixtures（与 imboy_journal_lease:valid_shape 的精确键数对齐）
%% ===================================================================

c2c_proof_wire() ->
    #{
        <<"aud">> => <<"c2c_send">>,
        <<"tenant">> => <<"tn">>,
        <<"actor">> => 51,
        <<"device">> => <<"d1">>,
        <<"session">> => <<"s1">>,
        <<"subject">> => 56,
        <<"issued_at_ms">> => 1000,
        <<"expires_at_ms">> => 61000,
        <<"versions">> => #{
            <<"actor">> => 1,
            <<"device">> => 1,
            <<"session">> => 1,
            <<"subject">> => 1,
            <<"forward">> => 1,
            <<"reverse">> => 1
        }
    }.

session_proof_wire() ->
    #{
        <<"aud">> => <<"session">>,
        <<"tenant">> => <<"tn">>,
        <<"actor">> => 51,
        <<"device">> => <<"d1">>,
        <<"session">> => <<"s1">>,
        <<"issued_at_ms">> => 1000,
        <<"expires_at_ms">> => 61000,
        <<"versions">> => #{<<"actor">> => 2, <<"device">> => 3, <<"session">> => 4}
    }.

%% ===================================================================
%% parse_request
%% ===================================================================

parse_request_v1_whitelisted_ok_test_() ->
    Line = <<"{\"v\":1,\"req\":\"r-1\",\"op\":\"health\",\"args\":{}}">>,
    ?_assertEqual({ok, <<"r-1">>, <<"health">>, #{}}, parse_request(Line)).

%% parse_request 的 ?OPS 与 decode_op 的白名单是两份清单，必须同步——新增 op
%% 只加 decode_op 漏掉 ?OPS 时，请求会在 parse 层被 unknown_op 拒绝（实测教训：
%% append_device_ack 首次上线即此因）。
%% parse_request's ?OPS and decode_op's whitelist are two lists that must move
%% together — an op added only to decode_op is refused as unknown_op at the
%% parse layer (the append_device_ack first-run lesson).
parse_request_accepts_every_whitelisted_op_test_() ->
    Ops = [
        <<"health">>,
        <<"check_c2c_lease">>,
        <<"check_session_lease">>,
        <<"current_lease_versions">>,
        <<"ensure_lease_versions">>,
        <<"ensure_enterprise_lease_versions_at">>,
        <<"append_owned_c2c">>,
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
        <<"group_action_recipients">>
    ],
    lists:map(
        fun(Op) ->
            Line = [
                <<"{\"v\":1,\"req\":\"r-1\",\"op\":\"">>,
                Op,
                <<"\",\"args\":{}}">>
            ],
            ?_assertMatch(
                {ok, <<"r-1">>, Op, #{}},
                parse_request(iolist_to_binary(Line))
            )
        end,
        Ops
    ).

parse_request_unknown_op_refused_test_() ->
    Line = <<"{\"v\":1,\"req\":\"r-2\",\"op\":\"ra_process_command\",\"args\":{}}">>,
    ?_assertEqual({error, <<"unknown_op">>}, parse_request(Line)).

parse_request_bad_version_refused_test_() ->
    Line = <<"{\"v\":2,\"req\":\"r-3\",\"op\":\"health\",\"args\":{}}">>,
    ?_assertEqual({error, <<"bad_version">>}, parse_request(Line)).

parse_request_garbage_refused_test_() ->
    ?_assertEqual({error, <<"bad_request">>}, parse_request(<<"not json">>)).

parse_request_missing_args_refused_test_() ->
    Line = <<"{\"v\":1,\"req\":\"r-4\",\"op\":\"health\"}">>,
    ?_assertEqual({error, <<"bad_request">>}, parse_request(Line)).

%% ===================================================================
%% decode_op: 基础与读操作
%% ===================================================================

decode_health_ok_test_() ->
    ?_assertEqual({ok, {health}}, decode_op(<<"health">>, #{}, 5000)).

decode_overview_ok_test_() ->
    ?_assertEqual({ok, {overview}}, decode_op(<<"overview">>, #{}, 5000)).

decode_list_partitions_ok_test_() ->
    ?_assertEqual({ok, {list_partitions}}, decode_op(<<"list_partitions">>, #{}, 5000)).

%% ===================================================================
%% decode_op: proof 契约（精确键重建）
%% ===================================================================

decode_check_c2c_lease_rebuilds_exact_nine_key_proof_test_() ->
    Args = #{<<"proof">> => c2c_proof_wire(), <<"timeout_ms">> => 900},
    {ok, {check_c2c_lease, Proof, Timeout}} = decode_op(<<"check_c2c_lease">>, Args, 5000),
    Versions = maps:get(versions, Proof),
    [
        ?_assertEqual(9, map_size(Proof)),
        ?_assertEqual(c2c_send, maps:get(aud, Proof)),
        ?_assertEqual(<<"tn">>, maps:get(tenant, Proof)),
        ?_assertEqual(51, maps:get(actor, Proof)),
        ?_assertEqual(<<"d1">>, maps:get(device, Proof)),
        ?_assertEqual(<<"s1">>, maps:get(session, Proof)),
        ?_assertEqual(56, maps:get(subject, Proof)),
        ?_assertEqual(1000, maps:get(issued_at_ms, Proof)),
        ?_assertEqual(61000, maps:get(expires_at_ms, Proof)),
        ?_assertEqual(6, map_size(Versions)),
        ?_assertEqual(1, maps:get(forward, Versions)),
        ?_assertEqual(900, Timeout)
    ].

decode_check_session_lease_rebuilds_exact_eight_key_proof_test_() ->
    Args = #{<<"proof">> => session_proof_wire()},
    {ok, {check_session_lease, Proof, _}} = decode_op(<<"check_session_lease">>, Args, 5000),
    Versions = maps:get(versions, Proof),
    [
        ?_assertEqual(8, map_size(Proof)),
        ?_assertEqual(session, maps:get(aud, Proof)),
        ?_assertEqual(3, map_size(Versions)),
        ?_assertEqual(4, maps:get(session, Versions))
    ].

decode_proof_missing_versions_refused_test_() ->
    P = maps:remove(<<"versions">>, c2c_proof_wire()),
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"check_c2c_lease">>, #{<<"proof">> => P}, 5000)
    ).

decode_proof_extra_keys_dropped_test_() ->
    %% proof 重建按显式键读取：wire 上的未知键被丢弃，重建结果仍精确 9 键。
    P = (c2c_proof_wire())#{<<"lease_epoch">> => 7, <<"junk_key">> => <<"x">>},
    case decode_op(<<"check_c2c_lease">>, #{<<"proof">> => P}, 5000) of
        {ok, {check_c2c_lease, Proof, _}} ->
            [
                ?_assertEqual(9, map_size(Proof)),
                ?_assertNot(maps:is_key(lease_epoch, Proof))
            ];
        _ ->
            ?_assert(false)
    end.

decode_proof_expired_window_refused_test_() ->
    P = (c2c_proof_wire())#{<<"expires_at_ms">> => 1000},
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"check_c2c_lease">>, #{<<"proof">> => P}, 5000)
    ).

decode_check_c2c_lease_deadline_clamped_test_() ->
    Args = #{<<"proof">> => c2c_proof_wire(), <<"timeout_ms">> => 99999},
    {ok, {check_c2c_lease, _, Timeout}} = decode_op(<<"check_c2c_lease">>, Args, 5000),
    ?_assertEqual(5000, Timeout).

decode_check_c2c_lease_unknown_aud_refused_test_() ->
    P = (c2c_proof_wire())#{<<"aud">> => <<"group_send">>},
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"check_c2c_lease">>, #{<<"proof">> => P}, 5000)
    ).

%% ===================================================================
%% decode_op: 租约版本与 cutover
%% ===================================================================

decode_current_lease_versions_ok_test_() ->
    Args = #{
        <<"aud">> => <<"session">>,
        <<"identity">> => #{
            <<"tenant">> => <<"tn">>,
            <<"actor">> => 51,
            <<"device">> => <<"d1">>,
            <<"session">> => <<"s1">>
        }
    },
    {ok, {current_lease_versions, session, Identity, _}} =
        decode_op(<<"current_lease_versions">>, Args, 5000),
    [
        ?_assertEqual(
            #{tenant => <<"tn">>, actor => 51, device => <<"d1">>, session => <<"s1">>},
            Identity
        )
    ].

decode_ensure_lease_versions_bad_identity_refused_test_() ->
    Args = #{
        <<"aud">> => <<"c2c_send">>,
        <<"identity">> => #{<<"tenant">> => <<"tn">>, <<"actor">> => 0}
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"ensure_lease_versions">>, Args, 5000)
    ).

decode_identity_unknown_aud_refused_test_() ->
    Args = #{
        <<"aud">> => <<"group_send">>,
        <<"identity">> => #{
            <<"tenant">> => <<"tn">>,
            <<"actor">> => 51,
            <<"device">> => <<"d1">>,
            <<"session">> => <<"s1">>
        }
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"ensure_lease_versions">>, Args, 5000)
    ).

decode_activate_partition_cutover_ok_test_() ->
    Args = #{
        <<"partition_key">> => <<"c2c:51:56">>,
        <<"tenant">> => <<"tn">>,
        <<"epoch">> => 3,
        <<"journal_start_seq">> => 10,
        <<"conv_start_seq">> => 4,
        <<"legacy_high_water_seq">> => 9
    },
    {ok, {activate_partition_cutover, <<"c2c:51:56">>, <<"tn">>, 3, 10, 4, 9, _}} =
        decode_op(<<"activate_partition_cutover">>, Args, 5000),
    ?_assert(true).

decode_activate_partition_cutover_zero_epoch_refused_test_() ->
    Args = #{
        <<"partition_key">> => <<"c2c:51:56">>,
        <<"tenant">> => <<"tn">>,
        <<"epoch">> => 0,
        <<"journal_start_seq">> => 10,
        <<"conv_start_seq">> => 4,
        <<"legacy_high_water_seq">> => 9
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"activate_partition_cutover">>, Args, 5000)
    ).

decode_partition_cutover_ok_test_() ->
    {ok, {partition_cutover, <<"c2c:1:2">>, 700}} =
        decode_op(
            <<"partition_cutover">>,
            #{
                <<"partition_key">> => <<"c2c:1:2">>,
                <<"timeout_ms">> => 700
            },
            5000
        ),
    ?_assert(true).

decode_partition_head_empty_key_refused_test_() ->
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"partition_head">>, #{<<"partition_key">> => <<>>}, 5000)
    ).

%% ===================================================================
%% decode_op: 投影读面
%% ===================================================================

decode_read_partition_page_page_cap_test_() ->
    {ok, {read_partition_page, <<"c2c:1:2">>, 5, Limit, 250}} =
        decode_op(
            <<"read_partition_page">>,
            #{
                <<"partition_key">> => <<"c2c:1:2">>,
                <<"from_seq">> => 5,
                <<"limit">> => 99999,
                <<"timeout_ms">> => 250
            },
            5000
        ),
    [?_assert(Limit =< 1000), ?_assert(Limit >= 1)].

decode_checkpoint_position_ok_test_() ->
    {ok, {checkpoint_position, <<"postgres-projector-v1">>, <<"c2c:1:2">>}} =
        decode_op(
            <<"checkpoint_position">>,
            #{
                <<"consumer">> => <<"postgres-projector-v1">>,
                <<"partition_key">> => <<"c2c:1:2">>
            },
            5000
        ),
    ?_assert(true).

decode_checkpoint_ok_test_() ->
    {ok, {checkpoint, <<"c1">>, <<"c2c:1:2">>, 42, _}} =
        decode_op(
            <<"checkpoint">>,
            #{
                <<"consumer">> => <<"c1">>,
                <<"partition_key">> => <<"c2c:1:2">>,
                <<"through_seq">> => 42
            },
            5000
        ),
    ?_assert(true).

decode_checkpoint_missing_partition_refused_test_() ->
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(
            <<"checkpoint">>,
            #{
                <<"consumer">> => <<"c1">>,
                <<"through_seq">> => 1
            },
            5000
        )
    ).

%% ===================================================================
%% decode_op: 写路径
%% ===================================================================

decode_append_owned_c2c_event_allowlist_test_() ->
    Args = #{
        <<"event">> => #{
            <<"event_id">> => <<"e-1">>,
            <<"idempotency_key">> => <<"k-1">>,
            <<"partition_key">> => <<"p-1">>,
            <<"schema_version">> => 1,
            <<"event_type">> => <<"message.c2c.accepted">>,
            <<"producer_id">> => <<"51">>,
            <<"payload">> => <<"{\"a\":1}">>,
            <<"extra">> => <<"drop-me">>
        },
        <<"epoch">> => 3,
        <<"proof">> => c2c_proof_wire()
    },
    {ok, {append_owned_c2c, Event, Epoch, Proof, _Timeout}} =
        decode_op(<<"append_owned_c2c">>, Args, 5000),
    [
        ?_assertEqual(3, Epoch),
        ?_assertEqual(<<"e-1">>, maps:get(event_id, Event)),
        ?_assertEqual(<<"k-1">>, maps:get(idempotency_key, Event)),
        ?_assertEqual(<<"p-1">>, maps:get(partition_key, Event)),
        ?_assertEqual(1, maps:get(schema_version, Event)),
        ?_assertEqual(<<"message.c2c.accepted">>, maps:get(event_type, Event)),
        ?_assertEqual(<<"51">>, maps:get(producer_id, Event)),
        ?_assertEqual(<<"{\"a\":1}">>, maps:get(payload, Event)),
        ?_assertNot(maps:is_key(extra, Event)),
        ?_assertEqual(9, map_size(Proof))
    ].

decode_append_owned_c2c_zero_epoch_refused_test_() ->
    Args = #{
        <<"event">> => #{
            <<"event_id">> => <<"e">>,
            <<"idempotency_key">> => <<"k">>,
            <<"partition_key">> => <<"p">>,
            <<"schema_version">> => 1,
            <<"payload">> => <<"x">>
        },
        <<"epoch">> => 0,
        <<"proof">> => c2c_proof_wire()
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"append_owned_c2c">>, Args, 5000)
    ).

decode_c2c_replay_refs_session_proof_page_clamped_test_() ->
    Args = #{
        <<"proof">> => session_proof_wire(),
        <<"after">> => 5,
        <<"limit">> => 99999,
        <<"timeout_ms">> => 400
    },
    {ok, {c2c_replay_refs, Proof, After, Limit, Timeout}} =
        decode_op(<<"c2c_replay_refs">>, Args, 5000),
    [
        ?_assertEqual(8, map_size(Proof)),
        ?_assertEqual(session, maps:get(aud, Proof)),
        ?_assertEqual(5, After),
        ?_assert(Limit =< 64),
        ?_assertEqual(400, Timeout)
    ].

decode_c2c_replay_refs_c2c_aud_refused_test_() ->
    %% facade guard 是 session proof：c2c_send proof 一律拒绝。
    Args = #{
        <<"proof">> => c2c_proof_wire(),
        <<"after">> => 5,
        <<"limit">> => 10
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"c2c_replay_refs">>, Args, 5000)
    ).

decode_confirmed_c2c_devices_ok_test_() ->
    Args = #{
        <<"target">> => <<"t-1">>,
        <<"tenant">> => <<"tn">>,
        <<"to">> => 56,
        <<"devices">> => [<<"d1">>, <<"d2">>],
        <<"timeout_ms">> => 100
    },
    {ok, {confirmed_c2c_devices, <<"t-1">>, <<"tn">>, 56, [<<"d1">>, <<"d2">>], 100}} =
        decode_op(<<"confirmed_c2c_devices">>, Args, 5000),
    ?_assert(true).

%% facade guard 是 is_integer(Actor)：binary 接收方在 wire 层就要拒绝，
%% 否则会在 machine 之前被 {error, invalid_device_batch} 吞掉。
decode_confirmed_c2c_devices_binary_recipient_refused_test_() ->
    Args = #{
        <<"target">> => <<"t-1">>,
        <<"tenant">> => <<"tn">>,
        <<"to">> => <<"56">>,
        <<"devices">> => [<<"d1">>]
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"confirmed_c2c_devices">>, Args, 5000)
    ).

decode_confirmed_c2c_devices_empty_devices_refused_test_() ->
    Args = #{
        <<"target">> => <<"t-1">>,
        <<"tenant">> => <<"tn">>,
        <<"to">> => 56,
        <<"devices">> => []
    },
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"confirmed_c2c_devices">>, Args, 5000)
    ).

decode_append_c2c_message_ack_target_bound_test_() ->
    Long = binary:copy(<<"x">>, 41),
    Ok = #{<<"target_id">> => <<"m-1">>, <<"proof">> => session_proof_wire()},
    TooLong = Ok#{<<"target_id">> => Long},
    [
        ?_assertMatch(
            {ok, {append_c2c_message_ack, <<"m-1">>, #{aud := session}, _}},
            decode_op(<<"append_c2c_message_ack">>, Ok, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_message_ack">>, TooLong, 5000)
        )
    ].

%% facade guard 是 valid_proof(session, Proof)：c2c_send proof 一律拒绝。
decode_append_c2c_message_ack_c2c_proof_refused_test_() ->
    Args = #{<<"target_id">> => <<"m-1">>, <<"proof">> => c2c_proof_wire()},
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"append_c2c_message_ack">>, Args, 5000)
    ).

%% ===================================================================
%% decode_op: append_device_ack（类型受限追加）
%% ===================================================================

device_ack_payload() ->
    #{
        <<"env">> => <<"pro">>,
        <<"uid">> => 51,
        <<"did">> => <<"d1">>,
        <<"partition_key">> => <<"c2c:51:56">>,
        <<"applied_seq">> => 7,
        <<"last_event_id">> => <<"m-1">>,
        <<"protocol_version">> => 1,
        <<"committed_observed">> => 5
    }.

device_ack_args() ->
    #{<<"proof">> => session_proof_wire(), <<"payload">> => device_ack_payload()}.

expected_device_ack_event() ->
    EventId = <<"devack:51:2:d1:c2c:51:56:7">>,
    #{
        event_id => EventId,
        idempotency_key => EventId,
        partition_key => <<"devack:51:d1">>,
        schema_version => 1,
        event_type => <<"sync.device_ack.v1">>,
        producer_id => <<"device_ack_service">>,
        payload => #{
            <<"env">> => <<"pro">>,
            <<"uid">> => 51,
            <<"did">> => <<"d1">>,
            <<"partition_key">> => <<"c2c:51:56">>,
            <<"applied_seq">> => 7,
            <<"last_event_id">> => <<"m-1">>,
            <<"protocol_version">> => 1,
            <<"committed_observed">> => 5
        }
    }.

decode_append_device_ack_ok_test_() ->
    {ok, {append_device_ack, _, Event, 5000}} =
        decode_op(<<"append_device_ack">>, device_ack_args(), 5000),
    Decoded = Event#{payload := json:decode(maps:get(payload, Event))},
    ?_assertEqual(expected_device_ack_event(), Decoded).

decode_append_device_ack_zero_applied_seq_ok_test_() ->
    Args0 = device_ack_args(),
    Payload0 = maps:get(<<"payload">>, Args0),
    Args1 = Args0#{<<"payload">> => Payload0#{<<"applied_seq">> => 0}},
    {ok, {append_device_ack, _, Event, _}} = decode_op(<<"append_device_ack">>, Args1, 5000),
    DecodedPayload = json:decode(maps:get(payload, Event)),
    [
        ?_assertEqual(0, maps:get(<<"applied_seq">>, DecodedPayload)),
        ?_assertEqual(
            <<"devack:51:2:d1:c2c:51:56:0">>,
            maps:get(event_id, Event)
        ),
        ?_assertEqual(<<"devack:51:d1">>, maps:get(partition_key, Event))
    ].

decode_append_device_ack_unknown_payload_keys_dropped_test_() ->
    Args = device_ack_args(),
    Payload0 = maps:get(<<"payload">>, Args),
    Args1 = Args#{<<"payload">> => Payload0#{<<"event_type">> => <<"forged">>}},
    {ok, {append_device_ack, _, Canonical, _}} =
        decode_op(<<"append_device_ack">>, device_ack_args(), 5000),
    {ok, {append_device_ack, _, WithExtra, _}} =
        decode_op(<<"append_device_ack">>, Args1, 5000),
    [
        ?_assertEqual(
            maps:get(event_type, Canonical),
            maps:get(event_type, WithExtra)
        ),
        ?_assertEqual(Canonical, WithExtra)
    ].

decode_append_device_ack_identity_mismatch_refused_test_() ->
    Args = device_ack_args(),
    Payload0 = maps:get(<<"payload">>, Args),
    BadUid = Args#{<<"payload">> => Payload0#{<<"uid">> => 99}},
    BadDid = Args#{<<"payload">> => Payload0#{<<"did">> => <<"other">>}},
    [
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_device_ack">>, BadUid, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_device_ack">>, BadDid, 5000)
        )
    ].

decode_append_device_ack_bad_scalars_refused_test_() ->
    Args = device_ack_args(),
    Payload0 = maps:get(<<"payload">>, Args),
    Cases = [
        {<<"protocol_version">>, 2},
        {<<"partition_key">>, <<"c2c:51:51">>},
        {<<"partition_key">>, <<"group:1:2">>},
        {<<"partition_key">>, <<"c2c:0:56">>},
        {<<"env">>, <<>>},
        {<<"applied_seq">>, <<"7">>}
    ],
    lists:map(
        fun({Key, Value}) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(
                    <<"append_device_ack">>,
                    Args#{<<"payload">> => Payload0#{Key => Value}},
                    5000
                )
            )
        end,
        Cases
    ).

decode_append_device_ack_missing_scalars_refused_test_() ->
    Args = device_ack_args(),
    Payload0 = maps:get(<<"payload">>, Args),
    Cases = [<<"applied_seq">>, <<"env">>, <<"partition_key">>, <<"committed_observed">>],
    lists:map(
        fun(Key) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(
                    <<"append_device_ack">>,
                    Args#{<<"payload">> => maps:remove(Key, Payload0)},
                    5000
                )
            )
        end,
        Cases
    ).

decode_append_device_ack_c2c_proof_refused_test_() ->
    Args = #{<<"proof">> => c2c_proof_wire(), <<"payload">> => device_ack_payload()},
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"append_device_ack">>, Args, 5000)
    ).

decode_append_device_ack_no_payload_refused_test_() ->
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"append_device_ack">>, #{<<"proof">> => session_proof_wire()}, 5000)
    ).

%% ===================================================================
%% decode_op: append_recipient（系统侧类型受限追加）
%% ===================================================================

recipient_args() ->
    #{
        <<"tenant">> => <<"uirv1-tenant">>,
        <<"recipient">> => 900002,
        <<"source">> => <<"uirv1-m-9">>,
        <<"payload">> => <<"{\"from_id\":900001,\"action\":\"friend_apply\"}">>
    }.

decode_append_recipient_ok_test_() ->
    ?_assertMatch(
        {ok,
            {append_recipient, <<"uirv1-tenant">>, 900002, <<"uirv1-m-9">>,
                <<"{\"from_id\":900001,\"action\":\"friend_apply\"}">>, 5000}},
        decode_op(<<"append_recipient">>, recipient_args(), 5000)
    ).

decode_append_recipient_bad_scalars_refused_test_() ->
    Base = recipient_args(),
    Cases = [
        Base#{<<"tenant">> => <<>>},
        Base#{<<"tenant">> => binary:copy(<<"x">>, 129)},
        Base#{<<"recipient">> => 0},
        Base#{<<"recipient">> => <<"900002">>},
        Base#{<<"source">> => <<>>},
        Base#{<<"source">> => binary:copy(<<"x">>, 257)},
        Base#{<<"payload">> => <<>>},
        maps:remove(<<"payload">>, Base),
        maps:remove(<<"source">>, Base)
    ],
    lists:map(
        fun(Args) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(<<"append_recipient">>, Args, 5000)
            )
        end,
        Cases
    ).

%% ===================================================================
%% decode_op: verify_recipient（投影前机器校验）
%% ===================================================================

verify_recipient_args() ->
    #{
        <<"event">> => #{
            <<"event_id">> => <<"s2cnotice:AB">>,
            <<"idempotency_key">> => <<"s2cnotice:AB">>,
            <<"partition_key">> => <<"s2cnotice:92">>,
            <<"partition_seq">> => 1,
            <<"schema_version">> => 1,
            <<"event_type">> => <<"delivery.recipient.v1">>,
            <<"payload">> => <<"{\"from_id\":900001}">>
        }
    }.

decode_verify_recipient_ok_test_() ->
    ?_assertMatch(
        {ok, {verify_recipient, #{partition_seq := 1, event_id := <<"s2cnotice:AB">>}, 5000}},
        decode_op(<<"verify_recipient">>, verify_recipient_args(), 5000)
    ).

decode_verify_recipient_extra_keys_dropped_test_() ->
    Args = verify_recipient_args(),
    E0 = maps:get(<<"event">>, Args),
    E1 = E0#{<<"raft_index">> => 99, <<"committed_at_ms">> => 1},
    {ok, {verify_recipient, A, _}} = decode_op(<<"verify_recipient">>, Args, 5000),
    {ok, {verify_recipient, B, _}} =
        decode_op(<<"verify_recipient">>, Args#{<<"event">> => E1}, 5000),
    [
        ?_assertEqual(A, B),
        ?_assertNot(maps:is_key(raft_index, B))
    ].

decode_verify_recipient_bad_shape_refused_test_() ->
    Base = verify_recipient_args(),
    E0 = maps:get(<<"event">>, Base),
    Cases = [
        Base#{<<"event">> => maps:remove(<<"partition_seq">>, E0)},
        Base#{<<"event">> => E0#{<<"partition_seq">> => 0}},
        Base#{<<"event">> => E0#{<<"schema_version">> => 0}},
        Base#{<<"event">> => E0#{<<"event_id">> => <<>>}},
        maps:remove(<<"event">>, Base)
    ],
    lists:map(
        fun(Args) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(<<"verify_recipient">>, Args, 5000)
            )
        end,
        Cases
    ).

decode_get_event_ok_test_() ->
    {ok, {get_event, <<"e-1">>, 5000}} =
        decode_op(<<"get_event">>, #{<<"event_id">> => <<"e-1">>}, 5000),
    ?_assert(true).

%% ===================================================================
%% decode_op: append_c2c_action / append_c2c_revoke_edit（类型受限追加）
%% ===================================================================

c2c_action_payload() ->
    #{
        <<"env">> => <<"pro">>,
        <<"uid">> => 51,
        <<"did">> => <<"d1">>,
        <<"peer">> => 56,
        <<"action">> => <<"read">>,
        <<"msg_ids">> => [<<"m-1">>, <<"m-2">>],
        <<"read_at">> => 1000,
        <<"judged_at">> => 2000,
        <<"correlation">> => <<"corr-1">>
    }.

c2c_action_args() ->
    #{<<"proof">> => session_proof_wire(), <<"payload">> => c2c_action_payload()}.

decode_append_c2c_action_ok_test_() ->
    {ok, {append_c2c_action, _, Event, 5000}} =
        decode_op(<<"append_c2c_action">>, c2c_action_args(), 5000),
    Payload = json:decode(maps:get(payload, Event)),
    [
        ?_assertEqual(
            <<"act:51:56:read:batch:b2436a7834e0aeefcc03806af2f15d0cfc2b3344cb394ff8f459403c14fbc8e7">>,
            maps:get(event_id, Event)
        ),
        ?_assertEqual(maps:get(event_id, Event), maps:get(idempotency_key, Event)),
        ?_assertEqual(<<"act:51:56">>, maps:get(partition_key, Event)),
        ?_assertEqual(<<"message.c2c.action.v1">>, maps:get(event_type, Event)),
        ?_assertEqual(<<"c2c_action_service">>, maps:get(producer_id, Event)),
        ?_assertEqual(1, maps:get(schema_version, Event)),
        ?_assertEqual([<<"m-1">>, <<"m-2">>], maps:get(<<"msg_ids">>, Payload)),
        ?_assertEqual(51, maps:get(<<"uid">>, Payload)),
        ?_assertEqual(<<"d1">>, maps:get(<<"did">>, Payload)),
        ?_assertEqual(<<"act:51:56">>, maps:get(<<"partition_key">>, Payload))
    ].

%% 单目标直落 msg id；多目标排序去重后同一 id（与后端 target_key/1 同式）。
%% A single target is the plain msg id; multi-targets sort/dedupe to one id
%% (same formula as the backend target_key/1).
decode_append_c2c_action_single_and_unsorted_targets_test_() ->
    Args0 = c2c_action_args(),
    P0 = maps:get(<<"payload">>, Args0),
    Single = Args0#{<<"payload">> => P0#{<<"action">> => <<"ack">>, <<"msg_ids">> => [<<"m-9">>]}},
    Unordered = Args0#{<<"payload">> => P0#{<<"msg_ids">> => [<<"m-2">>, <<"m-1">>, <<"m-2">>]}},
    {ok, {append_c2c_action, _, E1, _}} = decode_op(<<"append_c2c_action">>, Single, 5000),
    {ok, {append_c2c_action, _, E2, _}} = decode_op(<<"append_c2c_action">>, Unordered, 5000),
    {ok, {append_c2c_action, _, E3, _}} = decode_op(
        <<"append_c2c_action">>, c2c_action_args(), 5000
    ),
    [
        ?_assertEqual(<<"act:51:56:ack:m-9">>, maps:get(event_id, E1)),
        ?_assertEqual(maps:get(event_id, E3), maps:get(event_id, E2)),
        ?_assertEqual(json:decode(maps:get(payload, E3)), json:decode(maps:get(payload, E2)))
    ].

decode_append_c2c_action_identity_mismatch_refused_test_() ->
    Args = c2c_action_args(),
    P0 = maps:get(<<"payload">>, Args),
    BadUid = Args#{<<"payload">> => P0#{<<"uid">> => 99}},
    BadDid = Args#{<<"payload">> => P0#{<<"did">> => <<"other">>}},
    MissingUid = Args#{<<"payload">> => maps:remove(<<"uid">>, P0)},
    [
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_action">>, BadUid, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_action">>, BadDid, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_action">>, MissingUid, 5000)
        )
    ].

decode_append_c2c_action_bad_scalars_refused_test_() ->
    Args = c2c_action_args(),
    P0 = maps:get(<<"payload">>, Args),
    Cases = [
        P0#{<<"peer">> => 51},
        P0#{<<"peer">> => 0},
        P0#{<<"peer">> => <<"56">>},
        P0#{<<"action">> => <<"revoke">>},
        P0#{<<"action">> => <<>>},
        P0#{<<"msg_ids">> => []},
        P0#{<<"msg_ids">> => [<<>>]},
        P0#{<<"msg_ids">> => [1]},
        P0#{<<"msg_ids">> => lists:duplicate(201, <<"m">>)},
        P0#{<<"read_at">> => -1},
        P0#{<<"judged_at">> => <<"2000">>},
        P0#{<<"env">> => <<>>},
        P0#{<<"correlation">> => 1}
    ],
    lists:map(
        fun(Payload) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(
                    <<"append_c2c_action">>,
                    Args#{<<"payload">> => Payload},
                    5000
                )
            )
        end,
        Cases
    ).

decode_append_c2c_action_c2c_proof_refused_test_() ->
    Args = c2c_action_args(),
    ?_assertEqual(
        {error, <<"bad_request">>},
        decode_op(<<"append_c2c_action">>, Args#{<<"proof">> => c2c_proof_wire()}, 5000)
    ).

c2c_mutation_request(Action) ->
    case Action of
        read ->
            #{
                <<"kind">> => <<"read">>,
                <<"target">> => [<<"m-1">>],
                <<"request_id">> => <<"r-1">>,
                <<"content">> => <<>>
            };
        edit ->
            #{
                <<"kind">> => <<"edit">>,
                <<"target">> => <<"m-1">>,
                <<"request_id">> => <<"r-1">>,
                <<"content">> => <<"hello">>
            };
        revoke ->
            #{
                <<"kind">> => <<"revoke">>,
                <<"target">> => <<"m-1">>,
                <<"request_id">> => <<"r-1">>,
                <<"content">> => <<>>
            }
    end.

c2c_mutation_args(Action) ->
    #{
        <<"proof">> => c2c_proof_wire(),
        <<"epoch">> => 3,
        <<"request">> => c2c_mutation_request(Action)
    }.

decode_append_c2c_mutation_ok_test_() ->
    lists:map(
        fun(Action) ->
            {ok, {append_c2c_mutation, 3, Req, #{aud := c2c_send, subject := 56}, 5000}} =
                decode_op(<<"append_c2c_mutation">>, c2c_mutation_args(Action), 5000),
            ExpectedTarget =
                case Action of
                    read -> [<<"m-1">>];
                    _ -> <<"m-1">>
                end,
            ?_assertEqual(
                #{
                    kind => Action,
                    target => ExpectedTarget,
                    request_id => <<"r-1">>,
                    content => maps:get(<<"content">>, c2c_mutation_request(Action))
                },
                Req
            )
        end,
        [read, edit, revoke]
    ).

decode_append_c2c_mutation_bad_request_refused_test_() ->
    Base = c2c_mutation_args(edit),
    R0 = maps:get(<<"request">>, Base),
    BadProof = Base#{<<"proof">> => session_proof_wire()},
    BadEpoch = Base#{<<"epoch">> => 0},
    Cases = [
        Base#{<<"epoch">> => 0},
        Base#{<<"epoch">> => <<"3">>},
        Base#{<<"request">> => R0#{<<"kind">> => <<"delete">>}},
        Base#{<<"request">> => R0#{<<"target">> => [<<"m-1">>]}},
        Base#{<<"request">> => R0#{<<"request_id">> => <<>>}},
        Base#{<<"request">> => R0#{<<"request_id">> => binary:copy(<<"r">>, 41)}},
        Base#{<<"request">> => R0#{<<"content">> => binary:copy(<<"a">>, 16385)}},
        (c2c_mutation_args(read))#{
            <<"request">> => (c2c_mutation_request(read))#{<<"target">> => <<"m-1">>}
        },
        (c2c_mutation_args(read))#{
            <<"request">> => (c2c_mutation_request(read))#{<<"target">> => []}
        },
        maps:remove(<<"request">>, Base)
    ],
    [
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_mutation">>, BadProof, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_c2c_mutation">>, BadEpoch, 5000)
        )
    ] ++
        [
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(<<"append_c2c_mutation">>, Args, 5000)
            )
         || Args <- Cases
        ].

%% 真实形态的 ETF payload（首字节 131 非 UTF-8，必然触发 jsonable 的 base64 分支）。
c2c_mutation_raw_payload() ->
    term_to_binary({read, lists:seq(1, 120)}).

c2c_mutation_event() ->
    #{
        <<"event_id">> => <<"c2cmut:", (binary:copy(<<"a">>, 64))/binary>>,
        <<"idempotency_key">> => <<"c2cmut:", (binary:copy(<<"a">>, 64))/binary>>,
        <<"partition_key">> => <<"c2cmut:51:56">>,
        <<"partition_seq">> => 2,
        <<"schema_version">> => 1,
        <<"event_type">> => <<"message.c2c.mutation.v1">>,
        <<"producer_id">> => <<"51">>,
        <<"payload_b64">> => base64:encode(c2c_mutation_raw_payload()),
        <<"accepted_at_ms">> => 1700000000123
    }.

decode_verify_and_positions_ok_test_() ->
    Args = #{<<"event">> => c2c_mutation_event()},
    {ok, {verify_c2c_mutation, E1, _}} = decode_op(<<"verify_c2c_mutation">>, Args, 5000),
    {ok, {c2c_projected_read_source_positions, E2, _}} =
        decode_op(<<"c2c_projected_read_source_positions">>, Args, 5000),
    Expected = #{
        event_id => <<"c2cmut:", (binary:copy(<<"a">>, 64))/binary>>,
        idempotency_key => <<"c2cmut:", (binary:copy(<<"a">>, 64))/binary>>,
        partition_key => <<"c2cmut:51:56">>,
        partition_seq => 2,
        schema_version => 1,
        event_type => <<"message.c2c.mutation.v1">>,
        producer_id => <<"51">>,
        payload => c2c_mutation_raw_payload(),
        accepted_at_ms => 1700000000123
    },
    [
        ?_assertEqual(Expected, E1),
        ?_assertEqual(E1, E2),
        %% ETF payload（非 UTF-8 首字节 131）解码后逐字节一致且不受 bin_arg 512 限制
        ?_assert(c2c_mutation_raw_payload() =:= maps:get(payload, E1))
    ].

%% 回包含 ETF 二进制 payload（如 read_partition_page 读回 c2cmut: 事件）时，
%% jsonable + json:encode 不得崩溃，且非 UTF-8 binary 以 $et_b64 标记承载、UTF-8
%% 文本 binary 保持字符串不变；编码失败时 encode_reply_line 兜底为错误行不抛异常。
non_utf8_payload_jsonable_encodes_and_tags_test() ->
    Raw = term_to_binary({hello, <<0, 255, 131>>}),
    Encoded = iolist_to_binary(
        json:encode(#{
            v => 1,
            req => <<"r-b64">>,
            ok => true,
            result => imboy_journal_transport:jsonable(
                {ok, #{payload => Raw, note => <<"ok-utf8">>}}
            )
        })
    ),
    Decoded = json:decode(Encoded),
    ?assertMatch(
        #{
            <<"ok">> := true,
            <<"result">> := [
                <<"ok">>, #{<<"payload">> := #{<<"$et_b64">> := _}, <<"note">> := <<"ok-utf8">>}
            ]
        },
        Decoded
    ),
    [_, #{<<"payload">> := #{<<"$et_b64">> := B64}}] = maps:get(<<"result">>, Decoded),
    ?assertEqual(Raw, base64:decode(B64)),
    ?assertEqual(
        <<"{\"ok\":true,\"tag\":\"ok\"}">>,
        iolist_to_binary(json:encode(#{ok => true, tag => <<"ok">>}))
    ).

c2c_mutation_event_bad_shape_refused_test_() ->
    Args0 = #{<<"event">> => c2c_mutation_event()},
    E0 = maps:get(<<"event">>, Args0),
    Cases = [
        Args0#{<<"event">> => maps:remove(<<"accepted_at_ms">>, E0)},
        Args0#{<<"event">> => E0#{<<"accepted_at_ms">> => 0}},
        Args0#{<<"event">> => maps:remove(<<"partition_seq">>, E0)},
        Args0#{<<"event">> => E0#{<<"partition_seq">> => 0}},
        Args0#{<<"event">> => maps:remove(<<"producer_id">>, E0)},
        Args0#{<<"event">> => E0#{<<"request_time_ms">> => 0}},
        #{<<"event">> => maps:remove(<<"payload_b64">>, E0)},
        Args0#{<<"event">> => E0#{<<"payload_b64">> => <<"!!!not-base64!!!">>}},
        Args0#{<<"event">> => E0#{<<"payload_b64">> => <<>>}}
    ],
    lists:map(
        fun(Args) ->
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(<<"verify_c2c_mutation">>, Args, 5000)
            )
        end,
        Cases
    ).

c2c_mutation_event_optional_request_time_test_() ->
    E0 = (c2c_mutation_event())#{<<"request_time_ms">> => 1699999999999},
    {ok, {verify_c2c_mutation, Event, _}} =
        decode_op(<<"verify_c2c_mutation">>, #{<<"event">> => E0}, 5000),
    ?_assertEqual(1699999999999, maps:get(request_time_ms, Event)).

c2c_mutation_accepted_at_decode_test_() ->
    Id = <<"c2cmut:", (binary:copy(<<"a">>, 64))/binary>>,
    [
        ?_assertMatch(
            {ok, {c2c_mutation_accepted_at, Id, 5000}},
            decode_op(<<"c2c_mutation_accepted_at">>, #{<<"event_id">> => Id}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"c2c_mutation_accepted_at">>, #{<<"event_id">> => <<"m-1">>}, 5000)
        )
    ].

%% ===================================================================
%% role_for_cert
%% ===================================================================

role_for_cert_known_fingerprint_ok_test_() ->
    FP = unicode:characters_to_binary(lists:duplicate(64, $a)),
    ?_assertEqual(
        {ok, <<"backend">>},
        role_for_cert(FP, #{roles => #{FP => <<"backend">>}})
    ).

role_for_cert_unknown_refused_test_() ->
    ?_assertEqual(
        {error, <<"role_refused">>},
        role_for_cert(binary:copy(<<"f">>, 64), #{roles => #{}})
    ).

role_for_cert_bad_length_refused_test_() ->
    ?_assertEqual(
        {error, <<"role_refused">>},
        role_for_cert(<<"short">>, #{roles => #{<<"short">> => <<"backend">>}})
    ).

%% ===================================================================
%% check_rate
%% ===================================================================

check_rate_allows_under_limit_test_() ->
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {allow, _B2} = check_rate(<<"backend">>, B1, #{}),
    ?_assert(true).

check_rate_denies_over_limit_test_() ->
    application:set_env(
        imboy_journal,
        transport_rate_limit,
        #{window_ms => 60000, max_requests => 2}
    ),
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {allow, B2} = check_rate(<<"backend">>, B1, #{}),
    {{deny, RetryAfter}, _} = check_rate(<<"backend">>, B2, #{}),
    application:unset_env(imboy_journal, transport_rate_limit),
    [?_assert(is_integer(RetryAfter)), ?_assert(RetryAfter > 0)].

check_rate_other_role_unaffected_test_() ->
    application:set_env(
        imboy_journal,
        transport_rate_limit,
        #{window_ms => 60000, max_requests => 1}
    ),
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {{deny, _}, _} = check_rate(<<"backend">>, B1, #{}),
    {allow, _} = check_rate(<<"auditor">>, B1, #{}),
    application:unset_env(imboy_journal, transport_rate_limit),
    ?_assert(true).

%% per-role op authorization (A2 hardening)

role_op_default_backend_allows_runtime_ops_test() ->
    ?assert(op_allowed(<<"backend">>, <<"checkpoint">>, #{})),
    ?assert(op_allowed(<<"backend">>, <<"append_device_ack">>, #{})),
    ?assert(op_allowed(<<"backend">>, <<"append_c2c_action">>, #{})),
    ?assert(op_allowed(<<"backend">>, <<"append_recipient_at">>, #{})),
    ?assert(op_allowed(<<"backend">>, <<"append_group_action">>, #{})),
    ?assert(op_allowed(<<"backend">>, <<"activate_partition_cutover">>, #{})).

role_op_read_only_allows_reads_denies_mutations_test() ->
    Cfg = #{},
    lists:foreach(
        fun(Op) -> ?assert(op_allowed(<<"read_only">>, Op, Cfg)) end,
        [<<"health">>, <<"read_partition_page">>, <<"get_event">>, <<"verify_c2c_mutation">>]
    ),
    lists:foreach(
        fun(Op) -> ?assertNot(op_allowed(<<"read_only">>, Op, Cfg)) end,
        [
            <<"checkpoint">>,
            <<"append_recipient">>,
            <<"append_device_ack">>,
            <<"append_c2c_action">>,
            <<"append_c2c_mutation">>,
            <<"activate_partition_cutover">>,
            <<"ensure_lease_versions">>,
            <<"due_recipient_hints">>,
            <<"complete_recipient_hint">>,
            <<"append_recipient_at">>,
            <<"scheduled_recipient_mutation">>,
            <<"append_group_action">>,
            <<"append_owned_c2c">>
        ]
    ).

role_op_unknown_role_fail_closed_and_config_overrides_test() ->
    ?assertNot(op_allowed(<<"auditor">>, <<"health">>, #{})),
    %% explicit allowlist override for read_only (can tighten or add specific ops)
    CfgAllow = #{role_ops => #{<<"read_only">> => [<<"health">>]}},
    ?assert(op_allowed(<<"read_only">>, <<"health">>, CfgAllow)),
    ?assertNot(op_allowed(<<"read_only">>, <<"get_event">>, CfgAllow)),
    %% role_deny_ops subtracts from backend defaults
    CfgDeny = #{
        role_deny_ops => #{<<"backend">> => [<<"activate_partition_cutover">>, <<"checkpoint">>]}
    },
    ?assertNot(op_allowed(<<"backend">>, <<"activate_partition_cutover">>, CfgDeny)),
    ?assertNot(op_allowed(<<"backend">>, <<"checkpoint">>, CfgDeny)),
    ?assert(op_allowed(<<"backend">>, <<"health">>, CfgDeny)).

dispatch_enforces_role_before_decode_and_returns_structured_error_test() ->
    %% read_only calling checkpoint: refused with forbidden_for_role BEFORE decode/execute,
    %% even with empty args (proving no decode side effects and no execute).
    Line = <<"{\"v\":1,\"req\":\"r-deny\",\"op\":\"checkpoint\",\"args\":{}}">>,
    R = dispatch(Line, #{}, <<"read_only">>),
    ?assertMatch(
        #{
            ok := false,
            req := <<"r-deny">>,
            error := <<"forbidden_for_role">>,
            result_unknown := false
        },
        R
    ),
    %% unknown role also refused without touching Journal machine
    Line2 = <<"{\"v\":1,\"req\":\"r-unk\",\"op\":\"health\",\"args\":{}}">>,
    ?assertMatch(
        #{ok := false, error := <<"forbidden_for_role">>}, dispatch(Line2, #{}, <<"nobody">>)
    ).

decode_reminder_and_c2g_ops_test_() ->
    Proof = session_proof_wire(),
    CfgGroupReq = #{
        <<"id">> => <<"m-1">>,
        <<"kind">> => <<"read">>,
        <<"target">> => <<"te1">>,
        <<"target_msg_id">> => <<"m-1">>,
        <<"content">> => <<"">>,
        <<"window_ms">> => 0,
        <<"member_version">> => 3,
        <<"read_msg_ids">> => [<<"m-1">>, <<"m-0">>]
    },
    [
        ?_assertEqual(
            {ok, {due_recipient_hints, 64, 100}},
            decode_op(
                <<"due_recipient_hints">>, #{<<"limit">> => 64, <<"timeout_ms">> => 100}, 5000
            )
        ),
        ?_assertMatch(
            {error, <<"bad_request">>},
            decode_op(<<"due_recipient_hints">>, #{<<"limit">> => 65}, 5000)
        ),
        ?_assertEqual(
            {ok, {complete_recipient_hint, 123, <<"h1">>, 100}},
            decode_op(
                <<"complete_recipient_hint">>,
                #{<<"due">> => 123, <<"id">> => <<"h1">>, <<"timeout_ms">> => 100},
                5000
            )
        ),
        ?_assertEqual(
            {ok,
                {append_recipient_at, <<"t1">>, 101, <<"schedule-remind:7">>, <<"{\"a\":1}">>, 999,
                    100}},
            decode_op(
                <<"append_recipient_at">>,
                #{
                    <<"tenant">> => <<"t1">>,
                    <<"recipient">> => 101,
                    <<"source">> => <<"schedule-remind:7">>,
                    <<"payload">> => <<"{\"a\":1}">>,
                    <<"due">> => 999,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertEqual(
            {ok, {scheduled_recipient_mutation, <<"t1">>, 101, <<"s">>, hold, <<"tok">>, 100}},
            decode_op(
                <<"scheduled_recipient_mutation">>,
                #{
                    <<"tenant">> => <<"t1">>,
                    <<"recipient">> => 101,
                    <<"source">> => <<"s">>,
                    <<"action">> => <<"hold">>,
                    <<"token">> => <<"tok">>,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertMatch(
            {error, <<"bad_request">>},
            decode_op(
                <<"scheduled_recipient_mutation">>,
                #{
                    <<"tenant">> => <<"t1">>,
                    <<"recipient">> => 101,
                    <<"source">> => <<"s">>,
                    <<"action">> => <<"delete">>,
                    <<"token">> => <<"tok">>
                },
                5000
            )
        ),
        ?_assertEqual(
            {ok, {scheduled_recipient_holds, <<"t1">>, <<"cur">>, 64, 100}},
            decode_op(
                <<"scheduled_recipient_holds">>,
                #{
                    <<"tenant">> => <<"t1">>,
                    <<"after">> => <<"cur">>,
                    <<"limit">> => 64,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertEqual(
            {ok, {group_member_status, 7, <<"t1">>, 2, 101, 100}},
            decode_op(
                <<"group_member_status">>,
                #{
                    <<"group">> => 7,
                    <<"tenant">> => <<"t1">>,
                    <<"epoch">> => 2,
                    <<"actor">> => 101,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertMatch(
            {ok,
                {append_group_action, 7, 2,
                    #{kind := read, member_version := 3, read_msg_ids := [_, _]}, _, 100}},
            decode_op(
                <<"append_group_action">>,
                #{
                    <<"group">> => 7,
                    <<"epoch">> => 2,
                    <<"proof">> => Proof,
                    <<"request">> => CfgGroupReq,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertMatch(
            {ok, {group_action_recipients, 7, 2, _, 100}},
            decode_op(
                <<"group_action_recipients">>,
                #{
                    <<"group">> => 7,
                    <<"epoch">> => 2,
                    <<"proof">> => Proof,
                    <<"timeout_ms">> => 100
                },
                5000
            )
        )
    ].

decode_verify_recipient_not_before_ms_preserved_test_() ->
    Base = verify_recipient_args(),
    E0 = maps:get(<<"event">>, Base),
    With = Base#{<<"event">> => E0#{<<"not_before_ms">> => 1700000001000}},
    {ok, {verify_recipient, Kept, _}} = decode_op(<<"verify_recipient">>, With, 5000),
    Bad = [0, -5, <<"123">>, bad],
    [
        ?_assertEqual(1700000001000, maps:get(not_before_ms, Kept)),
        ?_assertEqual(7, map_size(maps:without([not_before_ms], Kept))),
        ?_assertEqual(maps:get(<<"event_id">>, E0), maps:get(event_id, Kept)),
        [
            ?_assertEqual(
                {error, <<"bad_request">>},
                decode_op(
                    <<"verify_recipient">>,
                    Base#{<<"event">> => E0#{<<"not_before_ms">> => V}},
                    5000
                )
            )
         || V <- Bad
        ]
    ].

set_lease_fence_decode_and_role_test_() ->
    KeyArgs = fun(K) ->
        #{
            <<"key">> => K,
            <<"version">> => 7,
            <<"status">> => <<"revoked">>,
            <<"timeout_ms">> => 100
        }
    end,
    User = #{
        <<"kind">> => <<"user">>, <<"tenant">> => <<"tn-a">>, <<"user">> => 51
    },
    Dev = #{
        <<"kind">> => <<"device">>,
        <<"tenant">> => <<"tn-a">>,
        <<"user">> => 51,
        <<"id">> => <<"dev-1">>
    },
    Ses = Dev#{<<"kind">> => <<"session">>},
    Rel = #{
        <<"kind">> => <<"relation">>, <<"tenant">> => <<"tn-a">>, <<"user">> => 51, <<"peer">> => 56
    },
    SelfRel = Rel#{<<"peer">> => 51},
    [
        ?_assertEqual(
            {ok, {set_lease_fence, {user, <<"tn-a">>, 51}, 7, revoked, 100}},
            decode_op(<<"set_lease_fence">>, KeyArgs(User), 5000)
        ),
        ?_assertEqual(
            {ok, {set_lease_fence, {device, <<"tn-a">>, 51, <<"dev-1">>}, 7, revoked, 100}},
            decode_op(<<"set_lease_fence">>, KeyArgs(Dev), 5000)
        ),
        ?_assertEqual(
            {ok, {set_lease_fence, {session, <<"tn-a">>, 51, <<"dev-1">>}, 7, revoked, 100}},
            decode_op(<<"set_lease_fence">>, KeyArgs(Ses), 5000)
        ),
        ?_assertEqual(
            {ok, {set_lease_fence, {relation, <<"tn-a">>, 51, 56}, 7, revoked, 100}},
            decode_op(<<"set_lease_fence">>, KeyArgs(Rel), 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"set_lease_fence">>, KeyArgs(SelfRel), 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"set_lease_fence">>, (KeyArgs(User))#{<<"status">> => <<"other">>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"set_lease_fence">>, (KeyArgs(User))#{<<"version">> => 0}, 5000)
        ),
        ?_assert(op_allowed(<<"backend">>, <<"set_lease_fence">>, #{})),
        ?_assertNot(op_allowed(<<"read_only">>, <<"set_lease_fence">>, #{}))
    ].

partition_owner_decode_test_() ->
    P = <<"c2g:880001">>,
    [
        ?_assertEqual(
            {ok, {partition_owner, P, 100}},
            decode_op(
                <<"partition_owner">>, #{<<"partition_key">> => P, <<"timeout_ms">> => 100}, 5000
            )
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"partition_owner">>, #{<<"partition_key">> => <<>>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"partition_owner">>, #{<<"partition_key">> => binary:copy(<<"x">>, 257)}, 5000
            )
        ),
        ?_assert(op_allowed(<<"backend">>, <<"partition_owner">>, #{})),
        ?_assertNot(op_allowed(<<"read_only">>, <<"partition_owner">>, #{}))
    ].

expiring_grant_decode_roundtrip_test_() ->
    RawBin = <<0, 255, 131, 10, 13>>,
    B64 = base64:encode(RawBin),
    ExpectedB64 = base64:encode(<<"exp-val">>),
    PutMap = #{
        <<"op">> => <<"put">>,
        <<"key">> => <<"bot-direct:99">>,
        <<"expected">> => #{
            <<"kind">> => <<"grant">>,
            <<"expires_at">> => 1800000000000,
            <<"value_b64">> => ExpectedB64
        },
        <<"expires_at">> => 1800000060000,
        <<"value_b64">> => B64
    },
    {ok, {expiring_grant, <<"tn-a">>, PutOp, 100}} =
        decode_op(
            <<"expiring_grant">>,
            #{
                <<"tenant">> => <<"tn-a">>, <<"operation">> => PutMap, <<"timeout_ms">> => 100
            },
            5000
        ),
    [
        ?_assertEqual(
            {put, <<"bot-direct:99">>, {grant, 1800000000000, <<"exp-val">>}, 1800000060000,
                RawBin},
            PutOp
        ),
        ?_assertEqual(
            {ok, {expiring_grant, <<"tn-a">>, {read, <<"k1">>}, 100}},
            decode_op(
                <<"expiring_grant">>,
                #{
                    <<"tenant">> => <<"tn-a">>,
                    <<"operation">> => #{<<"op">> => <<"read">>, <<"key">> => <<"k1">>},
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        ?_assertEqual(
            {ok, {expiring_grant, <<"tn-a">>, {put, <<"k1">>, missing, 1000, <<"v">>}, 100}},
            decode_op(
                <<"expiring_grant">>,
                #{
                    <<"tenant">> => <<"tn-a">>,
                    <<"operation">> => #{
                        <<"op">> => <<"put">>,
                        <<"key">> => <<"k1">>,
                        <<"expected">> => #{<<"kind">> => <<"missing">>},
                        <<"expires_at">> => 1000,
                        <<"value_b64">> => base64:encode(<<"v">>)
                    },
                    <<"timeout_ms">> => 100
                },
                5000
            )
        ),
        %% 非法 base64、超长 value（>256）均拒绝
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"expiring_grant">>,
                #{
                    <<"tenant">> => <<"tn-a">>,
                    <<"operation">> => PutMap#{<<"value_b64">> => <<"not*base64">>}
                },
                5000
            )
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"expiring_grant">>,
                #{
                    <<"tenant">> => <<"tn-a">>,
                    <<"operation">> => PutMap#{
                        <<"value_b64">> => base64:encode(binary:copy(<<"x">>, 257))
                    }
                },
                5000
            )
        ),
        ?_assert(op_allowed(<<"backend">>, <<"expiring_grant">>, #{})),
        ?_assertNot(op_allowed(<<"read_only">>, <<"expiring_grant">>, #{}))
    ].

take_line_bounded_test_() ->
    [
        ?_assertEqual(
            {ok, <<"abc">>, <<"def\n">>}, imboy_journal_transport:take_line(<<"abc\ndef\n">>, 10)
        ),
        ?_assertEqual(need_more, imboy_journal_transport:take_line(<<"abc">>, 10)),
        ?_assertEqual({ok, <<"12345">>, <<>>}, imboy_journal_transport:take_line(<<"12345\n">>, 6)),
        ?_assertEqual(too_large, imboy_journal_transport:take_line(<<"12345\n">>, 5)),
        ?_assertEqual(too_large, imboy_journal_transport:take_line(<<"1234567890">>, 5)),
        ?_assertEqual(need_more, imboy_journal_transport:take_line(<<"12345">>, 5))
    ].

check_global_rate_cross_connection_budget_test_() ->
    RoleA = <<"test-global-role-alpha-w8">>,
    RoleB = <<"test-global-role-beta-w8">>,
    application:set_env(imboy_journal, transport_global_rate_limit, #{
        window_ms => 60000, max_requests => 3
    }),
    try
        %% 不传连接级 Buckets：两次独立调用代表两条不同连接，共享同一预算。
        A1 = imboy_journal_transport:check_global_rate(RoleA, #{}),
        A2 = imboy_journal_transport:check_global_rate(RoleA, #{}),
        A3 = imboy_journal_transport:check_global_rate(RoleA, #{}),
        A4 = imboy_journal_transport:check_global_rate(RoleA, #{}),
        B1 = imboy_journal_transport:check_global_rate(RoleB, #{}),
        application:set_env(imboy_journal, transport_global_rate_limit, #{
            window_ms => 60000, max_requests => infinity
        }),
        A5 = imboy_journal_transport:check_global_rate(RoleA, #{}),
        [
            ?_assertEqual(allow, A1),
            ?_assertEqual(allow, A2),
            ?_assertEqual(allow, A3),
            ?_assertMatch({deny, Retry} when Retry > 0, A4),
            ?_assertEqual(allow, B1),
            ?_assertEqual(allow, A5)
        ]
    after
        application:unset_env(imboy_journal, transport_global_rate_limit)
    end.

encode_reply_line_size_cap_test_() ->
    Big = binary:copy(<<"x">>, 4096),
    Line = imboy_journal_transport:encode_reply_line(
        #{v => 1, req => <<"req-big-1">>, ok => true, result => #{<<"payload">> => Big}}, 1024
    ),
    Decoded = json:decode(Line),
    Small = imboy_journal_transport:encode_reply_line(
        #{v => 1, req => <<"req-small-1">>, ok => true, result => ok}, 1024
    ),
    SmallDecoded = json:decode(Small),
    [
        ?_assert(byte_size(Line) < 256),
        ?_assertEqual(false, maps:get(<<"ok">>, Decoded)),
        ?_assertEqual(<<"response_too_large">>, maps:get(<<"error">>, Decoded)),
        ?_assertEqual(true, maps:get(<<"result_unknown">>, Decoded)),
        ?_assertEqual(<<"req-big-1">>, maps:get(<<"req">>, Decoded)),
        ?_assertEqual(true, maps:get(<<"ok">>, SmallDecoded)),
        ?_assertEqual(<<"ok">>, maps:get(<<"result">>, SmallDecoded))
    ].

%% ===================================================================
%% window 9: C2G send context/sequence append, member batch, group & S2C
%% device ack, S2C delete (write + projection verify) via $etf_b64
%% ===================================================================

etf_b64(Term) ->
    base64:encode(term_to_binary(Term, [deterministic])).

window9_group_send_context_decode_test_() ->
    Args = #{
        <<"group">> => 60,
        <<"epoch">> => 9,
        <<"proof">> => session_proof_wire(),
        <<"timeout_ms">> => 100
    },
    {ok, {group_send_context, 60, 9, Proof, 100}} =
        decode_op(<<"group_send_context">>, Args, 5000),
    [
        ?_assertEqual(session, maps:get(aud, Proof)),
        ?_assertEqual(8, map_size(Proof)),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_send_context">>, Args#{<<"group">> => <<"60">>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_send_context">>, maps:remove(<<"epoch">>, Args), 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_send_context">>, Args#{<<"proof">> => c2c_proof_wire()}, 5000)
        )
    ].

window9_append_group_with_sequence_decode_test_() ->
    Event = #{
        event_id => <<"c2g:1:abc">>,
        idempotency_key => <<"c2g:1:abc">>,
        partition_key => <<"c2g:60:51">>,
        event_type => <<"message.c2g.accepted">>,
        producer_id => <<"51">>,
        schema_version => 1,
        accepted_at_ms => 1700000000000,
        payload => <<0, 255, 131, 10>>,
        recipient_uids => [51, 56]
    },
    Args = #{
        <<"group">> => 60,
        <<"epoch">> => 9,
        <<"member_version">> => 3,
        <<"event_b64">> => etf_b64(Event),
        <<"proof">> => session_proof_wire(),
        <<"timeout_ms">> => 120
    },
    {ok, {append_group_with_sequence, Ev2, 60, 9, 3, Proof, 120}} =
        decode_op(<<"append_group_with_sequence">>, Args, 5000),
    [
        ?_assertEqual(Event, Ev2),
        ?_assertEqual(session, maps:get(aud, Proof)),
        %% ETF 非 map 拒绝
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"append_group_with_sequence">>, Args#{<<"event_b64">> => etf_b64([1, 2])}, 5000
            )
        ),
        %% 畸形 base64 拒绝
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"append_group_with_sequence">>, Args#{<<"event_b64">> => <<"!!not-b64!!">>}, 5000
            )
        ),
        %% 非 ETF 字节拒绝
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"append_group_with_sequence">>,
                Args#{<<"event_b64">> => base64:encode(<<1, 2, 3, 4>>)},
                5000
            )
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"append_group_with_sequence">>, maps:remove(<<"member_version">>, Args), 5000
            )
        )
    ].

window9_group_member_status_batch_decode_test_() ->
    Args = #{
        <<"tenant">> => <<"tn-a">>,
        <<"actor">> => 51,
        <<"groups">> => [[60, 9], [61, 10]],
        <<"timeout_ms">> => 80
    },
    {ok, {group_member_status_batch, <<"tn-a">>, 51, Pairs, 80}} =
        decode_op(<<"group_member_status_batch">>, Args, 5000),
    [
        ?_assertEqual([{60, 9}, {61, 10}], Pairs),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_member_status_batch">>, Args#{<<"groups">> => [[60, <<"9">>]]}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_member_status_batch">>, Args#{<<"groups">> => #{60 => 9}}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"group_member_status_batch">>, Args#{<<"tenant">> => <<>>}, 5000)
        )
    ].

window9_group_device_ack_decode_test_() ->
    Target = #{
        partition_key => <<"c2g:60">>,
        partition_seq => 4,
        event_id => <<"c2g:4:xyz">>,
        payload => <<1, 2, 255, 0>>
    },
    Args = #{
        <<"group">> => 60,
        <<"epoch">> => 9,
        <<"target_b64">> => etf_b64(Target),
        <<"proof">> => session_proof_wire(),
        <<"timeout_ms">> => 90
    },
    {ok, {append_group_device_ack, 60, 9, T2, _Proof, 90}} =
        decode_op(<<"append_group_device_ack">>, Args, 5000),
    [
        ?_assertEqual(Target, T2),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"append_group_device_ack">>, Args#{<<"target_b64">> => etf_b64(<<"raw">>)}, 5000
            )
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_group_device_ack">>, maps:remove(<<"target_b64">>, Args), 5000)
        )
    ].

window9_s2c_device_ack_decode_test_() ->
    Args = #{
        <<"target">> => <<"s2cnotice:deadbeef">>,
        <<"proof">> => session_proof_wire(),
        <<"timeout_ms">> => 70
    },
    {ok, {append_s2c_device_ack, <<"s2cnotice:deadbeef">>, _Proof, 70}} =
        decode_op(<<"append_s2c_device_ack">>, Args, 5000),
    [
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_s2c_device_ack">>, Args#{<<"target">> => <<>>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_s2c_device_ack">>, maps:remove(<<"proof">>, Args), 5000)
        )
    ].

window9_verify_ops_decode_test_() ->
    Event = #{
        event_id => <<"s2cdel:abc">>,
        idempotency_key => <<"s2cdel:abc">>,
        partition_key => <<"s2cdel:60">>,
        partition_seq => 7,
        payload => <<0, 131, 255>>
    },
    B64 = etf_b64(Event),
    {ok, {verify_s2c_device_ack, E1, 60}} =
        decode_op(
            <<"verify_s2c_device_ack">>, #{<<"event_b64">> => B64, <<"timeout_ms">> => 60}, 5000
        ),
    {ok, {verify_s2c_delete, E2, 61}} =
        decode_op(<<"verify_s2c_delete">>, #{<<"event_b64">> => B64, <<"timeout_ms">> => 61}, 5000),
    [
        ?_assertEqual(Event, E1),
        ?_assertEqual(Event, E2),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"verify_s2c_device_ack">>, #{<<"event_b64">> => <<>>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"verify_s2c_delete">>, #{}, 5000)
        )
    ].

window9_append_s2c_delete_audience_test_() ->
    Base = #{
        <<"scope">> => 60,
        <<"target">> => <<"peer-target-1">>,
        <<"epoch">> => 9,
        <<"timeout_ms">> => 100
    },
    ArgsC2c = Base#{<<"action">> => <<"C2C_DEL_EVERYONE">>, <<"proof">> => c2c_proof_wire()},
    ArgsC2g = Base#{<<"action">> => <<"C2G_DEL_EVERYONE">>, <<"proof">> => session_proof_wire()},
    ArgsForMe = Base#{<<"action">> => <<"C2G_DEL_FOR_ME">>, <<"proof">> => session_proof_wire()},
    {ok, {append_s2c_delete, _, 60, <<"peer-target-1">>, 9, P1, 100}} =
        decode_op(<<"append_s2c_delete">>, ArgsC2c, 5000),
    {ok, {append_s2c_delete, _, 60, _, 9, P2, 100}} =
        decode_op(<<"append_s2c_delete">>, ArgsC2g, 5000),
    {ok, {append_s2c_delete, _, 60, _, 9, P3, 100}} =
        decode_op(<<"append_s2c_delete">>, ArgsForMe, 5000),
    [
        ?_assertEqual(c2c_send, maps:get(aud, P1)),
        ?_assertEqual(session, maps:get(aud, P2)),
        ?_assertEqual(session, maps:get(aud, P3)),
        %% C2C 删除必须 c2c_send proof，session proof 在 decode 层拒绝
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_s2c_delete">>, ArgsC2c#{<<"proof">> => session_proof_wire()}, 5000)
        )
    ].

window9_roles_and_etf_reply_test() ->
    BackendOnly = [
        <<"group_send_context">>,
        <<"append_group_with_sequence">>,
        <<"group_member_status_batch">>,
        <<"append_group_device_ack">>,
        <<"append_s2c_device_ack">>,
        <<"append_s2c_delete">>
    ],
    lists:foreach(fun(Op) -> ?assert(op_allowed(<<"backend">>, Op, #{})) end, BackendOnly),
    lists:foreach(fun(Op) -> ?assertNot(op_allowed(<<"read_only">>, Op, #{})) end, BackendOnly),
    lists:foreach(
        fun(Op) -> ?assert(op_allowed(<<"read_only">>, Op, #{})) end,
        [<<"verify_s2c_device_ack">>, <<"verify_s2c_delete">>]
    ),
    %% parse_request 白名单同步验证：每个新 op 均可通过 parse 层进入 decode
    Lines = [
        iolist_to_binary([
            <<"{\"v\":1,\"req\":\"r-w9-">>,
            integer_to_binary(I),
            <<"\",\"op\":\"">>,
            Op,
            <<"\",\"args\":{}}">>
        ])
     || {I, Op} <- lists:zip(
            lists:seq(1, length(BackendOnly) + 2),
            BackendOnly ++
                [
                    <<"verify_s2c_device_ack">>, <<"verify_s2c_delete">>
                ]
        )
    ],
    lists:foreach(fun(L) -> ?assertMatch({ok, _, _, #{}}, parse_request(L)) end, Lines),
    %% read_only 调写 op 在 decode 前拒绝
    R = dispatch(hd(Lines), #{}, <<"read_only">>),
    ?assertMatch(#{ok := false, error := <<"forbidden_for_role">>}, R),
    %% $etf_b64 信封精确保留多层普通元组与非 UTF-8 二进制
    Term = {ok, {ok, committed, <<"id-1">>, <<"c2g:60">>, 12, 34}, 'uirv1journal@127.0.0.1'},
    Reply = imboy_journal_transport:etf_success(<<"req-etf-1">>, Term),
    Result = maps:get(result, Reply),
    #{<<"$etf_b64">> := B64} = Result,
    ?assertEqual(1, map_size(Result)),
    ?assertEqual(true, maps:get(ok, Reply)),
    ?assertEqual(Term, binary_to_term(base64:decode(B64), [safe])).

%% ===================================================================
%% window 10: fenced append + receipt + projection verify, channel_audience,
%% fenced_partition_progress
%% ===================================================================

window10_append_fenced_event_decode_test_() ->
    RawBin = <<0, 255, 131, 10, 13>>,
    Request = #{
        scope => <<"channel:42">>,
        request_id => <<"req-w10-1">>,
        payload => RawBin,
        expected_head => 7,
        expected_revisions => #{owner => {3, <<"bin-rev">>}, items => [1, {2, 3}]},
        receipt => #{request_sha256 => RawBin, value => <<0, 1, 2>>}
    },
    Args = #{
        <<"request_b64">> => etf_b64(Request),
        <<"proof">> => session_proof_wire(),
        <<"timeout_ms">> => 100
    },
    {ok, {append_fenced_event, R2, Proof, 100}} =
        decode_op(<<"append_fenced_event">>, Args, 5000),
    [
        ?_assertEqual(Request, R2),
        ?_assertEqual(session, maps:get(aud, Proof)),
        %% 非 map 请求也透传 decode 层（交由 facade 返回 invalid_fenced_event_request）
        ?_assertMatch(
            {ok, {append_fenced_event, not_map, _, 100}},
            decode_op(<<"append_fenced_event">>, Args#{<<"request_b64">> => etf_b64(not_map)}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_fenced_event">>, Args#{<<"request_b64">> => <<"@@bad@@">>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"append_fenced_event">>, maps:remove(<<"proof">>, Args), 5000)
        )
    ].

window10_fenced_receipt_and_verify_decode_test_() ->
    ReceiptReq = #{
        scope => <<"channel:42">>,
        request_id => <<"req-w10-r">>,
        expected_revisions => [{channel_owner, 2, <<"abc">>}, {moderation, 5}]
    },
    {ok, {fenced_event_receipt, Req2, _P, 90}} = decode_op(
        <<"fenced_event_receipt">>,
        #{
            <<"request_b64">> => etf_b64(ReceiptReq),
            <<"proof">> => session_proof_wire(),
            <<"timeout_ms">> => 90
        },
        5000
    ),
    Ev = #{
        event_id => <<"fenced-event:abc">>,
        idempotency_key => <<"fenced-event:abc">>,
        partition_key => binary:copy(<<"p">>, 32),
        partition_seq => 3,
        accepted_at_ms => 1700000000000,
        payload => <<0, 131, 255>>,
        enterprise_admitted => true
    },
    {ok, {verify_fenced_event, Ev2, 95}} =
        decode_op(
            <<"verify_fenced_event">>,
            #{<<"event_b64">> => etf_b64(Ev), <<"timeout_ms">> => 95},
            5000
        ),
    [
        ?_assertEqual(ReceiptReq, Req2),
        ?_assertEqual(Ev, Ev2),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"fenced_event_receipt">>, #{<<"request_b64">> => <<>>}, 5000)
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(<<"verify_fenced_event">>, #{}, 5000)
        )
    ].

window10_channel_audience_and_progress_decode_test_() ->
    Op = {put, 42, 3, [#{<<"uid">> => 51, <<"role">> => 2}, {tuple_in_row, 7}]},
    {ok, {channel_audience, <<"tn-a">>, Op2, 80}} = decode_op(
        <<"channel_audience">>,
        #{<<"tenant">> => <<"tn-a">>, <<"operation_b64">> => etf_b64(Op), <<"timeout_ms">> => 80},
        5000
    ),
    {ok, {channel_audience, <<>>, missing, 5000}} =
        decode_op(
            <<"channel_audience">>,
            #{<<"tenant">> => <<>>, <<"operation_b64">> => etf_b64(missing)},
            5000
        ),
    Part = iolist_to_binary([<<"fenced:">>, binary:copy(<<"a">>, 64)]),
    {ok, {fenced_partition_progress, <<"postgres-projector-v1">>, Part, 70}} = decode_op(
        <<"fenced_partition_progress">>,
        #{
            <<"consumer">> => <<"postgres-projector-v1">>,
            <<"partition_key">> => Part,
            <<"timeout_ms">> => 70
        },
        5000
    ),
    [
        ?_assertEqual(Op, Op2),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"channel_audience">>,
                #{<<"tenant">> => 42, <<"operation_b64">> => etf_b64(Op)},
                5000
            )
        ),
        ?_assertEqual(
            {error, <<"bad_request">>},
            decode_op(
                <<"fenced_partition_progress">>,
                #{<<"consumer">> => 123, <<"partition_key">> => Part},
                5000
            )
        )
    ].

window10_roles_and_parse_sync_test() ->
    BackendOnly = [
        <<"append_fenced_event">>,
        <<"fenced_event_receipt">>,
        <<"verify_fenced_event">>,
        <<"channel_audience">>
    ],
    lists:foreach(fun(Op) -> ?assert(op_allowed(<<"backend">>, Op, #{})) end, BackendOnly),
    lists:foreach(fun(Op) -> ?assertNot(op_allowed(<<"read_only">>, Op, #{})) end, BackendOnly),
    ?assert(op_allowed(<<"read_only">>, <<"fenced_partition_progress">>, #{})),
    All5 = BackendOnly ++ [<<"fenced_partition_progress">>],
    Lines = [
        iolist_to_binary([
            <<"{\"v\":1,\"req\":\"r-w10-">>,
            integer_to_binary(I),
            <<"\",\"op\":\"">>,
            Op,
            <<"\",\"args\":{}}">>
        ])
     || {I, Op} <- lists:zip(lists:seq(1, 5), All5)
    ],
    lists:foreach(fun(L) -> ?assertMatch({ok, _, _, #{}}, parse_request(L)) end, Lines),
    ?assertMatch(
        #{ok := false, error := <<"forbidden_for_role">>, result_unknown := false},
        dispatch(hd(Lines), #{}, <<"read_only">>)
    ).

window11_all_ops_whitelist_role_and_parse_test() ->
    NewOps = [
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
    ],
    ROAllowed = [<<"c2c_read_source_positions">>, <<"peer_leave_status">>],
    ?assertEqual(70, length(NewOps)),
    lists:foreach(
        fun(Op) ->
            ?assert(op_allowed(<<"backend">>, Op, #{})),
            ?assertEqual(lists:member(Op, ROAllowed), op_allowed(<<"read_only">>, Op, #{})),
            Line = iolist_to_binary(
                json:encode(#{v => 1, req => <<"w11-r">>, op => Op, args => #{}})
            ),
            ?assertMatch({ok, <<"w11-r">>, Op, _}, parse_request(Line))
        end,
        NewOps
    ),
    lists:foreach(
        fun(Op) ->
            L = iolist_to_binary(json:encode(#{v => 1, req => <<"w11-d">>, op => Op, args => #{}})),
            ?assertMatch(
                #{ok := false, error := <<"forbidden_for_role">>, result_unknown := false},
                dispatch(L, #{}, <<"read_only">>)
            )
        end,
        [<<"revision_fence">>, <<"append">>, <<"s2c_replay_refs">>, <<"c2c_mutation_replay_refs">>]
    ).

window11_decode_op_all_etf_roundtrip_and_badarg_test() ->
    Cases = [
        {<<"activate_group_baseline">>,
            {activate_group_baseline, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, 250}},
        {<<"activate_parent_group_baseline">>,
            {activate_parent_group_baseline, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, 250}},
        {<<"admit_channel_group_member">>,
            {admit_channel_group_member, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, 250}},
        {<<"append">>, {append, #{status => <<0, 159, 255>>, mode => active}, 250}},
        {<<"append_authorized_group_mute">>,
            {append_authorized_group_mute, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"append_cs_device_ack">>,
            {append_cs_device_ack, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                250}},
        {<<"append_cs_widget_event">>,
            {append_cs_widget_event, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"append_enterprise_c2c">>,
            {append_enterprise_c2c, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"append_enterprise_channel">>,
            {append_enterprise_channel, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"append_enterprise_group">>,
            {append_enterprise_group, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, 250}},
        {<<"append_group_alias">>,
            {append_group_alias, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 5, 250}},
        {<<"append_group_mute">>,
            {append_group_mute, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"append_group_role_change">>,
            {append_group_role_change, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"append_rtc_signal">>,
            {append_rtc_signal, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], 250}},
        {<<"c2c_mutation_replay_refs">>,
            {c2c_mutation_replay_refs, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"c2c_read_source_positions">>,
            {c2c_read_source_positions, #{status => <<0, 159, 255>>, mode => active}, 250}},
        {<<"check_group_action_replay">>,
            {check_group_action_replay, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"check_group_alias_notice">>,
            {check_group_alias_notice, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, 250}},
        {<<"check_group_mute_notice">>,
            {check_group_mute_notice, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, 250}},
        {<<"check_group_parent_authority">>,
            {check_group_parent_authority, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"check_group_replay_tenure">>,
            {check_group_replay_tenure, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"check_group_role_notice">>,
            {check_group_role_notice, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"check_rtc_delivery_leases">>,
            {check_rtc_delivery_leases, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"check_rtc_sender_at_head">>,
            {check_rtc_sender_at_head, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"check_rtc_sibling_leases">>,
            {check_rtc_sibling_leases, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"check_s2c_group_recipient">>,
            {check_s2c_group_recipient, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"claim_external_enterprise_receipt">>,
            {claim_external_enterprise_receipt, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"cs_conversation_replay">>,
            {cs_conversation_replay, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"cs_conversation_response">>,
            {cs_conversation_response, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"cs_legacy_reservation">>,
            {cs_legacy_reservation, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], 250}},
        {<<"cs_widget_receipt">>,
            {cs_widget_receipt, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                250}},
        {<<"cs_widget_replay">>,
            {cs_widget_replay, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                250}},
        {<<"cs_widget_response">>,
            {cs_widget_response, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                250}},
        {<<"dissolve_group">>,
            {dissolve_group, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"enable_group_encryption">>,
            {enable_group_encryption, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"enterprise_group_send_context">>,
            {enterprise_group_send_context, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"enterprise_nonce_cutover">>,
            {enterprise_nonce_cutover, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"enterprise_receipt_cutover">>,
            {enterprise_receipt_cutover, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"group_action_replay_ranges">>,
            {group_action_replay_ranges, #{status => <<0, 159, 255>>, mode => active}, 250}},
        {<<"group_alias_member_context">>,
            {group_alias_member_context, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"group_parent_departure_ready">>,
            {group_parent_departure_ready, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"group_parent_departure_snapshot">>,
            {group_parent_departure_snapshot, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, 250}},
        {<<"group_rejoin_context">>,
            {group_rejoin_context, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"group_replay_ranges">>,
            {group_replay_ranges, #{status => <<0, 159, 255>>, mode => active}, 250}},
        {<<"group_role_receipt">>,
            {group_role_receipt, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], 250}},
        {<<"hold_group_parent_authority">>,
            {hold_group_parent_authority, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, 250}},
        {<<"leave_group">>,
            {leave_group, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"remove_group_member">>,
            {remove_group_member, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"parent_group_moderation_roles_ready">>,
            {parent_group_moderation_roles_ready, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 250}},
        {<<"peer_leave_status">>,
            {peer_leave_status, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, 250}},
        {<<"personal_group_scope_ready">>,
            {personal_group_scope_ready, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"publish_enterprise_resource">>,
            {publish_enterprise_resource, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, 250}},
        {<<"publish_group_parent_authority">>,
            {publish_group_parent_authority, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, 250}},
        {<<"read_rtc_call">>,
            {read_rtc_call, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>}, 250}},
        {<<"record_personal_group_scope">>,
            {record_personal_group_scope, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"rejoin_group">>,
            {rejoin_group, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, <<"eight">>, 250}},
        {<<"reserve_enterprise_nonce">>,
            {reserve_enterprise_nonce, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"revision_fence">>,
            {revision_fence, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>}, 250}},
        {<<"revoke_group_parent_member">>,
            {revoke_group_parent_member, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, <<"six">>, {read, 7}, 250}},
        {<<"s2c_group_recipient_status">>,
            {s2c_group_recipient_status, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], <<"four">>, 5, 250}},
        {<<"s2c_replay_refs">>,
            {s2c_replay_refs, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], 250}},
        {<<"set_group_member">>,
            {set_group_member, #{status => <<0, 159, 255>>, mode => active}, {ok, <<"two-v">>},
                [1, 2, <<"tri">>], <<"four">>, 5, 250}},
        {<<"settle_external_enterprise_receipt">>,
            {settle_external_enterprise_receipt, #{status => <<0, 159, 255>>, mode => active},
                {ok, <<"two-v">>}, [1, 2, <<"tri">>], 250}},
        {<<"supports_channel_admission">>, {supports_channel_admission, 250}},
        {<<"supports_read_only_group_parent">>, {supports_read_only_group_parent, 250}},
        {<<"verify_cs_device_ack">>,
            {verify_cs_device_ack, #{status => <<0, 159, 255>>, mode => active}, 250}}
    ],
    ?assertEqual(66, length(Cases)),
    lists:foreach(
        fun({OpBin, Expected}) ->
            ?assertEqual({ok, Expected}, decode_op(OpBin, w11_wire_args_from_call(Expected), 5000))
        end,
        Cases
    ),
    lists:foreach(
        fun({OpBin, Expected}) ->
            Args = w11_wire_args_from_call(Expected),
            case maps:is_key(<<"arg1_b64">>, Args) of
                true ->
                    Bad = Args#{<<"arg1_b64">> := <<"!!!!not-base64!!!!">>},
                    ?assertEqual({error, <<"bad_request">>}, decode_op(OpBin, Bad, 5000)),
                    Missing = maps:remove(<<"arg1_b64">>, Args),
                    ?assertEqual({error, <<"bad_request">>}, decode_op(OpBin, Missing, 5000));
                false ->
                    ok
            end
        end,
        Cases
    ),
    ok.

w11_wire_args_from_call(T) ->
    Tup = tuple_to_list(T),
    Middles = lists:sublist(Tup, 2, length(Tup) - 2),
    Base = #{<<"timeout_ms">> => 250},
    lists:foldl(
        fun({I, Term}, Acc) ->
            Acc#{list_to_binary(io_lib:format("arg~b_b64", [I])) => etf_b64(Term)}
        end,
        Base,
        lists:zip(lists:seq(1, length(Middles)), Middles)
    ).


personal_group_activation_wire_test() ->
    Bind = <<"bind_group_moderation_roles">>,
    Supports = <<"supports_personal_group_activation">>,
    Role = <<"backend">>,
    Args = #{<<"tenant">> => <<"t">>, <<"group">> => 19, <<"epoch">> => 1,
             <<"roles">> => [[101,1,5],[102,1,3],[103,2,1]], <<"timeout_ms">> => 250},
    ?assertEqual({ok,{bind_group_moderation_roles,<<"t">>,19,1,
                     #{101=>{1,5},102=>{1,3},103=>{2,1}},250}},
                 decode_op(Bind, Args, 5000)),
    ?assertEqual({ok,{supports_personal_group_activation,250}},
                 decode_op(Supports, #{<<"timeout_ms">>=>250}, 5000)),
    Bad = [
        maps:remove(<<"tenant">>, Args), Args#{<<"tenant">> := <<>>},
        Args#{<<"group">> := 0}, Args#{<<"epoch">> := -1},
        Args#{<<"group">> := 16#8000000000000000},
        Args#{<<"roles">> := []}, Args#{<<"roles">> := #{}},
        Args#{<<"roles">> := [[101,1,5],[101,1,1]]},
        Args#{<<"roles">> := [[101,1,6]]}, Args#{<<"roles">> := [[101,2,5]]},
        Args#{<<"roles">> := [[0,1,1]]}, Args#{<<"roles">> := [[101,0,1]]},
        Args#{<<"roles">> := [[101,1,1,1]]},
        Args#{<<"roles">> := [[X,1,1] || X <- lists:seq(1,5001)]}
    ],
    [?assertEqual({error,<<"bad_request">>}, decode_op(Bind, B, 5000)) || B <- Bad],
    [?assert(op_allowed(Role, Op, #{})) || Op <- [Bind, Supports]],
    [?assertNot(op_allowed(<<"read_only">>, Op, #{})) || Op <- [Bind, Supports]],
    [?assertNot(op_allowed(<<"unconfigured">>, Op, #{})) || Op <- [Bind, Supports]],
    Prerequisites = [<<"activate_group_baseline">>,<<"record_personal_group_scope">>,Bind],
    [?assertNot(op_allowed(Role, Supports,
        #{role_deny_ops => #{Role => [Op]}})) || Op <- Prerequisites],
    ?assertNot(op_allowed(Role, Supports, #{role_ops => #{Role => [Supports]}})),
    ?assert(op_allowed(Role, Supports, #{role_ops => #{Role => [Supports|Prerequisites]}})),
    DenyLine = iolist_to_binary(json:encode(#{v=>1,req=><<"no">>,op=>Bind,args=>Args})),
    ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>,result_unknown:=false},
                 dispatch(DenyLine, #{}, <<"read_only">>)).

workspace_group_activation_wire_test() ->
    Bind = <<"bind_parent_group_moderation_roles">>,
    Supports = <<"supports_workspace_group_activation">>,
    Role = <<"backend">>,
    Args = #{<<"tenant">> => <<"t">>, <<"group">> => 19, <<"epoch">> => 1,
             <<"roles">> => [[101,1,5],[102,1,3],[103,2,1]], <<"timeout_ms">> => 250},
    ?assertEqual({ok,{bind_parent_group_moderation_roles,<<"t">>,19,1,
                     #{101=>{1,5},102=>{1,3},103=>{2,1}},250}},
                 decode_op(Bind, Args, 5000)),
    ?assertEqual({ok,{supports_workspace_group_activation,250}},
                 decode_op(Supports, #{<<"timeout_ms">>=>250}, 5000)),
    Roster = [[I,1,1] || I <- lists:seq(1,5000)],
    ?assertMatch({ok,{bind_parent_group_moderation_roles,_,_,_,_,_}},
                 decode_op(Bind, Args#{<<"roles">>:=Roster}, 5000)),
    Bad = [
        maps:remove(<<"tenant">>, Args), Args#{<<"tenant">> := <<>>},
        Args#{<<"tenant">> := binary:copy(<<"t">>,129)},
        Args#{<<"group">> := 0}, Args#{<<"epoch">> := -1},
        Args#{<<"group">> := 16#8000000000000000},
        Args#{<<"roles">> := []}, Args#{<<"roles">> := #{}},
        Args#{<<"roles">> := [[101,1,5],[101,1,1]]},
        Args#{<<"roles">> := [[101,1,6]]}, Args#{<<"roles">> := [[101,2,5]]},
        Args#{<<"roles">> := [[0,1,1]]}, Args#{<<"roles">> := [[101,0,1]]},
        Args#{<<"roles">> := [[101,1,1,1]]},
        Args#{<<"roles">> := [[5001,1,1]|Roster]},
        #{<<"arg1_b64">> => etf_b64(<<"t">>), <<"timeout_ms">> => 250}
    ],
    [?assertEqual({error,<<"bad_request">>}, decode_op(Bind, B, 5000)) || B <- Bad],
    [?assert(op_allowed(Role, Op, #{})) || Op <- [Bind, Supports]],
    [?assertNot(op_allowed(<<"read_only">>, Op, #{})) || Op <- [Bind, Supports]],
    [?assertNot(op_allowed(<<"unconfigured">>, Op, #{})) || Op <- [Bind, Supports]],
    Prerequisites = [<<"supports_read_only_group_parent">>, <<"activate_parent_group_baseline">>, <<"publish_group_parent_authority">>, <<"partition_cutover">>, <<"group_parent_departure_ready">>, <<"check_group_parent_authority">>, <<"parent_group_moderation_roles_ready">>, <<"bind_parent_group_moderation_roles">>],
    [?assertNot(op_allowed(Role, Supports,
        #{role_deny_ops => #{Role => [Op]}})) || Op <- Prerequisites],
    ?assertNot(op_allowed(Role, Supports, #{role_ops => #{Role => [Supports]}})),
    ?assert(op_allowed(Role, Supports, #{role_ops => #{Role => [Supports|Prerequisites]}})),
    DenyLine = iolist_to_binary(json:encode(#{v=>1,req=><<"no">>,op=>Bind,args=>Args})),
    ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>,result_unknown:=false},
                 dispatch(DenyLine, #{}, <<"read_only">>)).

organization_revision_append_wire_test() ->
    Op = <<"append_owned_c2c_with_revisions">>,
    E=#{<<"event_id">>=><<"e">>,<<"idempotency_key">>=><<"e">>,<<"partition_key">>=><<"c2c:51:56">>,
        <<"schema_version">>=>1,<<"event_type">>=><<"message.c2c.accepted">>,
        <<"producer_id">>=><<"51">>,<<"payload">>=><<"ref">>,<<"revision_preconditions_required">>=>true},
    R=[{<<"k1">>,1,<<"owner">>},{<<"k2">>,2,<<"member">>}],
    Args=#{<<"event">>=>E,<<"epoch">>=>1,<<"proof">>=>c2c_proof_wire(),<<"timeout_ms">>=>900,
           <<"expected_revisions_b64">>=>etf_b64(R)},
    ?assertMatch({ok,{append_owned_c2c_with_revisions,#{revision_preconditions_required:=true},1,_,R,900}},
        decode_op(Op,Args,5000)),
    ?assertEqual({error,<<"bad_request">>},decode_op(<<"append_owned_c2c">>,Args,5000)),
    ?assertEqual({error,<<"bad_request">>},decode_op(Op,Args#{<<"event">>:=maps:remove(<<"revision_preconditions_required">>,E)},5000)),
    [?assertEqual({error,<<"bad_request">>},decode_op(Op,Args#{<<"expected_revisions_b64">>:=etf_b64(X)},5000))
        || X <- [[],[hd(R),hd(R)],[{<<"k">>,0,<<"member">>}],lists:duplicate(17,hd(R))]],
    ?assert(op_allowed(<<"backend">>,Op,#{})),
    ?assertNot(op_allowed(<<"read_only">>,Op,#{})),
    ?assertNot(op_allowed(<<"backend">>,Op,#{role_deny_ops=>#{<<"backend">>=>[<<"append_owned_c2c">>]}})),
    ?assertMatch({ok,_,Op,_},parse_request(iolist_to_binary(json:encode(#{v=>1,req=><<"r">>,op=>Op,args=>Args})))).

enterprise_lease_time_transport_contract_test() ->
    Seed= <<159,0:248>>,Tag=#{<<"$et_b64">>=>base64:encode(Seed)},
    Wire=#{<<"tenant">>=><<"tn">>,<<"actor">>=>101,<<"device">>=><<"enterprise-http:v1">>,<<"session">>=>Tag},
    Args=#{<<"aud">>=><<"session">>,<<"identity">>=>Wire,<<"timeout_ms">>=>100},
    I=#{tenant=><<"tn">>,actor=>101,device=><<"enterprise-http:v1">>,session=>Seed},
    Op= <<"ensure_enterprise_lease_versions_at">>,
    ?assertEqual({ok,{ensure_enterprise_lease_versions_at,session,I,100}},decode_op(Op,Args,5000)),
    ?assertEqual({ok,{ensure_enterprise_lease_versions_at,c2c_send,I#{subject=>102},100}},decode_op(Op,Args#{<<"aud">>:=<<"c2c_send">>,<<"identity">>:=Wire#{<<"subject">>=>102}},5000)),
    ?assertEqual({ok,{ensure_lease_versions,session,I,100}},decode_op(<<"ensure_lease_versions">>,Args,5000)),
    lists:foreach(fun(Bad)->?assertEqual({error,<<"bad_request">>},decode_op(Op,Bad,5000)) end,[
        Args#{<<"issued_at_ms">>=>1000},Args#{<<"identity">>:=Wire#{<<"system_time">>=>1000}},
        Args#{<<"identity">>:=Wire#{<<"device">>:=<<"ordinary-phone">>}},
        Args#{<<"identity">>:=Wire#{<<"session">>:=Tag#{<<"extra">>=>1}}},
        Args#{<<"aud">>:=<<"c2c_send">>,<<"identity">>:=Wire#{<<"subject">>=>101}},
        Args#{<<"aud">>:=<<"unknown">>}]),
    ?assert(op_allowed(<<"backend">>,Op,#{})),
    ?assertNot(op_allowed(<<"read_only">>,Op,#{})),
    ?assertNot(op_allowed(<<"read_only">>,Op,#{role_ops=>#{<<"read_only">>=>[Op]}})),
    ?assertNot(op_allowed(<<"backend">>,Op,#{role_deny_ops=>#{<<"backend">>=>[<<"ensure_lease_versions">>]}})),
    ?assertNot(op_allowed(<<"backend">>,Op,#{role_deny_ops=>#{<<"backend">>=>[Op]}})),
    Line=iolist_to_binary(json:encode(#{<<"v">>=>1,<<"req">>=><<"new-lease">>,<<"op">>=>Op,<<"args">>=>Args})),
    ?assertEqual({ok,<<"new-lease">>,Op,Args},parse_request(Line)),
    ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>},dispatch(Line,#{},<<"read_only">>)).
