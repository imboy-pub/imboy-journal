-module(imboy_journal_transport_tests).
-moduledoc """
窄传输 MVP 的契约单测：请求解析（版本/白名单 fail-closed）、操作参数
重建（原子 aud/整数边界/未知键丢弃）、身份指纹映射、速率限制窗口。
不启动真实 TLS 监听（那是集成实验的事）。

Contract unit tests for the narrow transport MVP: request parsing
(version/whitelist fail-closed), operation argument rebuilds (atom aud,
integer bounds, unknown keys dropped), identity fingerprint mapping and
the rate-limit window. No real TLS listener is started here.
""".
-include_lib("eunit/include/eunit.hrl").

-import(imboy_journal_transport, [parse_request/1, decode_op/3, role_for_cert/2, check_rate/3]).

%% ===================================================================
%% parse_request
%% ===================================================================

parse_request_v1_whitelisted_ok_test_() ->
    Line = <<"{\"v\":1,\"req\":\"r-1\",\"op\":\"health\",\"args\":{}}">>,
    ?_assertEqual({ok, <<"r-1">>, <<"health">>, #{}}, parse_request(Line)).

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
%% decode_op
%% ===================================================================

decode_health_ok_test_() ->
    ?_assertEqual({ok, {health}}, decode_op(<<"health">>, #{}, 5000)).

decode_check_c2c_lease_rebuilds_atom_aud_test_() ->
    Args = #{<<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 51,
                              <<"subject">> => 56, <<"device">> => <<"d1">>,
                              <<"lease_epoch">> => 7, <<"junk_key">> => <<"x">>},
             <<"timeout_ms">> => 900},
    {ok, {check_c2c_lease, Proof, Timeout}} = decode_op(<<"check_c2c_lease">>, Args, 5000),
    [?_assertEqual(c2c_send, maps:get(aud, Proof)),
     ?_assertEqual(51, maps:get(actor, Proof)),
     ?_assertEqual(56, maps:get(subject, Proof)),
     ?_assertEqual(<<"d1">>, maps:get(device, Proof)),
     ?_assertEqual(7, maps:get(lease_epoch, Proof)),
     ?_assertNot(maps:is_key(junk_key, Proof)),
     ?_assertEqual(900, Timeout)].

decode_check_c2c_lease_deadline_clamped_test_() ->
    Args = #{<<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 1,
                              <<"subject">> => 2},
             <<"timeout_ms">> => 99999},
    {ok, {check_c2c_lease, _, Timeout}} = decode_op(<<"check_c2c_lease">>, Args, 5000),
    ?_assertEqual(5000, Timeout).

decode_check_c2c_lease_unknown_aud_refused_test_() ->
    Args = #{<<"proof">> => #{<<"aud">> => <<"group_send">>, <<"actor">> => 1,
                              <<"subject">> => 2}},
    ?_assertEqual({error, <<"bad_request">>},
                  decode_op(<<"check_c2c_lease">>, Args, 5000)).

decode_append_owned_c2c_event_allowlist_test_() ->
    Args = #{
        <<"event">> => #{<<"event_id">> => <<"e-1">>, <<"idempotency_key">> => <<"k-1">>,
                         <<"partition_key">> => <<"p-1">>, <<"schema_version">> => 1,
                         <<"event_type">> => <<"message.c2c.accepted">>,
                         <<"producer_id">> => <<"51">>, <<"payload">> => <<"{\"a\":1}">>,
                         <<"extra">> => <<"drop-me">>},
        <<"epoch">> => 3,
        <<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 51, <<"subject">> => 56}
    },
    {ok, {append_owned_c2c, Event, Epoch, Proof, _Timeout}} =
        decode_op(<<"append_owned_c2c">>, Args, 5000),
    [?_assertEqual(3, Epoch),
     ?_assertEqual(<<"e-1">>, maps:get(event_id, Event)),
     ?_assertEqual(<<"k-1">>, maps:get(idempotency_key, Event)),
     ?_assertEqual(<<"p-1">>, maps:get(partition_key, Event)),
     ?_assertEqual(1, maps:get(schema_version, Event)),
     ?_assertEqual(<<"message.c2c.accepted">>, maps:get(event_type, Event)),
     ?_assertEqual(<<"51">>, maps:get(producer_id, Event)),
     ?_assertEqual(<<"{\"a\":1}">>, maps:get(payload, Event)),
     ?_assertNot(maps:is_key(extra, Event)),
     ?_assertEqual(c2c_send, maps:get(aud, Proof))].

decode_append_owned_c2c_zero_epoch_refused_test_() ->
    Args = #{<<"event">> => #{<<"event_id">> => <<"e">>, <<"idempotency_key">> => <<"k">>,
                              <<"partition_key">> => <<"p">>, <<"schema_version">> => 1,
                              <<"payload">> => <<"x">>},
             <<"epoch">> => 0,
             <<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 1,
                              <<"subject">> => 2}},
    ?_assertEqual({error, <<"bad_request">>},
                  decode_op(<<"append_owned_c2c">>, Args, 5000)).

decode_c2c_replay_refs_page_clamped_test_() ->
    Args = #{<<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 1,
                              <<"subject">> => 2},
             <<"after">> => 5, <<"limit">> => 99999, <<"timeout_ms">> => 400},
    {ok, {c2c_replay_refs, _Proof, After, Limit, Timeout}} =
        decode_op(<<"c2c_replay_refs">>, Args, 5000),
    [?_assertEqual(5, After), ?_assert(Limit =< 200), ?_assertEqual(400, Timeout)].

decode_confirmed_c2c_devices_ok_test_() ->
    Args = #{<<"target">> => <<"t-1">>, <<"tenant">> => <<"tn">>, <<"to">> => <<"56">>,
             <<"devices">> => [<<"d1">>, <<"d2">>], <<"timeout_ms">> => 100},
    {ok, {confirmed_c2c_devices, <<"t-1">>, <<"tn">>, <<"56">>, [<<"d1">>, <<"d2">>], 100}} =
        decode_op(<<"confirmed_c2c_devices">>, Args, 5000),
    ?_assert(true).

decode_confirmed_c2c_devices_empty_devices_refused_test_() ->
    Args = #{<<"target">> => <<"t-1">>, <<"tenant">> => <<"tn">>, <<"to">> => <<"56">>,
             <<"devices">> => []},
    ?_assertEqual({error, <<"bad_request">>},
                  decode_op(<<"confirmed_c2c_devices">>, Args, 5000)).

decode_append_c2c_message_ack_target_bound_test_() ->
    Long = binary:copy(<<"x">>, 41),
    Ok = #{<<"target_id">> => <<"m-1">>,
           <<"proof">> => #{<<"aud">> => <<"c2c_send">>, <<"actor">> => 1, <<"subject">> => 2}},
    TooLong = Ok#{<<"target_id">> => Long},
    [?_assertMatch({ok, {append_c2c_message_ack, <<"m-1">>, _, _}},
                   decode_op(<<"append_c2c_message_ack">>, Ok, 5000)),
     ?_assertEqual({error, <<"bad_request">>},
                   decode_op(<<"append_c2c_message_ack">>, TooLong, 5000))].

%% ===================================================================
%% role_for_cert
%% ===================================================================

role_for_cert_known_fingerprint_ok_test_() ->
    FP = unicode:characters_to_binary(lists:duplicate(64, $a)),
    ?_assertEqual({ok, <<"backend">>},
                  role_for_cert(FP, #{roles => #{FP => <<"backend">>}})).

role_for_cert_unknown_refused_test_() ->
    ?_assertEqual({error, <<"role_refused">>},
                  role_for_cert(binary:copy(<<"f">>, 64), #{roles => #{}})).

role_for_cert_bad_length_refused_test_() ->
    ?_assertEqual({error, <<"role_refused">>},
                  role_for_cert(<<"short">>, #{roles => #{<<"short">> => <<"backend">>}})).

%% ===================================================================
%% check_rate
%% ===================================================================

check_rate_allows_under_limit_test_() ->
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {allow, _B2} = check_rate(<<"backend">>, B1, #{}),
    ?_assert(true).

check_rate_denies_over_limit_test_() ->
    application:set_env(imboy_journal, transport_rate_limit,
                        #{window_ms => 60000, max_requests => 2}),
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {allow, B2} = check_rate(<<"backend">>, B1, #{}),
    {{deny, RetryAfter}, _} = check_rate(<<"backend">>, B2, #{}),
    application:unset_env(imboy_journal, transport_rate_limit),
    [?_assert(is_integer(RetryAfter)), ?_assert(RetryAfter > 0)].

check_rate_other_role_unaffected_test_() ->
    application:set_env(imboy_journal, transport_rate_limit,
                        #{window_ms => 60000, max_requests => 1}),
    {allow, B1} = check_rate(<<"backend">>, #{}, #{}),
    {{deny, _}, _} = check_rate(<<"backend">>, B1, #{}),
    {allow, _} = check_rate(<<"auditor">>, B1, #{}),
    application:unset_env(imboy_journal, transport_rate_limit),
    ?_assert(true).
