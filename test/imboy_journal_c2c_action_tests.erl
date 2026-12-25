-module(imboy_journal_c2c_action_tests).

-moduledoc """
C2C 动作通道事件派生的单测：身份只取自 proof、wire uid/did 必须一致、
确定性事件 id/分区/类型、payload 键集与排序去重。

Unit tests for the C2C action event derivation: identity comes only from the
proof, wire uid/did must agree, deterministic event id/partition/type, and the
payload key set with sorted/deduped targets.
""".
-include_lib("eunit/include/eunit.hrl").

session_proof() ->
    #{
        aud => session,
        tenant => <<"tn">>,
        actor => 51,
        device => <<"d1">>,
        session => <<"s1">>,
        issued_at_ms => 1000,
        expires_at_ms => 61000,
        versions => #{actor => 2, device => 3, session => 4}
    }.

read_ack_request() ->
    #{
        channel => read_ack,
        wire_uid => 51,
        wire_did => <<"d1">>,
        peer => 56,
        action => <<"read">>,
        msg_ids => [<<"m-1">>],
        read_at => 1000,
        judged_at => 2000,
        correlation => <<"corr-1">>,
        env => <<"pro">>
    }.

revoke_edit_request() ->
    #{
        channel => revoke_edit,
        wire_uid => 51,
        wire_did => <<"d1">>,
        peer => 56,
        action => <<"edit">>,
        target_msg_id => <<"m-1">>,
        request_msg_id => <<"r-1">>,
        target_created_at => 1000,
        birth_ms => 1100,
        judged_at => 2000,
        content => <<"hello">>
    }.

read_ack_single_target_test() ->
    {ok, Event} = imboy_journal_c2c_action:event(session_proof(), read_ack_request()),
    Payload = json:decode(maps:get(payload, Event)),
    ?assertEqual(<<"act:51:56:read:m-1">>, maps:get(event_id, Event)),
    ?assertEqual(<<"act:51:56:read:m-1">>, maps:get(idempotency_key, Event)),
    ?assertEqual(<<"act:51:56">>, maps:get(partition_key, Event)),
    ?assertEqual(<<"message.c2c.action.v1">>, maps:get(event_type, Event)),
    ?assertEqual(<<"c2c_action_service">>, maps:get(producer_id, Event)),
    ?assertEqual(1, maps:get(schema_version, Event)),
    ?assertEqual(
        #{
            <<"env">> => <<"pro">>,
            <<"uid">> => 51,
            <<"did">> => <<"d1">>,
            <<"peer">> => 56,
            <<"action">> => <<"read">>,
            <<"partition_key">> => <<"act:51:56">>,
            <<"msg_ids">> => [<<"m-1">>],
            <<"read_at">> => 1000,
            <<"judged_at">> => 2000,
            <<"correlation">> => <<"corr-1">>
        },
        Payload
    ).

read_ack_batch_sorted_deduped_test() ->
    Req = (read_ack_request())#{msg_ids => [<<"m-2">>, <<"m-1">>, <<"m-2">>]},
    {ok, Event} = imboy_journal_c2c_action:event(session_proof(), Req),
    Payload = json:decode(maps:get(payload, Event)),
    ?assertEqual(
        <<"act:51:56:read:batch:b2436a7834e0aeefcc03806af2f15d0cfc2b3344cb394ff8f459403c14fbc8e7">>,
        maps:get(event_id, Event)
    ),
    ?assertEqual([<<"m-1">>, <<"m-2">>], maps:get(<<"msg_ids">>, Payload)).

read_ack_identity_mismatch_refused_test() ->
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(session_proof(), (read_ack_request())#{wire_uid => 99})
    ),
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(
            session_proof(), (read_ack_request())#{wire_did => <<"other">>}
        )
    ).

read_ack_requires_valid_proof_test() ->
    Proof = session_proof(),
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(Proof#{aud => c2c_send}, read_ack_request())
    ),
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(
            Proof#{expires_at_ms => 1000 + 3000000}, read_ack_request()
        )
    ),
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(
            maps:remove(versions, Proof), read_ack_request()
        )
    ).

read_ack_bad_scalars_refused_test() ->
    Req = read_ack_request(),
    Cases = [
        Req#{peer => 51},
        Req#{peer => 0},
        Req#{action => <<"revoke">>},
        Req#{msg_ids => []},
        Req#{msg_ids => lists:duplicate(201, <<"m">>)},
        Req#{read_at => -1},
        Req#{judged_at => <<"2000">>},
        Req#{env => <<>>},
        Req#{correlation => invalid}
    ],
    lists:foreach(
        fun(Bad) ->
            ?assertEqual(
                {error, invalid_c2c_action_event},
                imboy_journal_c2c_action:event(session_proof(), Bad)
            )
        end,
        Cases
    ).

revoke_edit_edit_event_test() ->
    {ok, Event} = imboy_journal_c2c_action:event(session_proof(), revoke_edit_request()),
    Payload = json:decode(maps:get(payload, Event)),
    ?assertEqual(<<"act:51:56:edit:m-1">>, maps:get(event_id, Event)),
    ?assertEqual(<<"act:51:56">>, maps:get(partition_key, Event)),
    ?assertEqual(<<"c2c_action_revoke_edit_service">>, maps:get(producer_id, Event)),
    ?assertEqual(13, map_size(Payload)),
    ?assertEqual(<<"pro">>, maps:get(<<"env">>, Payload)),
    ?assertEqual(<<"journal">>, maps:get(<<"birth_source">>, Payload)),
    ?assertEqual(1, maps:get(<<"protocol_version">>, Payload)),
    ?assertEqual(<<"hello">>, maps:get(<<"content">>, Payload)),
    ?assertEqual(1100, maps:get(<<"birth_ms">>, Payload)).

revoke_edit_revoke_event_test() ->
    Req = (revoke_edit_request())#{action => <<"revoke">>, content => <<>>},
    {ok, Event} = imboy_journal_c2c_action:event(session_proof(), Req),
    Payload = json:decode(maps:get(payload, Event)),
    ?assertEqual(<<"act:51:56:revoke:m-1">>, maps:get(event_id, Event)),
    ?assertEqual(<<>>, maps:get(<<"content">>, Payload)).

revoke_edit_content_rules_test() ->
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(
            session_proof(), (revoke_edit_request())#{content => <<>>}
        )
    ),
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(
            session_proof(),
            (revoke_edit_request())#{action => <<"revoke">>, content => <<"x">>}
        )
    ).

revoke_edit_bad_scalars_refused_test() ->
    Req = revoke_edit_request(),
    Cases = [
        Req#{peer => 51},
        Req#{action => <<"read">>},
        Req#{target_msg_id => <<>>},
        Req#{request_msg_id => binary:copy(<<"r">>, 51)},
        Req#{target_created_at => 0},
        Req#{birth_ms => 0},
        Req#{judged_at => 0},
        Req#{wire_uid => 52},
        Req#{wire_did => <<"d2">>}
    ],
    lists:foreach(
        fun(Bad) ->
            ?assertEqual(
                {error, invalid_c2c_action_event},
                imboy_journal_c2c_action:event(session_proof(), Bad)
            )
        end,
        Cases
    ).

unknown_channel_refused_test() ->
    ?assertEqual(
        {error, invalid_c2c_action_event},
        imboy_journal_c2c_action:event(session_proof(), #{channel => other})
    ).
