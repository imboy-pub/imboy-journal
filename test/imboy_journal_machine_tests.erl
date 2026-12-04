-module(imboy_journal_machine_tests).
-include_lib("eunit/include/eunit.hrl").

append_and_deduplicate_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_events => 10}),
    E = event(<<"e1">>, <<"k1">>, <<"c1">>),
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        imboy_journal_machine:apply(#{}, {append, E}, S0),
    {S2, {ok, duplicate, <<"e1">>}} =
        imboy_journal_machine:apply(#{}, {append, E}, S1),
    ?assertEqual(1, maps:get(event_count, imboy_journal_machine:overview(S2))).

idempotency_key_payload_conflict_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E1 = event(<<"e1">>, <<"same-key">>, <<"c1">>),
    E2 = E1#{payload => <<"different-payload">>},
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        imboy_journal_machine:apply(#{}, {append, E1}, S0),
    {S1, {error, idempotency_conflict}} =
        imboy_journal_machine:apply(#{}, {append, E2}, S1).

event_id_conflict_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E1 = event(<<"same-id">>, <<"key-1">>, <<"c1">>),
    E2 = event(<<"same-id">>, <<"key-2">>, <<"c1">>),
    {S1, {ok, committed, <<"same-id">>, <<"c1">>, 1}} =
        imboy_journal_machine:apply(#{}, {append, E1}, S0),
    {S1, {error, event_id_conflict}} =
        imboy_journal_machine:apply(#{}, {append, E2}, S1).

partition_sequence_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {_S2, {ok, committed, <<"e2">>, <<"c1">>, 2}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

partition_read_is_ordered_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c2">>)}, S1),
    {S3, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e3">>, <<"k3">>, <<"c1">>)}, S2),
    Read = imboy_journal_machine:query_partition(<<"c1">>, 1, S3),
    ?assertEqual([<<"e1">>, <<"e3">>], [maps:get(event_id, E) || E <- Read]).

partition_page_is_bounded_and_ordered_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1),
    {S3, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e3">>, <<"k3">>, <<"c1">>)}, S2),
    FirstPage = imboy_journal_machine:query_partition_page(<<"c1">>, 1, 2, S3),
    SecondPage = imboy_journal_machine:query_partition_page(<<"c1">>, 3, 2, S3),
    ?assertEqual([<<"e1">>, <<"e2">>], [maps:get(event_id, E) || E <- FirstPage]),
    ?assertEqual([<<"e3">>], [maps:get(event_id, E) || E <- SecondPage]).

partition_page_size_is_capped_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_read_page_size => 2}),
    ?assertEqual(
        {error, page_size_exceeded},
        imboy_journal_machine:query_partition_page(<<"c1">>, 1, 3, S0)
    ).

client_cannot_set_server_partition_sequence_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E = (event(<<"e1">>, <<"k1">>, <<"c1">>))#{partition_seq => 999},
    {S0, {error, reserved_field}} =
        imboy_journal_machine:apply(#{}, {append, E}, S0).

capacity_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_events => 1}),
    {S1, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S1, {error, capacity_exceeded}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

payload_size_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_payload_bytes => 3}),
    {S0, {error, payload_too_large}} =
        imboy_journal_machine:apply(
            #{},
            {append, (event(<<"e1">>, <<"k1">>, <<"c1">>))#{payload => <<"four">>}},
            S0
        ).

event(Id, Key, Partition) ->
    #{
        event_id => Id,
        idempotency_key => Key,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<>>
    }.
