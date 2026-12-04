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

partition_sequence_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {_S2, {ok, committed, <<"e2">>, <<"c1">>, 2}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

capacity_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_events => 1}),
    {S1, _} = imboy_journal_machine:apply(#{}, {append, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S1, {error, capacity_exceeded}} =
        imboy_journal_machine:apply(#{}, {append, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

event(Id, Key, Partition) ->
    #{event_id => Id, idempotency_key => Key, partition_key => Partition,
      schema_version => 1, event_type => <<"message.created">>, payload => <<>>}.
