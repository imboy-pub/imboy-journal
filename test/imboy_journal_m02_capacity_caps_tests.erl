-module(imboy_journal_m02_capacity_caps_tests).
-include_lib("eunit/include/eunit.hrl").

%% M02 capacity leg: the three hard caps that reject new durable appends
%% (event count, dedup tombstone entries, partition count) must fail closed
%% without touching the accepted history, mirroring the payload-byte budget
%% coverage in imboy_journal_wal_machine_tests.
event_count_cap_rejects_new_appends_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        max_events => 1
    }),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>),
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, {error, {capacity_exceeded, event_count}}} =
        imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    %% The rejected append must not consume sequence numbers or budget.
    ?assertEqual(1, maps:get(<<"partition-1">>, maps:get(partition_seq, S2))),
    ?assertEqual(1, maps:get(pending_count, S2)).

dedup_tombstone_cap_fails_closed_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        max_dedup_entries => 1
    }),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>),
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, {error, dedup_capacity_exceeded}} =
        imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    %% A new tombstone is not inserted, and the retained tombstone still
    %% answers an exact retry with the original receipt.
    ?assertEqual(1, map_size(maps:get(idempotency, S2))),
    {S3, {ok, duplicate, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 3}, {append, E1}, S2),
    ?assertEqual(1, map_size(maps:get(idempotency, S3))).

partition_count_cap_fails_closed_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        max_partitions => 1
    }),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-2">>),
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, {error, partition_capacity_exceeded}} =
        imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    %% The second partition was never created.
    ?assertEqual([<<"partition-1">>], maps:keys(maps:get(partition_seq, S2))).

event(Id, Key, Partition) ->
    #{
        event_id => Id,
        idempotency_key => Key,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
