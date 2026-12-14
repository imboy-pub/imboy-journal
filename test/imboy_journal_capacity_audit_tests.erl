-module(imboy_journal_capacity_audit_tests).
-include_lib("eunit/include/eunit.hrl").

%% Audit evidence for docs/engineering/CAPACITY-GOVERNANCE-AUDIT.md (2026-12-14).
%% These cases pin the CURRENT behaviour of machine v58 that ADR-0006 proposes to
%% change. They are a record of the problem, not a specification of the fix.
%% The lease-scope (1,000,000) and revision-fence (100,000) caps are compile-time
%% macros and are therefore reproduced in the audit report by a direct run.

-define(WAL_MACHINE, imboy_journal_wal_machine).
-define(META(Index, Time), (meta(Index, Time))).

checkpoint_reclaim_does_not_release_dedup_capacity_test() ->
    S0 = ?WAL_MACHINE:init(#{
        name => audit,
        required_consumers => [<<"pg_projector">>],
        max_dedup_entries => 2
    }),
    {S1, {ok, committed, _, _, 1}} = run(?META(1, 1000), {append, event(1)}, S0),
    {S2, {ok, committed, _, _, 2}} = run(?META(2, 1001), {append, event(2)}, S1),
    {S3, {error, dedup_capacity_exceeded}} = run(?META(3, 1002), {append, event(3)}, S2),
    %% Both bodies are reclaimed as soon as every required consumer has checkpointed.
    {S4, {ok, checkpointed, 2}} =
        run(?META(4, 1003), {checkpoint, <<"pg_projector">>, <<"partition-1">>, 2}, S3),
    ?assertEqual(0, maps:get(pending_count, S4)),
    ?assertEqual(0, map_size(maps:get(events, S4))),
    ?assertEqual(2, maps:get(<<"partition-1">>, maps:get(reclaimed_through, S4))),
    %% The dedup budget stays fully consumed, now and 48 hours later.
    ?assertEqual(2, map_size(maps:get(idempotency, S4))),
    ?assertEqual(2, map_size(maps:get(event_ids, S4))),
    Later = 1003 + 48 * 3600 * 1000,
    ?assertEqual([], ?WAL_MACHINE:tick(Later, S4)),
    {_, {error, dedup_capacity_exceeded}} = run(?META(5, Later), {append, event(3)}, S4),
    %% An exact retry is still answered from the tombstone, and control-plane
    %% commands that do not append are unaffected by the dedup cap.
    {_, {ok, duplicate, <<"event-1">>, <<"partition-1">>, 1}} =
        run(?META(6, Later), {append, event(1)}, S4),
    Identity = #{tenant => <<"t">>, actor => 1, device => <<"d">>, session => <<"s">>},
    {_, {ok, #{session := 1, device := 1, actor := 1}}} =
        run(?META(7, Later), {ensure_lease_versions, session, Identity}, S4).

reclaimed_partitions_never_free_partition_capacity_test() ->
    S0 = ?WAL_MACHINE:init(#{
        name => audit,
        required_consumers => [<<"pg_projector">>],
        max_partitions => 2
    }),
    P1 = <<"p-1">>,
    P2 = <<"p-2">>,
    {S1, {ok, committed, _, _, 1}} = run(?META(1, 1000), {append, event(1, P1)}, S0),
    {S2, {ok, checkpointed, 1}} = run(?META(2, 1000), {checkpoint, <<"pg_projector">>, P1, 1}, S1),
    {S3, {ok, committed, _, _, 1}} = run(?META(3, 1000), {append, event(2, P2)}, S2),
    {S4, {ok, checkpointed, 1}} = run(?META(4, 1000), {checkpoint, <<"pg_projector">>, P2, 1}, S3),
    ?assertEqual(0, maps:get(pending_count, S4)),
    ?assertEqual(0, map_size(maps:get(events, S4))),
    ?assertEqual(2, map_size(maps:get(partition_seq, S4))),
    {_, {error, partition_capacity_exceeded}} =
        run(?META(5, 1000), {append, event(3, <<"p-3">>)}, S4),
    %% Existing partitions keep working: retries are duplicates, new events commit.
    {_, {ok, duplicate, _, P1, 1}} = run(?META(6, 1000), {append, event(1, P1)}, S4),
    {_, {ok, committed, _, P1, 2}} = run(?META(7, 1000), {append, event(4, P1)}, S4).

overview_has_no_dedup_watermark_test() ->
    S0 = ?WAL_MACHINE:init(#{name => audit, max_dedup_entries => 1}),
    {S1, {ok, committed, _, _, 1}} = run(?META(1, 1000), {append, event(1)}, S0),
    Overview = ?WAL_MACHINE:overview(S1),
    ?assertEqual(
        [
            max_pending_payload_bytes,
            partitions,
            pending_count,
            pending_payload_bytes,
            required_consumers,
            retained_events
        ],
        lists:sort(maps:keys(Overview))
    ).

meta(Index, Time) ->
    #{index => Index, term => 1, system_time => Time, machine_version => ?WAL_MACHINE:version()}.

run(Meta, Command, State) ->
    case ?WAL_MACHINE:apply(Meta, Command, State) of
        {Next, Reply} -> {Next, Reply};
        {Next, Reply, _Effects} -> {Next, Reply}
    end.

event(N) -> event(N, <<"partition-1">>).

event(N, Partition) ->
    Id = iolist_to_binary(["event-", integer_to_binary(N)]),
    #{
        event_id => Id,
        idempotency_key => Id,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
