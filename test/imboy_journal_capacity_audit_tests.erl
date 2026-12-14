-module(imboy_journal_capacity_audit_tests).
-include_lib("eunit/include/eunit.hrl").

%% Audit evidence for docs/engineering/CAPACITY-GOVERNANCE-AUDIT.md (2026-12-14).
%% The first two cases pin the behaviour that ADR-0006 changes, as it still is on
%% machine v59 whenever the retention policy is disabled (the default). They are a
%% record of the problem, not a specification of the fix; the fix is specified by
%% imboy_journal_retention_tests. The overview case was rewritten for v59: the
%% capacity watermark that the audit found missing is now reported.
%% The lease-scope (1,000,000) and revision-fence (100,000) caps are compile-time
%% macros and are therefore reproduced in the audit report by a direct run.

-define(WAL_MACHINE, imboy_journal_wal_machine).
-define(META(Index, Time), (meta(Index, Time))).

checkpoint_reclaim_does_not_release_dedup_capacity_test() ->
    %% Retention policy disabled: this is the v58 behaviour the audit recorded.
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

overview_reports_dedup_capacity_test() ->
    S0 = ?WAL_MACHINE:init(#{name => audit, max_dedup_entries => 10}),
    {S1, {ok, committed, _, _, 1}} = run(?META(1, 1000), {append, event(1)}, S0),
    Overview = ?WAL_MACHINE:overview(S1),
    %% Every field v58 reported is still there, with the same value.
    ?assertEqual(0, maps:get(pending_payload_bytes, Overview) - maps:get(pending_payload_bytes, S1)),
    ?assertEqual(1, maps:get(pending_count, Overview)),
    ?assertEqual(1, maps:get(retained_events, Overview)),
    ?assertEqual(1, maps:get(partitions, Overview)),
    ?assertEqual([], maps:get(required_consumers, Overview)),
    ?assertEqual(maps:get(max_pending_payload_bytes, S1), maps:get(max_pending_payload_bytes, Overview)),
    %% v59 adds the watermark the audit found missing.
    ?assertEqual(false, maps:get(retention_enabled, Overview)),
    ?assertEqual(1, maps:get(idempotency_entries, Overview)),
    ?assertEqual(10, maps:get(max_dedup_entries, Overview)),
    ?assertEqual(ok, maps:get(idempotency_watermark, Overview)),
    ?assertEqual(0, maps:get(idempotency_index_entries, Overview)),
    ?assertEqual(0, maps:get(reclaimable_idempotency, Overview)),
    ?assertEqual(0, maps:get(retention_backfill_buckets_left, Overview)),
    ?assertEqual(#{}, maps:get(capacity_counters, Overview)),
    ?assertEqual(0, maps:get(delete_source_witnesses, Overview)),
    ?assertEqual(0, maps:get(lease_fence_scopes, Overview)),
    ?assertEqual(1000000, maps:get(lease_fence_capacity, Overview)),
    ?assertEqual(0, maps:get(revision_fence_keys, Overview)),
    ?assertEqual(100000, maps:get(revision_fence_capacity, Overview)),
    ?assertEqual(ok, maps:get(lease_fence_watermark, Overview)),
    ?assertEqual(ok, maps:get(revision_fence_watermark, Overview)),
    Full = ?WAL_MACHINE:overview(S1#{
        idempotency => maps:merge(maps:get(idempotency, S1),
                                  maps:from_list([{integer_to_binary(N), unused} || N <- lists:seq(1, 9)]))
    }),
    ?assertEqual(full, maps:get(idempotency_watermark, Full)),
    ?assertEqual(1.0, maps:get(idempotency_utilisation, Full)).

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
