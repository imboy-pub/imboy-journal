-module(imboy_journal_wal_machine_tests).
-include_lib("eunit/include/eunit.hrl").

metadata_does_not_retain_payload_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    Event = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"secret-body">>),
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 7}, {append, Event}, S0),
    {ok, Metadata} = imboy_journal_wal_machine:query_event_metadata(<<"event-1">>, S1),
    ?assertNot(maps:is_key(payload, Metadata)),
    ?assertEqual(byte_size(<<"secret-body">>), maps:get(payload_bytes, Metadata)),
    ?assertEqual([7], imboy_journal_wal_machine:live_indexes(S1)).

duplicate_and_conflict_use_payload_hash_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    E1 = event(<<"event-1">>, <<"same-key">>, <<"partition-1">>, <<"body">>),
    E2 = E1#{payload => <<"changed">>},
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S1, {ok, duplicate, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 2}, {append, E1}, S1),
    {S1, {error, idempotency_conflict}} =
        imboy_journal_wal_machine:apply(#{index => 3}, {append, E2}, S1).

append_from_snapshot_without_capacity_limits_test() ->
    Snapshot = maps:without([max_dedup_entries, max_partitions],
        imboy_journal_wal_machine:init(#{name => test})),
    Event = event(<<"snapshot-event">>, <<"snapshot-key">>, <<"snapshot-partition">>, <<"body">>),
    {State, {ok, committed, <<"snapshot-event">>, <<"snapshot-partition">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, Event}, Snapshot),
    ?assertMatch({State, {ok, duplicate, <<"snapshot-event">>, <<"snapshot-partition">>, 1}},
        imboy_journal_wal_machine:apply(#{index => 2}, {append, Event}, State)).

canonical_retry_survives_upgrade_and_reclaim_test() ->
    Partition = <<"conversation">>,
    Consumer = <<"pg_projector">>,
    Legacy = event(<<"legacy">>, <<"legacy-key">>, Partition, <<"legacy body">>),
    Current = event(<<"current">>, <<"current-key">>, Partition, <<"current body">>),
    S0 = imboy_journal_wal_machine:init(#{name => test, required_consumers => [Consumer]}),
    {S1, {ok, committed, <<"legacy">>, Partition, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1, machine_version => 2}, {append, Legacy}, S0),
    V3 = #{index => 2, machine_version => 3},
    {S1, ok} = imboy_journal_wal_machine:apply(V3, {machine_version, 2, 3}, S1),
    {S1, {ok, duplicate, <<"legacy">>, Partition, 1}} =
        imboy_journal_wal_machine:apply(V3, {append, Legacy}, S1),
    {S1, {error, legacy_idempotency_unverified}} =
        imboy_journal_wal_machine:apply(V3, {append, Legacy#{payload => <<"different">>}}, S1),
    {S2, {ok, committed, <<"current">>, Partition, 2}} =
        imboy_journal_wal_machine:apply(V3#{index => 3}, {append, Current}, S1),
    {S3, {ok, checkpointed, 2}, _} =
        imboy_journal_wal_machine:apply(V3#{index => 4}, {checkpoint, Consumer, Partition, 2}, S2),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(S3)),
    {S3, {ok, duplicate, <<"current">>, Partition, 2}} =
        imboy_journal_wal_machine:apply(V3#{index => 5}, {append, Current}, S3),
    {S3, {error, idempotency_conflict}} =
        imboy_journal_wal_machine:apply(V3#{index => 6}, {append, Current#{payload => <<"different">>}}, S3).


retry_after_checkpoint_returns_original_sequence_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        required_consumers => [<<"pg_projector">>]
    }),
    Event = event(<<"event-retry">>, <<"idem-retry">>, <<"c2c:10:20">>, <<"payload">>),
    {S1, {ok, committed, <<"event-retry">>, <<"c2c:10:20">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 41}, {append, Event}, S0),
    {S2, {ok, checkpointed, 1}, [{release_cursor, 42, S2}]} =
        imboy_journal_wal_machine:apply(
            #{index => 42},
            {checkpoint, <<"pg_projector">>, <<"c2c:10:20">>, 1},
            S1
        ),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(S2)),
    ?assertEqual(0, maps:get(pending_count, S2)),
    ?assertEqual(
        {ok, duplicate, <<"event-retry">>, <<"c2c:10:20">>, 1},
        element(2, imboy_journal_wal_machine:apply(#{index => 43}, {append, Event}, S2))
    ).

read_page_emits_correlated_wal_log_effect_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    E = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 11}, {append, E}, S0),
    Ref = make_ref(),
    {S1, {ok, read_accepted}, [{log, [11], ReadFun}]} =
        imboy_journal_wal_machine:apply(
            #{index => 12},
            {read_partition_page, <<"partition-1">>, 1, 10, self(), Ref},
            S1
        ),
    ?assertEqual(
        [{send_msg, self(), {imboy_journal_wal_reply, Ref, {ok, [E#{partition_seq => 1}]}}}],
        ReadFun([{append, E}])
    ),
    BadRef = make_ref(),
    {S1, {ok, read_accepted}, [{log, [11], BadReadFun}]} =
        imboy_journal_wal_machine:apply(
            #{index => 13},
            {read_partition_page, <<"partition-1">>, 1, 10, self(), BadRef},
            S1
        ),
    ?assertEqual(
        [{send_msg, self(), {imboy_journal_wal_reply, BadRef, {error, wal_log_entry_identity_mismatch}}}],
        BadReadFun([{append, E#{event_id => <<"different-event">>}}])
    ),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(S0)).

checkpoint_requires_all_consumers_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        required_consumers => [<<"pg">>, <<"search">>]
    }),
    E = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 1}, {append, E}, S0),
    {S2, {ok, checkpointed, 1}, []} =
        imboy_journal_wal_machine:apply(
            #{index => 2},
            {checkpoint, <<"pg">>, <<"partition-1">>, 1},
            S1
        ),
    ?assertEqual([1], imboy_journal_wal_machine:live_indexes(S2)),
    {S3, {ok, checkpointed, 1}, [{release_cursor, 3, S3}]} =
        imboy_journal_wal_machine:apply(
            #{index => 3},
            {checkpoint, <<"search">>, <<"partition-1">>, 1},
            S2
        ),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(S3)),
    ?assertEqual(0, maps:get(pending_count, S3)),
    ?assertEqual(0, maps:get(pending_payload_bytes, S3)).

checkpoint_reclaims_only_the_checkpointed_partition_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        required_consumers => [<<"pg">>]
    }),
    EventA = event(<<"event-a">>, <<"key-a">>, <<"partition-a">>, <<"payload-a">>),
    EventB = event(<<"event-b">>, <<"key-b">>, <<"partition-b">>, <<"payload-bb">>),
    {S1, {ok, committed, <<"event-a">>, <<"partition-a">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 10}, {append, EventA}, S0),
    {S2, {ok, committed, <<"event-b">>, <<"partition-b">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 11}, {append, EventB}, S1),
    {S3, {ok, checkpointed, 1}, [{release_cursor, 12, S3}]} =
        imboy_journal_wal_machine:apply(
            #{index => 12},
            {checkpoint, <<"pg">>, <<"partition-a">>, 1},
            S2
        ),
    ?assertEqual([11], imboy_journal_wal_machine:live_indexes(S3)),
    ?assertEqual(1, maps:get(pending_count, S3)),
    ?assertEqual(byte_size(<<"payload-bb">>), maps:get(pending_payload_bytes, S3)),
    {ok, MetadataB} =
        imboy_journal_wal_machine:query_event_metadata(<<"event-b">>, S3),
    ?assertNot(maps:is_key(payload, MetadataB)),
    {S4, {ok, checkpointed, 1}, [{release_cursor, 13, S4}]} =
        imboy_journal_wal_machine:apply(
            #{index => 13},
            {checkpoint, <<"pg">>, <<"partition-b">>, 1},
            S3
        ),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(S4)),
    ?assertEqual(0, maps:get(pending_count, S4)),
    ?assertEqual({ok, duplicate, <<"event-a">>, <<"partition-a">>, 1},
        element(2, imboy_journal_wal_machine:apply(#{index => 14}, {append, EventA}, S4))).

checkpoint_rejects_regression_and_unknown_consumers_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        required_consumers => [<<"pg">>]
    }),
    E = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 1}, {append, E}, S0),
    {S2, {ok, checkpointed, 1}, _} =
        imboy_journal_wal_machine:apply(
            #{index => 2}, {checkpoint, <<"pg">>, <<"partition-1">>, 1}, S1
        ),
    {S2, {error, invalid_checkpoint}} =
        imboy_journal_wal_machine:apply(
            #{index => 3}, {checkpoint, <<"pg">>, <<"partition-1">>, 0}, S2
        ),
    {S2, {error, unknown_consumer}} =
        imboy_journal_wal_machine:apply(
            #{index => 4}, {checkpoint, <<"unknown">>, <<"partition-1">>, 1}, S2
        ).

reclaimed_sequence_is_not_reported_as_normal_empty_page_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        required_consumers => [<<"pg">>]
    }),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>, <<"body-2">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, _} = imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    {S3, {ok, checkpointed, 1}, [{release_cursor, 3, S3}]} =
        imboy_journal_wal_machine:apply(
            #{index => 3}, {checkpoint, <<"pg">>, <<"partition-1">>, 1}, S2
        ),
    [Retained] = imboy_journal_wal_machine:query_partition_metadata(<<"partition-1">>, 1, 10, S3),
    ?assertEqual(2, maps:get(partition_seq, Retained)),
    ?assertEqual(<<"event-2">>, maps:get(event_id, Retained)),
    {S3, {error, {sequence_reclaimed, 1}}} =
        imboy_journal_wal_machine:apply(
            #{index => 4},
            {read_partition_page, <<"partition-1">>, 1, 10, self(), make_ref()},
            S3
        ),
    {S3, {ok, read_accepted}, [{log, [2], _ReadFun}]} =
        imboy_journal_wal_machine:apply(
            #{index => 5},
            {read_partition_page, <<"partition-1">>, 2, 10, self(), make_ref()},
            S3
        ).

sequence_index_gap_fails_closed_instead_of_empty_page_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>, <<"body-2">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, _} = imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    Index0 = maps:get(partition_index, S2),
    Tree0 = maps:get(<<"partition-1">>, Index0),
    Tree1 = gb_trees:delete(1, Tree0),
    CorruptIndex = maps:put(<<"partition-1">>, Tree1, Index0),
    CorruptState = S2#{partition_index => CorruptIndex},
    {CorruptState, {error, {sequence_index_gap, 1, 2}}} =
        imboy_journal_wal_machine:apply(
            #{index => 3},
            {read_partition_page, <<"partition-1">>, 1, 10, self(), make_ref()},
            CorruptState
        ).

metadata_query_reports_sequence_index_gap_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"body-1">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>, <<"body-2">>),
    {S1, _} = imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S2, _} = imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1),
    Index0 = maps:get(partition_index, S2),
    Tree0 = maps:get(<<"partition-1">>, Index0),
    CorruptIndex = maps:put(<<"partition-1">>, gb_trees:delete(1, Tree0), Index0),
    CorruptState = S2#{partition_index => CorruptIndex},
    ?assertEqual(
        {error, {sequence_index_gap, 1, 2}},
        imboy_journal_wal_machine:query_partition_metadata(
            <<"partition-1">>, 1, 10, CorruptState
        )
    ).

pending_payload_byte_budget_is_enforced_test() ->
    S0 = imboy_journal_wal_machine:init(#{
        name => test,
        max_pending_payload_bytes => 4
    }),
    E1 = event(<<"event-1">>, <<"key-1">>, <<"partition-1">>, <<"1234">>),
    E2 = event(<<"event-2">>, <<"key-2">>, <<"partition-1">>, <<"x">>),
    {S1, {ok, committed, <<"event-1">>, <<"partition-1">>, 1}} =
        imboy_journal_wal_machine:apply(#{index => 1}, {append, E1}, S0),
    {S1, {error, {capacity_exceeded, payload_bytes}}} =
        imboy_journal_wal_machine:apply(#{index => 2}, {append, E2}, S1).

c2c_replay_retention_requires_time_and_all_checkpoints_test() ->
    Partition = <<"c2c:10:20">>,
    Event = (event(<<"c2c-retained">>, <<"c2c-retained-key">>, Partition, <<"body">>))#{
        event_type => <<"message.c2c.accepted">>
    },
    Apply = fun(Version, Index, Time, Command, State) ->
        imboy_journal_wal_machine:apply(
            #{machine_version => Version, index => Index, system_time => Time}, Command, State
        )
    end,
    S0 = imboy_journal_wal_machine:init(#{
        name => test, required_consumers => [<<"pg">>, <<"search">>], max_events => 1
    }),
    Start = 1000,
    End = Start + 3600000,
    Pg = {checkpoint, <<"pg">>, Partition, 1},
    Search = {checkpoint, <<"search">>, Partition, 1},
    Sweep = {reclaim_expired_c2c, Partition},
    {Old, {ok, committed, _, _, 1}} = Apply(28, 1, Start, {append, Event}, S0),
    {OldPg, {ok, checkpointed, 1}, []} = Apply(28, 2, Start + 1, Pg, Old),
    {OldDone, {ok, checkpointed, 1}, _} = Apply(28, 3, Start + 2, Search, OldPg),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(OldDone)),
    {OldDone, ok} = Apply(29, 4, Start + 3, {machine_version, 28, 29}, OldDone),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(OldDone)),

    {New, {ok, committed, _, _, 1}} = Apply(29, 1, Start, {append, Event}, S0),
    {NewPg, {ok, checkpointed, 1}, []} = Apply(29, 2, Start + 1, Pg, New),
    {NewPg, ok} = Apply(29, 3, End, Sweep, NewPg),
    ?assertEqual([], imboy_journal_wal_machine:tick(End, NewPg)),
    {Held, {ok, checkpointed, 1}, []} = Apply(29, 4, Start + 2, Search, NewPg),
    ?assertEqual([1], imboy_journal_wal_machine:live_indexes(Held)),
    {ok, #{c2c_replay_until_ms := End}} =
        imboy_journal_wal_machine:query_event_metadata(<<"c2c-retained">>, Held),
    Extra = Event#{event_id => <<"c2c-other">>, idempotency_key => <<"c2c-other-key">>},
    {Held, {error, {capacity_exceeded, event_count}}} = Apply(29, 5, End - 1, {append, Extra}, Held),
    {Held, ok} = Apply(29, 6, End - 1, Sweep, Held),
    ?assertEqual([], imboy_journal_wal_machine:tick(End - 1, Held)),
    ?assertEqual([{append, Sweep, noreply}], imboy_journal_wal_machine:tick(End, Held)),
    {Reclaimed, ok, [{release_cursor, 7, Reclaimed}]} = Apply(29, 7, End, Sweep, Held),
    ?assertEqual([], imboy_journal_wal_machine:live_indexes(Reclaimed)),
    {Reclaimed, {ok, duplicate, _, _, 1}} = Apply(29, 8, End + 1, {append, Event}, Reclaimed),
    {_, {ok, committed, _, _, 2}} = Apply(29, 9, End + 1, {append, Extra}, Reclaimed).

event(Id, Key, Partition, Payload) ->
    #{
        event_id => Id,
        idempotency_key => Key,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => Payload
    }.

conditional_append_orders_competing_writers_and_replays_test() ->
    P = <<"transition-fixture">>,
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    Offer = event(<<"offer">>, <<"offer-key">>, P, <<"initial">>),
    Answer = event(<<"answer">>, <<"answer-key">>, P, <<"accept">>),
    Cancel = event(<<"cancel">>, <<"cancel-key">>, P, <<"cancel">>),
    Meta = #{machine_version => 10, index => 1},
    OfferCmd = {append_if_sequence, 0, Offer},
    {S1, {ok, committed, <<"offer">>, P, 1}} =
        imboy_journal_wal_machine:apply(Meta, OfferCmd, S0),
    AnswerCmd = {append_if_sequence, 1, Answer},
    {S2, {ok, committed, <<"answer">>, P, 2}} =
        imboy_journal_wal_machine:apply(Meta#{index := 2}, AnswerCmd, S1),
    {S2, {error, partition_sequence_mismatch}} =
        imboy_journal_wal_machine:apply(Meta#{index := 3}, {append_if_sequence, 1, Cancel}, S2),
    {S2, {ok, duplicate, <<"answer">>, P, 2}} =
        imboy_journal_wal_machine:apply(Meta#{index := 4}, {append_if_sequence, 2, Answer}, S2),
    Ref = make_ref(),
    {S2, {ok, read_accepted}, [{log, [1, 2], ReadFun}]} =
        imboy_journal_wal_machine:apply(Meta#{index := 5}, {read_partition_page, P, 1, 2, self(), Ref}, S2),
    ?assertEqual(
        [{send_msg, self(), {imboy_journal_wal_reply, Ref,
            {ok, [Offer#{partition_seq => 1}, Answer#{partition_seq => 2}]}}}],
        ReadFun([OfferCmd, AnswerCmd])
    ).
