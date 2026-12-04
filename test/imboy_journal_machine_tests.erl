-module(imboy_journal_machine_tests).
-include_lib("eunit/include/eunit.hrl").

append_and_deduplicate_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_events => 10}),
    E = event(<<"e1">>, <<"k1">>, <<"c1">>),
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        apply_command({append_v2, E}, S0),
    {S2, {ok, duplicate, <<"e1">>}} =
        apply_command({append_v2, E}, S1),
    ?assertEqual(1, maps:get(event_count, imboy_journal_machine:overview(S2))).

idempotency_key_payload_conflict_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E1 = event(<<"e1">>, <<"same-key">>, <<"c1">>),
    E2 = E1#{payload => <<"different-payload">>},
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        apply_command({append_v2, E1}, S0),
    {S1, {error, idempotency_conflict}} =
        apply_command({append_v2, E2}, S1).

event_id_conflict_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E1 = event(<<"same-id">>, <<"key-1">>, <<"c1">>),
    E2 = event(<<"same-id">>, <<"key-2">>, <<"c1">>),
    {S1, {ok, committed, <<"same-id">>, <<"c1">>, 1}} =
        apply_command({append_v2, E1}, S0),
    {S1, {error, event_id_conflict}} =
        apply_command({append_v2, E2}, S1).

partition_sequence_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, {ok, committed, <<"e1">>, <<"c1">>, 1}} =
        apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {_S2, {ok, committed, <<"e2">>, <<"c1">>, 2}} =
        apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

partition_read_is_ordered_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c2">>)}, S1),
    {S3, _} = apply_command({append_v2, event(<<"e3">>, <<"k3">>, <<"c1">>)}, S2),
    Read = imboy_journal_machine:query_partition(<<"c1">>, 1, S3),
    ?assertEqual([<<"e1">>, <<"e3">>], [maps:get(event_id, E) || E <- Read]).

partition_page_is_bounded_and_ordered_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1),
    {S3, _} = apply_command({append_v2, event(<<"e3">>, <<"k3">>, <<"c1">>)}, S2),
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
        apply_command({append_v2, E}, S0).

capacity_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_events => 1}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S1, {error, capacity_exceeded}} =
        apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1).

payload_size_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_payload_bytes => 3}),
    {S0, {error, payload_too_large}} =
        apply_command(
            {append_v2, (event(<<"e1">>, <<"k1">>, <<"c1">>))#{payload => <<"four">>}},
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

metadata_does_not_retain_payload_test() ->
    Payload = binary:copy(<<"opaque-encrypted-payload-sentinel">>, 4096),
    E = (event(<<"large">>, <<"large-key">>, <<"c1">>))#{payload => Payload},
    {S1, _} = apply_command({append_v2, E}, imboy_journal_machine:init(#{name => test})),
    Serialized = term_to_binary(S1),
    ?assertEqual(nomatch, binary:match(Serialized, Payload)),
    ?assert(byte_size(Serialized) < 4096),
    ?assertEqual(byte_size(Payload), maps:get(payload_bytes, imboy_journal_machine:overview(S1))),
    ?assertEqual([1], imboy_journal_machine:live_indexes(S1)).

aggregate_payload_capacity_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_total_payload_bytes => 6}),
    E = (event(<<"one">>, <<"key-one">>, <<"p">>))#{payload => <<"four">>},
    {S1, _} = apply_command({append_v2, E}, S0),
    {S1, {error, capacity_exceeded}} = apply_command(
        {append_v2, E#{event_id => <<"two">>, idempotency_key => <<"key-two">>}}, S1),
    {S1, {ok, duplicate, <<"one">>}} = apply_command({append_v2, E}, S1).

required_consumers_barrier_and_released_dedup_test() ->
    S0 = imboy_journal_machine:init(#{name => test, required_consumers => [<<"pg">>, <<"offline">>]}),
    E1 = event(<<"e1">>, <<"k1">>, <<"c1">>),
    E2 = event(<<"e2">>, <<"k2">>, <<"c1">>),
    {S1, _} = apply_command({append_v2, E1}, S0),
    {S2, _} = apply_command({append_v2, E2}, S1),
    {S3, {ok, 2}} = apply_command({ack_consumer, <<"pg">>, 2}, S2),
    {S3, {error, consumer_lagging}} = apply_command({compact, 1}, S3),
    {S4, {ok, 1}} = apply_command({ack_consumer, <<"offline">>, 1}, S3),
    {S5, {ok, 1}, [{release_cursor, _, S5, _}]} = apply_command({compact, 1}, S4),
    ?assertEqual([2], imboy_journal_machine:live_indexes(S5)),
    ?assertEqual({error, event_released}, imboy_journal_machine:query_event(<<"e1">>, S5)),
    ?assertEqual({error, {cursor_expired, 2}}, imboy_journal_machine:query_partition_page(<<"c1">>, 1, 10, S5)),
    {S5, {ok, duplicate, <<"e1">>}} = apply_command({append_v2, E1}, S5),
    {S5, {error, idempotency_conflict}} = apply_command({append_v2, E1#{payload => <<"changed">>}}, S5),
    {S5, {error, event_id_conflict}} = apply_command({append_v2, E1#{idempotency_key => <<"new">>}}, S5).

checkpoint_is_monotonic_and_cannot_skip_future_test() ->
    S0 = imboy_journal_machine:init(#{name => test, required_consumers => [<<"pg">>]}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, {ok, 1}} = apply_command({ack_consumer, <<"pg">>, 1}, S1),
    {S2, {ok, 1}} = apply_command({ack_consumer, <<"pg">>, 0}, S2),
    {S2, {error, checkpoint_ahead}} = apply_command({ack_consumer, <<"pg">>, 2}, S2),
    {S2, {error, unknown_consumer}} = apply_command({ack_consumer, <<"new">>, 1}, S2),
    ?assertEqual({ok, 1}, imboy_journal_machine:query_consumer(<<"pg">>, S2)).

registration_cannot_bypass_retention_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S1, {error, no_required_consumers}} = apply_command({compact, 1}, S1),
    {S2, {ok, 0}} = apply_command({register_consumer, <<"pg">>}, S1),
    {S3, {ok, 1}} = apply_command({ack_consumer, <<"pg">>, 1}, S2),
    {S4, {ok, 1}, _} = apply_command({compact, 1}, S3),
    {S4, {error, history_already_released}} = apply_command({register_consumer, <<"late">>}, S4),
    {S4, {ok, 1}} = apply_command({register_consumer, <<"pg">>}, S4).

compaction_is_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test, required_consumers => [<<"pg">>], max_compact_batch => 1}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1),
    {S3, {ok, 2}} = apply_command({ack_consumer, <<"pg">>, 2}, S2),
    {S4, {ok, 1}, _} = apply_command({compact, 2}, S3),
    ?assertEqual(1, maps:get(count, S4)),
    {S5, {ok, 2}, _} = apply_command({compact, 2}, S4),
    ?assertEqual(0, maps:get(count, S5)),
    ?assertEqual([], imboy_journal_machine:live_indexes(S5)).

dedup_capacity_cannot_be_bypassed_by_compaction_test() ->
    S0 = imboy_journal_machine:init(#{name => test, required_consumers => [<<"pg">>], max_dedup_entries => 1}),
    E1 = event(<<"e1">>, <<"k1">>, <<"c1">>),
    {S1, _} = apply_command({append_v2, E1}, S0),
    {S2, _} = apply_command({ack_consumer, <<"pg">>, 1}, S1),
    {S3, {ok, 1}, _} = apply_command({compact, 1}, S2),
    {S3, {error, dedup_capacity_exceeded}} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S3),
    {S3, {ok, duplicate, <<"e1">>}} = apply_command({append_v2, E1}, S3).


partition_page_fails_closed_on_sequence_index_gap_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1),
    {S3, _} = apply_command({append_v2, event(<<"e3">>, <<"k3">>, <<"c1">>)}, S2),
    Index0 = maps:get(partition_index, S3),
    Entries0 = maps:get(<<"c1">>, Index0),
    Corrupt = S3#{partition_index => maps:put(<<"c1">>, maps:remove(2, Entries0), Index0)},
    ?assertEqual({error, {sequence_index_gap, 2, 3}},
                 imboy_journal_machine:query_partition_page(<<"c1">>, 1, 3, Corrupt)).

global_page_fails_closed_on_sequence_index_gap_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c2">>)}, S1),
    Index0 = maps:get(sequence_index, S2),
    Corrupt = S2#{sequence_index => maps:remove(2, Index0)},
    ?assertEqual({error, {sequence_index_gap, 2, 2}},
                 imboy_journal_machine:query_page(0, 10, Corrupt)).

partition_page_fails_closed_on_missing_metadata_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    {S1, _} = apply_command({append_v2, event(<<"e1">>, <<"k1">>, <<"c1">>)}, S0),
    {S2, _} = apply_command({append_v2, event(<<"e2">>, <<"k2">>, <<"c1">>)}, S1),
    Corrupt = S2#{events => maps:remove(<<"e2">>, maps:get(events, S2))},
    ?assertEqual({error, {sequence_metadata_missing, 2, <<"e2">>}},
                 imboy_journal_machine:query_partition_page(<<"c1">>, 1, 2, Corrupt)).

page_byte_budget_and_legacy_no_truncation_test() ->
    S0 = imboy_journal_machine:init(#{name => test, max_read_bytes => 5}),
    E1 = (event(<<"e1">>, <<"k1">>, <<"c1">>))#{payload => <<"four">>},
    {S1, _} = apply_command({append_v2, E1}, S0),
    {S2, _} = apply_command({append_v2, E1#{event_id => <<"e2">>, idempotency_key => <<"k2">>}}, S1),
    [PageEvent] = imboy_journal_machine:query_partition_page(<<"c1">>, 1, 10, S2),
    ?assertEqual(<<"e1">>, maps:get(event_id, PageEvent)),
    ?assertEqual({error, use_bounded_read_api}, imboy_journal_machine:query_partition(<<"c1">>, 1, S2)).

schema_and_metadata_are_bounded_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    E = event(<<"e1">>, <<"k1">>, <<"c1">>),
    {S0, {error, reserved_field}} = apply_command({append_v2, E#{journal_seq => 1}}, S0),
    {S0, {error, unsupported_schema_version}} = apply_command({append_v2, E#{schema_version => 2}}, S0),
    {S0, {error, unknown_field}} = apply_command({append_v2, E#{hidden_payload => <<"body">>}}, S0),
    {S0, {error, invalid_event}} = apply_command({append_v2, E#{partition_key => binary:copy(<<"x">>, 257)}}, S0).

old_snapshot_fails_closed_test() ->
    Legacy = #{name => legacy, events => #{<<"e1">> => event(<<"e1">>, <<"k1">>, <<"c1">>)}},
    ?assertEqual({Legacy, {error, {unsupported_storage_format, 1}}},
                 imboy_journal_machine:apply(#{index => 9}, snapshot, Legacy)).

apply_command(Command, State) ->
    Index = maps:get(last_seq, State, 0) + 1,
    imboy_journal_machine:apply(#{index => Index, term => 1}, Command, State).

metadata_detaches_identifier_subbinaries_test() ->
    Parent = binary:copy(<<"x">>, 65536),
    Id = binary:part(Parent, 0, 128),
    E = event(Id, Id, Id),
    {S1, _} = apply_command({append_v2, E}, imboy_journal_machine:init(#{name => test})),
    {ok, Stored} = imboy_journal_machine:query_event(Id, S1),
    ?assertEqual(128, binary:referenced_byte_size(maps:get(event_id, Stored))),
    ?assertEqual(128, binary:referenced_byte_size(maps:get(idempotency_key, Stored))),
    ?assertEqual(128, binary:referenced_byte_size(maps:get(partition_key, Stored))).

legacy_log_is_refused_without_partial_success_test() ->
    S0 = imboy_journal_machine:init(#{name => test}),
    LegacyEvent = (event(<<"old">>, <<"key">>, <<"p">>))#{schema_version => 27, legacy_extra => <<"kept-on-disk">>},
    {Blocked, {error, {unsupported_storage_format, 1}}} =
        imboy_journal_machine:apply(#{index => 1}, {append, LegacyEvent}, S0),
    ?assertEqual({Blocked, {error, {unsupported_storage_format, 1}}},
                 imboy_journal_machine:apply(#{index => 2}, {append_v2, event(<<"new">>, <<"key2">>, <<"p">>)}, Blocked)),
    ?assertEqual({error, unsupported_storage_format}, imboy_journal_machine:query_event(<<"old">>, Blocked)),
    ?assertEqual({Blocked, {error, {unsupported_storage_format, 1}}},
                 imboy_journal_machine:apply(#{index => 3}, snapshot, Blocked)).
