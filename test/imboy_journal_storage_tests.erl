-module(imboy_journal_storage_tests).
-include_lib("eunit/include/eunit.hrl").

-export([state/1]).

-spec state(map()) -> map().
state(State) -> State.

payload_log_snapshot_restart_and_retention_test_() ->
    {timeout, 60, fun payload_log_snapshot_restart_and_retention/0}.

payload_log_snapshot_restart_and_retention() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("imboy_journal_storage_test_" ++ Suffix),
    Cluster = list_to_atom("imboy_journal_storage_test_cluster_" ++ Suffix),
    ServerId = {Cluster, node()},
    DataDir = filename:join("/tmp", "imboy-journal-storage-" ++ integer_to_list(erlang:unique_integer([positive]))),
    RaConfig = #{name => System, names => ra_system:derive_names(System),
                 data_dir => DataDir, wal_data_dir => filename:join(DataDir, "wal"),
                 wal_sync_method => datasync},
    Uid = ra:new_uid(<<"storage-test">>),
    MachineConfig = #{name => Cluster, max_events => 100,
                      max_payload_bytes => 65536, max_total_payload_bytes => 262144,
                      max_read_bytes => 65536, required_consumers => [<<"pg">>, <<"offline">>]},
    ServerConfig = #{id => ServerId, uid => Uid, cluster_name => Cluster,
                     initial_members => [ServerId],
                     log_init_args => #{uid => Uid, min_snapshot_interval => 0},
                     machine => {module, imboy_journal_machine, MachineConfig}},
    OriginalPayloadLimit = application:get_env(imboy_journal, max_payload_bytes),
    OriginalStorageEngine = application:get_env(imboy_journal, storage_engine),
    ok = application:set_env(imboy_journal, max_payload_bytes, 65536),
    ok = application:set_env(imboy_journal, storage_engine, legacy),
    try
        {ok, _} = ra_system:start(RaConfig),
        {ok, [ServerId], []} = ra:start_cluster(System, [ServerConfig]),
        Events = [event(N) || N <- lists:seq(1, 3)],
        lists:foreach(fun(Event) ->
            ?assertMatch({ok, {ok, committed, _, _, _}, _}, imboy_journal:append(ServerId, Event, 5000))
        end, Events),
        {ok, MachineState, _} = ra:consistent_query(ServerId, {?MODULE, state, []}, 5000),
        ?assertEqual(3, length(imboy_journal_machine:live_indexes(MachineState))),
        ?assert(byte_size(term_to_binary(MachineState)) < 8192),
        lists:foreach(fun(#{payload := Payload}) ->
            ?assertEqual(nomatch, binary:match(term_to_binary(MachineState), Payload))
        end, Events),
        {ok, #{events := FirstPage, next_seq := 2}} = imboy_journal:read_page(ServerId, 0, 10, 5000),
        ?assertEqual([1, 2], [maps:get(journal_seq, E) || E <- FirstPage]),
        ?assertEqual(lists:sublist(Events, 2), [maps:without([partition_seq, journal_seq], E) || E <- FirstPage]),
        {ok, #{events := [LastEvent], next_seq := 3}} = imboy_journal:read_page(ServerId, 2, 10, 5000),
        ?assertEqual(lists:last(Events), maps:without([partition_seq, journal_seq], LastEvent)),
        %% Reads must not grow the Ra log or create another durability queue.
        #{last_index := BeforeRead} = ra:key_metrics(ServerId),
        assert_all_payloads(ServerId, Events),
        #{last_index := BeforeRead} = ra:key_metrics(ServerId),
        ok = imboy_journal:snapshot(ServerId, 5000),
        Snapshot1 = await_snapshot(ServerId, 0),
        ok = ra_system:stop(System),
        {ok, _} = ra_system:start(RaConfig),
        ok = ra:restart_server(System, ServerId),
        assert_all_payloads(ServerId, Events),
        ?assertEqual({ok, 0}, imboy_journal:consumer_checkpoint(ServerId, <<"pg">>, 5000)),
        {ok, 3} = imboy_journal:ack_consumer(ServerId, <<"pg">>, 3, 5000),
        ?assertEqual({error, consumer_lagging}, imboy_journal:compact(ServerId, 1, 5000)),
        {ok, 1} = imboy_journal:ack_consumer(ServerId, <<"offline">>, 1, 5000),
        {ok, 1} = imboy_journal:compact(ServerId, 1, 5000),
        _Snapshot2 = await_snapshot(ServerId, Snapshot1),
        ?assertMatch({error, {cursor_expired, 2}}, imboy_journal:read_page(ServerId, 0, 10, 5000)),
        ?assertMatch({ok, {_, {error, event_released}}, _}, imboy_journal:get_event(ServerId, <<"e1">>, 5000)),
        ?assertMatch({ok, {ok, duplicate, <<"e1">>}, _}, imboy_journal:append(ServerId, hd(Events), 5000)),
        ok = ra_system:stop(System),
        {ok, _} = ra_system:start(RaConfig),
        ok = ra:restart_server(System, ServerId),
        assert_all_payloads(ServerId, tl(Events)),
        ?assertEqual({ok, 3}, imboy_journal:consumer_checkpoint(ServerId, <<"pg">>, 5000)),
        ?assertEqual({ok, 1}, imboy_journal:consumer_checkpoint(ServerId, <<"offline">>, 5000)),
        ?assertMatch({ok, {ok, duplicate, <<"e1">>}, _}, imboy_journal:append(ServerId, hd(Events), 5000)),
        {ok, FinalState, _} = ra:consistent_query(ServerId, {?MODULE, state, []}, 5000),
        ?assertEqual(2, length(imboy_journal_machine:live_indexes(FinalState))),
        ?assertEqual(65536, maps:get(payload_bytes, FinalState)),
        %% A timed-out call remains an unknown outcome. A command queued in a
        %% suspended real Ra member can commit after the caller stops waiting.
        Fourth = event(4),
        ok = sys:suspend(Cluster),
        try
            Started = erlang:monotonic_time(millisecond),
            ?assertMatch({timeout, _}, ra:process_command(ServerId, {append_v2, Fourth}, 20)),
            ?assert(erlang:monotonic_time(millisecond) - Started < 1000)
        after
            ok = sys:resume(Cluster)
        end,
        await_event(ServerId, <<"e4">>, erlang:monotonic_time(millisecond) + 5000),
        ?assertMatch({ok, {ok, duplicate, <<"e4">>}, _}, imboy_journal:append(ServerId, Fourth, 5000)),
        {ok, #{events := [#{journal_seq := 4}]}} = imboy_journal:read_page(ServerId, 3, 10, 5000),
        ?assertEqual({error, cursor_ahead}, imboy_journal:read_page(ServerId, 5, 10, 5000))
    after
        case OriginalStorageEngine of
            undefined -> application:unset_env(imboy_journal, storage_engine);
            {ok, Engine} -> application:set_env(imboy_journal, storage_engine, Engine)
        end,
        case OriginalPayloadLimit of
            undefined -> application:unset_env(imboy_journal, max_payload_bytes);
            {ok, Limit} -> application:set_env(imboy_journal, max_payload_bytes, Limit)
        end,
        _ = try ra_system:stop(System) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir)
    end.

assert_all_payloads(ServerId, Events) ->
    lists:foreach(fun(#{event_id := Id} = Event) ->
        {ok, {_Position, {ok, Stored}}, _Leader} = imboy_journal:get_event(ServerId, Id, 5000),
        ?assertEqual(Event, maps:without([partition_seq, journal_seq], Stored))
    end, Events).

await_event(ServerId, EventId, Deadline) ->
    case imboy_journal:get_event(ServerId, EventId, 1000) of
        {ok, {_, {ok, _}}, _} -> ok;
        Other ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(20), await_event(ServerId, EventId, Deadline);
                false -> error({event_not_committed, Other})
            end
    end.

await_snapshot(ServerId, Previous) ->
    Deadline = erlang:monotonic_time(millisecond) + 10000,
    await_snapshot(ServerId, Previous, Deadline).

await_snapshot(ServerId, Previous, Deadline) ->
    #{snapshot_index := Current} = ra:key_metrics(ServerId),
    case Current > Previous of
        true -> Current;
        false ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(20), await_snapshot(ServerId, Previous, Deadline);
                false -> error({snapshot_timeout, Previous, Current})
            end
    end.

event(N) ->
    Number = integer_to_binary(N),
    #{event_id => <<"e", Number/binary>>, idempotency_key => <<"k", Number/binary>>,
      partition_key => case N of 2 -> <<"b">>; _ -> <<"a">> end,
      schema_version => 1, event_type => <<"message.created">>,
      payload => binary:copy(Number, 32768)}.
