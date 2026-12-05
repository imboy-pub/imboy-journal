-module(imboy_journal_storage_tests).
-include_lib("eunit/include/eunit.hrl").

-export([state/1]).

state(State) -> State.

wal_payload_snapshot_restart_and_partition_retention_test_() ->
    {timeout, 90, fun wal_payload_snapshot_restart_and_partition_retention/0}.

wal_payload_snapshot_restart_and_partition_retention() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("imboy_journal_wal_storage_" ++ Suffix),
    Cluster = list_to_atom("imboy_journal_wal_cluster_" ++ Suffix),
    DataDir = filename:join("/tmp", "imboy-journal-wal-storage-" ++ Suffix),
    EnvKeys = [mode, ra_system, cluster_name, data_dir, required_consumers,
               max_events, max_payload_bytes, max_read_page_size,
               max_pending_payload_bytes, max_dedup_entries, max_partitions,
               snapshot_interval, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    lists:foreach(fun({Key, Value}) ->
        ok = application:set_env(imboy_journal, Key, Value)
    end, [
        {mode, single}, {ra_system, System}, {cluster_name, Cluster}, {data_dir, DataDir},
        {required_consumers, [<<"pg">>, <<"offline">>]},
        {max_events, 100}, {max_payload_bytes, 65536}, {max_read_page_size, 10},
        {max_pending_payload_bytes, 262144}, {max_dedup_entries, 100},
        {max_partitions, 100}, {snapshot_interval, 1000}, {default_timeout, 5000}
    ]),
    Events = [event(N) || N <- lists:seq(1, 3)],
    try
        {ok, Sup1} = imboy_journal_sup:start_link(),
        unlink(Sup1),
        {ok, ServerId} = imboy_journal:server_id(),
        lists:foreach(fun(Event) ->
            ?assertMatch({ok, {ok, committed, _, <<"conversation">>, _}, _},
                         imboy_journal:append(Event))
        end, Events),
        {ok, MachineState, _} = ra:consistent_query(ServerId, {?MODULE, state, []}, 5000),
        ?assertEqual(3, length(imboy_journal_wal_machine:live_indexes(MachineState))),
        lists:foreach(fun(#{payload := Payload}) ->
            ?assertEqual(nomatch, binary:match(term_to_binary(MachineState), Payload))
        end, Events),
        {ok, {ok, ReadEvents}, _} =
            imboy_journal:read_partition_page(<<"conversation">>, 1, 10, 5000),
        ?assertEqual(Events, [maps:without([partition_seq], E) || E <- ReadEvents]),
        OtherPartition = <<"second-conversation">>,
        Other = (event(4))#{partition_key => OtherPartition},
        {ok, {ok, committed, <<"e4">>, OtherPartition, 1}, _} = imboy_journal:append(Other),
        lists:foreach(fun(Consumer) ->
            {ok, {ok, checkpointed, 1}, _} = imboy_journal:checkpoint(Consumer, OtherPartition, 1)
        end, [<<"pg">>, <<"offline">>]),
        assert_reclaimed_partition(Other),
        assert_payloads(Events),
        {ok, Wal} = ra_system:lookup_name(System, wal),
        ok = ra_log_wal:force_roll_over(Wal),
        BeforeSnapshot = maps:get(snapshot_index, ra:key_metrics(ServerId)),
        Deadline = erlang:monotonic_time(millisecond) + 10000,
        ok = await_segment(ServerId, Deadline),
        ok = imboy_journal:snapshot(5000),
        _ = await_snapshot(ServerId, BeforeSnapshot, Deadline),
        stop_supervisor(Sup1),
        ok = ra_system:stop(System),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        assert_reclaimed_partition(Other),
        ?assertEqual({ok, 0}, checkpoint_position(<<"pg">>, <<"conversation">>)),
        assert_payloads(Events),
        {ok, {ok, checkpointed, 3}, _} =
            imboy_journal:checkpoint(<<"pg">>, <<"conversation">>, 3),
        ?assertEqual({ok, 0}, checkpoint_position(<<"offline">>, <<"conversation">>)),
        {ok, {ok, checkpointed, 1}, _} =
            imboy_journal:checkpoint(<<"offline">>, <<"conversation">>, 1),
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"e1">>),
        {ok, {error, {sequence_reclaimed, 1}}, _} =
            imboy_journal:read_partition_page(<<"conversation">>, 1, 10, 5000),
        ?assertMatch({ok, {ok, duplicate, <<"e1">>, <<"conversation">>, 1}, _},
                     imboy_journal:append(hd(Events))),
        stop_supervisor(Sup2),
        ok = ra_system:stop(System),

        {ok, Sup3} = imboy_journal_sup:start_link(),
        unlink(Sup3),
        ?assertEqual({ok, 3}, checkpoint_position(<<"pg">>, <<"conversation">>)),
        ?assertEqual({ok, 1}, checkpoint_position(<<"offline">>, <<"conversation">>)),
        assert_payloads(tl(Events)),
        stop_supervisor(Sup3)
    after
        _ = try whereis(imboy_journal_sup) of
                Pid when is_pid(Pid) -> stop_supervisor(Pid);
                _ -> ok
            catch _:_ -> ok end,
        _ = try ra_system:stop(System) catch _:_ -> ok end,
        lists:foreach(fun
            ({Key, undefined}) -> application:unset_env(imboy_journal, Key);
            ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end, OldEnv),
        _ = file:del_dir_r(DataDir)
    end.

assert_reclaimed_partition(#{partition_key := Partition, event_id := Id} = Event) ->
    ?assertEqual({ok, 1}, checkpoint_position(<<"pg">>, Partition)),
    {ok, {error, not_found}, _} = imboy_journal:get_event(Id),
    {ok, {error, {sequence_reclaimed, 1}}, _} =
        imboy_journal:read_partition_page(Partition, 1, 10, 5000),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = imboy_journal:append(Event).

assert_payloads(Events) ->
    lists:foreach(fun(#{event_id := Id} = Event) ->
        {ok, {ok, Stored}, _} = imboy_journal:get_event(Id, 5000),
        ?assertEqual(Event#{partition_seq => event_number(Id)}, Stored)
    end, Events).

checkpoint_position(Consumer, Partition) ->
    {ok, {_Meta, Seq}, _} = imboy_journal:checkpoint_position(Consumer, Partition),
    {ok, Seq}.

await_segment(ServerId, Deadline) ->
    {ok, #{log := #{num_segments := Count}}, _} = ra:member_overview(ServerId, 1000),
    case Count > 0 of
        true -> ok;
        false ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(20), await_segment(ServerId, Deadline);
                false -> error(segment_timeout)
            end
    end.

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

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} -> ok
    after 5000 ->
        error(supervisor_shutdown_timeout)
    end.

event(N) ->
    Number = integer_to_binary(N),
    #{event_id => <<"e", Number/binary>>,
      idempotency_key => <<"k", Number/binary>>,
      partition_key => <<"conversation">>,
      schema_version => 1,
      event_type => <<"message.created">>,
      payload => binary:copy(Number, 32768)}.

event_number(<<"e", Number/binary>>) -> binary_to_integer(Number).
