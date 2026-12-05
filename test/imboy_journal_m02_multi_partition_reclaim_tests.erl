-module(imboy_journal_m02_multi_partition_reclaim_tests).
-include_lib("eunit/include/eunit.hrl").

%% M02 consumer-contract leg: a checkpoint on one partition must reclaim only
%% that partition. The untouched partition keeps its payloads readable across a
%% snapshot and a full supervisor/Ra-system restart, and tombstones on the
%% reclaimed partition keep answering exact retries (real Ra member, no mocks).
checkpoint_on_one_partition_leaves_other_partitions_intact_test_() ->
    {timeout, 120, fun checkpoint_on_one_partition_leaves_other_partitions_intact/0}.

checkpoint_on_one_partition_leaves_other_partitions_intact() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("imboy_journal_m02_reclaim_" ++ Suffix),
    Cluster = list_to_atom("imboy_journal_m02_reclaim_cluster_" ++ Suffix),
    DataDir = filename:join("/tmp", "imboy-journal-m02-reclaim-" ++ Suffix),
    EnvKeys = [mode, ra_system, cluster_name, data_dir, required_consumers,
               max_events, max_payload_bytes, max_read_page_size,
               max_pending_payload_bytes, max_dedup_entries, max_partitions,
               snapshot_interval, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    lists:foreach(fun({Key, Value}) ->
        ok = application:set_env(imboy_journal, Key, Value)
    end, [
        {mode, single}, {ra_system, System}, {cluster_name, Cluster}, {data_dir, DataDir},
        {required_consumers, [<<"pg">>]},
        {max_events, 100}, {max_payload_bytes, 65536}, {max_read_page_size, 10},
        {max_pending_payload_bytes, 262144}, {max_dedup_entries, 100},
        {max_partitions, 100}, {snapshot_interval, 1}, {default_timeout, 5000}
    ]),
    PartA = <<"conversation-a">>,
    PartB = <<"conversation-b">>,
    EventsA = [partition_event(<<"m02-mp-a">>, N, PartA) || N <- lists:seq(1, 2)],
    EventsB = [partition_event(<<"m02-mp-b">>, N, PartB) || N <- lists:seq(1, 2)],
    try
        {ok, Sup1} = imboy_journal_sup:start_link(),
        unlink(Sup1),
        {ok, _ServerId} = imboy_journal:server_id(),
        lists:foreach(fun(Event) ->
            ?assertMatch({ok, {ok, committed, _, _, _}, _}, imboy_journal:append(Event))
        end, EventsA ++ EventsB),

        %% Checkpoint only partition A through its head.
        {ok, {ok, checkpointed, 2}, _} =
            imboy_journal:checkpoint(<<"pg">>, PartA, 2),

        %% Partition A is reclaimed at the metadata layer and refuses reads of
        %% reclaimed sequences without disguising them as a normal empty page.
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"m02-mp-a-1">>),
        {ok, {error, {sequence_reclaimed, 2}}, _} =
            imboy_journal:read_partition_page(PartA, 1, 10, 5000),
        %% Tombstones on partition A still return the original receipt.
        {ok, {ok, duplicate, <<"m02-mp-a-1">>, PartA, 1}, _} =
            imboy_journal:append(hd(EventsA)),

        %% Partition B is untouched by the checkpoint on A: payload reads and
        %% WAL log-effect reads keep working.
        ?assertMatch({ok, {ok, #{partition_seq := 1}}, _},
                     imboy_journal:get_event(<<"m02-mp-b-1">>)),
        {ok, {ok, PageB}, _} = imboy_journal:read_partition_page(PartB, 1, 10, 5000),
        ?assertEqual(2, length(PageB)),

        %% Snapshot plus full restart: partition B survives, the committed
        %% checkpoints survive, partition A stays reclaimed.
        ok = imboy_journal:snapshot(5000),
        stop_supervisor(Sup1),
        ok = ra_system:stop(System),
        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        {ok, {_, 2}, _} = imboy_journal:checkpoint_position(<<"pg">>, PartA),
        {ok, {_, 0}, _} = imboy_journal:checkpoint_position(<<"pg">>, PartB),
        ?assertMatch({ok, {ok, #{partition_seq := 2}}, _},
                     imboy_journal:get_event(<<"m02-mp-b-2">>)),
        {ok, {error, {sequence_reclaimed, 2}}, _} =
            imboy_journal:read_partition_page(PartA, 1, 10, 5000),
        {ok, {ok, duplicate, <<"m02-mp-a-2">>, PartA, 2}, _} =
            imboy_journal:append(lists:last(EventsA)),
        stop_supervisor(Sup2)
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

partition_event(Prefix, N, Partition) ->
    Seq = integer_to_binary(N),
    #{
        event_id => <<Prefix/binary, "-", Seq/binary>>,
        idempotency_key => <<Prefix/binary, "-key-", Seq/binary>>,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} -> ok
    after 5000 ->
        error(supervisor_shutdown_timeout)
    end.
