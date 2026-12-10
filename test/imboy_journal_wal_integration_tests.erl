-module(imboy_journal_wal_integration_tests).
-include_lib("eunit/include/eunit.hrl").

wal_payload_read_and_checkpoint_recovery_test_() ->
    {timeout, 60, fun wal_payload_read_and_checkpoint_recovery/0}.

wal_payload_read_and_checkpoint_recovery() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    DataDir = filename:join("/tmp", "imboy-journal-wal-eunit-" ++ Suffix),
    SystemName = list_to_atom("imboy_journal_wal_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_wal_cluster_" ++ Suffix),
    ServerId = {ClusterName, node()},
    MachineConf = {module, imboy_journal_wal_machine, #{
        name => ClusterName,
        required_consumers => [<<"pg_projector">>],
        max_events => 100,
        max_payload_bytes => 1048576,
        max_read_page_size => 10,
        snapshot_interval => 1
    }},
    ok = filelib:ensure_dir(filename:join(DataDir, "ra/.keep")),
    SystemConfig = #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => filename:join(DataDir, "ra"),
        wal_data_dir => filename:join(DataDir, "ra/wal"),
        wal_sync_method => datasync
    },
    try
        {ok, _RaPid} = ra_system:start(SystemConfig),
        ServerConfig = #{
            cluster_name => ClusterName,
            id => ServerId,
            uid => atom_to_binary(ClusterName, utf8),
            initial_members => [ServerId],
            machine => MachineConf,
            log_init_args => #{
                uid => atom_to_binary(ClusterName, utf8),
                min_snapshot_interval => 0
            }
        },
        {ok, [ServerId], []} = ra:start_cluster(SystemName, [ServerConfig]),
        LargePayload = binary:copy(<<"x">>, 524288),
        Event1 = event(<<"wal-event-1">>, <<"wal-key-1">>, <<"conversation-1">>, LargePayload),
        Event2 = event(<<"wal-event-2">>, <<"wal-key-2">>, <<"conversation-1">>, <<"ciphertext-2">>),
        {ok, {ok, committed, <<"wal-event-1">>, <<"conversation-1">>, 1}, _} =
            ra:process_command(ServerId, {append, Event1}, 5000),
        {ok, {ok, committed, <<"wal-event-2">>, <<"conversation-1">>, 2}, _} =
            ra:process_command(ServerId, {append_if_sequence, 1, Event2}, 5000),
        {ok, {error, partition_sequence_mismatch}, _} =
            ra:process_command(ServerId, {append_if_sequence, 1, Event2}, 5000),

        %% The replicated state machine stores metadata only; payloads are fetched from Ra log.
        ExpectedPage = [Event1#{partition_seq => 1}, Event2#{partition_seq => 2}],
        {ok, {ok, ExpectedPage}, _} =
            read_partition_page(ServerId, <<"conversation-1">>, 1, 10, 5000),
        {ok, {_Meta1, [Metadata1, Metadata2]}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        ?assertNot(maps:is_key(payload, Metadata1)),
        ?assertNot(maps:is_key(payload, Metadata2)),
        {ok, {_Meta2, LiveIndexes}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        ?assertEqual(
            lists:sort([maps:get(raft_index, Metadata1), maps:get(raft_index, Metadata2)]),
            LiveIndexes
        ),

        %% A snapshot must contain compact metadata, while live WAL payload indexes remain readable.
        ok = ra:trigger_compaction(ServerId),
        {ok, OverviewBeforeCheckpoint} = wait_for_snapshot(ServerId, 2, 15000),
        PreCheckpointLog = maps:get(log, OverviewBeforeCheckpoint),
        ?assert(maps:get(snapshot_size, PreCheckpointLog) < byte_size(LargePayload) div 4),
        {ok, {_MetaLive, LiveAfterSnapshot}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        ?assertEqual(LiveIndexes, LiveAfterSnapshot),
        {ok, {ok, ExpectedPage}, _} =
            read_partition_page(ServerId, <<"conversation-1">>, 1, 10, 5000),

        %% A required consumer checkpoint releases payload metadata only after its own durable progress.
        {ok, {ok, checkpointed, 2}, _} =
            ra:process_command(
                ServerId,
                {checkpoint, <<"pg_projector">>, <<"conversation-1">>, 2},
                5000
            ),
        ok = ra:trigger_compaction(ServerId),
        {ok, OverviewAfterCheckpoint} = wait_for_snapshot(ServerId, 4, 15000),
        SnapshotLog = maps:get(log, OverviewAfterCheckpoint),
        ?assert(is_integer(maps:get(snapshot_index, SnapshotLog))),
        %% Commands are: append x2, WAL read request, checkpoint. The
        %% snapshot must include the checkpoint command (index 4).
        ?assert(maps:get(snapshot_index, SnapshotLog) >= 4),
        ?assertEqual(0, maps:get(num_segments, SnapshotLog)),
        {ok, {_Meta3, []}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        {ok, {_Meta4, []}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        {ok, {ok, duplicate, <<"wal-event-1">>, <<"conversation-1">>, 1}, _} =
            ra:process_command(ServerId, {append, Event1}, 5000),

        Direct = <<"c2c:21:22">>,
        DirectId = <<"direct-replay">>,
        DirectEvent = (event(DirectId, <<"direct-replay-key">>, Direct, <<"retained">>))#{
            event_type => <<"message.c2c.accepted">>
        },
        {ok, {ok, committed, DirectId, Direct, 1}, _} =
            ra:process_command(ServerId, {append, DirectEvent}, 5000),
        {ok, {ok, checkpointed, 1}, _} =
            ra:process_command(ServerId, {checkpoint, <<"pg_projector">>, Direct, 1}, 5000),
        {ok, {ok, [#{event_id := DirectId, payload := <<"retained">>, partition_seq := 1}]}, _} =
            read_partition_page(ServerId, Direct, 1, 1, 5000),

        ok = ra_system:stop(SystemName),
        {ok, _RaPid2} = ra_system:start(SystemConfig),
        {ok, [ServerId], []} =
            ra:start_or_restart_cluster(SystemName, ClusterName, MachineConf, [ServerId]),
        {ok, {_Meta5, []}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        {ok, {_Meta6, 2}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_checkpoint,
                 [<<"pg_projector">>, <<"conversation-1">>]},
                5000
            ),
        {ok, {ok, duplicate, <<"wal-event-2">>, <<"conversation-1">>, 2}, _} =
            ra:process_command(ServerId, {append, Event2}, 5000),
        {ok, {ok, [#{event_id := DirectId, payload := <<"retained">>, partition_seq := 1}]}, _} =
            read_partition_page(ServerId, Direct, 1, 1, 5000)
    after
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir)
    end.

read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) ->
    Ref = make_ref(),
    Command = {read_partition_page, Partition, FromSeq, Limit, self(), Ref},
    case ra:process_command(ServerId, Command, Timeout) of
        {ok, {ok, read_accepted}, _Leader} ->
            receive
                {imboy_journal_wal_reply, Ref, {ok, Events}} ->
                    {ok, {ok, Events}, ServerId};
                {imboy_journal_wal_reply, Ref, Error} ->
                    {ok, Error, ServerId}
            after Timeout ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end.

wait_for_snapshot(ServerId, MinimumIndex, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_snapshot_until(ServerId, MinimumIndex, Deadline).

wait_for_snapshot_until(ServerId, MinimumIndex, Deadline) ->
    case ra:member_overview(ServerId, 5000) of
        {ok, #{log := #{snapshot_index := SnapshotIndex}} = Overview, _Leader}
            when is_integer(SnapshotIndex), SnapshotIndex >= MinimumIndex ->
            {ok, Overview};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(100),
                    wait_for_snapshot_until(ServerId, MinimumIndex, Deadline);
                false ->
                    error(release_cursor_snapshot_timeout)
            end
    end.

event(Id, Key, Partition, Payload) ->
    #{
        event_id => Id,
        idempotency_key => Key,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => Payload
    }.
