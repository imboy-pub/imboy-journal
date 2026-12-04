-module(imboy_journal_wal_api_tests).
-include_lib("eunit/include/eunit.hrl").

wal_engine_is_available_through_public_api_test_() ->
    {timeout, 90, fun wal_engine_is_available_through_public_api/0}.

wal_engine_is_available_through_public_api() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("imboy_journal_wal_api_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_wal_api_cluster_" ++ Suffix),
    DataDir = filename:join("/tmp", "imboy-journal-wal-api-" ++ Suffix),
    ok = application:set_env(imboy_journal, mode, single),
    ok = application:set_env(imboy_journal, ra_system, SystemName),
    ok = application:set_env(imboy_journal, cluster_name, ClusterName),
    ok = application:set_env(imboy_journal, data_dir, DataDir),
    ok = application:set_env(imboy_journal, storage_engine, wal),
    ok = application:set_env(imboy_journal, required_consumers, [<<"pg_projector">>]),
    ok = application:set_env(imboy_journal, max_events, 100),
    ok = application:set_env(imboy_journal, max_payload_bytes, 4096),
    ok = application:set_env(imboy_journal, max_read_page_size, 10),
    ok = application:set_env(imboy_journal, max_pending_payload_bytes, 65536),
    ok = application:set_env(imboy_journal, default_timeout, 5000),
    Event = event(<<"api-event-1">>, <<"api-key-1">>),
    try
        {ok, Sup1} = imboy_journal_sup:start_link(),
        unlink(Sup1),
        ?assertEqual(wal, imboy_journal:storage_engine()),
        {ok, {ok, committed, <<"api-event-1">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event),
        {ok, {ok, Event}, _} = imboy_journal:get_event(<<"api-event-1">>),
        {ok, {ok, [Event]}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        {ok, {ok, checkpointed, 1}, _} =
            imboy_journal:checkpoint(<<"pg_projector">>, <<"conversation-1">>, 1),
        {ok, ServerId} = imboy_journal:server_id(),
        ok = ra:trigger_compaction(ServerId),
        {ok, _Overview} = wait_for_snapshot({ok, ServerId}, 15000),
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"api-event-1">>),
        {ok, {error, {sequence_reclaimed, 1}}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        {ok, {_Meta1, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>}, _} = imboy_journal:append(Event),
        stop_supervisor(Sup1),
        ok = ra_system:stop(SystemName),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        {ok, {_Meta2, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>}, _} = imboy_journal:append(Event),
        stop_supervisor(Sup2)
    after
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir)
    end.

wait_for_snapshot({ok, ServerId}, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_snapshot_until(ServerId, Deadline).

wait_for_snapshot_until(ServerId, Deadline) ->
    case ra:member_overview(ServerId, 5000) of
        {ok, #{log := #{snapshot_index := SnapshotIndex}} = Overview, _}
            when is_integer(SnapshotIndex) ->
            {ok, Overview};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(100),
                    wait_for_snapshot_until(ServerId, Deadline);
                false ->
                    error(snapshot_timeout)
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

event(EventId, IdempotencyKey) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext-body">>
    }.
