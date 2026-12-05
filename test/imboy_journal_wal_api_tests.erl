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
    EnvKeys = [disk_guard_enabled, mode, ra_system, cluster_name, data_dir, storage_engine,
               required_consumers, max_events, max_payload_bytes,
               max_read_page_size, max_pending_payload_bytes, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    ok = application:set_env(imboy_journal, disk_guard_enabled, false),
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
        ok = application:set_env(imboy_journal, storage_engine, legacy),
        ?assertEqual(wal, imboy_journal:storage_engine()),
        {ok, ServerId} = imboy_journal:server_id(),
        {ok, {error, not_found}, _} = imboy_journal:get_event(ServerId, <<"api-event-1">>, 5000),
        ok = application:set_env(imboy_journal, storage_engine, wal),
        {ok, {ok, committed, <<"api-event-1">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event),
        {ok, {_PartitionMeta, [{<<"conversation-1">>, 1}]}, _} =
            imboy_journal:list_partitions(),
        {ok, {_OverviewMeta, Overview}, _OverviewLeader} = imboy_journal:overview(),
        ?assertEqual(1, maps:get(pending_count, Overview)),
        {ok, {ok, EventWithSeq}, _} = imboy_journal:get_event(<<"api-event-1">>),
        ?assertEqual(Event#{partition_seq => 1}, EventWithSeq),
        {ok, {ok, [PageEvent]}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        ?assertEqual(Event#{partition_seq => 1}, PageEvent),
        {ok, {ok, checkpointed, 1}, _} =
            imboy_journal:checkpoint(<<"pg_projector">>, <<"conversation-1">>, 1),
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"api-event-1">>),
        {ok, {error, {sequence_reclaimed, 1}}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        {ok, {_Meta1, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>, <<"conversation-1">>, 1}, _} = imboy_journal:append(Event),
        lease_append_uses_ra_admission_time(),
        owner_before_restart(),
        stop_supervisor(Sup1),
        ok = ra_system:stop(SystemName),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        {ok, {_Meta2, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>, <<"conversation-1">>, 1}, _} = imboy_journal:append(Event),
        owner_after_restart(),
        stop_supervisor(Sup2),
        ok = ra_system:stop(SystemName),
        ok = application:set_env(imboy_journal, storage_engine, legacy),
        ?assertEqual(
            {stop, {storage_engine_mismatch, <<"wal">>, <<"legacy">>}},
            imboy_journal_cluster:init([])
        )
    after
        _ = try whereis(imboy_journal_sup) of
                Pid when is_pid(Pid) -> stop_supervisor(Pid);
                _ -> ok
            catch _:_ -> ok end,
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir),
        restore_env(OldEnv)
    end.

lease_append_uses_ra_admission_time() ->
    P = <<"c2c:101:202">>, T = <<"tenant-A">>, D = <<"D1">>, Session = <<"S1">>,
    Scopes = [{user,T,101}, {user,T,202}, {device,T,101,D}, {session,T,101,Session},
              {relation,T,101,202}, {relation,T,202,101}],
    lists:foreach(fun(Key) ->
        {ok, ok, _} = imboy_journal:set_lease_fence(Key, 1, active, 5000)
    end, Scopes),
    {ok, {ok, {active, 1}}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 1}, 5000),
    {ok, ok, _} = imboy_journal:protect_partition(P, T, 5000),
    Identity = #{tenant => T, actor => 101, subject => 202, device => D, session => Session},
    {ok, {ok, Versions}, _} = imboy_journal:current_lease_versions(c2c_send, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => c2c_send, versions => Versions,
                      issued_at_ms => Now, expires_at_ms => Now + 60000},
    Event = (event(<<"leased">>, <<"leased">>))#{partition_key => P, producer_id => <<"101">>,
                                                 event_type => <<"message.c2c.accepted">>},
    %% None of the public payload write paths may bypass leader admission.
    ok = application:set_env(imboy_journal, disk_guard_enabled, true),
    try
        ?assertEqual({error, disk_guard_unavailable}, imboy_journal:append(Event)),
        ?assertEqual({error, disk_guard_unavailable}, imboy_journal:append_if_owner(Event, 1, 5000)),
        ?assertEqual({error, disk_guard_unavailable},
                     imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000)),
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"leased">>)
    after
        ok = application:set_env(imboy_journal, disk_guard_enabled, false)
    end,
    {ok, {ok, committed, <<"leased">>, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    %% Lost response / same idempotency key returns the original committed receipt.
    {ok, {ok, duplicate, <<"leased">>, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    %% A later revocation is ordered after the committed append. It cannot
    %% erase that receipt, but it fences any new message using the stale proof.
    {ok, ok, _} = imboy_journal:set_lease_fence({relation,T,101,202}, 2, revoked, 5000),
    {ok, {ok, duplicate, <<"leased">>, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    NewEvent = Event#{event_id => <<"leased-after-revoke">>,
                      idempotency_key => <<"leased-after-revoke">>},
    {ok, {error, lease_fence_mismatch}, _} =
        imboy_journal:append_if_owner_and_lease(NewEvent, 1, Proof, 5000),
    ExpiredProof = Proof#{issued_at_ms => Now - 60000, expires_at_ms => Now - 1},
    ExpiredEvent = Event#{event_id => <<"leased-expired">>,
                          idempotency_key => <<"leased-expired">>},
    {ok, {error, lease_expired}, _} =
        imboy_journal:append_if_owner_and_lease(ExpiredEvent, 1, ExpiredProof, 5000),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"leased-after-revoke">>),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"leased-expired">>),
    {ok, {ok, [#{event_id := <<"leased">>, partition_seq := 1}]}, _} =
        imboy_journal:read_partition_page(P, 1, 10, 5000).

owner_before_restart() ->
    P = <<"owned">>,
    A = (event(<<"owned-a">>, <<"owned-a">>))#{partition_key => P},
    B = (event(<<"owned-b">>, <<"owned-b">>))#{partition_key => P},
    {ok, {ok, unowned}, _} = imboy_journal:partition_owner(P, 5000),
    ?assertEqual({error, invalid_partition_key},
                 imboy_journal:partition_owner(binary:copy(<<"x">>, 257), 5000)),
    {ok, {ok, committed, _, P, 1}, _} = imboy_journal:append(A),
    {ok, {ok, {active, 7}}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 7}, 5000),
    {ok, {ok, {active, 7}}, _} = imboy_journal:partition_owner(P, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append(B),
    {ok, {ok, committed, _, P, 2}, _} = imboy_journal:append_if_owner(B, 7, 5000),
    ExpectedB = B#{partition_seq => 2},
    Expected = [A#{partition_seq => 1}, ExpectedB],
    {ok, {ok, Expected}, _} = imboy_journal:read_partition_page(P, 1, 10, 5000),
    {ok, {ok, ExpectedB}, _} = imboy_journal:get_event(<<"owned-b">>),
    {ok, {ok, {retired, 7}}, _} = imboy_journal:transition_partition_owner(P, {active, 7}, {retired, 7}, 5000),
    {ok, {ok, checkpointed, 2}, _} = imboy_journal:checkpoint(<<"pg_projector">>, P, 2),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"owned-b">>).

owner_after_restart() ->
    P = <<"owned">>,
    B = (event(<<"owned-b">>, <<"owned-b">>))#{partition_key => P},
    C = (event(<<"owned-c">>, <<"owned-c">>))#{partition_key => P},
    {ok, {ok, {retired, 7}}, _} = imboy_journal:transition_partition_owner(P, {active, 7}, {retired, 7}, 5000),
    {ok, {ok, {retired, 7}}, _} = imboy_journal:partition_owner(P, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 7}, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append(C),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append_if_owner(B, 7, 5000),
    {ok, {error, {sequence_reclaimed, 2}}, _} = imboy_journal:read_partition_page(P, 1, 10, 5000),
    {ok, {ok, {active, 9}}, _} = imboy_journal:transition_partition_owner(P, {retired, 7}, {active, 9}, 5000),
    {ok, {ok, duplicate, _, P, 2}, _} = imboy_journal:append_if_owner(B, 9, 5000),
    {ok, {ok, committed, _, P, 3}, _} = imboy_journal:append_if_owner(C, 9, 5000).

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

restore_env(Env) ->
    lists:foreach(
        fun
            ({Key, undefined}) -> application:unset_env(imboy_journal, Key);
            ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end,
        Env
    ).
