-module(imboy_journal_cluster_tests).
-include_lib("eunit/include/eunit.hrl").

single_node_cluster_persists_across_system_restart_test_() ->
    {timeout, 30, fun single_node_cluster_persists_across_system_restart/0}.

single_node_cluster_persists_across_system_restart() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    DataDir = filename:join("/tmp", "imboy-journal-eunit-" ++ Suffix),
    SystemName = list_to_atom("imboy_journal_eunit_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_eunit_cluster_" ++ Suffix),
    EnvKeys = [mode, storage_engine, ra_system, cluster_name, data_dir,
               max_events, max_payload_bytes, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    ok = application:set_env(imboy_journal, mode, single),
    ok = application:set_env(imboy_journal, storage_engine, legacy),
    ok = application:set_env(imboy_journal, ra_system, SystemName),
    ok = application:set_env(imboy_journal, cluster_name, ClusterName),
    ok = application:set_env(imboy_journal, data_dir, DataDir),
    ok = application:set_env(imboy_journal, max_events, 100),
    ok = application:set_env(imboy_journal, max_payload_bytes, 1024),
    ok = application:set_env(imboy_journal, default_timeout, 5000),
    try
        {ok, Sup1} = imboy_journal_sup:start_link(),
        unlink(Sup1),
        {ok, ServerId} = imboy_journal:server_id(),
        Event = #{
            event_id => <<"event-1">>,
            idempotency_key => <<"producer-1">>,
            partition_key => <<"conversation-1">>,
            schema_version => 1,
            event_type => <<"message.created">>,
            payload => <<"ciphertext">>
        },
        {ok, {ok, committed, <<"event-1">>, <<"conversation-1">>, 1}, _Leader} =
            imboy_journal:append(Event),
        stop_supervisor(Sup1),
        ok = ra_system:stop(SystemName),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        ?assertEqual({ok, ServerId}, imboy_journal:server_id()),
        {ok, {_Meta, {ok, Stored}}, _Leader2} =
            imboy_journal:get_event(<<"event-1">>, 5000),
        ?assertEqual(Event#{partition_seq => 1}, Stored),
        {ok, {_PageMeta, [PageEvent]}, _PageLeader} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        ?assertEqual(<<"event-1">>, maps:get(event_id, PageEvent)),
        stop_supervisor(Sup2)
    after
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir),
        restore_env(OldEnv)
    end.

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} ->
            ok
    after 5000 ->
        error(supervisor_shutdown_timeout)
    end.

restore_env(Env) ->
    lists:foreach(
        fun
            ({Key, undefined}) -> application:unset_env(imboy_journal, Key);
            ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end,
        Env
    ).
