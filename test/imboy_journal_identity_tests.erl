-module(imboy_journal_identity_tests).
-include_lib("eunit/include/eunit.hrl").

missing_identity_never_bootstraps_over_acknowledged_log_test_() ->
    {timeout, 30, fun missing_identity_never_bootstraps_over_acknowledged_log/0}.

missing_identity_never_bootstraps_over_acknowledged_log() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    {ok, _} = application:ensure_all_started(ra),
    System = imboy_journal_identity_test_system,
    Cluster = imboy_journal_identity_test_cluster,
    Dir = filename:join("/tmp", "journal-identity-" ++ integer_to_list(erlang:unique_integer([positive]))),
    Env = [{mode, single}, {ra_system, System}, {cluster_name, Cluster}, {data_dir, Dir},
           {disk_guard_enabled, false}, {max_payload_bytes, 1048576}, {max_events, 100}],
    Original = [{K, application:get_env(imboy_journal, K)} || {K, _} <- Env],
    lists:foreach(fun({K, V}) -> application:set_env(imboy_journal, K, V) end, Env),
    Event = #{event_id => <<"ack-before-identity-loss">>, idempotency_key => <<"stable-key">>,
              partition_key => <<"p">>, schema_version => 1,
              event_type => <<"message.created">>, payload => <<"opaque-ciphertext">>},
    try
        {ok, Sup1} = start_sup(),
        ?assertMatch({ok, {ok, committed, _, _, 1}, _}, imboy_journal:append(Event, 5000)),
        Uid = ra_directory:uid_of(System, Cluster),
        ?assert(is_binary(Uid)),
        stop_sup(Sup1),
        ok = ra_system:stop(System),
        %% Simulate a durable empty/missing names mapping, keeping the real
        %% acknowledged Ra WAL and server configuration on disk untouched.
        NamesFile = filename:join([Dir, "ra", "names.dets"]),
        ok = edit_identity(NamesFile, fun(Table) -> dets:delete(Table, Cluster) end),
        ?assertMatch(
            {error, {shutdown, {failed_to_start_child, imboy_journal_cluster,
                               existing_store_missing_identity}}}, start_sup()),
        %% No Ra system may start before refusal: Ra WAL recovery skips records
        %% with missing identities and could erase the very data being guarded.
        ?assertEqual(undefined, ra_system:fetch(System)),
        ?assertEqual(false, imboy_journal_cluster:admission_ready(Cluster)),
        ?assertMatch({error, _}, imboy_journal:append(Event, 100)),
        %% A controlled repair with the original UID proves the failed restart
        %% neither created a new empty identity nor erased acknowledged payloads.
        ok = edit_identity(NamesFile, fun(Table) -> dets:insert(Table, {Cluster, Uid}) end),
        {ok, Sup2} = start_sup(),
        {ok, {ok, Stored}, _} = imboy_journal:get_event(<<"ack-before-identity-loss">>, 5000),
        ?assertEqual(Event#{partition_seq => 1}, Stored),
        ?assertMatch({ok, {ok, duplicate, <<"ack-before-identity-loss">>, <<"p">>, 1}, _},
                     imboy_journal:append(Event, 5000)),
        stop_sup(Sup2)
    after
        case whereis(imboy_journal_sup) of undefined -> ok; Pid -> stop_sup(Pid) end,
        _ = try ra_system:stop(System) catch _:_ -> ok end,
        lists:foreach(fun
            ({K, undefined}) -> application:unset_env(imboy_journal, K);
            ({K, {ok, V}}) -> application:set_env(imboy_journal, K, V)
        end, Original),
        _ = file:del_dir_r(Dir)
    end.

start_sup() ->
    Owner = self(),
    Tag = make_ref(),
    {Pid, Ref} = spawn_monitor(fun() ->
        process_flag(trap_exit, true),
        Result = imboy_journal_sup:start_link(),
        case Result of {ok, Sup} -> unlink(Sup); _ -> ok end,
        Owner ! {Tag, Result}
    end),
    receive
        {Tag, Result} -> erlang:demonitor(Ref, [flush]), Result;
        {'DOWN', Ref, process, Pid, Reason} -> error({start_worker_failed, Reason})
    after 10000 -> error(start_timeout)
    end.

stop_sup(Sup) ->
    gen_server:stop(Sup, shutdown, 5000).

edit_identity(File, Fun) ->
    Table = imboy_journal_identity_test_edit,
    {ok, Table} = dets:open_file(Table, [{file, File}, {repair, false}]),
    try
        ok = Fun(Table),
        dets:sync(Table)
    after dets:close(Table)
    end.
