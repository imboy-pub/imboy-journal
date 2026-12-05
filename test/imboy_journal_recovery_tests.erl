-module(imboy_journal_recovery_tests).
-include_lib("eunit/include/eunit.hrl").

%% Three actual peer VMs, real Ra files, and a controller outside the cluster.
%% Recovery must work with the seed absent, without re-creating membership.
three_vms_recover_with_seed_absent_test_() ->
    {timeout, 150, fun three_vms_recover_with_seed_absent/0}.

three_vms_recover_with_seed_absent() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    Names = [list_to_atom("journal_recovery_" ++ N ++ "_" ++ Suffix)
             || N <- ["a", "b", "c"]],
    Dir = filename:join("/tmp", "journal-recovery-" ++ Suffix),
    Paths = [filename:join(Dir, N) || N <- ["a", "b", "c"]],
    System = list_to_atom("journal_recovery_system_" ++ Suffix),
    Cluster = list_to_atom("journal_recovery_cluster_" ++ Suffix),
    ok = application:set_env(imboy_journal, storage_engine, legacy),
    with_peers(Names, fun(Initial) ->
        Nodes = [N || {_, N} <- Initial],
        Seed = lists:nth(3, Nodes),
        Config = #{system => System, cluster => Cluster, members => Nodes, seed => Seed},
        try
            lists:foreach(fun({{_, N}, P}) -> start_journal(N, P, Config, true) end,
                          lists:zip(Initial, Paths)),
            [NodeA, NodeB, NodeC] = Nodes,
            Server = {Cluster, NodeA},
            Event1 = event(<<"before-vm-restart">>),
            ?assertMatch({ok, {ok, committed, _, _, 1}, _},
                         imboy_journal:append(Server, Event1, 15000)),
            Uids = [rpc:call(N, ra_directory, uid_of, [System, Cluster]) || N <- Nodes],
            ?assert(lists:all(fun is_binary/1, Uids)),
            lists:foreach(fun({P, _}) -> ok = peer:stop(P) end, Initial),
            %% Start only the two non-seed VMs from their original disks.
            with_peers(lists:sublist(Names, 2), fun([{_, RecoveredA}, {_, RecoveredB}]) ->
                ?assertEqual([NodeA, NodeB], [RecoveredA, RecoveredB]),
                [PathA, PathB, PathC] = Paths,
                start_journal(NodeA, PathA, Config, false),
                start_journal(NodeB, PathB, Config, false),
                ?assertMatch({ok, {_, {ok, _}}, _},
                             imboy_journal:get_event(Server, <<"before-vm-restart">>, 15000)),
                ?assertMatch({ok, {ok, committed, _, _, 2}, _},
                             imboy_journal:append(Server, event(<<"seed-is-offline">>), 15000)),
                with_peers([lists:nth(3, Names)], fun([{_, RecoveredC}]) ->
                    ?assertEqual(NodeC, RecoveredC),
                    start_journal(NodeC, PathC, Config, false),
                    ?assertEqual(Uids, [rpc:call(N, ra_directory, uid_of,
                                               [System, Cluster]) || N <- Nodes]),
                    ?assertMatch({ok, {_, {ok, _}}, _},
                                 imboy_journal:get_event({Cluster, NodeC},
                                                        <<"seed-is-offline">>, 15000)),
                    ?assertMatch({ok, {ok, committed, _, _, 3}, _},
                                 imboy_journal:append({Cluster, NodeC},
                                                      event(<<"all-members-recovered">>), 15000))
                end)
            end)
        after
            _ = file:del_dir_r(Dir)
        end
    end).

with_peers([], Fun) -> Fun([]);
with_peers([Name | Rest], Fun) ->
    Paths = lists:append([["-pa", P] || P <- code:get_path()]),
    Args = ["+S", "2:2", "+SDcpu", "1", "+SDio", "1",
            "-setcookie", atom_to_list(erlang:get_cookie())] ++ Paths,
    {ok, Peer, Node} = peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true, connection => standard_io, args => Args, wait_boot => 15000}),
    try
        with_peers(Rest, fun(Tail) -> Fun([{Peer, Node} | Tail]) end)
    after
        _ = try peer:stop(Peer) catch _:_ -> ok end
    end.

start_journal(Node, DataDir, #{system := System, cluster := Cluster,
                              members := Members, seed := Seed}, Bootstrap) ->
    ok = rpc:call(Node, application, load, [imboy_journal]),
    Env = [{mode, cluster}, {ra_system, System}, {cluster_name, Cluster},
           {data_dir, DataDir}, {cluster_members, Members},
           {cluster_seed_node, Seed}, {cluster_allow_bootstrap, Bootstrap},
           {cluster_bootstrap_timeout, 30000}],
    lists:foreach(fun({K, V}) ->
        ok = rpc:call(Node, application, set_env, [imboy_journal, K, V])
    end, Env),
    ?assertMatch({ok, _}, rpc:call(Node, application, ensure_all_started,
                                  [imboy_journal], 40000)),
    ok.

distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            {ok, _} = net_kernel:start(['journal_recovery_controller@127.0.0.1', longnames]),
            ok;
        _ -> ok
    end.

event(Id) ->
    #{event_id => Id, idempotency_key => Id, partition_key => <<"recovery">>,
      schema_version => 1, event_type => <<"message.created">>, payload => <<"ciphertext">>}.
