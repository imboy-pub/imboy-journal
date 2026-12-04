-module(imboy_journal_cluster_mode_tests).
-include_lib("eunit/include/eunit.hrl").

cluster_mode_bootstraps_and_keeps_quorum_test_() ->
    {timeout, 120, fun cluster_mode_bootstraps_and_keeps_quorum/0}.

cluster_mode_bootstraps_and_keeps_quorum() ->
    ok = ensure_distribution(),
    EnvKeys = [storage_engine, mode, ra_system, cluster_name, cluster_members,
               cluster_seed_node, cluster_bootstrap_timeout, data_dir,
               max_events, max_payload_bytes, max_read_page_size, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    ok = application:set_env(imboy_journal, storage_engine, legacy),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_app_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_app_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-app-cluster-" ++ Suffix),
    Peer1Name = list_to_atom("journal_app_peer_a_" ++ Suffix),
    Peer2Name = list_to_atom("journal_app_peer_b_" ++ Suffix),
    {ok, Peer1, Node1} = start_peer(Peer1Name),
    {ok, Peer2, Node2} = start_peer(Peer2Name),
    Members = [node(), Node1, Node2],
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-a")),
        ok = start_remote_journal(Node2, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-b")),
        ok = configure_local_journal(SystemName, ClusterName, Members, node(),
                                     filename:join(BaseDir, "local")),
        {ok, _LocalSup} = imboy_journal_sup:start_link(),
        unlink(whereis(imboy_journal_sup)),
        {ok, ServerId} = imboy_journal:server_id(),
        Event1 = event(<<"app-cluster-event-1">>, <<"app-cluster-key-1">>),
        {ok, {ok, committed, <<"app-cluster-event-1">>, <<"conversation-1">>, 1}, _Leader1} =
            imboy_journal:append(Event1, 15000),
        {ok, RaMembers, Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        {LeaderPeer, LeaderNode} =
            case Leader of
                {ClusterName, Node1} -> {Peer1, Node1};
                {ClusterName, Node2} -> {Peer2, Node2};
                {ClusterName, _LocalNode} ->
                    ok = ra:transfer_leadership(ServerId, {ClusterName, Node1}, 15000),
                    {Peer1, Node1}
            end,
        ok = peer:stop(LeaderPeer),
        {ok, _MembersAfterElection, NewLeader} = wait_for_new_leader(ServerId, LeaderNode, 30000),
        ?assertNotEqual({ClusterName, LeaderNode}, NewLeader),
        Event2 = event(<<"app-cluster-event-2">>, <<"app-cluster-key-2">>),
        {ok, {ok, committed, <<"app-cluster-event-2">>, <<"conversation-1">>, 2}, _Leader2} =
            imboy_journal:append(Event2, 15000),
        RemainingPeer = case LeaderNode of Node1 -> Peer2; Node2 -> Peer1 end,
        ok = peer:stop(RemainingPeer),
        timer:sleep(1000),
        Event3 = event(<<"app-cluster-event-3">>, <<"app-cluster-key-3">>),
        NoQuorumResult = imboy_journal:append(Event3, 2000),
        ?assertNotMatch({ok, {ok, committed, _, _, _}, _}, NoQuorumResult),
        ?assertEqual({ok, ServerId}, imboy_journal:server_id())
    after
        _ = try
                case whereis(imboy_journal_sup) of
                    SupPid when is_pid(SupPid) -> stop_supervisor(SupPid);
                    _ -> ok
                end
            catch _:_ -> ok end,
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir),
        restore_env(OldEnv)
    end.

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} -> ok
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

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start([imboy_journal_app_cluster_test, shortnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> error({distribution_start_failed, Reason})
            end;
        _ ->
            ok
    end.

start_peer(Name) ->
    PathArgs = lists:append([["-pa", Path] || Path <- code:get_path()]),
    Args = ["-setcookie", atom_to_list(erlang:get_cookie())] ++ PathArgs,
    peer:start_link(#{name => Name, args => Args, wait_boot => 15000}).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    ok = rpc:call(Node, application, load, [imboy_journal]),
    ok = set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir),
    case rpc:call(Node, application, ensure_all_started, [imboy_journal], 20000) of
        {ok, _Apps} -> ok;
        Other -> error({remote_journal_start_failed, Node, Other})
    end.

configure_local_journal(SystemName, ClusterName, Members, SeedNode, DataDir) ->
    ok = application:load(imboy_journal),
    set_journal_env(node(), SystemName, ClusterName, Members, SeedNode, DataDir).

set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    Env = [
        {mode, cluster},
        {ra_system, SystemName},
        {cluster_name, ClusterName},
        {cluster_members, Members},
        {cluster_seed_node, SeedNode},
        {cluster_bootstrap_timeout, 30000},
        {data_dir, DataDir},
        {max_events, 1000},
        {max_payload_bytes, 4096},
        {max_read_page_size, 100},
        {default_timeout, 5000}
    ],
    lists:foreach(
        fun({Key, Value}) ->
            ok = rpc:call(Node, application, set_env, [imboy_journal, Key, Value])
        end,
        Env
    ),
    ok.

wait_for_new_leader(ServerId, OldLeader, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_new_leader_until(ServerId, OldLeader, Deadline).

wait_for_new_leader_until(ServerId, OldLeader, Deadline) ->
    case ra:members(ServerId) of
        {ok, Members, Leader} when Leader =/= undefined, Leader =/= OldLeader ->
            {ok, Members, Leader};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(200),
                    wait_for_new_leader_until(ServerId, OldLeader, Deadline);
                false ->
                    error({leader_election_timeout, OldLeader,
                           ra:members(ServerId),
                           [{N, net_adm:ping(N)} || N <- nodes()]})
            end
    end.

event(EventId, IdempotencyKey) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
