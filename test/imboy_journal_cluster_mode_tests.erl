-module(imboy_journal_cluster_mode_tests).
-include_lib("eunit/include/eunit.hrl").

cluster_mode_bootstraps_and_keeps_quorum_test_() ->
    {timeout, 120, fun cluster_mode_bootstraps_and_keeps_quorum/0}.

cluster_mode_bootstraps_and_keeps_quorum() ->
    ok = ensure_distribution(),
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
        {ok, _StartedApps} = application:ensure_all_started(imboy_journal),
        {ok, ServerId} = imboy_journal:server_id(),
        Event1 = event(<<"app-cluster-event-1">>, <<"app-cluster-key-1">>),
        {ok, {ok, committed, <<"app-cluster-event-1">>, <<"conversation-1">>, 1}, _Leader1} =
            imboy_journal:append(Event1, 15000),
        {ok, RaMembers, Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        FollowerPeer =
            case Leader of
                {ClusterName, Node1} -> Peer2;
                _ -> Peer1
            end,
        ok = peer:stop(FollowerPeer),
        timer:sleep(1000),
        Event2 = event(<<"app-cluster-event-2">>, <<"app-cluster-key-2">>),
        {ok, {ok, committed, <<"app-cluster-event-2">>, <<"conversation-1">>, 2}, _Leader2} =
            imboy_journal:append(Event2, 15000),
        ?assertEqual({ok, ServerId}, imboy_journal:server_id())
    after
        _ = try application:stop(imboy_journal) catch _:_ -> ok end,
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir)
    end.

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

event(EventId, IdempotencyKey) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
