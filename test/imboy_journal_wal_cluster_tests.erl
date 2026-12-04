-module(imboy_journal_wal_cluster_tests).
-include_lib("eunit/include/eunit.hrl").

three_member_wal_checkpoint_and_follower_restart_test_() ->
    {timeout, 180, fun three_member_wal_checkpoint_and_follower_restart/0}.

three_member_wal_checkpoint_and_follower_restart() ->
    ok = ensure_distribution(),
    EnvKeys = [storage_engine, mode, ra_system, cluster_name, cluster_members,
               cluster_seed_node, cluster_bootstrap_timeout, data_dir,
               required_consumers, max_pending_payload_bytes, snapshot_interval,
               max_events, max_payload_bytes, max_read_page_size, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    ok = application:set_env(imboy_journal, storage_engine, wal),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_wal_cluster_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_wal_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-wal-cluster-" ++ Suffix),
    Peer1Name = list_to_atom("journal_wal_peer_a_" ++ Suffix),
    Peer2Name = list_to_atom("journal_wal_peer_b_" ++ Suffix),
    Peer1Dir = filename:join(BaseDir, "peer-a"),
    Peer2Dir = filename:join(BaseDir, "peer-b"),
    {ok, Peer1, Node1} = start_peer(Peer1Name),
    {ok, Peer2, Node2} = start_peer(Peer2Name),
    Members = [node(), Node1, Node2],
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(), Peer1Dir),
        ok = start_remote_journal(Node2, SystemName, ClusterName, Members, node(), Peer2Dir),
        ok = configure_local_journal(SystemName, ClusterName, Members, node(),
                                     filename:join(BaseDir, "local")),
        {ok, LocalSup} = imboy_journal_sup:start_link(),
        unlink(LocalSup),
        {ok, ServerId} = imboy_journal:server_id(),
        Event1 = event(<<"wal-cluster-event-1">>, <<"wal-cluster-key-1">>, <<"payload-one">>),
        Event2 = event(<<"wal-cluster-event-2">>, <<"wal-cluster-key-2">>, <<"payload-two">>),
        {ok, {ok, committed, <<"wal-cluster-event-1">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event1, 15000),
        {ok, {ok, committed, <<"wal-cluster-event-2">>, <<"conversation-1">>, 2}, _} =
            imboy_journal:append(Event2, 15000),
        {ok, {ok, [Event1, Event2]}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 15000),
        {ok, RaMembers, Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        %% No retention cursor may advance before the required consumer checkpoint.
        {ok, {ok, checkpointed, 2}, _} =
            imboy_journal:checkpoint(<<"pg_projector">>, <<"conversation-1">>, 2, 15000),
        %% Checkpoint emits the release-cursor effect. Do not assert that
        %% trigger_compaction creates a snapshot: Ra major compaction is not
        %% a snapshot trigger. Snapshot creation/reclamation has a separate test.
        {ok, {_Meta, []}, _} =
            ra:leader_query(ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]}, 5000),
        {ok, {error, {sequence_reclaimed, 2}}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        {ok, {_CheckpointMeta, 2}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),

        {FollowerPeer, FollowerName, FollowerNode, FollowerDir} =
            choose_follower(ClusterName, Leader, Peer1, Peer1Name, Node1, Peer1Dir,
                            Peer2, Peer2Name, Node2, Peer2Dir),
        ok = peer:stop(FollowerPeer),
        Event3 = event(<<"wal-cluster-event-3">>, <<"wal-cluster-key-3">>, <<"payload-three">>),
        {ok, {ok, committed, <<"wal-cluster-event-3">>, <<"conversation-1">>, 3}, _} =
            imboy_journal:append(Event3, 15000),

        {ok, RestartedPeer, RestartedNode} = start_peer(FollowerName),
        try
            ?assertEqual(FollowerNode, RestartedNode),
            ok = start_remote_journal(RestartedNode, SystemName, ClusterName, Members, node(),
                                      FollowerDir),
            ok = wait_for_member_on_cluster(ServerId, RestartedNode, 30000),
            {ok, {_RestartCheckpointMeta, 2}, _} =
                rpc:call(RestartedNode, imboy_journal, checkpoint_position,
                         [<<"pg_projector">>, <<"conversation-1">>], 10000),
            {ok, {error, {sequence_reclaimed, 2}}, _} =
                rpc:call(RestartedNode, imboy_journal, read_partition_page,
                         [<<"conversation-1">>, 1, 10, 10000], 15000),
            {ok, {ok, [Event3]}, _} =
                imboy_journal:read_partition_page(<<"conversation-1">>, 3, 10, 15000)
        after
            _ = try peer:stop(RestartedPeer) catch _:_ -> ok end
        end,
        stop_supervisor(LocalSup)
    after
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir),
        restore_env(OldEnv)
    end.

choose_follower(ClusterName, {ClusterName, Node1},
                _Peer1, _Peer1Name, Node1, _Peer1Dir, Peer2, Peer2Name, Node2, Peer2Dir) ->
    {Peer2, Peer2Name, Node2, Peer2Dir};
choose_follower(ClusterName, {ClusterName, _LeaderNode},
                Peer1, Peer1Name, Node1, Peer1Dir, _Peer2, _Peer2Name, _Node2, _Peer2Dir) ->
    {Peer1, Peer1Name, Node1, Peer1Dir};
choose_follower(_ClusterName, _Leader,
                Peer1, Peer1Name, Node1, Peer1Dir, _Peer2, _Peer2Name, _Node2, _Peer2Dir) ->
    {Peer1, Peer1Name, Node1, Peer1Dir}.

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start([imboy_journal_wal_cluster_test, shortnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> error({distribution_start_failed, Reason})
            end;
        _ -> ok
    end.

start_peer(Name) ->
    PathArgs = lists:append([["-pa", Path] || Path <- code:get_path()]),
    Args = ["-setcookie", atom_to_list(erlang:get_cookie())] ++ PathArgs,
    peer:start_link(#{name => Name, args => Args, wait_boot => 15000}).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    case rpc:call(Node, application, load, [imboy_journal]) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    ok = set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir),
    case rpc:call(Node, application, ensure_all_started, [imboy_journal], 30000) of
        {ok, _Apps} -> ok;
        Other -> error({remote_wal_journal_start_failed, Node, Other})
    end.

configure_local_journal(SystemName, ClusterName, Members, SeedNode, DataDir) ->
    case application:load(imboy_journal) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    set_journal_env(node(), SystemName, ClusterName, Members, SeedNode, DataDir).

set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    Env = [
        {mode, cluster},
        {storage_engine, wal},
        {required_consumers, [<<"pg_projector">>]},
        {max_pending_payload_bytes, 1048576},
        {snapshot_interval, 1},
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

trigger_compaction_all(ClusterName, Members) ->
    lists:foreach(
        fun(MemberNode) ->
            ServerId = {ClusterName, MemberNode},
            Result = case MemberNode =:= node() of
                true -> ra:trigger_compaction(ServerId);
                false -> rpc:call(MemberNode, ra, trigger_compaction, [ServerId], 10000)
            end,
            case Result of
                ok -> ok;
                Other -> error({trigger_compaction_failed, MemberNode, Other})
            end
        end,
        Members
    ),
    ok.

wait_for_all_member_snapshots(ClusterName, Members, MinimumIndex, Timeout) ->
    lists:foreach(
        fun(MemberNode) ->
            ServerId = {ClusterName, MemberNode},
            ok = wait_for_member_snapshot(ServerId, MemberNode, MinimumIndex, Timeout)
        end,
        Members
    ),
    ok.

wait_for_member_snapshot(ServerId, MemberNode, MinimumIndex, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_snapshot_until(ServerId, MemberNode, MinimumIndex, Deadline).

wait_for_member_snapshot_until(ServerId, MemberNode, MinimumIndex, Deadline) ->
    Result = case MemberNode =:= node() of
        true -> ra:member_overview(ServerId, 5000);
        false -> rpc:call(MemberNode, ra, member_overview, [ServerId, 5000], 6000)
    end,
    case Result of
        {ok, #{log := #{snapshot_index := Index}}, _Leader}
            when is_integer(Index), Index >= MinimumIndex -> ok;
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(100),
                    wait_for_member_snapshot_until(ServerId, MemberNode, MinimumIndex, Deadline);
                false ->
                    error({snapshot_timeout, MemberNode, MinimumIndex, Result})
            end
    end.

wait_for_member_on_cluster(ServerId, MemberNode, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline).

wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline) ->
    MemberServerId = {element(1, ServerId), MemberNode},
    LocalMembership = ra:members(ServerId),
    RemoteOverview = rpc:call(MemberNode, ra, member_overview, [MemberServerId, 5000], 6000),
    Ready = case {LocalMembership, RemoteOverview} of
        {{ok, Members, _Leader}, {ok, _Overview, _RemoteLeader}} ->
            lists:member(MemberServerId, Members);
        _ ->
            false
    end,
    case Ready of
        true ->
            ok;
        false ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(200),
                    wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline);
                false ->
                    error({member_rejoin_timeout, MemberNode, LocalMembership, RemoteOverview})
            end
    end.

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} -> ok
    after 5000 -> error(supervisor_shutdown_timeout)
    end.

restore_env(Env) ->
    lists:foreach(
        fun
            ({Key, undefined}) -> application:unset_env(imboy_journal, Key);
            ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end,
        Env
    ).

event(EventId, IdempotencyKey, Payload) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => Payload
    }.
