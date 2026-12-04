-module(imboy_journal_wal_cluster_tests).
-include_lib("eunit/include/eunit.hrl").

three_member_wal_checkpoint_and_failover_test_() ->
    {timeout, 180, fun three_member_wal_checkpoint_and_failover/0}.

three_member_wal_checkpoint_and_failover() ->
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
        {LeaderPeer, LeaderNode, FollowerPeer, FollowerNode} =
            choose_leader_and_follower(ClusterName, Leader, Node1, Node2, Peer1, Peer2),
        ok = ra:trigger_compaction(ServerId),
        ok = wait_for_member_snapshot(ServerId, node(), 2, 20000),
        {ok, {ok, checkpointed, 2}, _} =
            imboy_journal:checkpoint(<<"pg_projector">>, <<"conversation-1">>, 2, 15000),
        ok = ra:trigger_compaction(ServerId),
        ok = wait_for_member_snapshot(ServerId, node(), 4, 20000),
        {ok, {_Meta, []}, _} =
            ra:leader_query(ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]}, 5000),
        {ok, {error, {sequence_reclaimed, 2}}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        %% A committed append after retention compaction must still replicate.
        Event3 = event(<<"wal-cluster-event-3">>, <<"wal-cluster-key-3">>, <<"payload-three">>),
        {ok, {ok, committed, <<"wal-cluster-event-3">>, <<"conversation-1">>, 3}, _} =
            imboy_journal:append(Event3, 15000),
        %% Stop the current leader; the remaining two members must elect and continue.
        ok = peer:stop(LeaderPeer),
        {ok, _NewMembers, NewLeader} = wait_for_new_leader(ServerId, LeaderNode, 20000),
        ?assertNotEqual({ClusterName, LeaderNode}, NewLeader),
        Event4 = event(<<"wal-cluster-event-4">>, <<"wal-cluster-key-4">>, <<"payload-four">>),
        {ok, {ok, committed, <<"wal-cluster-event-4">>, <<"conversation-1">>, 4}, _} =
            imboy_journal:append(Event4, 15000),
        ?assert(is_pid(whereis(imboy_journal_cluster))),
        %% The follower remains a voter; after restart it must recover its local Ra state.
        {ok, RestartedPeer, RestartedNode} = start_peer(FollowerNode),
        ok = start_remote_journal(RestartedNode, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, peer_dir(FollowerNode, Node1, BaseDir))),
        ok = wait_for_member_on_cluster(ServerId, RestartedNode, 20000),
        {ok, {ok, [Event3, Event4]}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 3, 10, 15000),
        stop_supervisor(LocalSup),
        _ = RestartedPeer,
        _ = FollowerPeer
    after
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir),
        restore_env(OldEnv)
    end.

choose_leader_and_follower(ClusterName, {ClusterName, Node1}, Node1, Node2, Peer1, Peer2) ->
    {Peer1, Node1, Peer2, Node2};
choose_leader_and_follower(ClusterName, {ClusterName, Node2}, Node1, Node2, Peer1, Peer2) ->
    {Peer2, Node2, Peer1, Node1};
choose_leader_and_follower(ClusterName, {ClusterName, _LocalNode}, Node1, Node2, Peer1, Peer2) ->
    {undefined, node(), Peer1, Node1}.

peer_dir(Node, Node1, BaseDir) when Node =:= Node1 -> "peer-a";
peer_dir(_Node, _Node1, _BaseDir) -> "peer-b".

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
    ok = rpc:call(Node, application, load, [imboy_journal]),
    ok = set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir),
    case rpc:call(Node, application, ensure_all_started, [imboy_journal], 30000) of
        {ok, _Apps} -> ok;
        Other -> error({remote_wal_journal_start_failed, Node, Other})
    end.

configure_local_journal(SystemName, ClusterName, Members, SeedNode, DataDir) ->
    ok = application:load(imboy_journal),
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

wait_for_new_leader(ServerId, OldLeaderNode, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_new_leader_until(ServerId, OldLeaderNode, Deadline).

wait_for_new_leader_until(ServerId, OldLeaderNode, Deadline) ->
    case ra:members(ServerId) of
        {ok, Members, {_, NewLeaderNode}} when NewLeaderNode =/= OldLeaderNode ->
            {ok, Members, {element(1, ServerId), NewLeaderNode}};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true -> timer:sleep(200), wait_for_new_leader_until(ServerId, OldLeaderNode, Deadline);
                false -> error({leader_election_timeout, OldLeaderNode})
            end
    end.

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
                true -> timer:sleep(100), wait_for_member_snapshot_until(ServerId, MemberNode, MinimumIndex, Deadline);
                false -> error({snapshot_timeout, MemberNode, MinimumIndex, Result})
            end
    end.

wait_for_member_on_cluster(ServerId, MemberNode, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline).

wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline) ->
    case ra:members(ServerId) of
        {ok, Members, _Leader} ->
            case lists:member({element(1, ServerId), MemberNode}, Members) of
                true -> ok;
                false ->
                    Remaining = Deadline - erlang:monotonic_time(millisecond),
                    case Remaining > 0 of
                        true -> timer:sleep(200), wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline);
                        false -> error({member_rejoin_timeout, MemberNode})
                    end
            end;
        _ ->
            timer:sleep(200),
            wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline)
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
