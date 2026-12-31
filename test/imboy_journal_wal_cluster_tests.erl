-module(imboy_journal_wal_cluster_tests).
-include_lib("eunit/include/eunit.hrl").

three_member_wal_checkpoint_and_follower_restart_test_() ->
    {timeout, 180, fun three_member_wal_checkpoint_and_follower_restart/0}.

three_member_wal_checkpoint_and_follower_restart() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    {ok, _} = application:ensure_all_started(ra),
    EnvKeys = [mode, ra_system, cluster_name, cluster_members,
               cluster_seed_node, cluster_bootstrap_timeout, cluster_allow_bootstrap, data_dir,
               required_consumers, max_pending_payload_bytes, snapshot_interval,
               max_events, max_payload_bytes, max_read_page_size, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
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
        {ok, _LocalSup} = imboy_journal_sup:start_link(),
        unlink(whereis(imboy_journal_sup)),
        {ok, ServerId} = imboy_journal:server_id(),
        %% Verify every member persisted the same cluster identity before
        %% exercising a full BEAM restart.
        ok = assert_member_identity(node(), ClusterName, SystemName, Members,
                                    filename:join(BaseDir, "local")),
        ok = assert_member_identity(Node1, ClusterName, SystemName, Members, Peer1Dir),
        ok = assert_member_identity(Node2, ClusterName, SystemName, Members, Peer2Dir),
        Tenant = <<"cluster-test">>,
        Member = #{version => 1, status => active, muted_until_ms => 0},
        {ok, {ok, _}, _} = imboy_journal:activate_group_baseline(19, Tenant, 1, 0, #{101 => Member}, 15000),
        {ok, ok, _} = imboy_journal:record_personal_group_scope(Tenant, 19, 1, 15000),
        {ok, ok, _} = imboy_journal:bind_group_moderation_roles(Tenant, 19, 1, #{101 => {1, 5}}, 15000),
        {ok, {ok, committed, ModeId, <<"c2gctl:19">>, 1}, _} =
            imboy_journal:enable_group_encryption(Tenant, 19, 1, 101, 15000),
        Event1 = event(<<"wal-cluster-event-1">>, <<"wal-cluster-key-1">>, <<"payload-one">>),
        Event2 = event(<<"wal-cluster-event-2">>, <<"wal-cluster-key-2">>, <<"payload-two">>),
        {ok, {ok, committed, <<"wal-cluster-event-1">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event1, 15000),
        {ok, {ok, committed, <<"wal-cluster-event-2">>, <<"conversation-1">>, 2}, _} =
            imboy_journal:append(Event2, 15000),
        ExpectedPage = [Event1#{partition_seq => 1}, Event2#{partition_seq => 2}],
        {ok, {ok, ExpectedPage}, _} =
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
            %% A returning member recovers from its own directory. It never
            %% needs bootstrap authorization to rejoin.
            ok = start_remote_journal(RestartedNode, SystemName, ClusterName, Members, node(),
                                      FollowerDir, false),
            ok = wait_for_member_on_cluster(ServerId, RestartedNode, 30000),
            {ok, {_RestartCheckpointMeta, 2}, _} =
                rpc:call(RestartedNode, imboy_journal, checkpoint_position,
                         [<<"pg_projector">>, <<"conversation-1">>], 10000),
            {ok, {error, {sequence_reclaimed, 2}}, _} =
                rpc:call(RestartedNode, imboy_journal, read_partition_page,
                         [<<"conversation-1">>, 1, 10, 10000], 15000),
            {ok, {ok, duplicate, ModeId, <<"c2gctl:19">>, 1}, _} =
                rpc:call(RestartedNode, imboy_journal, enable_group_encryption,
                         [Tenant, 19, 1, 101, 10000], 15000),
            {ok, {ok, [#{event_id := ModeId, payload := <<19:64,1:64,101:64>>}]}, _} =
                imboy_journal:read_partition_page(<<"c2gctl:19">>, 1, 10, 15000),
            ExpectedThird = Event3#{partition_seq => 3},
            {ok, {ok, [ExpectedThird]}, _} =
                imboy_journal:read_partition_page(<<"conversation-1">>, 3, 10, 15000)
        after
            _ = try peer:stop(RestartedPeer) catch _:_ -> ok end
        end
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

seed_recovers_original_wal_with_two_live_peers_test_() ->
    {timeout, 90, fun seed_recovers_original_wal_with_two_live_peers/0}.

seed_recovers_original_wal_with_two_live_peers() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    {ok, _} = application:ensure_all_started(ra),
    Suffix = os:getpid() ++ "_" ++ integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("seed_recovery_system_" ++ Suffix),
    Cluster = list_to_atom("seed_recovery_cluster_" ++ Suffix),
    Dir = filename:join("/tmp", "journal-seed-recovery-" ++ Suffix),
    Name = list_to_atom("journal_seed_" ++ Suffix),
    {ok, OriginalPeer, Seed} = start_peer(Name),
    unlink(OriginalPeer),
    {ok, PeerB, B} = start_peer(list_to_atom("journal_b_" ++ Suffix)),
    {ok, PeerC, C} = start_peer(list_to_atom("journal_c_" ++ Suffix)),
    Members = [Seed,B,C],
    SeedDir = filename:join(Dir,"seed"),
    try
        ok = start_remote_journal(B, System, Cluster, Members, Seed, filename:join(Dir,"b")),
        ok = start_remote_journal(C, System, Cluster, Members, Seed, filename:join(Dir,"c")),
        ok = start_remote_journal(Seed, System, Cluster, Members, Seed, SeedDir),
        Uid = rpc:call(Seed, ra_directory, uid_of, [System, {Cluster,Seed}]),
        ?assert(is_binary(Uid)),
        Event = event(<<"before-seed-halt">>, <<"seed-retry-id">>, <<"opaque">>),
        {ok, {ok, committed, _, _, 1}, _} = rpc:call(Seed, imboy_journal, append, [Event,5000]),
        Ref = erlang:monitor(process, OriginalPeer),
        ok = erpc:cast(Seed, erlang, halt, [137, [{flush,false}]]),
        receive {'DOWN',Ref,process,OriginalPeer,_} -> ok after 10000 -> error(seed_not_down) end,
        {ok, Restarted, Seed} = start_peer(Name),
        try
            %% A missing Ra UID must be detected before opening its WAL.
            Names = filename:join([SeedDir,"ra","names.dets"]),
            ok = file:rename(Names, Names ++ ".hold"),
            ok = rpc:call(Seed, application, load, [imboy_journal]),
            ok = set_journal_env(Seed, System, Cluster, Members, Seed, SeedDir, false),
            ?assertMatch({error, {imboy_journal, {{shutdown, {failed_to_start_child,
                imboy_journal_cluster, existing_store_missing_identity}},_}}},
                rpc:call(Seed, application, ensure_all_started, [imboy_journal])),
            ?assertEqual(undefined, rpc:call(Seed, ra_system, fetch, [System])),
            ok = file:rename(Names ++ ".hold", Names),
            ok = start_remote_journal(Seed, System, Cluster, Members, Seed, SeedDir, false),
            ?assertEqual(Uid, rpc:call(Seed, ra_directory, uid_of, [System,{Cluster,Seed}])),
            Expected = Event#{partition_seq => 1},
            {ok, {ok, [Expected]}, _} = rpc:call(Seed, imboy_journal, read_partition_page,
                                                 [<<"conversation-1">>,1,10,10000], 15000),
            {ok, {ok, duplicate,_,_,1}, _} = rpc:call(Seed, imboy_journal, append, [Event,5000])
        after
            try peer:stop(Restarted) catch exit:_ -> ok end
        end
    after
        try peer:stop(OriginalPeer) catch exit:_ -> ok end,
        try peer:stop(PeerB) catch exit:_ -> ok end,
        try peer:stop(PeerC) catch exit:_ -> ok end,
        file:del_dir_r(Dir)
    end.

assert_member_identity(MemberNode, ClusterName, SystemName, Members, DataDir) ->
    Path = filename:join([filename:absname(DataDir), "identity",
                           atom_to_list(ClusterName) ++ ".term"]),
    {ok, Bin} = rpc:call(MemberNode, file, read_file, [Path], 5000),
    Identity = binary_to_term(Bin, [safe]),
    ?assertEqual(SystemName, maps:get(system, Identity)),
    ?assertEqual(ClusterName, maps:get(cluster, Identity)),
    ?assertEqual({ClusterName, MemberNode}, maps:get(server_id, Identity)),
    ?assertEqual(lists:sort(Members), lists:sort(maps:get(members, Identity))),
    Uid = maps:get(uid, Identity),
    ?assert(is_binary(Uid)),
    ?assertEqual(Uid, rpc:call(MemberNode, ra_directory, uid_of,
                               [SystemName, {ClusterName, MemberNode}], 5000)),
    ok.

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
            case net_kernel:start(['imboy_journal_wal_cluster_test@127.0.0.1', longnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> error({distribution_start_failed, Reason})
            end;
        _ -> ok
    end.

start_peer(Name) ->
    PathArgs = lists:append([["-pa", Path] || Path <- code:get_path()]),
    Args = ["+S", "2:2", "+SDcpu", "1", "+SDio", "1",
            "-setcookie", atom_to_list(erlang:get_cookie())] ++ PathArgs,
    peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true,
                      connection => standard_io, args => Args, wait_boot => 15000}).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir, true).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Bootstrap) ->
    case rpc:call(Node, application, load, [imboy_journal]) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    ok = set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Bootstrap),
    case rpc:call(Node, application, ensure_all_started, [imboy_journal], 30000) of
        {ok, _Apps} -> ok;
        Other -> error({remote_wal_journal_start_failed, Node, Other})
    end.

configure_local_journal(SystemName, ClusterName, Members, SeedNode, DataDir) ->
    case application:load(imboy_journal) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    set_journal_env(node(), SystemName, ClusterName, Members, SeedNode, DataDir, true).

set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Bootstrap) ->
    Env = [
        {mode, cluster},
        {required_consumers, [<<"pg_projector">>]},
        {max_pending_payload_bytes, 1048576},
        {snapshot_interval, 1},
        {ra_system, SystemName},
        {cluster_name, ClusterName},
        {cluster_members, Members},
        {cluster_seed_node, SeedNode},
        {cluster_bootstrap_timeout, 30000},
        {cluster_allow_bootstrap, Bootstrap},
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
