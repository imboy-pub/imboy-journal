-module(imboy_journal_bootstrap_tests).
-include_lib("eunit/include/eunit.hrl").

-define(KEYS, [mode, ra_system, cluster_name, cluster_members, cluster_seed_node,
               cluster_bootstrap_timeout, cluster_allow_bootstrap, data_dir,
               required_consumers, max_pending_payload_bytes, snapshot_interval,
               max_events, max_payload_bytes, max_read_page_size, default_timeout,
               disk_guard_enabled]).

%%% Ra system scaffolding on a node that never became a member is not data:
%%% a fresh member may restart its application and still be bootstrapped.
fresh_member_restarts_before_bootstrap_test_() ->
    {timeout, 120, fun fresh_member_restarts_before_bootstrap/0}.

fresh_member_restarts_before_bootstrap() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    Old = snapshot_env(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_bootstrap_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_bootstrap_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-bootstrap-" ++ Suffix),
    {ok, Peer1, Node1} = start_peer(list_to_atom("journal_bootstrap_a_" ++ Suffix), []),
    {ok, Peer2, Node2} = start_peer(list_to_atom("journal_bootstrap_b_" ++ Suffix), []),
    Members = [node(), Node1, Node2],
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-a"), []),
        ok = start_remote_journal(Node2, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-b"), []),
        ?assertEqual(undefined, uid(Node1, SystemName, ClusterName)),
        ok = rpc:call(Node1, application, stop, [imboy_journal]),
        ?assertMatch({ok, _}, start_journal(Node1)),
        ok = configure_local(SystemName, ClusterName, Members, node(),
                             filename:join(BaseDir, "local"), []),
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, RaMembers, _Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        ?assert(is_binary(uid(Node1, SystemName, ClusterName)))
    after
        cleanup(SystemName, [Node1, Node2], [Peer1, Peer2], BaseDir, Old)
    end.

%%% Ra persists the seed's machine configuration on every member. A member
%%% configured differently would hold a store that disagrees with it forever.
bootstrap_requires_identical_member_configuration_test_() ->
    {timeout, 120, fun bootstrap_requires_identical_member_configuration/0}.

bootstrap_requires_identical_member_configuration() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    Old = snapshot_env(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_bootstrap_cfg_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_bootstrap_cfg_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-bootstrap-cfg-" ++ Suffix),
    {ok, Peer1, Node1} = start_peer(list_to_atom("journal_bootstrap_cfg_a_" ++ Suffix), []),
    {ok, Peer2, Node2} = start_peer(list_to_atom("journal_bootstrap_cfg_b_" ++ Suffix), []),
    Members = [node(), Node1, Node2],
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-a"), []),
        ok = start_remote_journal(Node2, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-b"), [{max_events, 500}]),
        ok = configure_local(SystemName, ClusterName, Members, node(),
                             filename:join(BaseDir, "local"), []),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 {cluster_bootstrap_config_mismatch, Node2}}}, _}}},
            application:ensure_all_started(imboy_journal)),
        %% Nothing was written on any member.
        assert_no_member_directory(node(), filename:join(BaseDir, "local")),
        assert_no_member_directory(Node1, filename:join(BaseDir, "peer-a")),
        assert_no_member_directory(Node2, filename:join(BaseDir, "peer-b"))
    after
        cleanup(SystemName, [Node1, Node2], [Peer1, Peer2], BaseDir, Old)
    end.

%%% A member that does not authorize bootstrap is never bootstrapped by the seed.
bootstrap_requires_every_member_authorization_test_() ->
    {timeout, 120, fun bootstrap_requires_every_member_authorization/0}.

bootstrap_requires_every_member_authorization() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    Old = snapshot_env(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_bootstrap_auth_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_bootstrap_auth_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-bootstrap-auth-" ++ Suffix),
    {ok, Peer1, Node1} = start_peer(list_to_atom("journal_bootstrap_auth_a_" ++ Suffix), []),
    {ok, Peer2, Node2} = start_peer(list_to_atom("journal_bootstrap_auth_b_" ++ Suffix), []),
    Members = [node(), Node1, Node2],
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-a"), []),
        ok = configure_remote(Node2, SystemName, ClusterName, Members, node(),
                              filename:join(BaseDir, "peer-b"),
                              [{cluster_allow_bootstrap, false}]),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 cluster_bootstrap_not_authorized}}, _}}},
            start_journal(Node2)),
        ok = configure_local(SystemName, ClusterName, Members, node(),
                             filename:join(BaseDir, "local"), []),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 {cluster_bootstrap_declined, Node2}}}, _}}},
            application:ensure_all_started(imboy_journal)),
        assert_no_member_directory(node(), filename:join(BaseDir, "local")),
        assert_no_member_directory(Node1, filename:join(BaseDir, "peer-a")),
        assert_no_member_directory(Node2, filename:join(BaseDir, "peer-b"))
    after
        cleanup(SystemName, [Node1, Node2], [Peer1, Peer2], BaseDir, Old)
    end.

%%% Hidden nodes are never introduced to each other automatically. Ra needs
%%% every member to reach every other member before the cluster is formed.
ensure_cluster_mesh_connects_every_member_test_() ->
    {timeout, 60, fun ensure_cluster_mesh_connects_every_member/0}.

ensure_cluster_mesh_connects_every_member() ->
    ok = ensure_distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    {ok, Peer1, Node1} = start_peer(list_to_atom("journal_mesh_a_" ++ Suffix), ["-hidden"]),
    {ok, Peer2, Node2} = start_peer(list_to_atom("journal_mesh_b_" ++ Suffix), ["-hidden"]),
    Members = [node(), Node1, Node2],
    try
        lists:foreach(fun(N) -> _ = rpc:call(N, erlang, node, []) end, [Node1, Node2]),
        ?assertNot(directly_connected(Node1, Node2)),
        ok = imboy_journal_cluster:ensure_cluster_mesh(Members, 5000),
        ?assertEqual([], [{A, B} || A <- Members, B <- Members, A =/= B,
                                  not directly_connected(A, B)])
    after
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end
    end.

ensure_cluster_mesh_fails_closed_for_unreachable_member_test() ->
    ok = ensure_distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    Missing = list_to_atom("journal_mesh_missing_" ++ Suffix ++ "@127.0.0.1"),
    ?assertMatch(
        {error, {cluster_distribution_mesh_incomplete, _}},
        imboy_journal_cluster:ensure_cluster_mesh([node(), Missing], 200)).

%%% The persisted member config binds a store to its voter set.
returning_member_rejects_changed_voter_set_test_() ->
    {timeout, 120, fun returning_member_rejects_changed_voter_set/0}.

returning_member_rejects_changed_voter_set() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    Old = snapshot_env(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_bootstrap_voters_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_bootstrap_voters_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-bootstrap-voters-" ++ Suffix),
    Peer1Dir = filename:join(BaseDir, "peer-a"),
    {ok, Peer1, Node1} = start_peer(list_to_atom("journal_bootstrap_voters_a_" ++ Suffix), []),
    {ok, Peer2, Node2} = start_peer(list_to_atom("journal_bootstrap_voters_b_" ++ Suffix), []),
    Members = [node(), Node1, Node2],
    Absent = list_to_atom("journal_absent_member_" ++ Suffix ++ "@127.0.0.1"),
    try
        ok = start_remote_journal(Node1, SystemName, ClusterName, Members, node(), Peer1Dir, []),
        ok = start_remote_journal(Node2, SystemName, ClusterName, Members, node(),
                                  filename:join(BaseDir, "peer-b"), []),
        ok = configure_local(SystemName, ClusterName, Members, node(),
                             filename:join(BaseDir, "local"), []),
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, RaMembers, _Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        Uid = uid(Node1, SystemName, ClusterName),
        ?assert(is_binary(Uid)),
        ok = rpc:call(Node1, application, stop, [imboy_journal]),
        ok = configure_remote(Node1, SystemName, ClusterName, [node(), Node1, Absent], node(),
                              Peer1Dir, []),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 {ra_member_config_mismatch, {ClusterName, Node1}}}}, _}}},
            start_journal(Node1)),
        ok = configure_remote(Node1, SystemName, ClusterName, Members, node(), Peer1Dir, []),
        {ok, _} = start_journal(Node1),
        ?assertEqual(Uid, uid(Node1, SystemName, ClusterName))
    after
        cleanup(SystemName, [Node1, Node2], [Peer1, Peer2], BaseDir, Old)
    end.

%% ---------- helpers ----------

uid(Node, SystemName, ClusterName) ->
    rpc:call(Node, ra_directory, uid_of, [SystemName, ClusterName], 5000).

directly_connected(NodeA, NodeB) ->
    Known = rpc:call(NodeA, erlang, nodes, []) ++ rpc:call(NodeA, erlang, nodes, [hidden]),
    lists:member(NodeB, Known).

%% Ra writes a member under <data dir>/ra/<uid>/. No such directory means that
%% nothing was ever persisted, whatever the state of the Ra system.
assert_no_member_directory(Node, DataDir) ->
    RaDir = filename:join(DataDir, "ra"),
    {ok, Entries} = rpc:call(Node, file, list_dir, [RaDir], 5000),
    MemberDirs = [E || E <- Entries, E =/= "wal",
                       rpc:call(Node, filelib, is_dir, [filename:join(RaDir, E)])],
    ?assertEqual([], MemberDirs).

start_journal(Node) ->
    rpc:call(Node, application, ensure_all_started, [imboy_journal], 30000).

snapshot_env() ->
    [{Key, application:get_env(imboy_journal, Key)} || Key <- ?KEYS].

restore_env(Old) ->
    lists:foreach(
        fun({Key, undefined}) -> application:unset_env(imboy_journal, Key);
           ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end, Old).

cluster_env(SystemName, ClusterName, Members, SeedNode, DataDir, Overrides) ->
    Base = [
        {mode, cluster},
        {ra_system, SystemName},
        {cluster_name, ClusterName},
        {cluster_members, Members},
        {cluster_seed_node, SeedNode},
        {cluster_bootstrap_timeout, 30000},
        {cluster_allow_bootstrap, true},
        {data_dir, DataDir},
        {required_consumers, [<<"pg_projector">>]},
        {max_pending_payload_bytes, 1048576},
        {snapshot_interval, 1000},
        {max_events, 1000},
        {max_payload_bytes, 4096},
        {max_read_page_size, 100},
        {default_timeout, 5000},
        {disk_guard_enabled, false}
    ],
    lists:foldl(fun({Key, Value}, Acc) -> lists:keystore(Key, 1, Acc, {Key, Value}) end,
                Base, Overrides).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Overrides) ->
    ok = configure_remote(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Overrides),
    case start_journal(Node) of
        {ok, _Apps} -> ok;
        Other -> error({remote_journal_start_failed, Node, Other})
    end.

configure_remote(Node, SystemName, ClusterName, Members, SeedNode, DataDir, Overrides) ->
    case rpc:call(Node, application, load, [imboy_journal]) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    lists:foreach(
        fun({Key, Value}) ->
            ok = rpc:call(Node, application, set_env, [imboy_journal, Key, Value])
        end,
        cluster_env(SystemName, ClusterName, Members, SeedNode, DataDir, Overrides)).

configure_local(SystemName, ClusterName, Members, SeedNode, DataDir, Overrides) ->
    case application:load(imboy_journal) of
        ok -> ok;
        {error, {already_loaded, imboy_journal}} -> ok
    end,
    lists:foreach(
        fun({Key, Value}) ->
            ok = application:set_env(imboy_journal, Key, Value)
        end,
        cluster_env(SystemName, ClusterName, Members, SeedNode, DataDir, Overrides)).

cleanup(SystemName, Nodes, Peers, Dir, Old) ->
    _ = try application:stop(imboy_journal) catch _:_ -> ok end,
    _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
    lists:foreach(
        fun(Node) ->
            _ = try rpc:call(Node, application, stop, [imboy_journal]) catch _:_ -> ok end,
            _ = try rpc:call(Node, ra_system, stop, [SystemName]) catch _:_ -> ok end
        end, Nodes),
    lists:foreach(fun(Peer) -> _ = try peer:stop(Peer) catch _:_ -> ok end end, Peers),
    _ = try file:del_dir_r(Dir) catch _:_ -> ok end,
    restore_env(Old),
    ok.

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start(['imboy_journal_bootstrap_test@127.0.0.1', longnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> error({distribution_start_failed, Reason})
            end;
        _ ->
            ok
    end.

start_peer(Name, ExtraArgs) ->
    PathArgs = lists:append([["-pa", Path] || Path <- code:get_path()]),
    Args = ["+S", "2:2", "+SDcpu", "1", "+SDio", "1",
            "-setcookie", atom_to_list(erlang:get_cookie())] ++ ExtraArgs ++ PathArgs,
    peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true,
                      connection => standard_io, args => Args, wait_boot => 15000}).
