-module(imboy_journal_m02_leader_change_tests).
-include_lib("eunit/include/eunit.hrl").

%% The cluster scaffolding is shared with imboy_journal_retention_cluster_tests.
-export([ensure_distribution/0, start_peer/1, start_remote_journal/6, configure_local_journal/5,
         wait_for_leader/3, wait_for_new_leader/3]).

%% M02 fault-injection leg: WAL reads, idempotent retries, and new appends must
%% all survive a deliberate leadership transfer and a hard leader crash, using
%% the same public API consumers use (real three-member Ra cluster, no mocks).
leader_change_preserves_reads_and_receipts_test_() ->
    {timeout, 180, fun leader_change_preserves_reads_and_receipts/0}.

leader_change_preserves_reads_and_receipts() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    ok = ensure_distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_m02_lc_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_m02_lc_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-m02-leader-change-" ++ Suffix),
    PeerAName = list_to_atom("journal_m02_lc_a_" ++ Suffix),
    PeerBName = list_to_atom("journal_m02_lc_b_" ++ Suffix),
    {ok, PeerA, NodeA} = start_peer(PeerAName),
    {ok, PeerB, NodeB} = start_peer(PeerBName),
    Members = [node(), NodeA, NodeB],
    PeerHandles = #{NodeA => PeerA, NodeB => PeerB},
    PeerNames = #{NodeA => PeerAName, NodeB => PeerBName},
    PeerDirs = #{NodeA => filename:join(BaseDir, "peer-a"),
                 NodeB => filename:join(BaseDir, "peer-b")},
    PeerNodes = [NodeA, NodeB],
    try
        ok = start_remote_journal(NodeA, SystemName, ClusterName, Members, node(),
                                  maps:get(NodeA, PeerDirs)),
        ok = start_remote_journal(NodeB, SystemName, ClusterName, Members, node(),
                                  maps:get(NodeB, PeerDirs)),
        ok = configure_local_journal(SystemName, ClusterName, Members, node(),
                                     filename:join(BaseDir, "local")),
        {ok, _StartedApps} = application:ensure_all_started(imboy_journal),
        {ok, ServerId} = imboy_journal:server_id(),
        Event1 = event(<<"m02-lc-event-1">>, <<"m02-lc-key-1">>),
        ?assertMatch({ok, {ok, committed, <<"m02-lc-event-1">>, <<"conversation-1">>, 1}, _},
                     imboy_journal:append(Event1, 15000)),

        %% Phase 1: deliberate leadership transfer to a peer follower. After the
        %% transfer the leader is guaranteed to be one of the two peer VMs.
        {ok, _RaMembers0, InitialLeader} = imboy_journal:health(),
        TransferTargetNode = hd([N || N <- PeerNodes, N =/= element(2, InitialLeader)]),
        TransferTarget = {ClusterName, TransferTargetNode},
        lists_member(ok, [ra:transfer_leadership(ServerId, TransferTarget, 15000)]),
        ok = wait_for_leader(ServerId, TransferTarget, 20000),
        Event2 = event(<<"m02-lc-event-2">>, <<"m02-lc-key-2">>),
        assert_reads_dedup_and_next_append(Event1, Event2, 2),

        %% Phase 2: hard-crash the current leader. The surviving members must
        %% elect a new leader and keep serving reads and appends.
        CrashedNode = TransferTargetNode,
        ok = peer:stop(maps:get(CrashedNode, PeerHandles)),
        {ok, _RaMembers1, NewLeader} = wait_for_new_leader(ServerId, TransferTarget, 30000),
        ?assertNotEqual(element(2, NewLeader), CrashedNode),
        Event3 = event(<<"m02-lc-event-3">>, <<"m02-lc-key-3">>),
        assert_reads_dedup_and_next_append(Event1, Event3, 3),

        %% Phase 3: the crashed member rejoins from its original directory and
        %% observes the committed history written while it was down.
        {ok, RejoinedPeer, RejoinedNode} =
            start_peer(maps:get(CrashedNode, PeerNames)),
        try
            ?assertEqual(CrashedNode, RejoinedNode),
            ok = start_remote_journal(RejoinedNode, SystemName, ClusterName, Members, node(),
                                      maps:get(CrashedNode, PeerDirs)),
            ok = wait_for_member_on_cluster(ServerId, RejoinedNode, 30000),
            {ok, {ok, [RejoinedLatest]}, _} =
                rpc:call(RejoinedNode, imboy_journal, read_partition_page,
                         [<<"conversation-1">>, 3, 10, 10000], 15000),
            ?assertEqual(<<"m02-lc-event-3">>, maps:get(event_id, RejoinedLatest)),
            ?assertEqual(3, maps:get(partition_seq, RejoinedLatest)),
            {ok, {ok, #{partition_seq := 3}}, _} =
                rpc:call(RejoinedNode, imboy_journal, get_event,
                         [<<"m02-lc-event-3">>, 10000], 15000)
        after
            _ = try peer:stop(RejoinedPeer) catch _:_ -> ok end
        end
    after
        _ = try application:stop(imboy_journal) catch _:_ -> ok end,
        _ = try peer:stop(PeerA) catch _:_ -> ok end,
        _ = try peer:stop(PeerB) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir)
    end.

assert_reads_dedup_and_next_append(Retried, Next, ExpectedNextSeq) ->
    %% WAL payload reads still resolve through the log effect on the new leader.
    %% The page from sequence 1 holds the whole committed history so far.
    {ok, {ok, Page}, _} =
        imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 15000),
    ?assertEqual(ExpectedNextSeq - 1, length(Page)),
    ?assertEqual(maps:get(event_id, Retried), maps:get(event_id, hd(Page))),
    {ok, {ok, #{partition_seq := 1}}, _} =
        imboy_journal:get_event(maps:get(event_id, Retried), 15000),
    %% An exact idempotent retry keeps returning the original receipt.
    ?assertMatch({ok, {ok, duplicate, _, <<"conversation-1">>, 1}, _},
                 imboy_journal:append(Retried, 15000)),
    %% New durable appends commit with the next partition sequence.
    ?assertMatch({ok, {ok, committed, _, <<"conversation-1">>, _}, _},
                 imboy_journal:append(Next, 15000)),
    {ok, {ok, [Latest]}, _} =
        imboy_journal:read_partition_page(<<"conversation-1">>, ExpectedNextSeq, 10, 15000),
    ?assertEqual(maps:get(event_id, Next), maps:get(event_id, Latest)),
    ok.

lists_member(Value, List) ->
    ?assert(lists:member(Value, List)).

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start(['imboy_journal_m02_lc_test@127.0.0.1', longnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> error({distribution_start_failed, Reason})
            end;
        _ ->
            ok
    end.

start_peer(Name) ->
    PathArgs = lists:append([["-pa", Path] || Path <- code:get_path()]),
    Args = ["+S", "2:2", "+SDcpu", "1", "+SDio", "1",
            "-setcookie", atom_to_list(erlang:get_cookie())] ++ PathArgs,
    peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true,
                      connection => standard_io, args => Args, wait_boot => 15000}).

start_remote_journal(Node, SystemName, ClusterName, Members, SeedNode, DataDir) ->
    ok = rpc:call(Node, application, load, [imboy_journal]),
    ok = set_journal_env(Node, SystemName, ClusterName, Members, SeedNode, DataDir),
    case rpc:call(Node, application, ensure_all_started, [imboy_journal], 20000) of
        {ok, _Apps} -> ok;
        Other -> error({remote_journal_start_failed, Node, Other})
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
        {ra_system, SystemName},
        {cluster_name, ClusterName},
        {cluster_members, Members},
        {cluster_seed_node, SeedNode},
        {cluster_bootstrap_timeout, 30000},
        {cluster_allow_bootstrap, true},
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

wait_for_leader(ServerId, Expected, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_leader_until(ServerId, Expected, Deadline).

wait_for_leader_until(ServerId, Expected, Deadline) ->
    case ra:members(ServerId, 500) of
        {ok, _, Expected} -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(100),
                    wait_for_leader_until(ServerId, Expected, Deadline);
                false -> error({leader_transfer_timeout, Expected})
            end
    end.

wait_for_new_leader(ServerId, OldLeader, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_new_leader_until(ServerId, OldLeader, Deadline).

wait_for_new_leader_until(ServerId, OldLeader, Deadline) ->
    case ra:members(ServerId, 500) of
        {ok, Members, Leader} when Leader =/= undefined, Leader =/= OldLeader ->
            {ok, Members, Leader};
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(200),
                    wait_for_new_leader_until(ServerId, OldLeader, Deadline);
                false -> error({leader_election_timeout, OldLeader})
            end
    end.

wait_for_member_on_cluster(ServerId, MemberNode, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline).

wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline) ->
    MemberServerId = {element(1, ServerId), MemberNode},
    Ready = case ra:members(ServerId) of
        {ok, Members, _Leader} -> lists:member(MemberServerId, Members);
        _ -> false
    end,
    case Ready of
        true -> ok;
        false ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(200),
                    wait_for_member_on_cluster_until(ServerId, MemberNode, Deadline);
                false -> error({member_rejoin_timeout, MemberNode})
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
