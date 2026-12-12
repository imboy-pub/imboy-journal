-module(imboy_journal_cluster_mode_tests).
-include_lib("eunit/include/eunit.hrl").
-export([local_audience/3]).

cluster_mode_bootstraps_and_keeps_quorum_test_() ->
    {timeout, 120, fun cluster_mode_bootstraps_and_keeps_quorum/0}.

cluster_mode_bootstraps_and_keeps_quorum() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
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
        ?assertEqual(false, rpc:call(Node1, imboy_journal_cluster, admission_ready, [ClusterName])),
        ?assertEqual(false, rpc:call(Node2, imboy_journal_cluster, admission_ready, [ClusterName])),
        ?assertEqual({error, member_not_ready}, rpc:call(Node1, imboy_journal, server_id, [])),
        ok = configure_local_journal(SystemName, ClusterName, Members, node(),
                                     filename:join(BaseDir, "local")),
        {ok, _StartedApps} = application:ensure_all_started(imboy_journal),
        ?assert(lists:all(fun(N) -> rpc:call(N, imboy_journal_cluster, admission_ready,
                                          [ClusterName]) =:= true end, Members)),
        {ok, ServerId} = imboy_journal:server_id(),
        Event1 = event(<<"app-cluster-event-1">>, <<"app-cluster-key-1">>),
        {ok, {ok, committed, <<"app-cluster-event-1">>, <<"conversation-1">>, 1}, _Leader1} =
            imboy_journal:append(Event1, 15000),
        {ok, RaMembers, Leader} = imboy_journal:health(),
        ?assertEqual(3, length(RaMembers)),
        {LeaderPeer, LeaderNode, PeerName, PeerDir} = case Leader of
            {ClusterName, Node1} -> {Peer2, Node2, Peer2Name, filename:join(BaseDir, "peer-b")};
            _ -> {Peer1, Node1, Peer1Name, filename:join(BaseDir, "peer-a")}
        end,
        ok = ra:transfer_leadership(ServerId, {ClusterName, LeaderNode}, 15000),
        ok = wait_for_leader(ServerId, {ClusterName, LeaderNode}, 15000),
        {ok, _, {ClusterName, LeaderNode}} = imboy_journal:health(),
        verify_remote_leader_disk_guard(ServerId, LeaderNode),
        {Tenant, AudienceKey, FirstRows, FirstDigest} = seed_channel_audience(),
        {ok, {ok, {AudienceKey, 1, FirstDigest}, FirstRows}, _} =
            rpc:call(LeaderNode, imboy_journal, channel_audience, [Tenant, {read, 17}, 10000], 15000),
        assert_history_and_retry([Event1]),
        BeforeCrash = event(<<"before-crash">>, <<"before-crash-key">>),
        {ok, {ok, committed, <<"before-crash">>, <<"conversation-1">>, 2}, _} =
            imboy_journal:append(BeforeCrash, 15000),
        unlink(LeaderPeer),
        Monitor = monitor(process, LeaderPeer),
        ok = erpc:cast(LeaderNode, erlang, halt, [137, [{flush, false}]]),
        receive {'DOWN', Monitor, process, LeaderPeer, _} -> ok
        after 10000 -> error(leader_vm_did_not_exit)
        end,
        {ok, _MembersAfterElection, NewLeader} =
            wait_for_new_leader(ServerId, {ClusterName, LeaderNode}, 15000),
        ?assertNotEqual({ClusterName, LeaderNode}, NewLeader),
        {ok, {ok, {AudienceKey, 1, FirstDigest}, FirstRows}, _} =
            imboy_journal:channel_audience(Tenant, {read, 17}, 10000),
        SecondRows = [#{<<"user_id">> => 42, <<"activation_version">> => 2, <<"valid_until_ms">> => null}],
        SecondDigest = audience_digest(2),
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, AudienceKey, 2, <<>>}, 10000),
        {ok, missing, _} = imboy_journal:channel_audience(Tenant, {read, 17}, 10000),
        {ok, {error, revision_precondition_failed}, _} =
            imboy_journal:channel_audience(Tenant, {put, 17, 1, FirstRows}, 10000),
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, AudienceKey, 2, SecondDigest}, 10000),
        {ok, ok, _} = imboy_journal:channel_audience(Tenant, {put, 17, 2, SecondRows}, 10000),
        assert_history_and_retry([Event1, BeforeCrash]),
        Event2 = event(<<"app-cluster-event-2">>, <<"app-cluster-key-2">>),
        {ok, {ok, committed, <<"app-cluster-event-2">>, <<"conversation-1">>, 3}, _Leader2} =
            imboy_journal:append(Event2, 15000),
        {ok, {Position, Partitions}, _} = imboy_journal:list_partitions(),
        {ok, Rejoined, LeaderNode} = start_peer(PeerName),
        try
            ok = start_remote_journal(LeaderNode, SystemName, ClusterName, Members, node(), PeerDir),
            {ok, {_, Partitions}, _} = ra:local_query({ClusterName, LeaderNode},
                {imboy_journal_wal_machine, query_partitions, []},
                #{condition => {applied, Position}, timeout => 15000}),
            ?assertEqual([{<<"conversation-1">>, 3}], Partitions),
            {ok, {ok, Stored}, _} = rpc:call(LeaderNode, imboy_journal, get_event,
                                              [maps:get(event_id, Event2), 10000], 15000),
            ?assertEqual(Event2#{partition_seq => 3}, Stored),
            {ok, {_, {ok, {AudienceKey, 2, SecondDigest}, SecondRows}}, _} =
                ra:local_query({ClusterName, LeaderNode}, {?MODULE, local_audience, [Tenant, 17]},
                    #{condition => {applied, Position}, timeout => 15000}),
            {ok, missing, _} =
                rpc:call(LeaderNode, imboy_journal, channel_audience, [<<"another-tenant">>, {read, 17}, 10000], 15000)
        after
            peer:stop(Rejoined)
        end,
        RemainingPeer = case LeaderNode of Node1 -> Peer2; Node2 -> Peer1 end,
        ok = peer:stop(RemainingPeer),
        timer:sleep(1000),
        Event3 = event(<<"app-cluster-event-3">>, <<"app-cluster-key-3">>),
        NoQuorumResult = imboy_journal:append(Event3, 2000),
        ?assertMatch({timeout, _}, NoQuorumResult),
        ?assertEqual({ok, ServerId}, imboy_journal:server_id())
    after
        _ = try application:stop(imboy_journal) catch _:_ -> ok end,
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir)
    end.

local_audience(Tenant, Channel, State) ->
    {_, Result} = imboy_journal_fenced_append:channel_audience(Tenant, {read, Channel}, State),
    Result.

seed_channel_audience() ->
    Tenant = <<"channel-audience-fixture">>,
    Owner = <<"channel-feed-owner:17">>,
    Audience = <<"channel-feed-audience:17">>,
    Rows = [#{<<"user_id">> => 42, <<"activation_version">> => 1, <<"valid_until_ms">> => null}],
    Digest = audience_digest(1),
    lists:foreach(fun({Key, Value}) ->
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Key, 1, <<>>}, 10000),
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Key, 1, Value}, 10000)
    end, [{Owner, <<"owned">>}, {Audience, Digest}]),
    {ok, ok, _} = imboy_journal:channel_audience(Tenant, {put, 17, 1, Rows}, 10000),
    {Tenant, Audience, Rows, Digest}.

audience_digest(Version) ->
    crypto:hash(sha256, term_to_binary([{42, Version, null}], [deterministic, {minor_version, 2}])).

assert_history_and_retry([First | _] = Events) ->
    Expected = [E#{partition_seq => Seq} || {E, Seq} <- lists:zip(Events, lists:seq(1, length(Events)))],
    {ok, {ok, Expected}, _} = imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 15000),
    Id = maps:get(event_id, First),
    {ok, {ok, Stored}, _} = imboy_journal:get_event(Id),
    ?assertEqual(hd(Expected), Stored),
    {ok, {ok, duplicate, Id, <<"conversation-1">>, 1}, _} = imboy_journal:append(First, 15000).

verify_remote_leader_disk_guard(ServerId, LeaderNode) ->
    %% The controller retains the disabled default; the remote member decides.
    ?assertEqual(false, application:get_env(imboy_journal, disk_guard_enabled, false)),
    ok = rpc:call(LeaderNode, application, set_env, [imboy_journal, disk_guard_enabled, true]),
    RejectedEvent = event(<<"must-not-enter-log">>, <<"disk-full-key">>),
    ?assertEqual({error, disk_guard_unavailable}, imboy_journal:append(ServerId, RejectedEvent, 5000)),
    Env = [{disk_max_bytes, 1}, {disk_min_free_bytes, 0}, {disk_probe_timeout_ms, 3000},
           {disk_snapshot_max_age_ms, 5000}],
    lists:foreach(fun({Key, Value}) ->
        ok = rpc:call(LeaderNode, application, set_env, [imboy_journal, Key, Value])
    end, Env),
    Spec = #{id => imboy_journal_disk_guard,
             start => {imboy_journal_disk_guard, start_link, []},
             restart => permanent, shutdown => 5000, type => worker,
             modules => [imboy_journal_disk_guard]},
    {ok, _Pid} = rpc:call(LeaderNode, supervisor, start_child, [imboy_journal_sup, Spec]),
    wait_for_disk_sample(LeaderNode, erlang:monotonic_time(millisecond) + 5000),
    ?assertEqual({error, disk_capacity_exceeded}, imboy_journal:append(ServerId, RejectedEvent, 5000)),
    ?assertMatch({ok, {error, not_found}, _},
                 imboy_journal:get_event(ServerId, <<"must-not-enter-log">>, 5000)),
    ok = rpc:call(LeaderNode, application, set_env, [imboy_journal, disk_guard_enabled, false]).

wait_for_disk_sample(Node, Deadline) ->
    case rpc:call(Node, imboy_journal_disk_guard, status, [], 1000) of
        #{snapshot := #{used_bytes := Used}} when Used > 1 -> ok;
        Other ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(20), wait_for_disk_sample(Node, Deadline);
                false -> error({disk_sample_not_ready, Other})
            end
    end.

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start(['imboy_journal_app_cluster_test@127.0.0.1', longnames]) of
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
    peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true, connection => standard_io, args => Args, wait_boot => 15000}).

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
                    timer:sleep(50),
                    wait_for_leader_until(ServerId, Expected, Deadline);
                false -> error({leadership_transfer_not_observed, Expected})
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
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(200),
                    wait_for_new_leader_until(ServerId, OldLeader, Deadline);
                false ->
                    error({leader_election_timeout, OldLeader})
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
