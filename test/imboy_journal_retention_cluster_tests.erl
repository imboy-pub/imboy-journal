-module(imboy_journal_retention_cluster_tests).
-include_lib("eunit/include/eunit.hrl").

%% ADR-0006 acceptance cases on real Ra: a single-member store in a peer VM and a
%% three-member cluster. Horizons are a few hundred milliseconds, so the cases wait
%% for the leader tick instead of driving the machine with chosen times.
%%
%% Bodies on C2C, group and delete partitions stay replayable for a fixed hour
%% after their checkpoint. Those lanes are therefore checked here for the tracking
%% state their public API creates; their retirement is covered with explicit times
%% in imboy_journal_retention_tests.

-export([tick_reclaims/1, lagging_consumer/1, reserve/1, lanes/1, auth/1, before_restart/1,
         after_restart/1, reopen/1, reopen/2, enable/0, enable/1, after_upgrade/2]).

-define(HORIZON, 400).
-define(TABLE, retention_cluster_fixture).
-define(OWNER, retention_cluster_fixture_owner).
-define(KEYS, [idempotency, idem_reclaim_floor, capacity_counters, retention_policy, idem_links]).

%%--------------------------------------------------------------------
%% Single member
%%--------------------------------------------------------------------

tick_reclaims_expired_tombstones_and_recovers_capacity_test_() ->
    {timeout, 60,
     fun() -> single("tick", [{max_dedup_entries, 6}], long_horizon(5000), tick_reclaims) end}.

lagging_consumer_keeps_its_tombstone_until_it_catches_up_test_() ->
    {timeout, 60, fun() -> single("lag", [], #{}, lagging_consumer) end}.

reserved_headroom_is_spent_only_by_its_classes_test_() ->
    {timeout, 60,
     fun() ->
             Policy = (long_horizon(60000))#{reserve_entries => 4, reserve_classes => [notice]},
             single("reserve", [{max_dedup_entries, 10}], Policy, reserve)
     end}.

c2c_and_delete_lanes_are_tracked_through_the_public_api_test_() ->
    {timeout, 60, fun() -> single("lanes", [], #{}, lanes) end}.

login_and_lease_operations_do_not_depend_on_the_idempotency_table_test_() ->
    {timeout, 60, fun() -> single("auth", [{max_dedup_entries, 10}], long_horizon(60000), auth) end}.

snapshot_restart_preserves_retention_state_test_() ->
    {timeout, 90, fun() -> recovery("clean") end}.

vm_halt_after_reclaims_recovers_consistently_test_() ->
    {timeout, 90, fun() -> recovery("halt") end}.

%% The same facts, with the VM killed by another process (SIGKILL), not from inside.
sigkill_after_reclaims_recovers_consistently_test_() ->
    {timeout, 90, fun() -> recovery("kill") end}.

%%--------------------------------------------------------------------
%% A store written by the previous release
%%--------------------------------------------------------------------

%% The fixtures under test/fixtures/v58 were written by release v58 (main
%% 44816b9) with test/upgrade/previous_store.escript: one store holds only a log,
%% the other holds a snapshot followed by log entries, the log before the
%% snapshot having been compacted away. This release reads both, moves the
%% effective version to the current machine version, keeps answering the old requests, continues the
%% sequence, and retires the legacy tombstones once the policy is enabled.
previous_release_store_reopens_test_() ->
    {timeout, 120,
     fun() ->
             Root = filename:join(project_dir(), "test/fixtures/v58"),
             Wild = fun(Name) -> filelib:wildcard(filename:join([Root | Name])) end,
             %% One store was written without any snapshot ...
             ?assertEqual([], Wild(["log", "ra", "*", "snapshots", "*", "snapshot.dat"])),
             ?assertEqual([], Wild(["log", "ra", "*", "*.segment"])),
             %% ... and one with a snapshot whose earlier log was compacted away.
             ?assertEqual([], Wild(["snapshot", "ra", "*", "0000000000000001.segment"])),
             ?assertMatch([_], Wild(["snapshot", "ra", "*", "snapshots", "*", "snapshot.dat"])),
             %% Written at v58. On reopening, this release appends the upgrade entry
             %% after everything v58 wrote. A log holds the history from the first
             %% entry; a snapshot holds it from the snapshot's own index.
             V = imboy_journal_wal_machine:version(),
             [reopen_store(filename:join(Root, "log"), 12, [{15, V}, {1, 58}, {0, 0}]),
              reopen_store(filename:join(Root, "snapshot"), 17, [{21, V}, {15, 58}])]
     end}.

after_upgrade(Events, Versions) ->
    {ok, Server} = imboy_journal:server_id(),
    await(fun() -> member_field(Server, effective_machine_version) =:= imboy_journal_wal_machine:version() end,
          20000),
    %% This release appended the upgrade entry; everything before it was written at 58.
    ?assertEqual(Versions, member_field(Server, machine_versions)),
    Before = query([idempotency, event_ids, partition_seq, capacity_counters, idem_expiry, retention_policy]),
    ?assertEqual(Events, map_size(maps:get(idempotency, Before))),
    ?assertEqual(Events, map_size(maps:get(event_ids, Before))),
    ?assertEqual(#{<<"p">> => Events}, maps:get(partition_seq, Before)),
    ?assertNot(maps:is_key(capacity_counters, Before)),
    ?assertNot(maps:is_key(idem_expiry, Before)),
    ?assertEqual(false, maps:get(retention_enabled, overview())),
    %% Every old request is still answered from its tombstone, and the sequence goes on.
    [?assertMatch({ok, {ok, duplicate, _, <<"p">>, N}, _}, append_store(N)) || N <- lists:seq(1, Events)],
    {ok, {ok, committed, _, <<"p">>, Last}, _} = append_store(Events + 1),
    ?assertEqual(Events + 1, Last),
    ck(Events),
    %% The policy schedules the legacy tombstones from the enabling command: one bucket.
    ok = enable(),
    ok = await(fun() -> maps:get(retention_backfill_buckets_left, overview()) =:= 0 end, 20000),
    ?assertEqual(Events + 1, maps:get(idempotency_index_entries, overview())),
    %% The legacy horizon of this suite is short, so they retire; the new event,
    %% whose body was not checkpointed, is all that stays.
    ok = await(fun() -> entries() =:= 1 end, 20000),
    ?assertEqual(Events, counter(idempotency_reclaimed)),
    Left = maps:keys(maps:get(idempotency, query([idempotency]))),
    ?assertEqual([iolist_to_binary(["store-", integer_to_binary(Events + 1)])], Left).

member_field(Server, Field) ->
    case ra:member_overview(Server, 5000) of
        {ok, Map, _} -> maps:get(Field, Map, undefined);
        _ -> undefined
    end.

append_store(N) ->
    Id = iolist_to_binary(["store-", integer_to_binary(N)]),
    imboy_journal:append(#{event_id => Id, idempotency_key => Id, partition_key => <<"p">>,
                           schema_version => 1, event_type => <<"message.created">>,
                           payload => <<"ciphertext">>},
                         5000).

%% The fixture is copied so that the committed files are never written to. The
%% store was written with a snapshot interval of 100000 and has to be reopened
%% with it.
reopen_store(From, Events, Versions) ->
    Dir = dir("v58-" ++ filename:basename(From)),
    ok = file:make_dir(Dir),
    try
        ok = copy_tree(From, Dir),
        peer_run(Dir, fun(Peer) ->
                             ok = peer:call(Peer, ?MODULE, reopen, [Dir, [{snapshot_interval, 100000}]], 20000),
                             ok = peer:call(Peer, ?MODULE, after_upgrade, [Events, Versions], 60000)
                     end)
    after file:del_dir_r(Dir) end.

copy_tree(From, To) ->
    {ok, Names} = file:list_dir(From),
    lists:foreach(
        fun(Name) ->
                Source = filename:join(From, Name),
                Target = filename:join(To, Name),
                case filelib:is_dir(Source) of
                    true -> ok = file:make_dir(Target), copy_tree(Source, Target);
                    false -> {ok, _} = file:copy(Source, Target)
                end
        end,
        Names),
    ok.

%% rebar3 runs the tests with the project directory as the working directory.
project_dir() ->
    case os:getenv("REBAR_PROJECT_DIR") of
        false -> filename:absname("");
        Dir -> Dir
    end.

%%--------------------------------------------------------------------
%% Three members
%%--------------------------------------------------------------------

leader_transfer_and_leader_crash_keep_retention_state_test_() ->
    {timeout, 180, fun leader_change/0}.

%% The table stays full for five seconds after it filled, so the refusal below is
%% deterministic; the leader tick then reclaims it without any caller asking.
tick_reclaims(_Dir) ->
    [?assertMatch({ok, {ok, committed, _, <<"p">>, N}, _}, append(N)) || N <- lists:seq(1, 6)],
    ck(6),
    ?assertMatch({ok, {error, dedup_capacity_exceeded}, _}, append(7)),
    ok = await(fun() -> entries() =:= 0 end, 20000),
    ?assertEqual(6, counter(idempotency_reclaimed)),
    %% The refused request is older than the horizon now: it is not executed,
    %% while a new request for the same conversation commits with the next sequence.
    ?assertMatch({ok, {error, request_expired}, _}, append(7)),
    ?assertMatch({ok, {ok, committed, _, <<"p">>, 7}, _}, append_new(7)),
    %% None of the retired requests is executed again.
    [?assertMatch({ok, {error, request_expired}, _}, append(N)) || N <- lists:seq(1, 6)],
    ?assertEqual(1, entries()),
    ?assertEqual(6, counter(idempotency_reclaimed)).

lagging_consumer(_Dir) ->
    {ok, {ok, committed, Id, <<"p">>, 1}, _} = append(1),
    %% No checkpoint: the tombstone expires while its body is still replayable.
    ok = await(fun() -> counter(reclaim_skipped_body_live) >= 1 end, 20000),
    ?assertEqual(1, entries()),
    ?assertMatch({ok, {ok, duplicate, Id, <<"p">>, 1}, _}, append(1)),
    %% The consumer catches up; the next recheck retires the tombstone.
    ck(1),
    ok = await(fun() -> entries() =:= 0 end, 20000),
    ?assertEqual(1, counter(idempotency_reclaimed)),
    ?assertMatch({ok, {error, request_expired}, _}, append(1)),
    %% The body is gone for the consumer too, and the read API says so.
    ?assertMatch({ok, {error, {sequence_reclaimed, 1}}, _},
                 imboy_journal:read_partition_page(<<"p">>, 1, 10, 5000)),
    %% An ordinary partition has no replay window: the body is gone at once.
    ?assertEqual(0, maps:get(pending_count, overview())).

reserve(_Dir) ->
    [?assertMatch({ok, {ok, committed, _, _, _}, _}, append(N)) || N <- lists:seq(1, 6)],
    %% Six of ten entries: the last four are held for the reserved class.
    ?assertMatch({ok, {error, dedup_capacity_exceeded}, _}, append(7)),
    [?assertMatch({ok, {ok, committed, _, _, _}, _}, notice(R)) || R <- lists:seq(21, 24)],
    ?assertMatch({ok, {error, dedup_capacity_exceeded}, _}, notice(25)),
    ?assertEqual(10, entries()).

%% The group and C2C lanes create their tracking state on the real machine: a
%% delete references its source witness, a message binds its wire alias, and a
%% device receipt is linked to its target.
lanes(_Dir) ->
    T = <<"t">>, E = 1, G = 31, U = 11, B = 12, C = 13,
    GPart = <<"c2g:31">>, Act = <<"C2G_DEL_EVERYONE">>, Id = <<"src">>,
    EvId = <<"c2g:", (binary:encode_hex(crypto:hash(sha256, Id)))/binary>>,
    M = #{version => 1, status => active, muted_until_ms => 0},
    {ok, {ok, _}, _} = imboy_journal:activate_group_baseline(G, T, E, 0, #{U => M, B => M, C => M}, 5000),
    Proof = proof(U, session),
    Source = #{event_type => <<"message.c2g.accepted">>, schema_version => 1,
               partition_key => GPart, event_id => EvId, idempotency_key => EvId,
               producer_id => <<"11">>, recipient_uids => [U, B, C],
               payload => iolist_to_binary(json:encode(#{<<"msg_id">> => Id, <<"from_id">> => U,
                                                          <<"group_id">> => G, <<"text">> => <<"x">>}))},
    {ok, {ok, committed, EvId, GPart, 1}, _} = imboy_journal:append_group(Source, G, E, 1, Proof, 5000),
    ck(GPart, 1),
    %% A group message body stays for its replay window after the checkpoint,
    %% and it still counts against the pending event cap while it does.
    ?assert(maps:get(pending_count, overview()) >= 1),
    %% The same group action twice: one event and one action target.
    Edit = #{kind => edit, target => EvId, id => <<"edit">>, window_ms => 86400000,
             content => <<"new">>, target_msg_id => Id},
    {ok, {ok, committed, ActionId, <<"c2gact:31">>, 1}, _} =
        imboy_journal:append_group_action(G, E, Edit, Proof, 5000),
    {ok, {ok, duplicate, ActionId, <<"c2gact:31">>, 1}, _} =
        imboy_journal:append_group_action(G, E, Edit, Proof, 5000),
    {ok, {ok, committed, DeleteId, _, 1}, _} = imboy_journal:append_s2c_delete(Act, G, Id, E, Proof, 5000),
    {ok, {ok, duplicate, DeleteId, _, 1}, _} = imboy_journal:append_s2c_delete(Act, G, Id, E, Proof, 5000),
    P = <<"c2c:11:12">>,
    {ok, {ok, _}, _} = imboy_journal:activate_partition_cutover(P, T, 1, 1, 1, 0, 5000),
    I = <<"c2c:11:1:d:3:src">>,
    Message = #{event_type => <<"message.c2c.accepted">>, event_id => I, idempotency_key => I,
                schema_version => 1, partition_key => P, producer_id => <<"11">>,
                payload => iolist_to_binary(json:encode(#{<<"msg_id">> => <<"src">>, <<"from_id">> => 11,
                                                           <<"to_id">> => 12, <<"sender_did">> => <<"d">>}))},
    {ok, {ok, committed, I, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Message, 1, proof(11, c2c_send), 5000),
    Phone = proof(12, session, <<"phone">>),
    {ok, {ok, committed, AckId, _, 1}, _} = imboy_journal:append_c2c_device_ack(I, Phone, 5000),
    {ok, {ok, duplicate, AckId, _, 1}, _} = imboy_journal:append_c2c_device_ack(I, Phone, 5000),
    Q = query([idempotency, witness_refs, idem_delete_refs, delete_source_witnesses, idem_links,
               c2c_wire_ack_targets, group_action_targets, idem_expiry]),
    Links = maps:get(idem_links, Q),
    #{witness_refs := Refs} = Q,
    %% One action target per source message; the repeated action added none.
    ?assertEqual([EvId], maps:keys(maps:get(group_action_targets, Q))),
    %% Every accepted message keeps a source witness; the delete references one.
    C2CWitness = {<<"t">>, 1, <<"c2c:11:12">>, <<"src">>},
    GroupWitness = {<<"t">>, 1, <<"c2g:31">>, <<"src">>},
    Witnesses = lists:sort(maps:keys(maps:get(delete_source_witnesses, Q))),
    ?assertEqual([C2CWitness, GroupWitness], Witnesses),
    WitnessKey = maps:get(DeleteId, maps:get(idem_delete_refs, Q)),
    ?assertEqual(GroupWitness, WitnessKey),
    ?assertEqual(#{WitnessKey => 1}, Refs),
    %% The C2C message keeps one wire alias, linked to the event that bound it.
    WireKey = {<<"t">>, 12, <<"src">>},
    ?assertEqual([{WireKey, I}], maps:to_list(maps:get(c2c_wire_ack_targets, Q))),
    ?assertEqual(#{wire => WireKey}, maps:with([wire], maps:get(I, Links))),
    ?assertNot(maps:is_key(EvId, Links)),
    ?assertEqual(#{ack_target => I}, maps:with([ack_target], maps:get(AckId, Links))),
    %% Exactly one index entry per tombstone and per witness; retries add nothing.
    Expected = [{idem, K} || K <- maps:keys(maps:get(idempotency, Q))] ++
               [{witness, K} || K <- Witnesses],
    ?assertEqual(lists:sort(Expected),
                 lists:sort([{Kind, K} || {_, Kind, K} <- gb_sets:to_list(maps:get(idem_expiry, Q))])).

%%--------------------------------------------------------------------
%% Authentication at the wall
%%--------------------------------------------------------------------

%% The audit found that signing in, refreshing a token and leasing a session
%% never write an idempotency entry. They have to keep working at the wall.
auth(_Dir) ->
    [?assertMatch({ok, {ok, committed, _, _, _}, _}, append(N)) || N <- lists:seq(1, 10)],
    ?assertMatch({ok, {error, dedup_capacity_exceeded}, _}, append(11)),
    ?assertEqual(full, maps:get(idempotency_watermark, overview())),
    Identity = #{tenant => <<"t">>, actor => 42, subject => 43, device => <<"d">>, session => <<"s">>},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(c2c_send, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => c2c_send, versions => Versions, issued_at_ms => Now, expires_at_ms => Now + 60000},
    {ok, ok, _} = imboy_journal:check_c2c_lease(Proof, 5000),
    {ok, ok, _} = imboy_journal:set_lease_fence({device, <<"t">>, 42, <<"d">>}, 2, revoked, 5000),
    {ok, {error, lease_fence_mismatch}, _} = imboy_journal:check_c2c_lease(Proof, 5000),
    Session = #{tenant => <<"t">>, actor => 43, device => <<"d">>, session => <<"s2">>},
    {ok, {ok, _}, _} = imboy_journal:ensure_lease_versions(session, Session, 5000),
    ?assert(maps:get(lease_fence_scopes, overview()) > 0),
    ?assertEqual(full, maps:get(idempotency_watermark, overview())),
    ?assertEqual(10, entries()).

%%--------------------------------------------------------------------
%% Snapshot and restart
%%--------------------------------------------------------------------

recovery(Mode) ->
    Dir = dir(Mode),
    ok = file:make_dir(Dir),
    try
        Facts = peer_run(Dir, fun(Peer) ->
                                  ok = peer:call(Peer, ?MODULE, reopen, [Dir], 20000),
                                  ok = peer:call(Peer, ?MODULE, enable, [], 20000),
                                  Facts = peer:call(Peer, ?MODULE, before_restart, [Dir], 40000),
                                  case Mode of
                                      "clean" -> ok = peer:call(Peer, application, stop, [imboy_journal], 20000);
                                      "halt" -> ok = peer:cast(Peer, erlang, halt, [77]), wait_halt(Peer, 200);
                                      "kill" -> sigkill(Peer)
                                  end,
                                  Facts
                          end),
        peer_run(Dir, fun(Peer) ->
                            ok = peer:call(Peer, ?MODULE, reopen, [Dir], 20000),
                            ok = peer:call(Peer, ?MODULE, after_restart, [Facts], 40000)
                        end)
    after file:del_dir_r(Dir) end.

before_restart(_Dir) ->
    [append(N) || N <- lists:seq(1, 3)],
    ck(3),
    ok = await(fun() -> entries() =:= 0 end, 20000),
    {ok, {ok, committed, Id, <<"p">>, 4}, _} = append(4),
    Before = query(?KEYS),
    ?assertEqual([Id], maps:keys(maps:get(idempotency, Before))),
    ?assertEqual(3, maps:get(idempotency_reclaimed, maps:get(capacity_counters, Before))),
    %% Snapshot, then compact: the snapshot is the only remaining copy of the state.
    snapshot(),
    #{before => Before, id => Id, events => [stored(1), stored(4)]}.

%% Ra 3.3 may recover entirely from a snapshot before the first new entry.
recovered_snapshot(#{log := #{range := undefined, snapshot_index := S, last_index := S},
                     commit_index := S, last_applied := S}) ->
    is_integer(S) andalso S > 0;
recovered_snapshot(#{log := #{range := {First, Last}, snapshot_index := S}}) ->
    is_integer(S) andalso S > 0 andalso is_integer(First) andalso is_integer(Last)
        andalso First >= S andalso Last >= First;
recovered_snapshot(_) ->
    false.

recovered_snapshot_test() ->
    Log = #{range => undefined, snapshot_index => 9, last_index => 9},
    Overview = #{log => Log, commit_index => 9, last_applied => 9},
    ?assert(recovered_snapshot(Overview)),
    ?assertNot(recovered_snapshot(Overview#{last_applied => 8})),
    ?assertNot(recovered_snapshot(Overview#{commit_index => 8})),
    ?assertNot(recovered_snapshot(Overview#{log => Log#{last_index => 10}})),
    ?assertNot(recovered_snapshot(Overview#{log => Log#{range => {8, 9}}})),
    ?assert(recovered_snapshot(Overview#{log => Log#{range => {9, 9}}})).

after_restart(Facts) ->
    #{before := Before, id := Id, events := Events} = Facts,
    [ets:insert(?TABLE, {{event, N}, Event}) || {N, Event} <- Events],
    {ok, Server} = imboy_journal:server_id(),
    {ok, Overview, _} = ra:member_overview(Server, 5000),
    ?assert(recovered_snapshot(Overview)),
    After = query(?KEYS),
    %% The index, the floor, the counters and the policy came back from the snapshot.
    ?assertEqual(maps:get(idempotency, Before), maps:get(idempotency, After)),
    ?assertEqual(maps:get(idem_reclaim_floor, Before), maps:get(idem_reclaim_floor, After, 0)),
    ?assertEqual(maps:get(retention_policy, Before), maps:get(retention_policy, After)),
    ?assertEqual(maps:get(idempotency_reclaimed, maps:get(capacity_counters, Before)),
                 maps:get(idempotency_reclaimed, maps:get(capacity_counters, After, #{}), 0)),
    ?assertMatch({ok, {error, request_expired}, _}, append(1)),
    ?assertMatch({ok, {ok, duplicate, Id, <<"p">>, 4}, _}, append(4)),
    %% Reclamation continues on the recovered member.
    ck(4),
    ok = await(fun() -> entries() =:= 0 end, 20000),
    ?assertEqual(4, counter(idempotency_reclaimed)),
    ?assertMatch({ok, {ok, committed, _, <<"p">>, 5}, _}, append(5)).

%%--------------------------------------------------------------------
%% Leader transfer and leader crash
%%--------------------------------------------------------------------

leader_change() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    M02 = imboy_journal_m02_leader_change_tests,
    ok = M02:ensure_distribution(),
    fixture_table(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_retention_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_retention_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-retention-cluster-" ++ Suffix),
    PeerAName = list_to_atom("journal_retention_a_" ++ Suffix),
    PeerBName = list_to_atom("journal_retention_b_" ++ Suffix),
    {ok, PeerA, NodeA} = M02:start_peer(PeerAName),
    {ok, PeerB, NodeB} = M02:start_peer(PeerBName),
    Members = [node(), NodeA, NodeB],
    try
        ok = M02:start_remote_journal(NodeA, SystemName, ClusterName, Members, node(),
                                      filename:join(BaseDir, "a")),
        ok = M02:start_remote_journal(NodeB, SystemName, ClusterName, Members, node(),
                                      filename:join(BaseDir, "b")),
        ok = M02:configure_local_journal(SystemName, ClusterName, Members, node(),
                                         filename:join(BaseDir, "local")),
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, ok, _} = imboy_journal:set_retention_policy(policy(#{}), 15000),
        {ok, ServerId} = imboy_journal:server_id(),
        [?assertMatch({ok, {ok, committed, _, _, _}, _}, append(N)) || N <- lists:seq(1, 5)],
        ck_cluster(5),
        ok = await(fun() -> entries() =:= 0 end, 20000),
        ?assertMatch({ok, {ok, committed, _, _, 6}, _}, append(6)),
        Before = stable(await_value(fun overview/0, 15000)),
        %% Phase 1: deliberate leadership transfer to a peer follower.
        {ok, _, InitialLeader} = imboy_journal:health(),
        Target = hd([N || N <- [NodeA, NodeB], N =/= element(2, InitialLeader)]),
        ?assert(lists:member(ok, [ra:transfer_leadership(ServerId, {ClusterName, Target}, 15000)])),
        ok = M02:wait_for_leader(ServerId, {ClusterName, Target}, 20000),
        ?assertEqual(Before, stable(await_value(fun overview/0, 15000))),
        ?assertMatch({ok, {error, request_expired}, _}, append(1)),
        ?assertMatch({ok, {ok, duplicate, _, _, 6}, _}, append(6)),
        %% The new leader's tick keeps reclaiming.
        ck_cluster(6),
        ok = await(fun() -> entries() =:= 0 end, 20000),
        ?assertEqual(6, counter(idempotency_reclaimed)),
        %% Phase 2: crash the leader; the surviving members elect a new one.
        ok = peer:stop(PeerA),
        {ok, _, NewLeader} = M02:wait_for_new_leader(ServerId, {ClusterName, Target}, 30000),
        ?assertNotEqual(Target, element(2, NewLeader)),
        ok = await(fun() -> entries() =:= 0 end, 15000),
        ?assertEqual(6, counter(idempotency_reclaimed)),
        ?assertMatch({ok, {error, request_expired}, _}, append(1)),
        ?assertMatch({ok, {ok, committed, _, _, 7}, _}, append(7)),
        ck_cluster(7),
        ok = await(fun() -> entries() =:= 0 end, 20000),
        ?assertEqual(7, counter(idempotency_reclaimed))
    after
        stop_fixture(),
        _ = try application:stop(imboy_journal) catch _:_ -> ok end,
        _ = try peer:stop(PeerA) catch _:_ -> ok end,
        _ = try peer:stop(PeerB) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir)
    end.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

single(Name, Config, Policy, Run) ->
    Dir = dir(Name),
    ok = file:make_dir(Dir),
    try
        peer_run(Dir, fun(Peer) ->
                          ok = peer:call(Peer, ?MODULE, reopen, [Dir, Config], 20000),
                          ok = peer:call(Peer, ?MODULE, enable, [Policy], 20000),
                          ok = peer:call(Peer, ?MODULE, Run, [Dir], 60000)
                      end)
    after file:del_dir_r(Dir) end.

%% Opens the store without touching the policy: it is replicated state.
reopen(Dir) ->
    reopen(Dir, []).

reopen(Dir, Config) ->
    fixture_table(),
    {ok, _} = imboy_journal_single_recovery_tests:open_store(
                Dir, [{required_consumers, [<<"pg">>]} | Config]),
    ok.

enable() ->
    enable(#{}).

enable(Policy) ->
    {ok, ok, _} = imboy_journal:set_retention_policy(policy(Policy), 15000),
    ok.

policy(Overrides) ->
    maps:merge(#{enabled => true, horizons_ms => horizons(#{message => ?HORIZON}),
                 margin_ms => 100, future_skew_ms => 0, clock_tolerance_ms => 1000, untimed => allow,
                 reserve_entries => 0, reserve_classes => [], witness_retention_ms => ?HORIZON + 100,
                 recheck_interval_ms => 1000},
              Overrides).

%% Nothing retires while a case that does not wait for reclamation runs.
long_horizon(Ms) ->
    #{horizons_ms => horizons(#{message => Ms, notice => Ms})}.

horizons(Overrides) ->
    maps:merge(maps:from_list([{C, ?HORIZON}
                               || C <- [ack, action, cs, delete, enterprise, fenced, legacy,
                                        message, mutation, notice]]),
               Overrides).

%% A peer:call runs in a short-lived process, so the table needs an owner that
%% outlives the call.
fixture_table() ->
    case whereis(?OWNER) of
        undefined ->
            Owner = spawn(fun fixture_owner/0),
            ok = await(fun() -> is_pid(whereis(?OWNER)) end, 5000),
            _ = Owner,
            ok;
        _ ->
            ok
    end.

fixture_owner() ->
    ets:new(?TABLE, [public, named_table]),
    register(?OWNER, self()),
    receive stop -> ok end.

stop_fixture() ->
    case whereis(?OWNER) of
        undefined -> ok;
        Owner -> Owner ! stop, ok
    end.

stored(N) ->
    [{_, Event}] = ets:lookup(?TABLE, {event, N}),
    {N, Event}.

%% A request is re-sent verbatim, so it carries its original request time.
append(N) ->
    Event = case ets:lookup(?TABLE, {event, N}) of
                [{_, Kept}] -> Kept;
                [] -> Fresh = event(N), ets:insert(?TABLE, {{event, N}, Fresh}), Fresh
            end,
    imboy_journal:append(Event, 5000).

append_new(N) ->
    Event = event(N),
    ets:insert(?TABLE, {{event, N}, Event}),
    imboy_journal:append(Event, 5000).

event(N) ->
    Id = iolist_to_binary(["ret-", integer_to_binary(N)]),
    #{event_id => Id, idempotency_key => Id, partition_key => <<"p">>, schema_version => 1,
      event_type => <<"message.created">>, payload => <<"ciphertext">>,
      request_time_ms => erlang:system_time(millisecond)}.

notice(R) ->
    imboy_journal:append_recipient(<<"t">>, R, <<"source">>, <<"body">>, 5000).

ck(Seq) ->
    ck(<<"p">>, Seq).

ck(Partition, Seq) ->
    checkpoint(<<"pg">>, Partition, Seq).

%% The three-member cluster keeps the default required consumer.
ck_cluster(Seq) ->
    checkpoint(<<"pg_projector">>, <<"p">>, Seq).

checkpoint(Consumer, Partition, Seq) ->
    {ok, {ok, checkpointed, Seq}, _} = imboy_journal:checkpoint(Consumer, Partition, Seq, 15000),
    ok.

%% Raw machine state. Only used on a single member: on the three-member cluster
%% of this suite a consistent query made the leader terminate with exit:badarg
%% whether or not the retention policy was set, so that case reads through
%% imboy_journal:overview/0 instead.
query(Keys) ->
    {ok, Server} = imboy_journal:server_id(),
    {ok, Result, _} = ra:consistent_query(Server, {maps, with, [Keys]}, 15000),
    Result.

%% The leader query behind imboy_journal:overview/0 works on every member.
overview() ->
    case imboy_journal:overview() of
        {ok, {_Applied, #{idempotency_entries := _} = O}, _Leader} -> O;
        {ok, {ok, {_Applied, #{idempotency_entries := _} = O}}, _Leader} -> O;
        Other -> error({overview_unavailable, Other})
    end.

entries() ->
    maps:get(idempotency_entries, overview()).

counter(Name) ->
    maps:get(Name, maps:get(capacity_counters, overview(), #{}), 0).

%% The facts that only a command which retires or accepts something can change.
stable(Overview) ->
    Overview#{capacity_counters =>
                  maps:with([idempotency_reclaimed], maps:get(capacity_counters, Overview, #{}))}.

snapshot() ->
    {ok, Server} = imboy_journal:server_id(),
    {ok, #{last_applied := Applied}, _} = ra:member_overview(Server, 5000),
    #{names := #{wal := Wal}} = ra_system:fetch(imboy_journal),
    ok = ra_log_wal:force_roll_over(Wal),
    await_log(Server, num_segments, 1, 5000),
    ok = imboy_journal:snapshot(5000),
    await_log(Server, snapshot_index, Applied, 5000),
    ok = ra:trigger_compaction(Server),
    %% Entries before the snapshot index are dropped once compaction has run.
    ok = await(fun() ->
                      {ok, #{log := #{range := {First, _}, snapshot_index := S}}, _} =
                          ra:member_overview(Server, 5000),
                      is_integer(S) andalso First >= S
              end, 10000).

await_log(Server, Key, Minimum, Timeout) ->
    ok = await(fun() ->
                      {ok, #{log := Log}, _} = ra:member_overview(Server, 5000),
                      is_integer(maps:get(Key, Log)) andalso maps:get(Key, Log) >= Minimum
              end, Timeout).

await(Fun, Timeout) ->
    _ = await_value(Fun, Timeout),
    ok.

%% Polls until Fun returns a value; a false answer or a transient error is retried.
await_value(Fun, Timeout) ->
    await_until(Fun, erlang:monotonic_time(millisecond) + Timeout).

await_until(Fun, Deadline) ->
    Result = try Fun() catch _:_ -> retry end,
    case Result of
        retry -> pause(Fun, Deadline);
        false -> pause(Fun, Deadline);
        Value -> Value
    end.

pause(Fun, Deadline) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        true -> timer:sleep(20), await_until(Fun, Deadline);
        false -> error(await_timeout)
    end.

dir(Name) ->
    filename:join("/tmp", "imboy-journal-retention-" ++ Name ++ "-" ++ os:getpid() ++ "-" ++
                      integer_to_list(erlang:unique_integer([positive]))).

peer_run(_Dir, Fun) ->
    Paths = [filename:absname(P) || P <- code:get_path(), filelib:is_dir(P)],
    {ok, Peer, _} = peer:start(#{connection => standard_io, peer_down => continue,
                                 args => ["+S", "2", "-pa" | lists:reverse(Paths)]}),
    try Fun(Peer) after peer:stop(Peer) end.

wait_halt(_, 0) ->
    error(peer_alive);
wait_halt(Peer, Attempts) ->
    case peer:get_state(Peer) of
        {down, _} -> ok;
        _ -> timer:sleep(25), wait_halt(Peer, Attempts - 1)
    end.

%% SIGKILL sent by this node's shell to the peer's OS process.
sigkill(Peer) ->
    OsPid = string:trim(peer:call(Peer, os, getpid, [])),
    _ = os:cmd("kill -9 " ++ OsPid),
    wait_gone(OsPid, 200),
    wait_halt(Peer, 200).

wait_gone(_OsPid, 0) ->
    error(peer_process_alive);
wait_gone(OsPid, Attempts) ->
    case string:trim(os:cmd("kill -0 " ++ OsPid ++ " 2>/dev/null; echo $?")) of
        "0" -> timer:sleep(25), wait_gone(OsPid, Attempts - 1);
        _ -> ok
    end.

proof(Uid, Aud) ->
    proof(Uid, Aud, <<"d">>).

proof(Uid, Aud, Device) ->
    Base = #{tenant => <<"t">>, actor => Uid, device => Device, session => <<"s">>},
    Identity = case {Aud, Uid} of
                   {session, _} -> Base;
                   {c2c_send, 11} -> Base#{subject => 12};
                   {c2c_send, 12} -> Base#{subject => 11}
               end,
    {ok, {ok, Vs}, _} = imboy_journal:ensure_lease_versions(Aud, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Identity#{aud => Aud, versions => Vs, issued_at_ms => Now - 50, expires_at_ms => Now + 60000}.
