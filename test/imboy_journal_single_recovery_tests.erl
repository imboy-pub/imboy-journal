-module(imboy_journal_single_recovery_tests).
-include_lib("eunit/include/eunit.hrl").
-export([open_store/1, open_store/2]).

abrupt_restart_and_legacy_identity_test_() ->
    {timeout, 60, fun() ->
        Dir = filename:join("/tmp", "journal-single-wal-" ++ os:getpid() ++ "-" ++
                           integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try exercise_restart(Dir) after file:del_dir_r(Dir) end
    end}.

exercise_restart(Dir) ->
    Event = #{event_id => <<"one">>, idempotency_key => <<"client/one">>,
              partition_key => <<"conversation">>, payload => <<"body">>,
              schema_version => 1, producer_id => <<"device">>, event_type => <<"accepted">>},
    Uid = peer_run(fun(Peer) ->
        {ok, _} = peer:call(Peer, ?MODULE, open_store, [Dir]),
        {ok, {ok, committed, <<"one">>, <<"conversation">>, 1}, _} =
            peer:call(Peer, imboy_journal, append, [Event, 5000]),
        FirstUid = peer:call(Peer, ra_directory, uid_of, [imboy_journal, imboy_journal]),
        ?assert(is_binary(FirstUid)),
        %% halt does not stop applications or flush their DETS tables.
        ok = peer:cast(Peer, erlang, halt, [77]),
        ok = await_down(Peer, 100),
        FirstUid
    end),
    peer_run(fun(Peer) -> check_recovered(Peer, Dir, Event, Uid) end),
    peer_run(fun(Peer) ->
        ?assertMatch({error, _}, peer:call(Peer, ?MODULE, open_store,
                       [Dir, [{max_pending_payload_bytes, 1}]])),
        ?assertEqual(undefined, peer:call(Peer, ra_system, fetch, [imboy_journal]))
    end),
    %% A clean previous release may have a valid Ra registration and config
    %% without a Journal sidecar. Upgrade it without replacing its member.
    IdentityPath = filename:join([Dir, "identity", "imboy_journal.term"]),
    {ok, IdentityBin} = file:read_file(IdentityPath),
    Identity = binary_to_term(IdentityBin, [safe]),
    ?assertEqual(Uid, maps:get(uid, Identity)),
    ok = file:write_file(IdentityPath, term_to_binary(Identity#{uid => <<"wrong">>})),
    peer_run(fun(Peer) ->
        ?assertMatch({error, _}, peer:call(Peer, ?MODULE, open_store, [Dir])),
        ?assertEqual(undefined, peer:call(Peer, ra_system, fetch, [imboy_journal]))
    end),
    ok = file:delete(IdentityPath),
    peer_run(fun(Peer) -> check_recovered(Peer, Dir, Event, Uid) end),
    RaDir = filename:join(Dir, "ra"),
    Names = filename:join(RaDir, "names.dets"),
    ok = file:rename(Names, filename:join(Dir, "saved.names.dets")),
    {ok, Before} = file:list_dir(RaDir),
    peer_run(fun(Peer) ->
        ?assertMatch({error, _}, peer:call(Peer, ?MODULE, open_store, [Dir]))
    end),
    {ok, After} = file:list_dir(RaDir),
    ?assertEqual(lists:sort(Before), lists:sort(After)),
    ?assertEqual(false, filelib:is_regular(Names)).

check_recovered(Peer, Dir, Event, Uid) ->
    {ok, _} = peer:call(Peer, ?MODULE, open_store, [Dir]),
    Uid = peer:call(Peer, ra_directory, uid_of, [imboy_journal, imboy_journal]),
    {ok, {ok, [Stored]}, _} =
        peer:call(Peer, imboy_journal, read_partition_page, [<<"conversation">>, 1, 10, 5000]),
    ?assertEqual(Event#{partition_seq => 1}, Stored),
    {ok, {ok, duplicate, <<"one">>, <<"conversation">>, 1}, _} =
        peer:call(Peer, imboy_journal, append, [Event, 5000]),
    ok = peer:call(Peer, application, stop, [imboy_journal]).

await_down(_Peer, 0) -> error(peer_termination_timed_out);
await_down(Peer, Attempts) ->
    case peer:get_state(Peer) of
        {down, _} -> ok;
        _ -> timer:sleep(25), await_down(Peer, Attempts - 1)
    end.

peer_run(Run) ->
    Paths = [filename:absname(P) || P <- code:get_path(), filelib:is_dir(P)],
    {ok, Peer, _} = peer:start(#{connection => standard_io, peer_down => continue,
                                 args => ["+S", "2", "-pa" | lists:reverse(Paths)]}),
    try Run(Peer) after peer:stop(Peer) end.

open_store(Dir) ->
    open_store(Dir, []).

open_store(Dir, Overrides) ->
    ok = file:set_cwd(Dir),
    ok = application:load(imboy_journal),
    ok = application:set_env(imboy_journal, data_dir, Dir),
    ok = application:set_env(imboy_journal, storage_engine, wal),
    lists:foreach(fun({K,V}) -> application:set_env(imboy_journal, K, V) end, Overrides),
    application:ensure_all_started(imboy_journal).
