-module(imboy_journal_checkpoint_owner_tests).
-include_lib("eunit/include/eunit.hrl").
-define(O, imboy_journal_checkpoint_owner).
-define(M, imboy_journal_wal_machine).
-define(K, {<<"consumer">>, <<"partition">>}).
-define(A, {<<"blue">>, 1, <<"first">>}).
-define(B, {<<"green">>, 2, <<"second">>}).
-define(META, #{machine_version => 62, index => 9}).

initial() ->
    S = ?M:init(#{name => test, required_consumers => [<<"consumer">>, <<"other">>]}),
    S#{partition_seq => #{<<"partition">> => 3}, checkpoints => #{?K => 1}}.

proof(Id, Phase, Operation) -> {verified, 9, ?K, Id, Phase, 2, Operation}.

step(Action, Id, Phase, S) ->
    ?O:transition(?META, {Action, ?K, Id}, proof(Id, Phase, Action), S).

allowed(Id, S) ->
    case ?O:authorize(?META, {?K, Id, 2}, proof(Id, active, {checkpoint, 2}), S) of
        {ok, S} -> ok;
        Error -> Error
    end.

install(Id, S) ->
    {Installed, ok} = step(install, Id, handoff, S),
    {Installed, ok} = step(install, Id, handoff, Installed),
    ?assertEqual({error, owner_not_active}, allowed(Id, Installed)),
    {Active, ok} = step(activate, Id, active, Installed),
    {Active, ok} = step(activate, Id, active, Active),
    ?assertEqual(ok, allowed(Id, Active)),
    Active.

handoff_test() ->
    A = install(?A, initial()),
    ?assertMatch({A, {error, _}}, step(install, ?B, handoff, A)),
    {F, ok} = step(freeze, ?A, active, A),
    {F, ok} = step(freeze, ?A, active, F),
    ?assertMatch({F, {error, _}}, step(activate, ?A, active, F)),
    ?assertMatch({F, {error, _}}, step(install, {<<"x">>, 3, <<"third">>}, handoff, F)),
    ?assertMatch({F, {error, _}}, step(install, {<<"x">>, 2, <<"first">>}, handoff, F)),
    ?assertEqual({error, owner_not_active}, allowed(?A, F)),
    B = install(?B, binary_to_term(term_to_binary(F), [safe])),
    ?assertEqual({error, owner_not_active}, allowed(?A, B)),
    ?assertMatch({B, {error, _}}, step(freeze, ?A, active, B)),
    {G, ok} = step(freeze, ?B, active, B),
    New = install({<<"blue-restarted">>, 3, <<"third">>}, G),
    ?assertEqual({error, owner_not_active}, allowed(?A, New)).

proof_test() ->
    S = install(?A, initial()),
    P = proof(?A, active, {checkpoint, 2}),
    ?assertEqual({ok, S}, ?O:authorize(?META, {?K, ?A, 1}, setelement(7, P, {checkpoint, 1}), S)),
    [?assertMatch({error, _}, ?O:authorize(?META, {?K, ?A, N}, P, S)) || N <- [0, 3]],
    [?assertMatch({error, _}, ?O:authorize(?META, {?K, ?A, 2}, Invalid, S))
        || Invalid <- [unavailable, setelement(2, P, 8), setelement(3, P, {<<"other">>, <<"partition">>}),
                       setelement(6, P, 4), setelement(6, P, 1), proof(?B, active, {checkpoint, 2}), proof(?A, handoff, {checkpoint, 2})]],
    ?assertMatch({S, {error, _}}, ?O:transition(?META, {freeze, ?K, ?A}, unavailable, S)),
    ?assertEqual({S, {error, unsupported_command}},
                 ?M:apply(?META, {checkpoint, ?K, ?A, 2, P}, S)).

legacy_test() ->
    S = initial(),
    Cmd = {checkpoint, <<"consumer">>, <<"partition">>, 2},
    ?assertMatch({_, {ok, checkpointed, 2}, _}, ?M:apply(?META, Cmd, S)),
    A = install(?A, S),
    {F, ok} = step(freeze, ?A, active, A),
    B = install(?B, F),
    [?assertEqual({State, {error, owner_required}}, ?M:apply(?META, Cmd, State))
        || State <- [A, F, B, S#{checkpoint_owners => malformed}]].

abandoned_install_test() ->
    S = (initial())#{partition_seq => #{}, checkpoints => #{}},
    Transition = fun(Action, Id, State) ->
        Evidence = setelement(6, proof(Id, handoff, Action), 0),
        ?O:transition(?META, {Action, ?K, Id}, Evidence, State)
    end,
    {Installed, ok} = Transition(install, ?A, S),
    {Frozen, ok} = Transition(freeze, ?A, Installed),
    {Frozen, ok} = ?O:transition(?META, {freeze, ?K, ?A}, setelement(6, proof(?A, active, freeze), 0), Installed),
    {Frozen, ok} = Transition(freeze, ?A, Frozen),
    ?assertMatch({Frozen, {error, owner_transition_rejected}},
        ?O:transition(?META, {activate, ?K, ?A}, setelement(6, proof(?A, active, activate), 0), Frozen)),
    {_, ok} = Transition(install, ?B, Frozen),
    ?assertMatch({_, {error, capacity_exceeded}}, Transition(install, ?A, S#{max_partitions => 0})).

two_round_trips_test() ->
    Ids = [?A, ?B, {<<"blue2">>, 3, <<"third">>},
           {<<"green2">>, 4, <<"fourth">>}, {<<"blue3">>, 5, <<"fifth">>}],
    {Final, _} = lists:foldl(fun(Id, {S, Old}) ->
        Active = install(Id, S),
        lists:foreach(fun(Stale) ->
            ?assertEqual({error, owner_not_active}, allowed(Stale, Active))
        end, Old),
        %% A checkpoint decision must still reject the old command after
        %% serialization. This is a term round trip, not a Ra snapshot.
        Restored = binary_to_term(term_to_binary(Active), [safe]),
        lists:foreach(fun(Stale) ->
            ?assertEqual({error, owner_not_active}, allowed(Stale, Restored))
        end, Old),
        ?assertEqual(ok, allowed(Id, Restored)),
        {Frozen, ok} = step(freeze, Id, active, Restored),
        {Frozen, [Id | Old]}
    end, {initial(), []}, Ids),
    ?assertEqual(maps:get(checkpoints, initial()), maps:get(checkpoints, Final)).

appended(Consumers) ->
    S0 = ?M:init(#{name => test, required_consumers => Consumers}),
    lists:foldl(fun(I, S) ->
        Id = integer_to_binary(I),
        E = #{event_id => Id, idempotency_key => Id, partition_key => <<"partition">>,
              schema_version => 1, event_type => <<"message.created">>, payload => <<"body">>},
        {Next, {ok, committed, Id, _, I}} = ?M:apply(#{index => I}, {append, E}, S),
        Next
    end, S0, [1, 2, 3]).

advance(Index, Id, Seq, P, S) ->
    Evidence = {verified, Index, ?K, Id, active, P, {checkpoint, Seq}},
    ?M:apply_verified_checkpoint(#{machine_version => 62, index => Index}, {?K, Id, Seq}, Evidence, S).

atomic_checkpoint_reclaim_test() ->
    S = install(?A, appended([<<"consumer">>])),
    Req = {?K, ?A, 2},
    Proof = proof(?A, active, {checkpoint, 2}),
    [?assertMatch({S, {error, _}}, ?M:apply_verified_checkpoint(?META, Req, Bad, S))
        || Bad <- [unavailable, setelement(7, Proof, freeze), setelement(7, Proof, {checkpoint, 1}),
                   setelement(2, Proof, 8), setelement(6, Proof, 1)]],
    ?assertEqual({S, {error, invalid_checkpoint}}, advance(10, ?A, 3, 2, S)),
    {A, {ok, checkpointed, 1}, [{release_cursor, 11, A}]} = advance(11, ?A, 1, 2, S),
    ?assertEqual([2, 3], ?M:live_indexes(A)),
    ?assertEqual({A, {ok, checkpointed, 1}, []}, advance(12, ?A, 1, 2, A)),
    %% P rolled back from 2 to 1 even though J is still 1.
    ?assertEqual({A, {error, invalid_checkpoint}}, advance(13, ?A, 1, 1, A)),
    {Frozen, ok} = step(freeze, ?A, active, A),
    ?assertEqual({Frozen, {error, owner_not_active}}, advance(14, ?A, 2, 2, Frozen)),
    Green = install(?B, binary_to_term(term_to_binary(Frozen), [safe])),
    ?assertEqual({Green, {error, owner_not_active}}, advance(15, ?A, 2, 2, Green)),
    {B, {ok, checkpointed, 2}, [{release_cursor, 16, B}]} = advance(16, ?B, 2, 3, Green),
    ?assertEqual([3], ?M:live_indexes(B)),
    ?assertEqual(2, ?M:query_checkpoint(<<"consumer">>, <<"partition">>, B)),
    ?assertEqual({B, {error, invalid_checkpoint}}, advance(17, ?B, 2, 2, B)),
    ?assertEqual({B, {error, invalid_checkpoint}}, advance(18, ?B, 1, 3, B)).

other_consumer_holds_wal_test() ->
    S = install(?A, appended([<<"consumer">>, <<"other">>])),
    {Next, {ok, checkpointed, 2}, []} = advance(10, ?A, 2, 2, S),
    ?assertEqual([1, 2, 3], ?M:live_indexes(Next)),
    {Done, {ok, checkpointed, 1}, [{release_cursor, 11, Done}]} =
        ?M:apply(#{index => 11}, {checkpoint, <<"other">>, <<"partition">>, 1}, Next),
    ?assertEqual([2, 3], ?M:live_indexes(Done)).

barrier(Index, Op, Id, Phase, State) ->
    Proof = {verified, Index, ?K, Id, Phase, 2, Op},
    ?O:transition(#{index => Index}, {Op, ?K, Id}, Proof, State).

%% Exercise Ra's actual snapshot codec on synthetic state, without a server.
%% This proves neither a v62 registration path nor a leader transfer.
snapshot_codec_test() ->
    S = install(?A, appended([<<"consumer">>])),
    {A, {ok, checkpointed, 1}, [{release_cursor, 10, A}]} = advance(10, ?A, 1, 2, S),
    {Frozen, ok} = barrier(11, freeze, ?A, active, A),
    {Installed, ok} = barrier(12, install, ?B, handoff, Frozen),
    {Green, ok} = barrier(13, activate, ?B, active, Installed),
    {B, {ok, checkpointed, 2}, [{release_cursor, 14, B}]} = advance(14, ?B, 2, 3, Green),
    Meta = #{index => 14, term => 1, cluster => #{}, machine_version => ?M:version()},
    Name = "journal-owner-" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(16))),
    Dir = filename:join(os:getenv("TMPDIR", "/tmp"), Name),
    ok = file:make_dir(Dir),
    try
        {ok, Size} = ra_log_snapshot:write(Dir, Meta, B, true),
        ?assert(Size > 0),
        ok = ra_log_snapshot:validate(Dir),
        {ok, Meta, Restored} = ra_log_snapshot:recover(Dir),
        ?assertEqual(B, Restored),
        ?assertEqual({Restored, {error, owner_not_active}}, advance(15, ?A, 3, 3, Restored)),
        ?assertEqual({Restored, {error, invalid_checkpoint}}, advance(16, ?B, 2, 2, Restored)),
        {Done, {ok, checkpointed, 3}, [{release_cursor, 17, Done}]} =
            advance(17, ?B, 3, 3, Restored),
        ?assertEqual([], ?M:live_indexes(Done))
    after
        file:delete(filename:join(Dir, "snapshot.dat")),
        ok = file:del_dir(Dir)
    end.
