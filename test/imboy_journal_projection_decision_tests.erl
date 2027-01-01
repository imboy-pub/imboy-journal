-module(imboy_journal_projection_decision_tests).
-include_lib("eunit/include/eunit.hrl").
-define(D, imboy_journal_projection_decision).
-define(M, imboy_journal_wal_machine).
-define(K, {<<"c">>, <<"p">>}).
-define(DOM, {<<"deployment">>, <<"tenant">>, <<"lineage">>}).
-define(A, {<<"blue">>, 1, <<"one">>}).
-define(B, {<<"green">>, 2, <<"two">>}).
-define(C, {<<"blue-restarted">>, 3, <<"three">>}).
-define(META, #{machine_version => 63, index => 9}).
-define(FIRST, {commit, ?A, <<"d1">>, 0, 1, <<"e1">>, 2}).

setup() ->
    {Public, Private} = crypto:generate_key(eddsa, ed25519),
    S = ?M:init(#{name => test, required_consumers => [<<"c">>]}),
    Events = #{<<"e1">> => #{event_id => <<"e1">>, partition_key => <<"p">>, partition_seq => 1},
               <<"e2">> => #{event_id => <<"e2">>, partition_key => <<"p">>, partition_seq => 2}},
    T = gb_trees:from_orddict([{1, {<<"e1">>, 3}}, {2, {<<"e2">>, 4}}]),
    {Private, S#{projection_authority => {?DOM, Public}, events => Events,
                 partition_seq => #{<<"p">> => 2}, partition_index => #{<<"p">> => T}}}.

sign(Key, Payload) ->
    Sig = crypto:sign(eddsa, none, term_to_binary(Payload, [deterministic]), [Key, ed25519]),
    {projection_decision, Payload, Sig}.

step(Key, Id, Op, S) ->
    ?D:apply(?META, sign(Key, {imboy_projection_v1, ?DOM, ?K, Id, Op}), S).

active(Key, Id, Prefix, S) ->
    {ok, I} = step(Key, Id, {install, Prefix}, S),
    {ok, I} = step(Key, Id, {install, Prefix}, I),
    {ok, A} = step(Key, Id, {activate, Prefix}, I),
    {ok, A} = step(Key, Id, {activate, Prefix}, A),
    A.

% This unit test models the caller's successful checkpoint, not actual reclaim.
advance(Key, Id, Op, S) ->
    {advance, N, <<"c">>, <<"p">>, Seq} = step(Key, Id, Op, S),
    N#{checkpoints := #{?K => Seq}}.

committed_decision_test() ->
    {Key, S} = setup(),
    A = active(Key, ?A, 0, S),
    ?assertMatch({error, _}, step(Key, ?A, {commit, ?A, <<"d2">>, 1, 2, <<"e2">>, 2}, A)),
    ?assertMatch({error, _}, step(Key, ?A, setelement(6, ?FIRST, <<"e2">>), A)),
    ?assertMatch({error, _}, step(Key, ?A, setelement(7, ?FIRST, 0), A)),
    ?assertMatch({error, _}, step(Key, ?A, ?FIRST, A#{events := #{}})),
    ?assertMatch({error, _}, step(Key, ?A, ?FIRST, A#{partition_index := #{}})),
    N = advance(Key, ?A, ?FIRST, A),
    ?assertEqual({duplicate, 1}, step(Key, ?A, ?FIRST, N#{events := #{}})),
    ?assertMatch({error, _}, step(Key, ?A, setelement(6, ?FIRST, <<"e2">>), N)),
    ?assertMatch({error, _}, step(Key, ?A, {commit, ?A, <<"d1">>, 1, 2, <<"e2">>, 2}, N)),
    ?assertMatch({error, _}, step(Key, ?A, setelement(3, ?FIRST, <<"other">>), N)).

handoff_test() ->
    {Key, S} = setup(),
    A = active(Key, ?A, 0, S),
    {ok, F} = step(Key, ?A, {freeze, 2}, A),
    ?assertMatch({error, _}, step(Key, ?A, ?FIRST, F)),
    ?assertMatch({error, _}, step(Key, ?B, {install, 1}, F)),
    ?assertMatch({error, _}, step(Key, ?A, {activate, 2}, F)),
    B = active(Key, ?B, 2, binary_to_term(term_to_binary(F), [safe])),
    ?assertMatch({error, _}, step(Key, ?A, ?FIRST, B)),
    ?assertMatch({error, _}, step(Key, ?B, setelement(2, ?FIRST, ?B), B)),
    Recover = setelement(1, ?FIRST, recover),
    ?assertMatch({error, _}, step(Key, ?B, setelement(2, Recover, ?B), B)),
    ?assertMatch({error, _}, step(Key, ?B, setelement(2, Recover, {<<"x">>,1,<<"one">>}), B)),
    N = advance(Key, ?B, Recover, B),
    {ok, F2} = step(Key, ?B, {freeze, 2}, N),
    C = active(Key, ?C, 2, binary_to_term(term_to_binary(F2), [safe])),
    ?assertMatch({error, _}, step(Key, ?B, Recover, C)),
    Done = advance(Key, ?C, {recover, ?A, <<"d2">>, 1, 2, <<"e2">>, 2}, C),
    ?assertMatch({error, _}, step(Key, ?C, {freeze, 1}, Done)).

authority_test() ->
    {Key, S} = setup(),
    Payload = {imboy_projection_v1, ?DOM, ?K, ?A, {install, 0}},
    Cmd = sign(Key, Payload),
    {Wrong, _} = setup(),
    [?assertMatch({error, _}, ?D:apply(?META, Bad, S))
        || Bad <- [sign(Wrong, Payload), setelement(3, Cmd, <<>>),
                   setelement(2, Cmd, setelement(3, Payload, {<<"c">>, <<"other">>})),
                   sign(Key, setelement(5, Payload, {install, 1})),
                   sign(Key, setelement(3, Payload, {<<"other">>, <<"p">>})),
                   sign(Key, setelement(2, Payload, setelement(1, ?DOM, <<"new">>))),
                   sign(Key, setelement(2, Payload, setelement(2, ?DOM, <<"new">>))),
                   sign(Key, setelement(2, Payload, setelement(3, ?DOM, <<"new">>)))]],
    ?assertMatch({error, _}, ?D:apply(?META, Cmd, maps:remove(projection_authority, S))),
    ?assertMatch({error, _}, ?D:apply(#{index => 1, machine_version => 62}, Cmd, S)).

receipt_boundary_test() ->
    {Key, S} = setup(),
    A = active(Key, ?A, 0, S),
    ?assertEqual({error, projection_receipts_full},
                 step(Key, ?A, ?FIRST, A#{max_dedup_entries := 0})),
    N = advance(Key, ?A, ?FIRST, A),
    ?assertMatch({error, _}, step(Key, ?A, setelement(1, ?FIRST, recover), N)),
    {ok,F} = step(Key, ?A, {freeze,2}, N),
    B = active(Key, ?B, 2, F),
    ?assertMatch({error, _}, step(Key, ?B, ?FIRST, B)),
    ?assertEqual({duplicate,1}, step(Key, ?B, setelement(1, ?FIRST, recover), B)).

event_length_test() ->
    {Key, S} = setup(),
    Event = binary:copy(<<"x">>,1024),
    Entry = #{event_id => Event, partition_key => <<"p">>, partition_seq => 1},
    T = gb_trees:from_orddict([{1,{Event,3}}]),
    A = active(Key, ?A, 0, S#{events := #{Event => Entry}, partition_index := #{<<"p">> => T}}),
    ?assertMatch({advance,_,_,_,1}, step(Key, ?A, setelement(6,?FIRST,Event), A)),
    ?assertEqual({error,invalid_projection_decision},
                 step(Key, ?A, setelement(6,?FIRST,<<Event/binary,1>>), A)).

-define(V63, imboy_journal_decision_machine).

multi_consumer_reclaim_test() ->
    {Pub, Key} = crypto:generate_key(eddsa, ed25519),
    S = ?V63:init(#{name => test, required_consumers => [<<"c">>, <<"search">>],
                    projection_authority => {?DOM, Pub}}),
    E = #{event_id => <<"e1">>, partition_key => <<"p">>, schema_version => 1,
          payload => <<"synthetic">>, idempotency_key => <<"k">>, event_type => <<"message.created">>},
    Apply = fun(N, Cmd, State) ->
        ?V63:apply(#{index => N, machine_version => 63, system_time => 1000 + N}, Cmd, State)
    end,
    {S1, {ok, committed, _, _, 1}} = Apply(1, {append, E}, S),
    Cmd = fun(C, Op) -> sign(Key, {imboy_projection_v1, ?DOM, {C, <<"p">>}, ?A, Op}) end,
    {S2, ok} = Apply(2, Cmd(<<"c">>, {install,0}), S1),
    {S3, ok} = Apply(3, Cmd(<<"c">>, {activate,0}), S2),
    First = Cmd(<<"c">>, setelement(7, ?FIRST, 1)),
    {S4, {ok, checkpointed,1}, []} = Apply(4, First, S3),
    ?assertEqual([1], ?M:live_indexes(S4)),
    ?assertMatch({S4,{error,_}}, Apply(5, {checkpoint,<<"search">>,<<"p">>,1}, S4)),
    ?assertMatch({S4,{error,_}}, Apply(6, setelement(3, First, <<0:512>>), S4)),
    {S7, ok} = Apply(7, Cmd(<<"search">>, {install,0}), S4),
    {S8, ok} = Apply(8, Cmd(<<"search">>, {activate,0}), S7),
    ?assertMatch({S8,{error,projection_decision_conflict}},
                 Apply(9, Cmd(<<"search">>, setelement(7,?FIRST,1)), S8)),
    Other = Cmd(<<"search">>, {commit,?A,<<"s1">>,0,1,<<"e1">>,1}),
    Result = Apply(10, Other, S8),
    ?assertEqual(Result, Apply(10, Other, binary_to_term(term_to_binary(S8), [safe]))),
    {Done, {ok, checkpointed,1}, [{release_cursor,10,Done}]} = Result,
    ?assertEqual([], ?M:live_indexes(Done)),
    ?assertMatch({_,_,1,1,1}, ?V63:progress(?K, Done)),
    ?assertEqual({Done,{ok,checkpointed,1}}, Apply(11, First, Done)).

wire_role_test() ->
    Ops = [<<"projection_submit">>, <<"projection_progress">>],
    Role = <<"projection">>,
    lists:foreach(fun(Op) ->
        [ ?assertNot(imboy_journal_transport:op_allowed(R,Op,#{}))
          || R <- [Role,<<"backend">>,<<"read_only">>]],
        Config = #{role_ops => #{Role => Ops}},
        ?assert(imboy_journal_transport:op_allowed(Role,Op,Config)),
        ?assertNot(imboy_journal_transport:op_allowed(Role,Op,Config#{role_deny_ops => #{Role => Ops}})),
        ?assertMatch({error,_},imboy_journal_transport:decode_op(Op,#{},5000))
    end,Ops).

wire_actor_binding_test() ->
    {Key,S} = setup(),
    {projection_decision,_,Sig} = sign(Key,{imboy_projection_v1,?DOM,?K,?A,{install,0}}),
    B = fun base64:encode/1,
    Args = #{<<"domain">> => [B(X) || X <- tuple_to_list(?DOM)],
             <<"key">> => [B(<<"c">>),B(<<"p">>)],
             <<"actor">> => [B(<<"blue">>),1,B(<<"one">>)],
             <<"action">> => [<<"install">>,0], <<"signature">> => B(Sig)},
    Decode = fun(A) -> imboy_journal_transport:decode_op(<<"projection_submit">>,A,5000) end,
    {ok,{projection_wire,Cmd,5000}} = Decode(Args),
    ?assertMatch({ok,_},?D:apply(?META,Cmd,S)),
    {ok,{projection_wire,Changed,_}} = Decode(Args#{<<"actor">> := [B(<<"green">>),1,B(<<"one">>)]}),
    ?assertMatch({error,invalid_projection_decision},?D:apply(?META,Changed,S)),
    ?assertMatch({error,_},Decode(Args#{<<"extra">> => true})),
    ?assertMatch({error,_},Decode(Args#{<<"signature">> := B(<<1>>)})),
    ?assertMatch({error,_},Decode(Args#{<<"action">> := [<<"other">>,0]})).

signed_deadline_test() ->
    {Key, S} = setup(),
    Strict = S#{projection_deadline => true},
    {ok, I} = step(Key, ?A, {install,0}, Strict),
    Sign = fun(Op) -> sign(Key,{imboy_projection_v2,?DOM,?K,?A,Op,1001}) end,
    Meta = maps:put(system_time,1000,?META),
    ?assertMatch({error,_}, step(Key,?A,{activate,0},I)),
    {ok, A} = ?D:apply(Meta,Sign({activate,0}),I),
    Cmd = Sign(?FIRST),
    ?assertMatch({advance,_,_,_,1}, ?D:apply(Meta,Cmd,A)),
    ?assertEqual(?D:apply(Meta,Cmd,A), ?D:apply(Meta,Cmd,binary_to_term(term_to_binary(A)))),
    ?assertMatch({error,_}, step(Key,?A,?FIRST,A)),
    ?assertMatch({error,_}, ?D:apply(Meta,Cmd,maps:remove(projection_deadline,A))),
    {projection_decision,Payload,Sig} = Cmd,
    ?assertMatch({error,_},?D:apply(Meta,{projection_decision,setelement(6,Payload,2000),Sig},A)),
    lists:foreach(fun(M) ->
        ?assertMatch({A,{error,_}}, ?V63:apply(M,Cmd,A))
    end,[?META,Meta#{system_time := 1001},Meta#{system_time := 1100},Meta#{system_time := -1}]).

%% Replay only. A historical entry must replay identically after its cutoff.
%% This does not establish when a leader first applied the entry.
historical_deadline_replay_test() ->
    ?assertEqual(66, imboy_journal_decision_v66:version()),
    ?assertEqual(68, ?V63:version()),
    lists:foreach(fun historical_deadline_replay/1, [63,65]).

historical_deadline_replay(V) ->
    Until = 1700000000000,
    ?assert(erlang:system_time(millisecond) > Until),
    Meta = #{machine_version => V, index => 9, term => 1, system_time => Until - 1},
    {Pub, Key} = crypto:generate_key(eddsa, ed25519),
    Sign = fun(Op) -> sign(Key, {imboy_projection_v2,?DOM,?K,?A,Op,Until}) end,
    S = ?V63:init(#{name => test, required_consumers => [<<"c">>, <<"search">>],
                    projection_deadline => true, projection_authority => {?DOM, Pub}}),
    E = #{event_id => <<"e1">>, partition_key => <<"p">>, schema_version => 1,
          payload => <<"synthetic">>, idempotency_key => <<"k">>, event_type => <<"message.created">>},
    {S1,{ok,committed,_,_,1}} = ?V63:apply(Meta#{index := 6},{append,E},S),
    Install = sign(Key, {imboy_projection_v1,?DOM,?K,?A,{install,0}}),
    {I,ok} = ?V63:apply(Meta#{index := 7},Install,S1),
    {A,ok} = ?V63:apply(Meta#{index := 8},Sign({activate,0}),I),
    Cmd = Sign({commit,?A,<<"d1">>,0,1,<<"e1">>,1}),
    Snapshot = term_to_binary({Meta, Cmd, A}),
    ?assertMatch({_,{active,?A,0},0,0,1}, ?V63:progress(?K,A)),
    {M, C, Before} = binary_to_term(Snapshot, [safe]),
    {Before,ok} = ?V63:apply(M#{machine_version := 65},{machine_version,63,65},Before),
    ?assertMatch({Before,{error,owner_required}},
                 ?V63:apply(M#{machine_version := 65},{checkpoint,<<"c">>,<<"p">>,1},Before)),
    {After, {ok,checkpointed,1}, _} = Result = ?V63:apply(M,C,Before),
    ?assertEqual(Result, ?V63:apply(Meta,Cmd,A)),
    ?assertMatch({_,{active,?A,1},1,0,1}, ?V63:progress(?K,After)),
    ?assertMatch({A,{error,_}}, ?V63:apply(Meta#{system_time := Until},Cmd,A)).

expired_authorization_replay_test() ->
    {Key, S} = setup(),
    {ok, Installed} = step(Key, ?A, {install,0}, S#{projection_deadline => true}),
    Until = 1001,
    Sign = fun(Id, Op) -> sign(Key, {imboy_projection_v2,?DOM,?K,Id,Op,Until}) end,
    Before = maps:put(system_time, Until - 1, ?META),
    {Active,ok} = ?V63:apply(Before, Sign(?A,{activate,0}), Installed),
    {ok,Frozen} = step(Key, ?A, {freeze,0}, Active),
    {ok,NextInstalled} = step(Key, ?B, {install,0}, Frozen),
    {NextActive,ok} = ?V63:apply(Before, Sign(?B,{activate,0}), NextInstalled),
    Cases = [{Installed,Sign(?A,{activate,0})},
             {Active,Sign(?A,?FIRST)},
             {NextActive,Sign(?B,{recover,?A,<<"d1">>,0,1,<<"e1">>,2})}],
    lists:foreach(fun({State, Cmd}) ->
        lists:foreach(fun(Ts) ->
            Meta = Before#{system_time := Ts},
            Expected = {State,{error,invalid_projection_authority}},
            ?assertEqual(Expected, ?V63:apply(Meta,Cmd,State)),
            {LoggedMeta, LoggedCmd, Restored} =
                binary_to_term(term_to_binary({Meta, Cmd, State}), [safe]),
            ?assertEqual(Expected, ?V63:apply(LoggedMeta,LoggedCmd,Restored))
        end, [Until, Until + 1])
    end, Cases).

binding_upgrade_test() ->
    S = ?V63:init(#{name => test, required_consumers => [<<"c">>],
        projection_deadline => true, projection_authority => {?DOM, <<0:256>>}}),
    Legacy = S#{checkpoint_owners => #{?K => {active,?A,0}}},
    Meta = #{machine_version => 65,index => 9},
    {Legacy,ok} = ?V63:apply(Meta,{machine_version,63,65},Legacy),
    ?assertEqual(unknown, ?V63:binding(?K,Legacy)),
    Slot = {?A,<<"id">>,200,9,1,<<1:256>>},
    New = Legacy#{projection_bindings_v1 => #{?K => Slot}},
    Restored = binary_to_term(term_to_binary(New),[safe]),
    {New,ok} = ?V63:apply(Meta,{machine_version,63,65},Restored),
    ?assertEqual({?V63:progress(?K,Legacy),{<<"id">>,200,9,1,<<1:256>>}},
                 ?V63:binding(?K,Restored)),
    ?assertEqual(unknown,?V63:binding(?K,New#{checkpoint_owners => #{?K => {active,?B,0}}})),
    ?assertEqual(unknown,?V63:binding(?K,New#{projection_bindings_v1 => #{?K => invalid}})).

publication_fence_test() ->
    {Key,S} = setup(),
    A = (active(Key,?A,0,S))#{projection_deadline => true},
    M = #{machine_version => 66,index => 11,term => 3,system_time => 100},
    P = {imboy_publish_v1,?DOM,?K,?A,?FIRST,200},
    Cmd = setelement(1,sign(Key,P),projection_publish),
    {Pending,Receipt={published,11,3,_}} = ?V63:apply(M,Cmd,A),
    ?assertEqual({pending,P},?V63:publication(?K,Pending)),
    ?assertEqual(A,maps:without([projection_bindings_v1,projection_pending_v1],Pending)),
    ?assertEqual({Pending,Receipt},?V63:apply(M#{index := 15,term := 4},Cmd,Pending)),
    Other = setelement(1,sign(Key,setelement(6,P,201)),projection_publish),
    Legacy = sign(Key,setelement(1,P,imboy_projection_v2)),
    Freeze = sign(Key,{imboy_projection_v1,?DOM,?K,?A,{freeze,2}}),
    [?assertEqual({Pending,{error,unresolved_publication}},?V63:apply(M,C,Pending))
     || C <- [Other,Legacy,Freeze]],
    ?assertMatch({A,{error,_}},?V63:apply(M,setelement(1,Legacy,projection_publish),A)).

terminal_release_test() ->
    {Key,S} = setup(),
    {_,Pub} = maps:get(projection_authority,S),
    A = (active(Key,?A,0,S))#{projection_deadline => true},
    M = #{machine_version => 66,index => 11,term => 3,system_time => 300},
    P = {imboy_publish_v1,?DOM,?K,?A,?FIRST,200},
    Cmd = setelement(1,sign(Key,P),projection_publish),
    {Pending,{published,11,3,_}} = ?V63:apply(M,Cmd,A),
    {_,Slot} = ?V63:binding(?K,Pending),
    Sig = fun(Tag,U) -> element(3,sign(Key,{Tag,Pub,?K,?A,Slot,U})) end,
    Resolve = fun(U) -> {projection_settle,?K,U,Sig(imboy_settle_v1,U)} end,
    ?assertMatch({Pending,{error,_}},?V63:apply(M,Resolve(200),Pending)),
    {Done,{error,fenced}} = ?V63:apply(M,Resolve(-1),Pending),
    ?assertEqual(?V63:progress(?K,A),?V63:progress(?K,Done)),
    ?assertEqual(maps:get(events,A),maps:get(events,Done)),
    ?assertMatch({Done,{error,_}},?V63:apply(M,Resolve(199),Done)),
    Wrong = {projection_release,?K,Sig(imboy_release_v1,199)},
    ?assertMatch({Done,{error,invalid_release}},?V63:apply(M,Wrong,Done)),
    {Released,ok} = ?V63:apply(M,{projection_release,?K,Sig(imboy_release_v1,-1)},Done),
    ?assertEqual({Released,{error,closed}},?V63:apply(M,Cmd,Released)),
    ?assertMatch({Released,{error,_}},?V63:apply(M,Resolve(199),Released)).

effective_version_fence_test() ->
    {Key,S}=setup(),
    A=(active(Key,?A,0,S))#{projection_deadline=>true},
    P={imboy_publish_v1,?DOM,?K,?A,?FIRST,200},
    Cmd=setelement(1,sign(Key,P),projection_publish),
    Old=?V63:which_module(65),
    New=?V63:which_module(66),
    ?assertNotEqual(Old,New),
    Meta=#{machine_version=>65,index=>10,term=>2},
    {A,{error,version_required}}=Old:apply(Meta,Cmd,A),
    {A,ok}=New:apply(Meta#{machine_version:=66},{machine_version,65,66},A),
    {_,{published,11,2,_}}=New:apply(Meta#{machine_version:=66,index:=11},Cmd,A).

sync_barrier_preserves_state_test() ->
    {_,State}=setup(),
    Pending=State#{projection_pending_v1=>#{?K=>unresolved}},
    {Pending,ok}=imboy_journal_decision_v66:apply(
        #{machine_version=>66,index=>9,term=>1},projection_sync_barrier,Pending).
