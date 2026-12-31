-module(imboy_journal_c2c_revision_append_tests).
-include_lib("eunit/include/eunit.hrl").
-define(T,<<"t">>).
-define(P,<<"c2c:11:12">>).
-define(K1,<<"organization-member:99:11">>).
-define(K2,<<"organization-member:99:12">>).

guarded_revision_preconditions_test() ->
    M=#{machine_version=>67,index=>11,term=>1,system_time=>1000},
    Apply=fun(C,S)->imboy_journal_wal_machine:apply(M,C,S) end,
    S0=imboy_journal_wal_machine:init(#{name=>revisions}),
    {S1,{ok,_}}=Apply({activate_partition_cutover,?P,?T,1,1,1,0},S0),
    I=identity(),
    {S,{ok,V}}=Apply({ensure_lease_versions,c2c_send,I},S1),
    Proof=I#{aud=>c2c_send,issued_at_ms=>900,expires_at_ms=>2000,versions=>V},
    E=event(),
    R=[{?K1,1,<<"owner">>},{?K2,1,<<"member">>}],
    Cmd={append_if_owner_and_revisions,1,Proof,R,E},
    ?assertEqual({S,{error,revision_precondition_failed}},Apply(Cmd,S)),
    ?assertEqual({S,{error,revision_precondition_required}},Apply({append_if_owner_and_lease,1,Proof,E},S)),
    ?assertEqual({S,{error,invalid_revision_precondition}},Apply(setelement(4,Cmd,[]),S)),
    ?assertEqual({S,{error,invalid_revision_precondition}},Apply(setelement(4,Cmd,[hd(R),hd(R)]),S)),
    {P1,ok}=Apply({revision_fence,?T,{prepare,?K1,1,<<>>}},S),
    {P2,ok}=Apply({revision_fence,?T,{resolve,?K1,1,<<"owner">>}},P1),
    {P3,ok}=Apply({revision_fence,?T,{prepare,?K2,1,<<>>}},P2),
    ?assertEqual({P3,{error,revision_precondition_failed}},Apply(Cmd,P3)),
    {Ready,ok}=Apply({revision_fence,?T,{resolve,?K2,1,<<"member">>}},P3),
    {Revoking,ok}=Apply({revision_fence,?T,{prepare,?K2,2,<<>>}},Ready),
    ?assertEqual({Revoking,{error,revision_precondition_failed}},Apply(Cmd,Revoking)),
    {Rehired,ok}=Apply({revision_fence,?T,{resolve,?K2,2,<<"member">>}},Revoking),
    ?assertEqual({Rehired,{error,revision_precondition_failed}},Apply(Cmd,Rehired)),
    {Retired,ok}=Apply({revision_fence,?T,{retire,?K2}},Rehired),
    ?assertEqual({Retired,{error,revision_precondition_failed}},Apply(Cmd,Retired)),
    ?assertEqual({Ready,{error,revision_precondition_failed}},
        Apply(setelement(4,Cmd,[{?K1,1,<<"member">>},{?K2,1,<<"member">>}]),Ready)),
    {Committed,{ok,committed,<<"org-att">>,?P,1}}=Apply(Cmd,Ready),
    ?assertEqual({Committed,{ok,duplicate,<<"org-att">>,?P,1}},Apply(Cmd,Committed)),
    {Changed,ok}=Apply({revision_fence,?T,{prepare,?K2,2,<<>>}},Committed),
    {Changed2,ok}=Apply({revision_fence,?T,{resolve,?K2,2,<<"member">>}},Changed),
    ?assertEqual({Changed2,{ok,duplicate,<<"org-att">>,?P,1}},Apply(Cmd,Changed2)),
    ?assertEqual({Changed2,{error,idempotency_conflict}},
        Apply(setelement(4,Cmd,[{?K1,1,<<"owner">>},{?K2,2,<<"member">>}]),Changed2)),
    Plain=(maps:remove(revision_preconditions_required,E))#{event_id:=<<"plain">>,idempotency_key:=<<"plain">>},
    ?assertMatch({_,{ok,committed,<<"plain">>,?P,1}},Apply({append_if_owner_and_lease,1,Proof,Plain},S)).

identity()->#{tenant=>?T,actor=>11,subject=>12,device=><<"d">>,session=><<"s">>}.
event()->#{event_id=><<"org-att">>,idempotency_key=><<"org-att">>,partition_key=>?P,
    schema_version=>1,event_type=><<"message.c2c.accepted">>,producer_id=><<"11">>,
    payload=><<"opaque attachment reference">>,revision_preconditions_required=>true}.

real_revision_first_apply_and_recovery_test_() ->
    {timeout,45,fun()->
        Dir=filename:join("/tmp","journal-org-revision-"++os:getpid()++"-"++
                         integer_to_list(erlang:unique_integer([positive]))),
        ok=file:make_dir(Dir),
        try
            with_store(Dir,fun(Peer)->
                I=identity(),
                {ok,{ok,_},_}=p(Peer,activate_partition_cutover,[?P,?T,1,1,1,0,5000]),
                {ok,{ok,V},_}=p(Peer,ensure_lease_versions,[c2c_send,I,5000]),
                Now=erlang:system_time(millisecond),
                Proof=I#{aud=>c2c_send,issued_at_ms=>Now-1000,expires_at_ms=>Now+60000,versions=>V},
                R=[{?K1,1,<<"owner">>},{?K2,1,<<"member">>}],
                lists:foreach(fun({K,Rev,Role})->
                    {ok,ok,_}=p(Peer,revision_fence,[?T,{prepare,K,Rev,<<>>},5000]),
                    {ok,ok,_}=p(Peer,revision_fence,[?T,{resolve,K,Rev,Role},5000])
                end,R),
                %% Request holds the old proof+revision list while rehire is
                %% ordered first by Ra. No PG or client lease change involved.
                {ok,ok,_}=p(Peer,revision_fence,[?T,{prepare,?K2,2,<<>>},5000]),
                ?assertMatch({ok,{error,revision_precondition_failed},_},
                    p(Peer,append_if_owner_and_revisions,[event(),1,Proof,R,5000])),
                {ok,ok,_}=p(Peer,revision_fence,[?T,{resolve,?K2,2,<<"member">>},5000]),
                ?assertMatch({ok,{error,revision_precondition_failed},_},
                    p(Peer,append_if_owner_and_revisions,[event(),1,Proof,R,5000])),
                R2=[{?K1,1,<<"owner">>},{?K2,2,<<"member">>}],
                ?assertMatch({ok,{ok,committed,<<"org-att">>,?P,1},_},
                    p(Peer,append_if_owner_and_revisions,[event(),1,Proof,R2,5000])),
                ?assertMatch({ok,{ok,duplicate,<<"org-att">>,?P,1},_},
                    p(Peer,append_if_owner_and_revisions,[event(),1,Proof,R2,5000]))
            end),
            with_store(Dir,fun(Peer)->
                {ok,{ok,#{revision_preconditions_required:=true,
                          revision_precondition_digest:=Digest,payload:=Body,partition_seq:=1}},_}=
                    p(Peer,get_event,[<<"org-att">>,5000]),
                ?assertEqual(maps:get(payload,event()),Body),
                ?assertEqual(imboy_journal_revision_fence:expected_digest(
                    [{?K1,1,<<"owner">>},{?K2,2,<<"member">>}]),Digest)
            end)
        after file:del_dir_r(Dir) end
    end}.

p(Peer,Op,Args)->peer:call(Peer,imboy_journal,Op,Args,10000).
with_store(Dir,Fun)->
    Paths=[filename:absname(P)||P<-code:get_path(),filelib:is_dir(P)],
    {ok,Peer,_}=peer:start(#{connection=>standard_io,peer_down=>continue,
                            args=>["+S","2","-pa"|lists:reverse(Paths)]}),
    try
        {ok,_}=peer:call(Peer,imboy_journal_single_recovery_tests,open_store,
                         [Dir,[{required_consumers,[<<"pg">>]}]],20000),
        Fun(Peer),
        ok=peer:call(Peer,application,stop,[imboy_journal],15000)
    after peer:stop(Peer) end.
