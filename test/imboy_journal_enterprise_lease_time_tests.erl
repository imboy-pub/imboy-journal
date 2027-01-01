-module(imboy_journal_enterprise_lease_time_tests).
-include_lib("eunit/include/eunit.hrl").

initial() ->
    imboy_journal_decision_machine:init(#{name=>enterprise_lease_fixture,
        required_consumers=>[<<"pg">>],projection_authority=>{{<<"d">>,<<"t">>,<<"l">>},<<1:256>>},
        projection_deadline=>true}).
meta(V,Time) -> #{machine_version=>V,index=>21,term=>1,system_time=>Time}.
run(M,C,S) -> imboy_journal_decision_machine:apply(M,C,S).
identity() -> #{tenant=><<"enterprise-fixture">>,actor=>101,device=><<"enterprise-http:v1">>,session=><<159,0:248>>}.

same_replicated_issue_time_and_fence_versions_test() ->
    S0=initial(),I=identity(),C={ensure_enterprise_lease_versions_at,session,I},
    %% If the producer's wall clock is one millisecond ahead, historical
    %% semantics reject that proof. The new command returns the exact
    %% committed Ra timestamp instead, with exactly the same fences.
    {S1,{ok,V,1000}}=run(meta(68,1000),C,S0),
    {Legacy,{ok,V}}=run(meta(68,1000),{ensure_lease_versions,session,I},S0),
    ?assertEqual(Legacy,S1),
    {S1,{ok,V,1001}}=run(meta(68,1001),C,S1),
    Proof=I#{aud=>session,versions=>V,issued_at_ms=>1000,expires_at_ms=>2000},
    ?assertEqual({S1,{error,lease_not_yet_valid}},run(meta(68,1000),{check_lease,session,Proof#{issued_at_ms:=1001}},S1)),
    ?assertEqual({S1,{error,lease_not_yet_valid}},run(meta(68,999),{check_lease,session,Proof},S1)),
    ?assertEqual({S1,ok},run(meta(68,1000),{check_lease,session,Proof},S1)),
    ?assertEqual({S1,ok},run(meta(68,1999),{check_lease,session,Proof},S1)),
    ?assertEqual({S1,{error,lease_expired}},run(meta(68,2000),{check_lease,session,Proof},S1)),
    Key={user,maps:get(tenant,I),101},
    {Revoked,ok}=run(meta(68,1001),{set_lease_fence,Key,2,revoked},S1),
    ?assertEqual({Revoked,{error,lease_fence_mismatch}},run(meta(68,1001),C,Revoked)),
    ?assertEqual({Revoked,{error,lease_fence_mismatch}},run(meta(68,1001),{check_lease,session,Proof},Revoked)).

c2c_exact_versions_and_legacy_unsupported_test() ->
    S0=initial(),I=(identity())#{subject=>102}, C={ensure_enterprise_lease_versions_at,c2c_send,I},
    {S1,{ok,V,9999}}=run(meta(68,9999),C,S0),
    ?assertEqual(6,map_size(V)),
    {Legacy,{ok,V}}=run(meta(67,9999),{ensure_lease_versions,c2c_send,I},S0),
    ?assertEqual(Legacy,S1),
    ?assertEqual({S0,{error,unsupported_command}},run(meta(67,9999),C,S0)),
    ?assertEqual({S0,{error,unsupported_command}},run(meta(66,9999),C,S0)),
    P=I#{aud=>c2c_send,versions=>V,issued_at_ms=>9999,expires_at_ms=>10000},
    ?assertEqual({S1,ok},run(meta(68,9999),{check_lease,c2c_send,P},S1)),
    ?assertEqual({S1,{error,lease_expired}},run(meta(68,10000),{check_lease,c2c_send,P},S1)).

reject_bad_time_before_any_fence_write_test_() ->
    S=initial(),C={ensure_enterprise_lease_versions_at,session,identity()},
    [?_assertEqual({S,{error,lease_time_unavailable}},run(M,C,S)) || M <-
        [maps:remove(system_time,meta(68,0)),meta(68,0),meta(68,-1),meta(68,1 bsl 63),meta(68,1.0),meta(68,undefined)]].

reject_nonenterprise_or_invalid_identity_test_() ->
    S=initial(),I=identity(),
    [?_assertEqual({S,{error,invalid_lease_identity}},run(meta(68,500),{ensure_enterprise_lease_versions_at,A,X},S)) || {A,X}<- [
      {session,I#{device:=<<"ordinary-phone">>}},{session,I#{issued_at_ms=>1}},{session,maps:remove(session,I)},
      {c2c_send,I#{subject=>101}},{c2c_send,I},{unknown,I}]].

facade_rejects_bad_identity_before_transport_test() ->
    ?assertEqual({error,invalid_lease_identity},imboy_journal:ensure_enterprise_lease_versions_at(session,(identity())#{device:=<<"ordinary-phone">>},5000)),
    ?assertEqual({error,invalid_lease_identity},imboy_journal:ensure_enterprise_lease_versions_at(c2c_send,identity(),5000)).
