-module(imboy_journal_enterprise_group_member_apply_tests).
-compile({no_auto_import,[apply/2]}).

-include_lib("eunit/include/eunit.hrl").
-define(T,<<"qa-member-tenant">>).
-define(G,19).
-define(E,1).
-define(FP,<<"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb">>).
-define(HASH,<<9:256>>).
-define(A,imboy_journal_enterprise_group_member_authority).
-define(W,imboy_journal_wal_machine).

whole_batch_replay_role_remove_rejoin_test() ->
    {S0,OnlySystemFloor}=fixture(),
    Token=token(2),
    Intent=intent(add,[103],#{103=>absent},2,Token,2),
    {Held,Cmd}=prepare(Intent,OnlySystemFloor),
    ?assertEqual({Held,{error,reader_admission_required}},
        apply({enterprise_system_group_member_context,Cmd,?FP,1},Held)),
    {Ready,ok}=apply({install_enterprise_group_member_control_floor,1,?HASH},Held),
    {Ready,{ok,R1,Events1}}=apply({enterprise_system_group_member_context,Cmd,?FP,1},Ready),
    ?assertEqual(1,length(Events1)),
    {Ready,{error,system_member_context_changed}}=apply({mutate_enterprise_system_group_members,Cmd,R1,[],?FP,1},Ready),
    {Added,{ok,committed,Receipt1}}=apply({mutate_enterprise_system_group_members,Cmd,R1,Events1,?FP,1},Ready),
    ?assertEqual({ok,active,1},imboy_journal_group_auth:member_status(?G,?T,?E,103,Added)),
    ?assertEqual(1,head(Added)),
    {Added,{ok,duplicate,Receipt1}}=apply({mutate_enterprise_system_group_members,Cmd,R1,Events1,?FP,1},Added),
    D1=maps:get(receipt_digest,Receipt1),
    {Added,false}=apply({enterprise_system_group_member_publication,Intent,D1},Added),
    {Added,{error,system_member_receipt_settlement_unavailable}}=
        apply({settle_enterprise_system_group_member_receipt,Intent,D1,Token},Added),
    {S1,ok}=publish_settle(Added,Intent,Receipt1,#{101=>{1,9000},102=>{1,9000},103=>{1,9000}}),
    ?assertNotEqual(S0,S1),

    I2=intent(roles,[{102,3},{102,2}],#{102=>{active,1,1}},3,token(3),3),
    {S2,R2}=commit(S1,I2),
    #{receipt:=#{effects:=[#{before:={active,1,1},'after':={active,1,3}},
                           #{before:={active,1,3},'after':={active,1,2}}]}}=R2,
    ?assertEqual(3,head(S2)),
    {S3,ok}=publish_settle(S2,I2,R2,#{101=>{1,9000},102=>{1,9000},103=>{1,9000}}),

    I3=intent(remove,[103],#{103=>{active,1,1}},4,token(4),4),
    {S4,R3}=commit(S3,I3),
    ?assertEqual({ok,revoked,2},imboy_journal_group_auth:member_status(?G,?T,?E,103,S4)),
    ?assertEqual(4,head(S4)),
    {S5,ok}=publish_settle(S4,I3,R3,#{101=>{1,9000},102=>{1,9000}}),
    I4=intent(add,[103],#{103=>{revoked,2}},5,token(5),5),
    {S6,R4}=commit(S5,I4),
    ?assertEqual({ok,active,3},imboy_journal_group_auth:member_status(?G,?T,?E,103,S6)),
    ?assertEqual(5,head(S6)),
    {S7,ok}=publish_settle(S6,I4,R4,#{101=>{1,9000},102=>{1,9000},103=>{3,9000}}),

    I5=intent(remove,[101],#{101=>{active,1,5}},6,token(6),6),
    {S8,C5}=prepare(I5,S7),
    {S8,{rejected,_}}=apply({enterprise_system_group_member_context,C5,?FP,1},S8),
    {S9,{ok,rejected,R5}}=apply({mutate_enterprise_system_group_members,C5,undefined,[],?FP,1},S8),
    ?assertEqual(5,head(S9)),
    ?assertEqual({ok,active,1},imboy_journal_group_auth:member_status(?G,?T,?E,101,S9)),
    {_Final,ok}=publish_settle(S9,I5,R5,#{101=>{1,9000},102=>{1,9000},103=>{3,9000}}).

stale_after_context_is_durable_rejection_test() ->
    {_,OnlyFloor}=fixture(),
    {S0,ok}=apply({install_enterprise_group_member_control_floor,1,?HASH},OnlyFloor),
    I=intent(add,[103],#{103=>absent},2,token(2),2),
    {Held,C}=prepare(I,S0),
    {Held,{ok,R,Events}}=apply({enterprise_system_group_member_context,C,?FP,1},Held),
    K= <<"enterprise-credential-authority:integration_system:2">>,
    {P,ok}=apply({revision_fence,?T,{prepare,K,3,<<>>}},Held),
    {Revoked,ok}=apply({revision_fence,?T,{resolve,K,3,<<0>>}},P),
    {After,{ok,rejected,Result}}=apply({mutate_enterprise_system_group_members,C,R,Events,?FP,1},Revoked),
    ?assertEqual(system_member_entitlement_stale,maps:get(reason,Result)),
    ?assertEqual(0,head(After)),
    ?assertEqual({ok,absent},imboy_journal_group_auth:member_status(?G,?T,?E,103,After)),
    {After,{ok,duplicate,Result}}=apply({mutate_enterprise_system_group_members,C,R,Events,?FP,1},After),
    {_Final,ok}=publish_settle(After,I,Result,#{101=>{1,9000},102=>{1,9000}}).

published_before_settlement_and_marker_gap_test() ->
    {_,Floor}=fixture(),
    {S0,ok}=apply({install_enterprise_group_member_control_floor,1,?HASH},Floor),
    I=intent(add,[103],#{103=>absent},2,token(2),2),
    {Committed,Result}=commit(S0,I),
    D=maps:get(receipt_digest,Result),Grants=#{101=>{1,9000},102=>{1,9000},103=>{1,9000}},
    Token=token(2),
    {Published,ok}=apply({publish_group_parent_authority,?T,?G,?E,2,Token,Grants},Committed),
    %% Simulated interruption after publish but before PG completion/settle.
    {Published,true}=apply({enterprise_system_group_member_publication,I,D},Published),
    {Published,{error,system_member_receipt_pending}}=
        apply({hold_group_parent_authority,?T,?G,?E,3,token(3)},Published),
    RefreshToken = <<"workspace-refresh:member-receipt-gap">>,
    Refresh={publish_group_parent_authority,?T,?G,?E,3,RefreshToken,Grants},
    {Published,{error,system_member_receipt_pending}}=apply(Refresh,Published),
    {Published,ok}=apply({publish_group_parent_authority,?T,?G,?E,2,Token,Grants},Published),
    {Settled,ok}=apply({settle_enterprise_system_group_member_receipt,I,D,Token},Published),
    %% Simulated interruption after actual J settlement before PG marker.
    %% Legitimate refresh now proceeds; exact old settlement replay still works.
    {Refreshed,ok}=apply(Refresh,Settled),
    {Refreshed,true}=apply({enterprise_system_group_member_publication,I,D},Refreshed),
    {Refreshed,ok}=apply({settle_enterprise_system_group_member_receipt,I,D,Token},Refreshed),
    {Refreshed,false}=apply({enterprise_system_group_member_publication,I,<<0:256>>},Refreshed),
    {Refreshed,{error,system_member_receipt_settlement_unavailable}}=
        apply({settle_enterprise_system_group_member_receipt,I,D,token(99)},Refreshed),
    ?assertEqual(1,head(Refreshed)),
    ?assertEqual({ok,active,1},imboy_journal_group_auth:member_status(?G,?T,?E,103,Refreshed)).

capability_probe_requires_exact_v68_reader_and_member_marker_test() ->
    {NoFloor,OnlySystem}=fixture(),
    Probe=#{<<"capability_probe">>=><<"member-control-v68">>},
    C={enterprise_system_group_member_context,Probe,?FP,1},
    {NoFloor,{error,reader_admission_required}}=apply(C,NoFloor),
    {OnlySystem,{error,reader_admission_required}}=apply(C,OnlySystem),
    {Ready,ok}=apply({install_enterprise_group_member_control_floor,1,?HASH},OnlySystem),
    {Ready,<<"member-control-v68">>}=apply(C,Ready),
    {Ready,{error,reader_admission_required}}=
        apply({enterprise_system_group_member_context,Probe,<<"retired-peer">>,1},Ready),
    {Ready,{error,reader_admission_required}}=
        apply({enterprise_system_group_member_context,Probe,?FP,2},Ready),
    {Ready,{error,invalid_system_member_authority}}=
        apply({enterprise_system_group_member_context,Probe#{extra=>true},?FP,1},Ready),
    ?assertEqual(0,head(Ready)).

fixture()->
    Empty=?W:init(#{name=>oa_member_apply}),
    Member=#{version=>1,status=>active,muted_until_ms=>0},
    Token=token(1),
    {Owned,{ok,_}}=apply({activate_parent_group_baseline,?G,?T,?E,0,#{101=>Member,102=>Member},Token},Empty),
    {Published,ok}=apply({publish_group_parent_authority,?T,?G,?E,1,Token,#{101=>{1,9000},102=>{1,9000}}},Owned),
    {Ranked,ok}=apply({bind_parent_group_moderation_roles,?T,?G,?E,#{101=>{1,5},102=>{1,1}}},Published),
    {Floor,ok}=apply({install_c2g_system_reader_floor,1,[?FP],[],?HASH},Ranked),
    {Ranked,Floor}.

intent(Op,Targets,Expected,R,Token,Ordinal)->
    Org=3,Source=1,Cred=2,Ws=4,
    Binding= <<"enterprise-organization-binding:1:",(binary:copy(<<"a">>,64))/binary>>,
    Uids=lists:usort([case T of {U,_}->U;U->U end||T<-Targets]),
    Revs=lists:sort([{<<"enterprise-credential-authority:integration_system:2">>,R,<<1>>},
        {<<"enterprise-source-authority:integration_system:1">>,R,<<1>>},
        {Binding,R,<<1,Org:64,0:64>>},{<<"organization-lifecycle:3">>,R,<<"active">>},
        {<<"enterprise-external-identities:3:integration_system:1">>,R,<<"external-identity-bindings-v1">>}]
        ++lists:append([[{<<"enterprise-account:",(integer_to_binary(U))/binary>>,R,<<"active:0">>},
            {<<"organization-member:3:",(integer_to_binary(U))/binary>>,R,<<"member">>},
            {<<"workspace-member:4:",(integer_to_binary(U))/binary>>,R,<<1>>}]||U<-Uids])),
    #{identity=>#{tenant=>?T,organization_id=>Org,source_id=>Source,group_id=>?G,epoch=>?E,
        operation_id=><<Ordinal:128>>,request_digest=><<Ordinal:256>>,parent_revision=>R,
        parent_token_digest=>crypto:hash(sha256,Token),operation=>Op,credential_epoch=>R,
        credential_id=>Cred,binding_revision_key=>Binding,workspace_id=>Ws,
        entitlement_digest=>crypto:hash(sha256,term_to_binary(Revs,[deterministic,{minor_version,2}]))},
        owner_uid=>101,targets=>Targets,expected=>Expected,max_active=>10,deadline_ms=>8000,
        parent_token=>Token,revisions=>Revs}.

prepare(#{identity:=#{parent_revision:=R},parent_token:=Token,revisions:=Revs}=I,S0)->
    {Held,ok}=apply({hold_group_parent_authority,?T,?G,?E,R,Token},S0),
    Fenced=lists:foldl(fun({K,V,Val},S)->fence(K,V,Val,S) end,Held,Revs),
    {ok,Key,Digest}=?A:capability_binding(I),
    {fence(Key,R,Digest,Fenced),#{capability_revision=>R,intent=>I}}.
fence(K,V,Val,S)->
    {P,ok}=apply({revision_fence,?T,{prepare,K,V,<<>>}},S),
    {N,ok}=apply({revision_fence,?T,{resolve,K,V,Val}},P),N.
commit(S,I)->
    {Held,C}=prepare(I,S),
    {Held,{ok,R,Events}}=apply({enterprise_system_group_member_context,C,?FP,1},Held),
    {N,{ok,committed,Result}}=apply({mutate_enterprise_system_group_members,C,R,Events,?FP,1},Held),
    {N,Result}.
publish_settle(S,#{identity:=#{parent_revision:=R},parent_token:=Token}=I,Result,Grants)->
    D=maps:get(receipt_digest,Result),
    {P,ok}=apply({publish_group_parent_authority,?T,?G,?E,R,Token,Grants},S),
    {P,true}=apply({enterprise_system_group_member_publication,I,D},P),
    apply({settle_enterprise_system_group_member_receipt,I,D,Token},P).
token(N)-> <<"qa-member-token-",(integer_to_binary(N))/binary>>.
head(S)->?W:query_partition_head(<<"c2gctl:19">>,S).
apply(C,S)->?W:apply(#{machine_version=>68,index=>erlang:unique_integer([positive,monotonic]),system_time=>1000},C,S).
