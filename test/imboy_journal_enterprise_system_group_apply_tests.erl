-module(imboy_journal_enterprise_system_group_apply_tests).
-include_lib("eunit/include/eunit.hrl").

system_reader_floor_upgrade_test() ->
    A = binary:copy(<<"a">>,64), B = binary:copy(<<"b">>,64), C = binary:copy(<<"c">>,64),
    R = crypto:hash(sha256, <<"compatible fixture">>), M = imboy_journal_reader_floor,
    {F4,ok} = M:install(1,[A],R,#{}),
    ?assertNot(M:admitted_system(A,1,F4)),
    ?assertEqual({F4,{error,retired_reader_identity}}, M:install_system(2,[A],[],R,F4)),
    {F5,ok} = M:install_system(2,[B],[],R,F4),
    ?assert(M:admitted_system(B,2,F5)),
    ?assert(M:admitted(B,2,F5)),  % existing attachment remains supported
    ?assertNot(M:admitted(A,2,F5)),
    ?assertNot(M:admitted_system(B,1,F5)),
    ?assertEqual({F5,{error,stale_reader_floor}}, M:install(3,[C],R,F5)),
    ?assertEqual({F5,{error,retired_reader_identity}}, M:install_system(3,[A],[],R,F5)),
    {Next,ok} = M:install_system(3,[C],[],R,F5),
    ?assertNot(M:admitted_system(B,3,Next)),
    ?assert(M:admitted_system(C,3,binary_to_term(term_to_binary(Next),[safe]))).

system_append_authorization_and_ack_test() ->
    #{tenant:=T,now:=Now,meta:=Meta,apply:=Apply,resource:=Resource,command:=Cmd,proof:=Proof,
      bound:=Bound,event:=Event,fingerprint:=Fingerprint,target:=Target,response:=Response,
      event_id:=EventId,display:=Display} = binding_fixture(68,canonical_binding(),<<1,3:64,0:64>>,current),
    ?assertMatch({_,{error,reader_admission_required}},Apply(Cmd,Resource)),
    {Floor,ok} = Apply({install_c2g_system_reader_floor,1,[Fingerprint],[],<<9:256>>},Resource),
    ?assertEqual({ok,absent},imboy_journal_group_auth:member_status(19,T,1,999,Floor)),
    ?assertMatch({_,{ok,#{recipient_uids := [101,102]}}},
        Apply({enterprise_system_group_send_context,19,1,Proof,1,Display,Bound},Floor)),
    ?assertMatch({_,{error,reader_admission_required}},
        Apply({append_group_with_sequence,19,1,1,Proof,Event},Floor)),
    ?assertMatch({_,{error,unsupported_command}},
        imboy_journal_wal_machine:apply(Meta#{machine_version:=67},Cmd,Floor)),
    ?assertMatch({_,{error,reader_admission_required}},Apply(setelement(7,Cmd,binary:copy(<<"a">>,64)),Floor)),
    {Pending,ok}=Apply({revision_fence,T,{prepare,Target,2,<<>>}},Floor),
    ?assertMatch({_,{error,enterprise_resource_stale}},Apply(Cmd,Pending)),
    {Revoked,ok}=Apply({revision_fence,T,{resolve,Target,2,<<0>>}},Pending),
    ?assertMatch({_,{error,enterprise_resource_stale}},Apply(Cmd,Revoked)),
    ?assertEqual(0,imboy_journal_wal_machine:query_partition_head(<<"c2g:19">>,Revoked)),
    NoParent=maps:remove(group_parent_authority,Floor),
    ?assertMatch({_,{error,group_parent_authority_unavailable}},Apply(Cmd,NoParent)),
    Forced=Floor#{encrypted_groups=>#{{19,1}=>{<<"forced">>,1}}},
    ?assertMatch({_,{error,encrypted_message_required}},Apply(Cmd,Forced)),
    {Committed,{ok,committed,Response,{EventId,<<"c2g:19">>,1,43}}}=Apply(Cmd,Floor),
    ?assertEqual({ok,absent},imboy_journal_group_auth:member_status(19,T,1,999,Committed)),
    Phone=#{tenant=>T,actor=>101,device=><<"phone">>,session=><<"phone-session">>},
    {WithPhone,{ok,PV}}=Apply({ensure_lease_versions,session,Phone},Committed),
    PhoneProof=Phone#{aud=>session,issued_at_ms=>Now-100,expires_at_ms=>Now+100,versions=>PV},
    ReadEvent=Event#{enterprise_admitted=>true,partition_seq=>1,conv_seq=>43},
    ?assertMatch({_,{ok,pending,43,1}},Apply({check_group_replay_tenure,19,1,ReadEvent,PhoneProof},WithPhone)),
    {ok,Ack}=imboy_journal_group_auth:receipt_event(19,1,ReadEvent,PhoneProof),
    {Acked,{ok,committed,_,_,_}}=Apply({append_group_device_ack,19,1,ReadEvent,PhoneProof,Ack},WithPhone),
    ?assertMatch({_,{ok,acknowledged,43}},Apply({check_group_replay_tenure,19,1,ReadEvent,PhoneProof},Acked)),
    Replay = setelement(5,Cmd,Bound#{nonce_key:=<<"enterprise-nonce:v1:",2:256>>}),
    ?assertMatch({_,{ok,duplicate,Response}},Apply(Replay,Committed)),
    ?assertEqual(1,imboy_journal_wal_machine:query_partition_head(<<"c2g:19">>,Committed)).


canonical_binding() ->
    <<"enterprise-organization-binding:1:", (binary:encode_hex(crypto:hash(sha256, <<"fixture external org">>), lowercase))/binary>>.

%% Actual immutable decision wrapper tests; no direct helper bypass.
binding_fixture(Version,BindingKey,BindingValue,FenceMode) ->
    T = <<"system-group-fixture">>, Now = 3001000,
    Meta = #{machine_version=>Version,index=>11,term=>1,system_time=>Now},
    Apply = fun(C,S) -> imboy_journal_decision_machine:apply(Meta,C,S) end,
    Initial = imboy_journal_decision_machine:init(#{name=>system_group,required_consumers=>[<<"pg">>],
        projection_authority=>{{<<"fixture-d">>,<<"fixture-t">>,<<"fixture-l">>},<<1:256>>},projection_deadline=>true}),
    Member = #{version=>1,status=>active,muted_until_ms=>0},
    {Owned,{ok,_}} = Apply({activate_group_baseline,19,T,1,42,#{101=>Member,102=>Member}},Initial),
    Token = <<"system-parent-fixture">>,
    {Held,ok} = Apply({hold_group_parent_authority,T,19,1,1,Token},Owned),
    {Parent,ok} = Apply({publish_group_parent_authority,T,19,1,1,Token,#{101=>{1,Now+1000},102=>{1,Now+1000}}},Held),
    Identity = #{tenant=>T,actor=>999,device=><<"enterprise-http:v1">>,session=><<"s">>},
    {Sessions,{ok,Versions}} = Apply({ensure_lease_versions,session,Identity},Parent),
    Proof = Identity#{aud=>session,issued_at_ms=>1000,expires_at_ms=>3601000,versions=>Versions},
    {NonceImport,ok} = Apply({enterprise_nonce_cutover,T,{begin_import,1,0}},Sessions),
    {NonceReady,ok} = Apply({enterprise_nonce_cutover,T,{ready,1}},NonceImport),
    {ReceiptImport,ok} = Apply({enterprise_receipt_cutover,T,{begin_import,7,0,<<0:256>>}},NonceReady),
    {Ready,ok} = Apply({enterprise_receipt_cutover,T,{ready,7}},ReceiptImport),
    Key = <<"system-credential-fixture">>, Value = <<"fixture-grant">>,
    {Credential,ok} = Apply({expiring_grant,T,{put,Key,missing,Now+900,Value}},Ready),
    Org = <<"organization-lifecycle:3">>, Source = <<"enterprise-source-authority:integration_system:1">>,
    Binding = BindingKey,
    AuthorityRules = [{Source,1,<<1>>},{<<"enterprise-credential-authority:integration_system:2">>,1,<<1>>},
                      {Binding,1,BindingValue},{Org,1,<<"active">>}],
    Display = <<"OA system">>, Target = imboy_journal_enterprise_system_group:target_key(3,1,19),
    TargetValue = imboy_journal_enterprise_system_group:target_value(999,Display),
    Rules = [{<<"enterprise-account:999">>,1,<<"active:3">>},{Target,1,TargetValue}],
    WithRules = lists:foldl(fun({Fence,1,Fact},State) ->
        {Pending,ok} = Apply({revision_fence,T,{prepare,Fence,1,<<>>}},State),
        {Resolved,ok} = Apply({revision_fence,T,{resolve,Fence,1,Fact}},Pending),
        Resolved
    end,Credential,case FenceMode of missing -> lists:keydelete(Binding,1,AuthorityRules++Rules); _ -> AuthorityRules++Rules end),
    Response = #{resource_id=>77,response_code=>200,response_body=><<"receipt">>},
    Correlation = <<"fixture-correlation">>,
    Receipt = #{key=><<"enterprise-message-idempotency:v1:",(crypto:hash(sha256,term_to_binary({3,integration_system,1,Correlation},[deterministic])))/binary>>,digest=><<7:256>>,
        ttl_ms=>86400000,response=>Response},
    Authority = #{organization_id=>3,credential_domain=>integration_system,organization_selection=>explicit,
        grant_key=>Key,grant_digest=>crypto:hash(sha256,Value),authority_revisions=>AuthorityRules,
        receipt=>Receipt,receipt_epoch=>7,nonce_epoch=>1,signed_at_ms=>Now,
        nonce_key=><<"enterprise-nonce:v1:",1:256>>,resource_revisions=>Rules,
        message_fingerprint=><<2:256>>},
    MsgId = <<"system-group-1">>,
    EventId = <<"c2g:",(binary:encode_hex(crypto:hash(sha256,MsgId)))/binary>>,
    Body = #{<<"group_id">>=>19,<<"from_id">>=>999,<<"sender_did">>=><<"enterprise-http:v1">>,
        <<"msg_id">>=>MsgId,<<"created_at">>=>Now,<<"text">>=><<"announcement">>,
        <<"enterprise_attribution">>=>#{<<"organization_id">>=>3,<<"source_id">>=>1,<<"row_id">>=>77,
            <<"source_kind">>=><<"integration_system">>,<<"sender_kind">>=><<"system">>,<<"display_name">>=>Display,<<"correlation_id">>=>Correlation}},
    Event = #{event_id=>EventId,idempotency_key=>EventId,partition_key=><<"c2g:19">>,accepted_at_ms=>Now,
        schema_version=>5,event_type=><<"message.c2g.accepted">>,producer_id=><<"999">>,
        recipient_uids=>[101,102],payload=>iolist_to_binary(json:encode(Body))},
    {ok,ResourceKey,ResourceDigest} = imboy_journal_expiring_grant:enterprise_resource_binding(Authority,Event),
    {Resource,ok} = Apply({expiring_grant,T,{put,ResourceKey,missing,Now+800,ResourceDigest}},WithRules),
    Bound = Authority#{resource_grant_key=>ResourceKey},
    Fingerprint = binary:copy(<<"b">>,64),
    Cmd = {append_enterprise_system_group,19,1,Proof,Bound,Event,Fingerprint,1},
    #{tenant=>T,now=>Now,meta=>Meta,apply=>Apply,resource=>Resource,command=>Cmd,proof=>Proof,
      bound=>Bound,event=>Event,fingerprint=>Fingerprint,target=>Target,response=>Response,
      event_id=>EventId,display=>Display,binding_key=>Binding}.

legacy_binding() -> <<"enterprise-organization-binding:1:",0:256>>.

human_binding_wrapper_test_() ->
    Canonical=canonical_binding(), Raw=legacy_binding(),
    Prefix= <<"enterprise-organization-binding:1:">>,
    Sz=byte_size(Prefix), <<Prefix:Sz/binary,Hex/binary>>=Canonical,
    Active= <<1,3:64,0:64>>,
    Cases=[
        {67,Raw,Active,current,ok},
        {67,Canonical,Active,current,invalid_enterprise_authority},
        {68,Canonical,Active,current,ok},
        {68,Raw,Active,current,invalid_enterprise_authority},
        {68,<<Prefix/binary,(string:uppercase(Hex))/binary>>,Active,current,invalid_enterprise_authority},
        {68,<<Prefix/binary,(binary:copy(<<"g">>,64))/binary>>,Active,current,invalid_enterprise_authority},
        {68,<<Prefix/binary,(binary:part(Hex,0,63))/binary>>,Active,current,invalid_enterprise_authority},
        {68,<<"enterprise-organization-binding:2:",Hex/binary>>,Active,current,invalid_enterprise_authority},
        {68,Canonical,<<1,4:64,0:64>>,current,invalid_enterprise_authority},
        {68,Canonical,<<1,3:64,3001000:64>>,current,invalid_enterprise_authority},
        {68,Canonical,<<0>>,current,invalid_enterprise_authority},
        {68,Canonical,Active,missing,enterprise_authority_stale},
        {68,Canonical,Active,stale,enterprise_authority_stale},
        {68,Canonical,Active,bad_credential_digest,enterprise_authority_stale},
        {68,Canonical,Active,bad_resource_digest,enterprise_resource_stale}
    ],
    [?_test(human_binding_wrapper(V,K,F,M,Expected)) || {V,K,F,M,Expected}<-Cases].

human_binding_wrapper(V,K,F,Mode,Expected) ->
    #{tenant:=T,now:=Now,apply:=Apply,resource:=Resource,bound:=Original,event:=System,response:=Response,
      event_id:=Id}=binding_fixture(V,K,F,Mode),
    Identity=#{tenant=>T,actor=>101,device=><<"enterprise-http:v1">>,session=><<"human-session">>},
    {WithSession,{ok,Versions}}=Apply({ensure_lease_versions,session,Identity},Resource),
    Proof=Identity#{aud=>session,issued_at_ms=>1000,expires_at_ms=>3601000,versions=>Versions},
    Body=json:decode(maps:get(payload,System)),
    HumanBody=Body#{<<"from_id">>:=101,<<"enterprise_attribution">>:=#{<<"organization_id">>=>3,
        <<"source_id">>=>1,<<"row_id">>=>77,<<"source_kind">>=><<"integration_system">>,<<"sender_kind">>=><<"human">>}},
    Event=System#{schema_version:=1,producer_id:=<<"101">>,payload:=iolist_to_binary(json:encode(HumanBody))},
    {ok,Key,Digest}=imboy_journal_expiring_grant:enterprise_resource_binding(Original,Event),
    Stored=case Mode of bad_resource_digest-> <<0:256>>;_->Digest end,
    {Granted,ok}=Apply({expiring_grant,T,{put,Key,missing,Now+800,Stored}},WithSession),
    {State,Authority}=case Mode of
        stale->{Pending,ok}=Apply({revision_fence,T,{prepare,K,2,<<>>}},Granted),
            {Pending,Original#{resource_grant_key:=Key}};
        bad_credential_digest->{Granted,Original#{resource_grant_key:=Key,grant_digest:=<<0:256>>}};
        _->{Granted,Original#{resource_grant_key:=Key}}
    end,
    Cmd={append_enterprise_group,19,1,1,Proof,Authority,Event},
    case Expected of
        ok->{Next,{ok,committed,Response,{Id,<<"c2g:19">>,1,43}}}=Apply(Cmd,State),
            ?assertEqual(1,imboy_journal_wal_machine:query_partition_head(<<"c2g:19">>,Next)),
            Replay=setelement(6,Cmd,Authority#{nonce_key:=<<"enterprise-nonce:v1:",2:256>>}),
            ?assertMatch({_,{ok,duplicate,Response}},Apply(Replay,Next));
        _->{Next,{error,Expected}}=Apply(Cmd,State),
            ?assertEqual(0,imboy_journal_wal_machine:query_partition_head(<<"c2g:19">>,Next)),
            ?assertEqual(error,imboy_journal_wal_machine:query_event_metadata(Id,Next))
    end.

system_binding_namespace_rejection_test() ->
    #{apply:=Apply,resource:=Resource,command:=Cmd,proof:=Proof,bound:=Bound,
      fingerprint:=Fingerprint,display:=Display}=binding_fixture(68,legacy_binding(),<<1,3:64,0:64>>,current),
    {Floor,ok}=Apply({install_c2g_system_reader_floor,1,[Fingerprint],[],<<9:256>>},Resource),
    ?assertMatch({_,{error,enterprise_resource_stale}},Apply({enterprise_system_group_send_context,19,1,Proof,1,Display,Bound},Floor)),
    ?assertMatch({_,{error,invalid_enterprise_authority}},Apply(Cmd,Floor)),
    ?assertEqual(0,imboy_journal_wal_machine:query_partition_head(<<"c2g:19">>,Floor)).
