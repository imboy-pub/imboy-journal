-module(imboy_journal_reader_floor_tests).
-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").
-export([hold_reader/1]).

reader_floor_monotonic_and_exact_identity_test() ->
    A = binary:copy(<<"a">>,64),
    B = binary:copy(<<"b">>,64),
    Old = binary:copy(<<"c">>,64),
    R = crypto:hash(sha256, <<"release receipt">>),
    S = #{},
    ?assertEqual(legacy, imboy_journal_reader_floor:status(S)),
    ?assertNot(imboy_journal_reader_floor:admitted(A,1,S)),
    {S1,ok} = imboy_journal_reader_floor:install(1,[A,B],R,S),
    ?assert(imboy_journal_reader_floor:admitted(A,1,S1)),
    ?assertNot(imboy_journal_reader_floor:admitted(Old,1,S1)),
    {S1,ok} = imboy_journal_reader_floor:install(1,[A,B],R,S1),
    {S1,{error,stale_reader_floor}} = imboy_journal_reader_floor:install(1,[A],R,S1),
    {S1,{error,stale_reader_floor}} = imboy_journal_reader_floor:install(3,[A],R,S1),
    {S2,ok} = imboy_journal_reader_floor:install(2,[B],R,S1),
    ?assertNot(imboy_journal_reader_floor:admitted(A,2,S2)),
    ?assertNot(imboy_journal_reader_floor:admitted(B,1,S2)),
    ?assert(imboy_journal_reader_floor:admitted(B,2,S2)),
    {S2,{error,stale_reader_floor}} = imboy_journal_reader_floor:install(1,[A,B],R,S2),
    {S2,{error,retired_reader_identity}}=imboy_journal_reader_floor:install(3,[A,B],R,S2),
    Replayed = binary_to_term(term_to_binary(S2),[safe]),
    ?assertEqual(S2,Replayed),
    ?assertNot(imboy_journal_reader_floor:admitted(A,2,Replayed)).

retired_capacity_bound_test() ->
    Retired = [binary:encode_hex(<<N:256>>,lowercase) || N <- lists:seq(1,4097)],
    ?assert(imboy_journal_reader_floor:valid_retired(lists:sublist(Retired,4096))),
    ?assertNot(imboy_journal_reader_floor:valid_retired(Retired)).

invalid_floor_fail_closed_test() ->
    A = binary:copy(<<"a">>,64),
    R = crypto:hash(sha256, <<"receipt">>),
    S = #{},
    lists:foreach(fun({E,C,D}) ->
        ?assertEqual({S,{error,invalid_reader_floor}}, imboy_journal_reader_floor:install(E,C,D,S))
    end, [{0,[A],R},{1,[],R},{1,[A,A],R},{1,[<<"not-fingerprint">>],R},{1,[A],<<>>}]),
    Broken = #{c2g_reader_floor=>#{schema=>3,epoch=>1,cohort=>[A],receipt=>R}},
    ?assertEqual(unknown,imboy_journal_reader_floor:status(Broken)),
    ?assertNot(imboy_journal_reader_floor:admitted(A,1,Broken)),
    ?assertEqual({Broken,{error,stale_reader_floor}},
                 imboy_journal_reader_floor:install(1,[A],R,Broken)).

old_command_and_forced_encryption_fail_closed_test() ->
    A = binary:copy(<<"a">>,64),
    B = binary:copy(<<"b">>,64),
    R = crypto:hash(sha256, <<"receipt">>),
    T = <<"reader-test">>,
    Meta = #{machine_version=>67,index=>11,term=>1,system_time=>1000},
    Run = fun(C,S) -> imboy_journal_wal_machine:apply(Meta,C,S) end,
    Empty = imboy_journal_wal_machine:init(#{name=>reader_floor}),
    Member = #{version=>1,status=>active,muted_until_ms=>0},
    {Owned,{ok,_}} = Run({activate_group_baseline,19,T,1,0,#{101=>Member,102=>Member}},Empty),
    Identity = #{tenant=>T,actor=>101,device=><<"d">>,session=><<"s">>},
    {S,{ok,Versions}} = Run({ensure_lease_versions,session,Identity},Owned),
    P = Identity#{aud=>session,issued_at_ms=>900,expires_at_ms=>2000,versions=>Versions},
    E = #{event_id=><<"a">>,idempotency_key=><<"a">>,partition_key=><<"c2g:19">>,
          schema_version=>4,event_type=><<"message.c2g.accepted">>,
          producer_id=><<"101">>,payload=><<"attachment reference">>,recipient_uids=>[101,102]},
    Legacy = {append_group_with_sequence,19,1,1,P,E},
    New = {append_group_with_reader_epoch,19,1,1,P,E,A,1},
    ?assertEqual({S,{error,reader_admission_required}},Run(Legacy,S)),
    ?assertEqual({S,{error,reader_admission_required}},Run(New,S)),
    {F,ok} = Run({install_c2g_reader_floor,1,[A],R},S),
    ?assertEqual({F,{error,reader_admission_required}},Run(Legacy,F)),
    ?assertEqual({F,{error,reader_admission_required}},Run(setelement(7,New,B),F)),
    ?assertEqual({F,{error,reader_admission_required}},Run(setelement(8,New,2),F)),
    ?assertMatch({_,{ok,committed,_,_,1,1}},Run(New,F)),
    Wrong = E#{recipient_uids := [101]},
    ?assertMatch({F,{error,group_recipient_snapshot_mismatch}},Run(setelement(6,New,Wrong),F)),
    Forced = F#{encrypted_groups=>#{{19,1}=>{<<"previous-encryption">>,1}}},
    ?assertEqual({Forced,{error,encrypted_message_required}},Run(New,Forced)),
    ?assertMatch({_,{ok,committed,_,_,1,1}},Run(setelement(6,Legacy,E#{schema_version:=1}),F)),
    ?assertEqual(68,imboy_journal_decision_machine:version()),
    ?assertEqual(imboy_journal_decision_v68,imboy_journal_decision_machine:which_module(68)),
    ?assertEqual(imboy_journal_decision_v66,imboy_journal_decision_machine:which_module(66)),
    ?assertEqual(imboy_journal_decision_v67,imboy_journal_decision_machine:which_module(67)).

embedded_reader_real_recovery_test_() ->
    {timeout,45,fun() ->
        Dir = filename:join("/tmp","journal-reader-floor-" ++ os:getpid() ++ "-" ++
              integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            with_store(Dir,fun(Peer) ->
                ?assertEqual(false,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000])),
                await_embedded(Peer,20),
                ?assertEqual(true,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000])),
                T = <<"embedded-test">>,
                Member = #{version=>1,status=>active,muted_until_ms=>0},
                {ok,{ok,_},_} = peer:call(Peer,imboy_journal,activate_group_baseline,
                    [19,T,1,0,#{101=>Member,102=>Member},5000]),
                Identity = #{tenant=>T,actor=>101,device=><<"d">>,session=><<"s">>},
                {ok,{ok,Versions},_} = peer:call(Peer,imboy_journal,ensure_lease_versions,
                    [session,Identity,5000]),
                Now = erlang:system_time(millisecond),
                P = Identity#{aud=>session,issued_at_ms=>Now-1000,expires_at_ms=>Now+60000,versions=>Versions},
                E = embedded_event(),
                ?assertMatch({ok,{ok,committed,<<"embedded-att">>,<<"c2g:19">>,1,1},_},
                    peer:call(Peer,imboy_journal,append_group_with_sequence,[E,19,1,1,P,5000])),
                ?assertMatch({ok,{ok,duplicate,<<"embedded-att">>,<<"c2g:19">>,1,1},_},
                    peer:call(Peer,imboy_journal,append_group_with_sequence,[E,19,1,1,P,5000]))
            end),
            with_store(Dir,fun(Peer) ->
                await_embedded(Peer,20),
                {ok,{ok,#{schema_version:=4,payload:=Body,partition_seq:=1}},_} =
                    peer:call(Peer,imboy_journal,get_event,[<<"embedded-att">>,5000]),
                ?assertEqual(maps:get(payload,embedded_event()),Body),
                ?assertEqual(true,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000]))
            end)
        after file:del_dir_r(Dir) end
    end}.

embedded_event() ->
    #{event_id=><<"embedded-att">>,idempotency_key=><<"embedded-att">>,partition_key=><<"c2g:19">>,
      schema_version=>4,event_type=><<"message.c2g.accepted">>,producer_id=><<"101">>,
      payload=><<"opaque attachment reference">>,recipient_uids=>[101,102]}.

await_embedded(_,0) -> error(reader_floor_not_ready);
await_embedded(Peer,N) ->
    Digest = crypto:hash(sha256, <<"synthetic reader receipt">>),
    case peer:call(Peer,imboy_journal,ensure_embedded_reader_floor,[Digest,1000],2000) of
        true -> ok;
        false -> timer:sleep(100), await_embedded(Peer,N-1)
    end.

with_store(Dir,Fun) ->
    Paths = [filename:absname(P) || P <- code:get_path(), filelib:is_dir(P)],
    {ok,Peer,_} = peer:start(#{connection=>standard_io,peer_down=>continue,
                              args=>["+S","2","-pa"|lists:reverse(Paths)]}),
    try
        {ok,_} = peer:call(Peer,imboy_journal_single_recovery_tests,open_store,
                          [Dir,[{required_consumers,[<<"pg">>]}]],20000),
        Fun(Peer),
        ok = peer:call(Peer,application,stop,[imboy_journal],15000)
    after peer:stop(Peer) end.

remote_reader_floor_mtls_recovery_test_() ->
    {timeout,60,fun() ->
        {ok,_} = application:ensure_all_started(ssl),
        Dir = filename:join("/tmp","journal-remote-floor-" ++ os:getpid() ++ "-" ++
              integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            {Config,Old,New,Future,Monitor,OldFp,NewFp,FutureFp} = tls_fixture(Dir),
            Opts = [{transport,Config},{required_consumers,[<<"pg">>]}],
            with_store_opts(Dir,Opts,fun(Peer) ->
                OldConn = tls_connect(Config,Old),
                NewConn = tls_connect(Config,New),
                ?assertMatch(#{<<"ok">>:=true},wire(OldConn,<<"health">>,#{})),
                ?assertEqual(false,readiness(NewConn)),
                Holder = peer:call(Peer,erlang,spawn,[?MODULE,hold_reader,[OldFp]]),
                await_inflight(Peer,20),
                Digest = crypto:hash(sha256, <<"synthetic exact cohort drain receipt">>),
                ?assertEqual({error,readers_inflight},peer:call(Peer,imboy_journal_transport,
                    install_reader_floor,[1,[NewFp],[OldFp],Digest])),
                _ = peer:call(Peer,erlang,send,[Holder,stop]),
                await_empty(Peer,20),
                ?assertMatch({ok,ok,_},peer:call(Peer,imboy_journal_transport,
                    install_reader_floor,[1,[NewFp],[OldFp],Digest])),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(OldConn,<<"health">>,#{})),
                ?assertEqual(true,readiness(NewConn)),
                MonitorConn=tls_connect(Config,Monitor),
                ?assertMatch(#{<<"ok">>:=true},wire(MonitorConn,<<"health">>,#{})),
                ?assertMatch(#{<<"ok">>:=true},wire(MonitorConn,<<"overview">>,#{})),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(MonitorConn,<<"get_event">>,#{<<"event_id">>=><<"embedded-att">>})),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(MonitorConn,<<"read_partition_page">>,#{})),
                ssl:close(MonitorConn),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(OldConn,<<"c2g_attachment_reader_identity">>,#{})),
                FutureConn=tls_connect(Config,Future),
                ?assertEqual({ok,FutureFp,{inactive,1}},wire_term(FutureConn,<<"c2g_attachment_reader_identity">>,#{})),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(FutureConn,<<"health">>,#{})),
                await_empty(Peer,20),
                ?assertMatch({ok,ok,_},peer:call(Peer,imboy_journal_transport,
                    install_reader_floor,[2,lists:sort([NewFp,FutureFp]),[],Digest])),
                ?assertEqual(true,readiness(NewConn)),
                ?assertEqual(true,readiness(FutureConn)),
                await_empty(Peer,20),
                ?assertMatch({ok,{error,retired_reader_identity},_},peer:call(Peer,imboy_journal_transport,
                    install_reader_floor,[3,lists:sort([OldFp,NewFp,FutureFp]),[],Digest])),
                ?assertEqual(false,peer:call(Peer,imboy_journal,ensure_embedded_reader_floor,[Digest,5000])),
                E = embedded_event(),
                T = <<"remote-test">>,
                Member = #{version=>1,status=>active,muted_until_ms=>0},
                {ok,{ok,_},_}=peer:call(Peer,imboy_journal,activate_group_baseline,
                    [19,T,1,0,#{101=>Member,102=>Member},5000]),
                I = #{tenant=>T,actor=>101,device=><<"d">>,session=><<"s">>},
                {ok,{ok,V},_}=peer:call(Peer,imboy_journal,ensure_lease_versions,[session,I,5000]),
                Now=erlang:system_time(millisecond),
                Proof=I#{aud=>session,issued_at_ms=>Now-1000,expires_at_ms=>Now+60000,versions=>V},
                Args=#{<<"group">>=>19,<<"epoch">>=>1,<<"member_version">>=>1,
                       <<"event_b64">>=>base64:encode(term_to_binary(E)),<<"proof">>=>Proof,
                       <<"timeout_ms">>=>3000},
                ?assertMatch({ok,{ok,committed,_,_,1,1},_},wire_term(NewConn,<<"append_group_with_sequence">>,Args)),
                ?assertMatch({ok,{ok,duplicate,_,_,1,1},_},wire_term(NewConn,<<"append_group_with_sequence">>,Args)),
                remote_guarded_org_append(Peer,NewConn,T),

                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(OldConn,<<"get_event">>,#{<<"event_id">>=><<"embedded-att">>})),
                await_empty(Peer,20),
                ?assertMatch({ok,ok,_},peer:call(Peer,imboy_journal_transport,
                    install_reader_floor,[3,[FutureFp],[NewFp],Digest])),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(NewConn,<<"health">>,#{})),
                ssl:close(OldConn), ssl:close(NewConn), ssl:close(FutureConn)
            end),
            RestartConfig=Config#{roles:=maps:put(OldFp,<<"read_only">>,maps:get(roles,Config))},
            with_store_opts(Dir,[{transport,RestartConfig},{required_consumers,[<<"pg">>]}],fun(Peer) ->
                OldConn = tls_connect(Config,Old), NewConn = tls_connect(Config,New),
                FutureConn=tls_connect(Config,Future),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(OldConn,<<"health">>,#{})),
                ?assertMatch(#{<<"ok">>:=false,<<"error">>:=<<"reader_admission_required">>},
                    wire(NewConn,<<"health">>,#{})),
                ?assertEqual(true,readiness(FutureConn)),
                {ok,{ok,#{schema_version:=4,payload:=Body,partition_seq:=1}},_} =
                    peer:call(Peer,imboy_journal,get_event,[<<"embedded-att">>,5000]),
                ?assertEqual(maps:get(payload,embedded_event()),Body),
                ssl:close(OldConn), ssl:close(NewConn), ssl:close(FutureConn)
            end)
        after file:del_dir_r(Dir) end
    end}.

%% Hold an actual local admission ledger entry to prove floor change cannot
%% cross an in-flight response. The peer TLS connection remains open for the
%% separate post-floor negative.
hold_reader(Fingerprint) ->
    {ok,legacy}=gen_server:call(imboy_journal_transport,{begin_reader,Fingerprint}),
    receive stop -> gen_server:cast(imboy_journal_transport,{end_reader,self()}) end.

await_inflight(_,0) -> error(no_inflight_reader);
await_inflight(Peer,N) ->
    case peer:call(Peer,sys,get_state,[imboy_journal_transport]) of
        #{inflight:=In} when map_size(In)>0 -> ok;
        _ -> timer:sleep(50), await_inflight(Peer,N-1)
    end.
await_empty(_,0) -> error(readers_not_drained);
await_empty(Peer,N) ->
    case peer:call(Peer,sys,get_state,[imboy_journal_transport]) of
        #{inflight:=In} when map_size(In)=:=0 -> ok;
        _ -> timer:sleep(50), await_empty(Peer,N-1)
    end.

tls_fixture(Dir) ->
    RootOpts=[{digest,sha256},{key,{rsa,2048,65537}}],
    SR=public_key:pkix_test_root_cert("reader-floor-server",RootOpts),
    CR=public_key:pkix_test_root_cert("reader-floor-client",RootOpts),
    San=#'Extension'{extnID=?'id-ce-subjectAltName',extnValue=[{dNSName,"localhost"}],critical=false},
    Config=#{server_chain=>#{root=>SR,peer=>[{extensions,[San]}|RootOpts]},
             client_chain=>#{root=>CR,peer=>RootOpts}},
    #{server_config:=Server,client_config:=Old}=public_key:pkix_test_data(Config),
    #{client_config:=New}=public_key:pkix_test_data(Config),
    #{client_config:=Future}=public_key:pkix_test_data(Config),
    #{client_config:=Monitor}=public_key:pkix_test_data(Config),
    Cert=proplists:get_value(cert,Server),
    Key=proplists:get_value(key,Server),
    CA=proplists:get_value(cacerts,Server),
    CertFile=filename:join(Dir,"tls-cert.pem"),
    KeyFile=filename:join(Dir,"tls-key.pem"),
    CAFile=filename:join(Dir,"tls-ca.pem"),
    ok=file:write_file(CertFile,public_key:pem_encode([{'Certificate',Cert,not_encrypted}])),
    {Kind,DER}=Key,
    ok=file:write_file(KeyFile,public_key:pem_encode([{Kind,DER,not_encrypted}])),
    ok=file:change_mode(KeyFile,8#600),
    ok=file:write_file(CAFile,public_key:pem_encode([{'Certificate',D,not_encrypted}||D<-CA])),
    OldFp=fp(Old),NewFp=fp(New),FutureFp=fp(Future),
    MonitorFp=fp(Monitor),
    4=length(lists:usort([OldFp,NewFp,FutureFp,MonitorFp])),
    {ok,L}=gen_tcp:listen(0,[{ip,{127,0,0,1}}]),
    {ok,{_,Port}}=inet:sockname(L),ok=gen_tcp:close(L),
    {#{enabled=>true,port=>Port,listen_ip=>{127,0,0,1},certfile=>CertFile,keyfile=>KeyFile,
       cacertfile=>CAFile,roles=>#{OldFp=><<"backend">>,NewFp=><<"backend">>,FutureFp=><<"backend">>,MonitorFp=><<"read_only">>}},
      Old,New,Future,Monitor,OldFp,NewFp,FutureFp}.

fp(Cfg) -> binary:encode_hex(crypto:hash(sha256,proplists:get_value(cert,Cfg)),lowercase).

tls_connect(Config,CertOpts) ->
    {ok,S}=ssl:connect({127,0,0,1},maps:get(port,Config),
        [{verify,verify_peer},{server_name_indication,"localhost"},{mode,binary},{packet,line},{active,false}|CertOpts],5000),
    S.

readiness(S) -> wire_term(S,<<"c2g_attachment_write_ready">>,#{<<"timeout_ms">>=>2000}).

wire_term(S,Op,Args) ->
    #{<<"ok">>:=true,<<"result">>:=#{<<"$etf_b64">>:=B64}}=wire(S,Op,Args),
    binary_to_term(base64:decode(B64),[safe]).
wire(S,Op,Args) ->
    Wire=json:encode(#{<<"v">>=>1,<<"req">>=><<"reader-floor">>,<<"op">>=>Op,<<"args">>=>Args}),
    ok=ssl:send(S,[Wire,<<"\n">>]),
    {ok,R}=ssl:recv(S,0,5000),
    json:decode(R).

with_store_opts(Dir,Opts,Fun) ->
    Paths=[filename:absname(P)||P<-code:get_path(),filelib:is_dir(P)],
    {ok,Peer,_}=peer:start(#{connection=>standard_io,peer_down=>continue,
                            args=>["+S","2","-pa"|lists:reverse(Paths)]}),
    try
        {ok,_}=peer:call(Peer,imboy_journal_single_recovery_tests,open_store,[Dir,Opts],20000),
        Fun(Peer),
        ok=peer:call(Peer,application,stop,[imboy_journal],15000)
    after peer:stop(Peer) end.


remote_guarded_org_append(Peer,Conn,T) ->
    Part = <<"c2c:101:102">>,
    {ok,{ok,_},_}=peer:call(Peer,imboy_journal,activate_partition_cutover,[Part,T,1,1,1,0,5000]),
    I=#{tenant=>T,actor=>101,subject=>102,device=><<"d">>,session=><<"s">>},
    {ok,{ok,V},_}=peer:call(Peer,imboy_journal,ensure_lease_versions,[c2c_send,I,5000]),
    Now=erlang:system_time(millisecond),
    Proof=I#{aud=>c2c_send,issued_at_ms=>Now-1000,expires_at_ms=>Now+60000,versions=>V},
    R=[{<<"organization-member:99:101">>,1,<<"owner">>},{<<"organization-member:99:102">>,1,<<"member">>}],
    lists:foreach(fun({K,Rev,Role})->
        {ok,ok,_}=peer:call(Peer,imboy_journal,revision_fence,[T,{prepare,K,Rev,<<>>},5000]),
        {ok,ok,_}=peer:call(Peer,imboy_journal,revision_fence,[T,{resolve,K,Rev,Role},5000])
    end,R),
    Event=#{<<"event_id">>=><<"org-mtls">>,<<"idempotency_key">>=><<"org-mtls">>,
            <<"partition_key">>=>Part,<<"schema_version">>=>1,
            <<"event_type">>=><<"message.c2c.accepted">>,<<"producer_id">>=><<"101">>,
            <<"payload">>=><<"opaque reference">>,<<"revision_preconditions_required">>=>true},
    Args=#{<<"event">>=>Event,<<"epoch">>=>1,<<"proof">>=>Proof,
           <<"expected_revisions_b64">>=>base64:encode(term_to_binary(R)),<<"timeout_ms">>=>3000},
    ?assertMatch({ok,{ok,committed,<<"org-mtls">>,Part,1},_},
        wire_term(Conn,<<"append_owned_c2c_with_revisions">>,Args)),
    ?assertMatch({ok,{ok,duplicate,<<"org-mtls">>,Part,1},_},
        wire_term(Conn,<<"append_owned_c2c_with_revisions">>,Args)),
    #{<<"ok">>:=true,<<"result">>:=[<<"ok">>,[<<"ok">>,Stored],_]} =
        wire(Conn,<<"get_event">>,#{<<"event_id">>=><<"org-mtls">>}),
    ?assertEqual(true,maps:get(<<"revision_preconditions_required">>,Stored)),
    Raw=imboy_journal_revision_fence:expected_digest(R),
    ?assertEqual(json:decode(iolist_to_binary(json:encode(imboy_journal_transport:jsonable(Raw)))),
                 maps:get(<<"revision_precondition_digest">>,Stored)),
    ?assertMatch({ok,{ok,duplicate,<<"org-mtls">>,Part,1},_},
        wire_term(Conn,<<"append_owned_c2c_with_revisions">>,Args)).
