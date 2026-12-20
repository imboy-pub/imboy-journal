-module(imboy_journal_group_encryption_tests).
-include_lib("eunit/include/eunit.hrl").

owner_and_epoch_test() ->
    Tenant = <<"test">>,
    Empty = imboy_journal_wal_machine:init(#{name => encryption}),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {Base, {ok, _}} = run({activate_group_baseline,19,Tenant,1,0,#{101=>Member,102=>Member}}, Empty),
    State = Base#{snapshot_interval => 1, group_moderation_roles => #{{19,1} => #{101=>{1,5},102=>{1,1}}}},
    Enable = {enable_group_encryption,Tenant,19,1,101},
    {State,{error,unsupported_command}} = imboy_journal_wal_machine:apply(
        #{machine_version=>60,index=>10,system_time=>1000},Enable,State),
    {State,{error,_}} = run(setelement(5,Enable,102),State),
    {State,{error,_}} = run(setelement(4,Enable,2),State),
    {State,{error,_}} = run(setelement(2,Enable,<<"other">>),State),
    Channel = State#{channel_discussion_role_scopes => #{{19,1} => Tenant}},
    {Channel,{error,group_encryption_denied}} = run(Enable, Channel),
    {Enabled,{ok,committed,Id,<<"c2gctl:19">>,1},[{release_cursor,11,Enabled}]} = run(Enable,State),
    {Enabled,{ok,duplicate,Id,<<"c2gctl:19">>,1}} = run(Enable,Enabled),
    {Enabled,{error,encrypted_message_required}} =
        run({append_group_action,19,1,#{kind=>edit},#{},#{}},Enabled),
    Identity = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    {Sessions,{ok,Versions},_} = run({ensure_lease_versions,session,Identity},Enabled),
    Proof = Identity#{aud=>session, issued_at_ms=>900, expires_at_ms=>2000,versions=>Versions},
    Event = #{event_id=><<"message">>, idempotency_key=><<"message">>,
        partition_key=><<"c2g:19">>, schema_version=>1, event_type=><<"message.c2g.accepted">>,
        producer_id=><<"101">>, payload=><<"hello">>,recipient_uids=>[101,102]},
    Send = fun(E) -> run({append_group,19,1,1,Proof,E},Sessions) end,
    ?assertEqual({Sessions,{error,encrypted_message_required}},Send(Event)),
    ?assertEqual({Sessions,{error,encrypted_message_required}},Send(Event#{schema_version:=3})),
    ?assertMatch({_,{ok,committed,_,_,_},_},Send(Event#{schema_version:=3,
        payload:= <<"C2GE",19:64,101:64,1:16,"s",1:16,"d",1:8,"m",1000:64,1:8,0:512>>})).

run(Cmd,S) ->
    imboy_journal_wal_machine:apply(#{machine_version=>61,index=>11,system_time=>1000},Cmd,S).
