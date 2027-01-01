-module(imboy_journal_group_removal_tests).
-include_lib("eunit/include/eunit.hrl").

-define(META, #{machine_version => 62, system_time => 1000, index => 11}).
-define(TENANT, <<"personal">>).

fixture(Actor) ->
    Apply = fun(Cmd, S) -> imboy_journal_wal_machine:apply(?META, Cmd, S) end,
    Empty = imboy_journal_wal_machine:init(#{name => removal}),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Roles = #{101 => {1, 5}, 102 => {1, 3}, 103 => {1, 3}, 104 => {1, 1}},
    Members = maps:map(fun(_, _) -> Member end, Roles),
    {Owned, {ok, _}} = Apply({activate_group_baseline, 19, ?TENANT, 1, 0, Members}, Empty),
    {Scoped, ok} = Apply({record_personal_group_scope, ?TENANT, 19, 1}, Owned),
    {Bound, ok} = Apply({bind_group_moderation_roles, ?TENANT, 19, 1, Roles}, Scoped),
    Id = #{tenant => ?TENANT, actor => Actor, device => <<"d">>, session => <<"s">>},
    {S, {ok, Versions}} = Apply({ensure_lease_versions, session, Id}, Bound),
    {S, Id#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions}}.

request(Target) -> #{target => Target, actor_version => 1, target_version => 1}.

owner_and_admin_test() ->
    lists:foreach(fun({Actor, Target}) ->
        {S, Proof} = fixture(Actor),
        {Next, {ok, revoked, 2}} = imboy_journal_group_removal:prepare(
            19, 1, request(Target), Proof, ?META, S),
        ?assertEqual({ok, revoked, 2}, imboy_journal_group_auth:member_status(19, ?TENANT, 1, Target, Next)),
        ?assertEqual({ok, active, 1}, imboy_journal_group_auth:member_status(19, ?TENANT, 1, Actor, Next)),
        ?assertEqual([101,102,103,104] -- [Target], imboy_journal_group_auth:active_recipients(19, 1, Next)),
        {Next, {error, _}} = imboy_journal_group_removal:prepare(19, 1, request(Target), Proof, ?META, Next)
    end, [{101, 102}, {102, 104}]).

denied_rank_test() ->
    lists:foreach(fun({Actor, Target}) ->
        {S, Proof} = fixture(Actor),
        {S, {error, _}} = imboy_journal_group_removal:prepare(19, 1, request(Target), Proof, ?META, S)
    end, [{104,102}, {102,101}, {102,103}, {101,101}, {101,105}]).

changed_authority_test() ->
    {S, Proof} = fixture(102),
    R = request(104),
    {S, {error, lease_expired}} = imboy_journal_group_removal:prepare(
        19, 1, R, Proof, maps:put(system_time, 2000, ?META), S),
    lists:foreach(fun(Input) ->
        {S, {error, _}} = imboy_journal_group_removal:prepare(19, 1, Input, Proof, ?META, S)
    end, [R#{actor_version := 2}, R#{target_version := 2}, maps:remove(target, R)]),
    {S, {error, _}} = imboy_journal_group_removal:prepare(19, 2, R, Proof, ?META, S),
    Other = maps:remove(personal_group_scopes, S),
    {Other, {error, _}} = imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Other).

rejoin_preserves_mute_and_fences_old_removal_test() ->
    {S, Proof} = fixture(102),
    R = request(104),
    Groups = maps:get(group_members, S),
    Members = maps:get({19, 1}, Groups),
    Target = maps:get(104, Members),
    Muted = S#{group_members := Groups#{{19, 1} := Members#{104 := Target#{muted_until_ms := 4000}}}},
    {Left, {ok, revoked, 2}} = imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Muted),
    {ok, Event} = imboy_journal_group_auth:rejoin_event(?TENANT, 19, 1, 104, 2, 0),
    Command = {rejoin_group, ?TENANT, 19, 1, 104, 2, 0, 4, public_self_join, Event},
    {Joined, {ok, committed, _, _, _}} = imboy_journal_wal_machine:apply(?META, Command, Left),
    #{group_members := #{{19, 1} := #{104 := #{version := 3, muted_until_ms := Until}}}} = Joined,
    ?assertEqual(4000, Until),
    {Joined, {error, group_member_version_mismatch}} =
        imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Joined).

scope_and_rank_rechecked_test() ->
    {S, Proof} = fixture(102),
    R = request(104),
    Parent = S#{group_parent_authority => #{{19, 1} => {?TENANT, 1, hold}}},
    {Parent, {error, group_role_scope_unavailable}} =
        imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Parent),
    Bindings = maps:get(group_moderation_roles, S),
    Roles = maps:get({19, 1}, Bindings),
    Demoted = S#{group_moderation_roles := Bindings#{{19, 1} := Roles#{102 := {1, 1}}}},
    {Demoted, {error, group_moderation_denied}} =
        imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Demoted),
    {Fenced, ok} = imboy_journal_wal_machine:apply(
        ?META, {set_lease_fence, {device, ?TENANT, 102, <<"d">>}, 2, revoked}, S),
    {Fenced, {error, lease_fence_mismatch}} =
        imboy_journal_group_removal:prepare(19, 1, R, Proof, ?META, Fenced).

-define(M64, #{machine_version => 64, system_time => 1000, index => 15}).

wal_removal_test() ->
    {S, P} = fixture(102),
    R = request(104),
    Apply = fun(C, St) -> imboy_journal_wal_machine:apply(?M64, C, St) end,
    Q = {group_removal_audience, 19, 1, R, P},
    {S, {error, unsupported_command}} = imboy_journal_wal_machine:apply(?META, Q, S),
    {S, {ok, [101,102,103,104] = Audience}} = Apply(Q, S),
    {ok, #{producer_id := <<"102">>, event_id := Id} = E} =
        imboy_journal_group_removal:event(19, 1, R, P),
    Notices = imboy_journal_group_auth:leave_notices(?TENANT, E, Audience),
    Index = imboy_journal_group_auth:group_notice_index(Notices),
    Cmd = {remove_group_with_notices, 19, 1, R, P, E, Index},
    {S, {error, unsupported_command}} = imboy_journal_wal_machine:apply(?META, Cmd, S),
    {S, {error, authorization_required}} = Apply({append, E}, S),
    {S, {error, invalid_group_removal_event}} = Apply(setelement(6, Cmd, E#{producer_id := <<"104">>}), S),
    {S, {error, group_leave_audience_changed}} = Apply(setelement(7, Cmd, #{}), S),
    Limited = S#{max_events => 3},
    {Limited, {error, {capacity_exceeded, event_count}}} = Apply(Cmd, Limited),
    {Next, {ok, revoked, 2}} = Apply(Cmd, S),
    {Next, {ok, []}} = Apply(Q, Next),
    {Next, {ok, already_revoked, 2}} = Apply(setelement(7, Cmd, #{}), Next),
    {Next, {error, _}} = Apply(setelement(5, Cmd, P#{actor := 101}), Next),
    Active = #{101 => {1,5}, 102 => {1,3}, 103 => {1,3}},
    {Bound, ok} = Apply({bind_group_moderation_roles, ?TENANT, 19, 1, Active}, Next),
    {Bound, {ok, []}} = Apply(Q, Bound),
    {Bound, {ok, already_revoked, 2}} = Apply(setelement(7, Cmd, #{}), Bound),
    NoReceipt = Bound#{idempotency := #{}},
    {NoReceipt, {error, group_leave_receipt_unavailable}} = Apply(Cmd, NoReceipt),
    lists:foreach(fun(Roles) ->
        Denied = Bound#{group_moderation_roles := #{{19,1} => Roles}},
        {Denied, {error, _}} = Apply(Q, Denied)
    end, [maps:remove(102, Active), Active#{102 := {1,1}}, Active#{102 := {3,3}}]),
    ?assertEqual(5, map_size(maps:get(events, Next))),
    Check = fun(#{event_id := EventId} = Event) ->
        Ref = make_ref(),
        {Next, {ok, read_accepted}, [{log, [15], Decode}]} =
            Apply({read_event, EventId, self(), Ref}, Next),
        [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, Replayed}}}] = Decode([Cmd]),
        ?assertEqual(Event, maps:remove(partition_seq, Replayed))
    end,
    Check(E),
    lists:foreach(fun({_, Notice}) -> Check(Notice) end, Notices),
    ?assertEqual({ok, revoked, 2}, imboy_journal_group_auth:member_status(19, ?TENANT, 1, 104, Next)),
    ?assertEqual({ok, 1}, imboy_journal_recipient:peer_leave_status(
        maps:get(event_id, proplists:get_value(101, Notices)), ?TENANT, 101, 19, 1, 104, 2, Next)),
    ?assert(maps:is_key(Id, maps:get(idempotency, Next))).

restart_test_() ->
    {timeout, 90, fun() ->
        Dir = filename:join("/tmp", "removal-" ++ os:getpid() ++ "-" ++
                            integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            {Id, NoticeIds} = with_store(Dir, fun commit_removal/1),
            with_store(Dir, fun(Peer) -> verify_recovery(Peer, Id, NoticeIds) end)
        after
            ok = file:del_dir_r(Dir)
        end
    end}.

with_store(Dir, Fun) -> with_store(Dir, [], Fun).

with_store(Dir, Options, Fun) ->
    Paths = [filename:absname(P) || P <- code:get_path(), filelib:is_dir(P)],
    {ok, Peer, _} = peer:start(#{connection => standard_io, peer_down => continue,
                                 args => ["+S", "2", "-pa" | lists:reverse(Paths)]}),
    try
        {ok, _} = peer:call(Peer, imboy_journal_single_recovery_tests, open_store,
                            [Dir, [{required_consumers, [<<"pg">>]} | Options]], 20000),
        Result = Fun(Peer),
        ok = peer:call(Peer, application, stop, [imboy_journal], 15000),
        Result
    after
        peer:stop(Peer)
    end.

call(Peer, Op, Args) ->
    {ok, Reply, _} = peer:call(Peer, imboy_journal, Op, Args ++ [5000], 10000),
    Reply.

proof(Peer, Actor) ->
    Id = #{tenant => ?TENANT, actor => Actor, device => <<"d">>, session => <<"s">>},
    {ok, Versions} = call(Peer, ensure_lease_versions, [session, Id]),
    Now = erlang:system_time(millisecond),
    Id#{aud => session, issued_at_ms => Now - 1000, expires_at_ms => Now + 60000, versions => Versions}.

commit_removal(Peer) ->
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Roles = #{101 => {1, 5}, 102 => {1, 3}, 104 => {1, 1}},
    Members = maps:map(fun(_, _) -> Member end, Roles),
    {ok, _} = call(Peer, activate_group_baseline, [19, ?TENANT, 1, 0, Members]),
    ok = call(Peer, record_personal_group_scope, [?TENANT, 19, 1]),
    ok = call(Peer, bind_group_moderation_roles, [?TENANT, 19, 1, Roles]),
    Proof = proof(Peer, 102),
    {ok, revoked, 2} = call(Peer, remove_group_member, [19, 1, request(104), Proof]),
    ok = call(Peer, bind_group_moderation_roles, [?TENANT, 19, 1, maps:remove(104, Roles)]),
    {ok, Event} = imboy_journal_group_removal:event(19, 1, request(104), Proof),
    Notices = imboy_journal_group_auth:leave_notices(?TENANT, Event, [101,102,104]),
    {maps:get(event_id, Event), [maps:get(event_id, N) || {_, N} <- Notices]}.

verify_recovery(Peer, Id, NoticeIds) ->
    {ok, revoked, 2} = call(Peer, group_member_status, [19, ?TENANT, 1, 104]),
    {ok, already_revoked, 2} = call(Peer, remove_group_member, [19, 1, request(104), proof(Peer, 102)]),
    {error, group_member_version_mismatch} = call(Peer, group_send_context, [19, 1, proof(Peer, 104)]),
    {ok, #{event_type := <<"group.member.removed">>, producer_id := <<"102">>, partition_seq := 1}} =
        call(Peer, get_event, [Id]),
    lists:foreach(fun(N) ->
        {ok, #{event_id := N, event_type := <<"delivery.recipient.v1">>}} = call(Peer, get_event, [N])
    end, NoticeIds).

first_admission_role_test() ->
    {S, P} = fixture(102),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Add = {set_group_member, 19, ?TENANT, 1, 105, Member},
    {Old, ok} = imboy_journal_wal_machine:apply(?META, Add, S),
    {Old, {error, group_moderation_authority_unavailable}} =
        imboy_journal_group_removal:prepare(19, 1, request(105), P, ?META, Old),
    {New, ok} = imboy_journal_wal_machine:apply(?M64, Add, S),
    {_, {ok, revoked, 2}} =
        imboy_journal_group_removal:prepare(19, 1, request(105), P, ?M64, New),
    %% An idempotent set cannot demote an existing moderator.
    {New, ok} = imboy_journal_wal_machine:apply(?M64, setelement(5, Add, 102), New).

batch_recovery_test_() ->
    {Pub, _} = crypto:generate_key(eddsa, ed25519),
    Authorized = [{projection_authority, {{<<"lab">>, <<"tenant">>, <<"line">>}, Pub}},
                  {projection_deadline, true}],
    [batch_recovery([]), batch_recovery(Authorized)].

batch_recovery(Options) ->
    {timeout,90,fun() ->
        Dir = filename:join("/tmp","removal-batch-" ++ os:getpid()),
        ok = file:make_dir(Dir),
        try
            Ids = with_store(Dir,Options,fun batch_commit/1),
            with_store(Dir,Options,fun(Peer) ->
                {ok, already_revoked, 2} = batch_call(Peer,101,[102,104]),
                Proof = proof(Peer,101),
                {ok,[#{event_id := First}],C1,true} = call(Peer,s2c_replay_refs,[Proof,0,1]),
                {ok,[#{event_id := Second}],C2,false} = call(Peer,s2c_replay_refs,[Proof,C1,1]),
                ?assert(C2 > C1),
                {ok,#{partition_key := Part}} = call(Peer,get_event,[First]),
                {ok,[#{event_id := First},#{event_id := Second}]} = call(Peer,read_partition,[Part,1]),
                {ok,committed,Third,_,_} = call(Peer,append_recipient,[?TENANT,101,<<"later">>,<<"notice">>]),
                {ok,[#{event_id := Third}],C3,false} = call(Peer,s2c_replay_refs,[Proof,C2,1]),
                ?assert(C3 > C2),
                ?assertNotEqual(First,Second),
                ?assert(lists:member(First,Ids) andalso lists:member(Second,Ids)),
                lists:foreach(fun(Id) ->
                    {ok,#{event_id := Id}} = call(Peer,get_event,[Id])
                end,Ids)
            end)
        after ok = file:del_dir_r(Dir) end
    end}.

batch_call(Peer,Actor,Targets) ->
    call(Peer,remove_group_member,[19,1,[request(U) || U <- Targets],proof(Peer,Actor)]).

batch_commit(Peer) ->
    Roles = #{101 => {1,5},102 => {1,3},103 => {1,3},104 => {1,1}},
    Members = maps:map(fun(_,_) -> #{version=>1,status=>active,muted_until_ms=>0} end,Roles),
    {ok,_} = call(Peer,activate_group_baseline,[19,?TENANT,1,0,Members]),
    ok = call(Peer,record_personal_group_scope,[?TENANT,19,1]),
    ok = call(Peer,bind_group_moderation_roles,[?TENANT,19,1,Roles]),
    {error,group_moderation_denied} = batch_call(Peer,102,[104,103]),
    {ok,active,1} = call(Peer,group_member_status,[19,?TENANT,1,104]),
    {ok,revoked,2} = batch_call(Peer,101,[102,104]),
    {ok,already_revoked,2} = batch_call(Peer,101,[104,102]),
    lists:flatmap(fun({U,Audience}) ->
        {ok,#{event_id := Id} = Event} = imboy_journal_group_removal:event(19,1,request(U),#{actor=>101}),
        [Id | [maps:get(event_id,N) || {_,N} <- imboy_journal_group_auth:leave_notices(?TENANT,Event,Audience)]]
    end,[{102,[101,102,103,104]},{104,[101,103,104]}]).


batch_atomicity_test() ->
    {S,P} = fixture(101),
    Rows = [request(102),request(104)],
    Items = imboy_journal_group_removal:batch_items(19,1,Rows,P,[101,102,103,104]),
    [First,Last] = Items,
    Cmd = {remove_group_batch,19,1,Items,P},
    Apply = fun(Is,State) ->
        imboy_journal_wal_machine:apply(#{machine_version => 65, system_time => 1000, index => 15},setelement(4,Cmd,Is),State)
    end,
    {S,{error,unsupported_command}} = imboy_journal_wal_machine:apply(?M64,Cmd,S),
    {S,{error,invalid_group_removal}} = Apply([First,First],S),
    {S,{error,group_leave_audience_changed}} = Apply([First,setelement(3,Last,#{})],S),
    Limited = S#{max_events=>6},
    {Limited,{error,{capacity_exceeded,event_count}}} = Apply(Items,Limited),
    {Next,{ok,revoked,2}} = Apply(Items,S),
    ?assertEqual(9,map_size(maps:get(events,Next))).


%% Exercise real Ra through the new server decode/execute and native reply
%% path, not a fake binder. The socket/mTLS perimeter is a separate gate.
remote_personal_role_binding_contract_test_() ->
    {timeout, 60, fun() ->
        Dir = filename:join("/tmp","role-bind-remote-" ++ os:getpid() ++ "-" ++
                            integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            with_store(Dir, fun(Peer) ->
                Member = #{version=>1,status=>active,muted_until_ms=>0},
                Roles = [[101,1,5],[102,1,3],[104,1,1]],
                Members = #{101=>Member,102=>Member,104=>Member},
                Supports = <<"supports_personal_group_activation">>,
                Bind = <<"bind_group_moderation_roles">>,
                Args = #{<<"tenant">>=>?TENANT,<<"group">>=>19,<<"epoch">>=>1,
                         <<"roles">>=>Roles,<<"timeout_ms">>=>5000},
                ?assertEqual(ok, dispatch_reply(Peer, Supports, #{}, <<"backend">>)),
                {ok,_} = call(Peer,activate_group_baseline,[19,?TENANT,1,0,Members]),
                ?assertEqual({error,group_moderation_authority_changed},
                             dispatch_reply(Peer,Bind,Args,<<"backend">>)),
                ok = call(Peer,record_personal_group_scope,[?TENANT,19,1]),
                ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>},
                             dispatch_reply(Peer,Bind,Args,<<"read_only">>)),
                ?assertEqual({error,group_moderation_authority_changed},
                             dispatch_reply(Peer,Bind,Args#{<<"roles">>:=[[101,1,5]]},<<"backend">>)),
                ?assertEqual({error,group_moderation_authority_changed},
                             dispatch_reply(Peer,Bind,Args#{<<"epoch">>:=2},<<"backend">>)),
                ?assertEqual({error,group_moderation_authority_changed},
                             dispatch_reply(Peer,Bind,Args#{<<"tenant">>:=<<"wrong">>},<<"backend">>)),
                ?assertEqual(ok,dispatch_reply(Peer,Bind,Args,<<"backend">>)),
                ?assertEqual(ok,dispatch_reply(Peer,Bind,Args,<<"backend">>)),
                ?assertEqual({error,group_moderation_authority_changed},
                             dispatch_reply(Peer,Bind,
                                 Args#{<<"roles">>:=[[101,1,1],[102,1,5],[104,1,1]]},<<"backend">>)),
                {ok,revoked,2} = call(Peer,remove_group_member,[19,1,request(104),proof(Peer,102)]),
                {ok,revoked,2} = call(Peer,group_member_status,[19,?TENANT,1,104])
            end)
        after
            _ = file:del_dir_r(Dir)
        end
    end}.

%% Real peer Ra store, JSON dispatch and ETF reply (TLS perimeter remains separate).
remote_workspace_parent_role_binding_contract_test_() ->
    {timeout, 60, fun() ->
        Dir = filename:join("/tmp","workspace-role-bind-remote-" ++ os:getpid() ++ "-" ++
                            integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            with_store(Dir, fun(Peer) ->
                Tenant = <<"workspace-remote-role">>, Group = 75, Epoch = 1,
                Token = <<"workspace-remote-first-token">>,
                Role = <<"backend">>, Supports = <<"supports_workspace_group_activation">>,
                Bind = <<"bind_parent_group_moderation_roles">>,
                Ready = <<"parent_group_moderation_roles_ready">>,
                Member = #{version=>1,status=>active,muted_until_ms=>0},
                Members = #{101=>Member,102=>Member},
                Roles = [[101,1,5],[102,1,1]],
                Args = #{<<"tenant">>=>Tenant,<<"group">>=>Group,<<"epoch">>=>Epoch,
                         <<"roles">>=>Roles,<<"timeout_ms">>=>5000},
                ReadyArgs = parent_role_etf_args([Tenant,Group,Epoch,workspace]),
                ?assertEqual(ok, dispatch_reply(Peer, Supports, #{}, Role)),
                ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>},
                    dispatch_reply(Peer, Supports, #{}, <<"read_only">>)),
                ?assertEqual({error,group_parent_authority_unavailable},
                    dispatch_reply(Peer,Bind,Args,Role)),
                ?assertMatch({ok,_}, dispatch_reply(Peer,<<"activate_parent_group_baseline">>,
                    parent_role_etf_args([Group,Tenant,Epoch,0,Members,Token]),Role)),
                ?assertEqual({error,group_parent_authority_unavailable},
                    dispatch_reply(Peer,Bind,Args,Role)),
                Now = erlang:system_time(millisecond),
                Grants = #{101=>{1,Now+60000},102=>{1,Now+60000}},
                ?assertEqual(ok,dispatch_reply(Peer,<<"publish_group_parent_authority">>,
                    parent_role_etf_args([Tenant,Group,Epoch,1,Token,Grants]),Role)),
                ?assertEqual({ok,false},dispatch_reply(Peer,Ready,ReadyArgs,Role)),
                ?assertMatch(#{ok:=false,error:=<<"forbidden_for_role">>},
                    dispatch_reply(Peer,Bind,Args,<<"read_only">>)),
                ?assertEqual({error,group_parent_authority_unavailable},
                    dispatch_reply(Peer,Bind,Args#{<<"tenant">>:=<<"wrong">>},Role)),
                ?assertEqual({error,group_parent_authority_unavailable},
                    dispatch_reply(Peer,Bind,Args#{<<"epoch">>:=2},Role)),
                ?assertEqual({error,group_moderation_authority_changed},
                    dispatch_reply(Peer,Bind,Args#{<<"roles">>:=[[101,1,5]]},Role)),
                ?assertEqual({ok,false},dispatch_reply(Peer,Ready,ReadyArgs,Role)),
                ?assertEqual(ok,dispatch_reply(Peer,Bind,Args,Role)),
                ?assertEqual(ok,dispatch_reply(Peer,Bind,Args,Role)),
                ?assertEqual({ok,true},dispatch_reply(Peer,Ready,ReadyArgs,Role)),
                ?assertEqual({ok,1,1},call(Peer,check_group_parent_authority,
                    [Tenant,Group,Epoch,101])),
                Id = #{tenant=>Tenant,actor=>101,device=><<"workspace-device">>,session=><<"workspace-session">>},
                {ok,Versions} = call(Peer,ensure_lease_versions,[session,Id]),
                Proof = Id#{aud=>session,issued_at_ms=>Now-1000,expires_at_ms=>Now+60000,
                            versions=>Versions},
                ?assertMatch({ok,#{member_version:=1}},
                    call(Peer,group_send_context,[Group,Epoch,Proof]))
            end)
        after
            _ = file:del_dir_r(Dir)
        end
    end}.

parent_role_etf_args(Terms) ->
    lists:foldl(fun({I,Term},Acc) ->
        Key = list_to_binary(io_lib:format("arg~b_b64",[I])),
        Acc#{Key=>base64:encode(term_to_binary(Term))}
    end,#{<<"timeout_ms">>=>5000},lists:zip(lists:seq(1,length(Terms)),Terms)).

dispatch_reply(Peer, Op, Args, Role) ->
    Line = iolist_to_binary(json:encode(#{v=>1,req=><<"role-bind-test">>,op=>Op,args=>Args})),
    case peer:call(Peer,imboy_journal_transport,dispatch,[Line,#{},Role],15000) of
        #{ok:=true,result:=#{<<"$etf_b64">>:=B64}} ->
            {ok,Reply,_} = binary_to_term(base64:decode(B64), [safe]),
            Reply;
        Other -> Other
    end.


-define(M68, #{machine_version => 68, system_time => 1000, index => 15}).

workspace_fixture(Actor) ->
    {Personal,P}=fixture(Actor),
    Grants=#{101=>{1,1900},102=>{1,1900},103=>{1,1900},104=>{1,1900}},
    Parent={?TENANT,1,{active,<<"workspace-fixture">>,<<"digest">>,Grants}},
    {Personal#{personal_group_scopes=>#{},group_parent_authority=>#{{19,1}=>Parent}},P}.

workspace_apply(Command,State) -> imboy_journal_wal_machine:apply(?M68,Command,State).

workspace_command(S,P,R) ->
    {S,{ok,Audience}}=workspace_apply({workspace_group_removal_audience,19,1,R,P},S),
    {ok,E}=imboy_journal_group_removal:event(19,1,R,P),
    Notices=imboy_journal_group_auth:leave_notices(?TENANT,E,Audience),
    Index=imboy_journal_group_auth:group_notice_index(Notices),
    {{remove_workspace_group_with_notices,19,1,R,P,E,Index},E,Notices}.

workspace_human_removal_and_replay_test() ->
    {S,P}=workspace_fixture(101),R=request(104),
    {S,{error,group_role_scope_unavailable}}=workspace_apply({group_removal_audience,19,1,R,P},S),
    {S,{error,unsupported_command}}=imboy_journal_wal_machine:apply(
        ?M64,{workspace_group_removal_audience,19,1,R,P},S),
    {Cmd,E,Notices}=workspace_command(S,P,R),
    {S,{error,group_role_scope_unavailable}}=workspace_apply(setelement(1,Cmd,remove_group_with_notices),S),
    {Next,{ok,revoked,2}}=workspace_apply(Cmd,S),
    ?assertEqual({ok,revoked,2},imboy_journal_group_auth:member_status(19,?TENANT,1,104,Next)),
    ?assertEqual(maps:get(group_parent_authority,S),maps:get(group_parent_authority,Next)),
    ?assertEqual({error,group_parent_denied},imboy_journal_parent_auth:check(?TENANT,19,1,104,1000,Next)),
    ?assertEqual(ok,imboy_journal_parent_auth:rejoin_allowed(?TENANT,19,1,104,2,1000,Next)),
    {Next,{ok,already_revoked,2}}=workspace_apply(setelement(7,Cmd,#{}),Next),
    NoReceipt=Next#{idempotency:=#{}},
    {NoReceipt,{error,group_leave_receipt_unavailable}}=workspace_apply(Cmd,NoReceipt),
    Check=fun(#{event_id:=Id}=Expected)->
        Ref=make_ref(),
        {Next,{ok,read_accepted},[{log,[15],Decode}]}=workspace_apply({read_event,Id,self(),Ref},Next),
        [{send_msg,_,{imboy_journal_wal_reply,Ref,{ok,Replayed}}}]=Decode([Cmd]),
        ?assertEqual(Expected,maps:remove(partition_seq,Replayed))
    end,
    Check(E),lists:foreach(fun({_,Notice})->Check(Notice) end,Notices),
    ?assertEqual(5,map_size(maps:get(events,Next))).

workspace_human_removal_denied_test() ->
    {S,P}=workspace_fixture(101),R=request(104),Key={19,1},
    {T,Rev,{active,Token,Digest,Grants}}=maps:get(Key,maps:get(group_parent_authority,S)),
    With=fun(G)->S#{group_parent_authority=>#{Key=>{T,Rev,{active,Token,Digest,G}}}} end,
    {Cmd,_,_}=workspace_command(S,P,R),
    Cases=[S#{group_parent_authority=>#{}},
        S#{group_parent_authority=>#{Key=>{T,Rev+1,{held,<<"hold">>,Grants}}}},
        S#{group_parent_authority=>#{Key=>{<<"foreign">>,Rev,{active,Token,Digest,Grants}}}},
        S#{channel_discussion_role_scopes=>#{Key=>T}},
        S#{personal_group_scopes=>#{19=>{T,1}}},
        S#{enterprise_group_member_receipts=>#{Key=>#{settled=>false}}},
        With(maps:remove(101,Grants)),With(maps:remove(104,Grants)),
        With(Grants#{101=>{1,1000}}),With(Grants#{104=>{1,1000}}),
        With(Grants#{101=>{1,1900,read_only}}),With(Grants#{104=>{1,1900,read_only}}),
        With(Grants#{101=>{2,1900}}),With(Grants#{104=>{2,1900}}),
        S#{group_moderation_roles=>#{Key=>#{101=>{1,1},104=>{1,1}}}}],
    lists:foreach(fun(Denied)->
        {Denied,{error,_}}=workspace_apply({workspace_group_removal_audience,19,1,R,P},Denied),
        {Denied,{error,_}}=workspace_apply(Cmd,Denied)
    end,Cases),
    lists:foreach(fun(Changed)->
        {S,{error,_}}=workspace_apply({workspace_group_removal_audience,19,1,Changed,P},S)
    end,[R#{actor_version=>2},R#{target_version=>2},request(101)]),
    {S,{error,_}}=workspace_apply({workspace_group_removal_audience,19,1,R,P#{tenant=><<"foreign">>}},S),
    {S,{error,_}}=workspace_apply({workspace_group_removal_audience,19,1,R,P#{expires_at_ms=>1000}},S),
    {S,{error,_}}=workspace_apply({workspace_group_removal_audience,19,2,R,P},S),
    {Next,{ok,revoked,2}}=workspace_apply(Cmd,S),
    RevokedParent=Next#{group_parent_authority=>#{Key=>{T,Rev,{active,Token,Digest,maps:remove(101,Grants)}}}},
    {RevokedParent,{error,_}}=workspace_apply(Cmd,RevokedParent).

workspace_human_batch_atomic_test() ->
    {S,P}=workspace_fixture(101),Rows=[request(102),request(104)],
    {S,{ok,Audience}}=workspace_apply({workspace_group_batch_audience,19,1,Rows,P},S),
    Items=imboy_journal_group_removal:batch_items(19,1,Rows,P,Audience),
    Cmd={remove_workspace_group_batch,19,1,Items,P},
    {S,{error,group_role_scope_unavailable}}=workspace_apply(setelement(1,Cmd,remove_group_batch),S),
    {Next,{ok,revoked,2}}=workspace_apply(Cmd,S),
    lists:foreach(fun(U)->?assertEqual({ok,revoked,2},imboy_journal_group_auth:member_status(19,?TENANT,1,U,Next)) end,[102,104]),
    {Next,{ok,already_revoked,2}}=workspace_apply(Cmd,Next),
    {First,Event,_}=lists:last(Items),
    Bad=lists:sublist(Items,1)++[{First,Event,#{}}],
    {S,{error,_}}=workspace_apply(setelement(4,Cmd,Bad),S),
    Limited=S#{max_events=>6},
    {Limited,{error,_}}=workspace_apply(Cmd,Limited).


%% The real fresh-store decision wrapper enforces a configured projection
%% authority and does not reinterpret previously refused generic commands.
workspace_v68_decision_dispatch_test() ->
    {Fixture,P}=workspace_fixture(101),R=request(104),
    Root={{<<"fixture-d">>,<<"fixture-t">>,<<"fixture-l">>},<<1:256>>},
    Init=imboy_journal_decision_machine:init(#{name=>workspace_moderation,
        required_consumers=>[<<"pg">>],projection_authority=>Root,projection_deadline=>true}),
    S=Fixture#{projection_authority=>maps:get(projection_authority,Init),projection_deadline=>true},
    Apply=fun(M,C,St)->imboy_journal_decision_machine:apply(M,C,St) end,
    Query={workspace_group_removal_audience,19,1,R,P},
    {Fixture,{error,missing_projection_authority}}=Apply(?M68,Query,Fixture),
    {S,{error,unsupported_command}}=Apply(#{machine_version=>67,system_time=>1000,index=>15},Query,S),
    {S,{error,group_role_scope_unavailable}}=Apply(?M68,setelement(1,Query,group_removal_audience),S),
    {S,{ok,[101,102,103,104]}}=Apply(?M68,Query,S),
    {Cmd,_,_}=workspace_command(S,P,R),
    {Fixture,{error,missing_projection_authority}}=Apply(?M68,Cmd,Fixture),
    {S,{error,unsupported_command}}=Apply(#{machine_version=>67,system_time=>1000,index=>15},Cmd,S),
    {Next,{ok,revoked,2}}=Apply(?M68,Cmd,S),
    {Next,{ok,already_revoked,2}}=Apply(?M68,setelement(7,Cmd,#{}),Next),
    {Personal,PersonalProof}=fixture(101),
    PS=Personal#{projection_authority=>Root},
    {PS,{ok,[101,102,103,104]}}=Apply(?M68,{group_removal_audience,19,1,R,PersonalProof},PS).

workspace_v68_batch_read_receipts_test() ->
    {S,P}=workspace_fixture(101),Rows=[request(102),request(104)],
    {S,{ok,Audience}}=workspace_apply({workspace_group_batch_audience,19,1,Rows,P},S),
    Items=imboy_journal_group_removal:batch_items(19,1,Rows,P,Audience),
    Cmd={remove_workspace_group_batch,19,1,Items,P},
    {Next,{ok,revoked,2}}=workspace_apply(Cmd,S),
    Expected=lists:flatmap(fun({_,E,Index})->[E|[
        imboy_journal_group_auth:leave_notice(?TENANT,E,U)||U<-maps:values(Index)]] end,Items),
    lists:foreach(fun(#{event_id:=Id}=Event)->
        Ref=make_ref(),
        {Next,{ok,read_accepted},[{log,[15],Decode}]}=workspace_apply({read_event,Id,self(),Ref},Next),
        [{send_msg,_,{imboy_journal_wal_reply,Ref,{ok,Replayed}}}]=Decode([Cmd]),
        ?assertEqual(Event,maps:remove(partition_seq,Replayed))
    end,Expected),
    ?assertEqual(length(Expected),map_size(maps:get(events,Next))).


workspace_delayed_qr_rejoin_test() ->
    NextIndex=fun()->100+erlang:unique_integer([positive,monotonic]) end,
    Apply=fun(Cmd0,State)->imboy_journal_wal_machine:apply(
        #{machine_version=>68,system_time=>1000,index=>NextIndex()},Cmd0,State) end,
    {S,P}=workspace_fixture(101),{Kick,_,_}=workspace_command(S,P,request(104)),
    {Revoked,{ok,revoked,2}}=Apply(Kick,S),
    Active=#{101=>{1,1900},102=>{1,1900},103=>{1,1900}},
    Refresh={publish_group_parent_authority,?TENANT,19,1,2,<<"workspace-refresh:normal">>,Active},
    {Refreshed,ok}=Apply(Refresh,Revoked),
    ?assertEqual({error,group_parent_denied},imboy_journal_parent_auth:rejoin_allowed(?TENANT,19,1,104,2,1000,Refreshed)),
    H = <<1:256>>,{ok,Token}=imboy_journal_group_auth:workspace_rejoin_token(?TENANT,19,1,104,2,101,1,H,2),
    {ok,E}=imboy_journal_group_auth:rejoin_event(?TENANT,19,1,104,2,0),
    Auth={workspace_inviter,101,1,H,3,Token},
    Cmd={rejoin_workspace_group,?TENANT,19,1,104,2,0,10,Auth,E},
    Replay=setelement(9,Cmd,{workspace_inviter_replay,101,1,H}),
    {Refreshed,{error,_}}=Apply(Cmd,Refreshed),
    {Refreshed,{error,_}}=Apply(Replay,Refreshed),
    With=Active#{104=>{1,1900}},
    Publish={publish_workspace_rejoin_parent,?TENANT,19,1,3,Token,With},
    {Refreshed,{error,invalid_group_parent_grants}}=Apply(setelement(1,Publish,publish_group_parent_authority),Refreshed),
    {Refreshed,{error,invalid_group_parent_grants}}=Apply(setelement(7,Publish,Active),Refreshed),
    {Granted,ok}=Apply(Publish,Refreshed),
    ?assertEqual({error,group_parent_denied},imboy_journal_parent_auth:check(?TENANT,19,1,104,1000,Granted)),
    Generic=setelement(9,setelement(1,Cmd,rejoin_group),{inviter,102,1}),
    {Granted,{error,invalid_group_invitation}}=Apply(Generic,Granted),
    {Granted,{error,_}}=Apply(setelement(9,Cmd,{workspace_inviter,102,1,H,3,Token}),Granted),
    {Granted,{error,_}}=Apply(setelement(9,Cmd,{workspace_inviter,101,1,<<2:256>>,3,Token}),Granted),
    CommitIndex=NextIndex(),
    {Joined,{ok,committed,Id,_,Seq}}=imboy_journal_wal_machine:apply(
        #{machine_version=>68,system_time=>1000,index=>CommitIndex},Cmd,Granted),
    ?assertEqual({ok,active,3},imboy_journal_group_auth:member_status(19,?TENANT,1,104,Joined)),
    ?assertMatch({ok,3,3},imboy_journal_parent_auth:check(?TENANT,19,1,104,1000,Joined)),
    {Joined,ok}=Apply(Publish,Joined),
    {Joined,{ok,duplicate,Id,_,Seq}}=Apply(Replay,Joined),
    % Normal later publication supersedes targeted marker and retains only active grants.
    {RefreshedAgain,ok}=Apply({publish_group_parent_authority,?TENANT,19,1,4,
        <<"workspace-refresh:later">>,Active#{104=>{3,1950}}},Joined),
    {RefreshedAgain,{ok,duplicate,Id,_,Seq}}=Apply(Replay,RefreshedAgain),
    {RefreshedAgain,{error,_}}=Apply(setelement(9,Replay,{workspace_inviter_replay,102,1,H}),RefreshedAgain),
    {RefreshedAgain,{error,_}}=Apply(setelement(9,Replay,{workspace_inviter_replay,101,1,<<2:256>>}),RefreshedAgain),
    {RefreshedAgain,{error,authorization_required}}=Apply(Generic,RefreshedAgain),
    {Denied,ok}=Apply({publish_group_parent_authority,?TENANT,19,1,5,
        <<"workspace-refresh:issuer-revoked">>,maps:remove(101,Active#{104=>{3,1950}})},RefreshedAgain),
    {Denied,{error,_}}=Apply(Replay,Denied),
    Pending=RefreshedAgain#{enterprise_group_member_receipts=>#{{19,1}=>#{settled=>false}}},
    {Pending,{error,_}}=Apply(Replay,Pending),
    Ref=make_ref(),
    {Joined,{ok,read_accepted},[{log,[CommitIndex],Decode}]}=Apply({read_event,Id,self(),Ref},Joined),
    [{send_msg,_,{imboy_journal_wal_reply,Ref,{ok,Replayed}}}]=Decode([Cmd]),
    ?assertEqual(E,maps:remove(partition_seq,Replayed)).

workspace_human_cohort_match_test() ->
    M=[{a,node()},{b,'peerB@local'},{c,'peerC@local'}],
    Pins=maps:from_list(lists:zip(M,[<<1:256>>,<<2:256>>,<<3:256>>])),
    I = <<4:256>>,{ok,D}=imboy_journal_member_receipt:workspace_bundle(),
    Replies=[{V,{workspace_human_v68,maps:get(V,Pins),I,D}}||V<-M],
    F=fun(R)->imboy_journal_member_receipt:workspace_replies_match(R,M,Pins,{I,D}) end,
    ?assert(F(Replies)),?assertNot(F(tl(Replies))),
    [{First,_}|Tail]=Replies,
    ?assertNot(F([{First,{workspace_human_v68,maps:get(First,Pins),I,<<5:256>>}}|Tail])),
    ?assertNot(F([{First,{v2,maps:get(First,Pins),I,D}}|Tail])),
    ?assertNot(F([{First,{workspace_human_v68,<<0:256>>,I,D}}|Tail])),
    ?assertNot(F([{First,unknown}|Tail])).
