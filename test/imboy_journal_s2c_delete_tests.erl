-module(imboy_journal_s2c_delete_tests).
-include_lib("eunit/include/eunit.hrl").
-export([exercise/0, after_crash/2]).

dedicated_delete_survives_capacity_reclaim_snapshot_and_vm_halt_test_() ->
    {timeout,60,fun() ->
        Dir = filename:join("/tmp","s2c-guard-" ++ os:getpid() ++ "-" ++
                             integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try
            {Id,Proof} = peer_run(Dir,fun(P) ->
                Result = peer:call(P,?MODULE,exercise,[],20000),
                ok = peer:cast(P,erlang,halt,[77]),
                wait_halt(P,100),
                Result
            end),
            peer_run(Dir,fun(P) -> ok = peer:call(P,?MODULE,after_crash,[Id,Proof]) end)
        after file:del_dir_r(Dir) end
    end}.

exercise() ->
    T = <<"t">>, E = 1, G = 31, U = 11, B = 12, C = 13,
    GPart = <<"c2g:31">>, Act = <<"C2G_DEL_EVERYONE">>, Me = <<"C2G_DEL_FOR_ME">>,
    Id = <<"src">>, EvId = <<"c2g:",(binary:encode_hex(crypto:hash(sha256,Id)))/binary>>,
    M = #{version => 1,status => active,muted_until_ms => 0},
    {ok,{ok,_},_} = imboy_journal:activate_group_baseline(G,T,E,0,#{U=>M,B=>M,C=>M},5000),
    Proof = proof(U,session), BP = proof(B,session),
    Source = #{event_type => <<"message.c2g.accepted">>,schema_version => 1,
        partition_key => GPart, event_id => EvId,idempotency_key => EvId, producer_id => <<"11">>,
        recipient_uids => [U,B,C], payload => iolist_to_binary(json:encode(#{
            <<"msg_id">>=>Id,<<"from_id">>=>U,<<"group_id">>=>G,<<"text">>=><<"fixture">>}))},
    {ok,{ok,committed,EvId,GPart,1},_} = imboy_journal:append_group(Source,G,E,1,Proof,5000),
    ck(GPart,1),
    %% Message bodies remain available during the offline replay window.
    %% Delete receipts retain their existing checkpoint-based reclaim policy.
    ?assertMatch({ok,{ok,_},_},imboy_journal:get_event(EvId,5000)),
    {ok,Server} = imboy_journal:server_id(),
    {ok,{ok,Prepared},_} = ra:process_command(Server,{prepare_s2c_delete,Act,G,Id,E,Proof},5000),
    %% A user leaves and another joins between prepare and actual commit.
    {ok,ok,_} = imboy_journal:set_group_member(G,T,E,C,M#{version=>2,status=>revoked},5000),
    {ok,ok,_} = imboy_journal:set_group_member(G,T,E,14,M,5000),
    ?assertMatch({ok,{error,delete_audience_changed},_},ra:process_command(Server,
        {append_s2c_delete,Act,G,Id,E,Proof,Prepared},5000)),
    ?assertMatch({ok,{error,authorization_required},_},imboy_journal:append(Prepared,5000)),
    ?assertMatch({ok,{error,authorization_required},_},imboy_journal:append_if_sequence(Prepared,0,5000)),
    ?assertMatch({ok,{error,delete_unauthorized},_},imboy_journal:append_s2c_delete(Act,G,Id,E,BP,5000)),
    {ok,{ok,committed,DeleteId,DP,1},_} = imboy_journal:append_s2c_delete(Act,G,Id,E,Proof,5000),
    {ok,{ok,[Stored]},_} = imboy_journal:read_partition_page(DP,1,100,5000),
    {ok,ok,_} = imboy_journal:verify_s2c_delete(Stored,5000),
    ?assertMatch({ok,{error,untrusted_delete_event},_},imboy_journal:verify_s2c_delete(
        Stored#{payload => <<"altered">>},5000)),
    %% Everyone includes the author's other devices, but neither the removed
    %% original member nor the later join can enter this source's audience.
    #{recipients := [U,B],source_partition := GPart,source_seq := 1,source_index := I} =
        binary_to_term(maps:get(payload,Stored),[safe]),
    {ok,{ok,true},_} = imboy_journal:s2c_group_recipient_status(G,T,E,I,U,5000),
    {ok,{ok,true},_} = imboy_journal:s2c_group_recipient_status(G,T,E,I,B,5000),
    {ok,{ok,false},_} = imboy_journal:s2c_group_recipient_status(G,T,E,I,C,5000),
    {ok,{ok,committed,PrivateId,DP,2},_} = imboy_journal:append_s2c_delete(Me,G,Id,E,BP,5000),
    {ok,{ok,#{payload := PrivatePayload}},_} = imboy_journal:get_event(PrivateId,5000),
    #{recipients := [B],source_partition := GPart,source_seq := 1} =
        binary_to_term(PrivatePayload,[safe]),
    {ok,{ok,false},_} = imboy_journal:s2c_group_recipient_status(G,T,E,I,14,5000),
    {ok,ok,_} = imboy_journal:set_group_member(G,T,E,B,M#{version=>2,status=>revoked},5000),
    {ok,ok,_} = imboy_journal:set_group_member(G,T,E,B,M#{version=>3},5000),
    {ok,{ok,false},_} = imboy_journal:s2c_group_recipient_status(G,T,E,I,B,5000),
    {ok,{error,group_delivery_denied},_} = imboy_journal:check_s2c_group_recipient(G,E,I,BP,5000),
    ck(DP,2),
    c2c_flow(),
    assert_retained_capacity(Proof),
    {ok,#{last_applied := Applied},_} = ra:member_overview(Server,5000),
    %% Materialize a WAL segment so Ra can snapshot below its normal 4096
    %% command threshold. Wait for actual persistence before crashing the VM.
    #{names := #{wal := Wal}} = ra_system:fetch(imboy_journal),
    ok = ra_log_wal:force_roll_over(Wal),
    await_log(Server,num_segments,1,erlang:monotonic_time(millisecond) + 5000),
    ok = imboy_journal:snapshot(5000),
    await_log(Server,snapshot_index,Applied,erlang:monotonic_time(millisecond) + 5000),
    ok = ra:trigger_compaction(Server),
    {DeleteId,Proof}.

after_crash(DeleteId,Proof) ->
    {ok,Server} = imboy_journal:server_id(),
    {ok,#{log := #{snapshot_index := SnapshotIndex}},_} = ra:member_overview(Server,5000),
    ?assert(SnapshotIndex > 0),
    ?assertMatch({ok,{ok,[#{event_id := <<"c2c:11:1:d:3:src">>, partition_seq := 1}],false},_},
                 imboy_journal:c2c_replay_refs(proof(12,session),0,1,5000)),
    {ok,{ok,duplicate,DeleteId,<<"s2cdel:c2g:31">>,1},_} =
        imboy_journal:append_s2c_delete(<<"C2G_DEL_EVERYONE">>,31,<<"src">>,1,Proof,5000),
    assert_retained_capacity(Proof),
    ok.

%% The five admitted events include two sources and three deletion receipts.
%% Reclamation and snapshot recovery must keep their shared dedup budget full.
assert_retained_capacity(Proof) ->
    {ok,Server} = imboy_journal:server_id(),
    Query = {maps,with,[[max_dedup_entries,idempotency,delete_source_witnesses,
        pending_count,pending_payload_bytes,events,partition_seq,partition_index]]},
    {ok,Before,_} = ra:consistent_query(Server,Query,5000),
    ?assertEqual(5,maps:get(max_dedup_entries,Before)),
    ?assertEqual(5,map_size(maps:get(idempotency,Before))),
    ?assertEqual(2,map_size(maps:get(delete_source_witnesses,Before))),
    %% The dedup budget above must survive reclaim in full. Bodies are a
    %% different matter: v29 retains both message bodies and still reclaims
    %% the three projected delete receipts.
    ?assertEqual(2,maps:get(pending_count,Before)),
    ?assert(maps:get(pending_payload_bytes,Before) > 0),
    ?assertEqual(2,map_size(maps:get(events,Before))),
    ?assertEqual([<<"c2c:11:12">>, <<"c2g:31">>],
                 lists:sort(maps:keys(maps:get(partition_index,Before)))),
    NewTarget = <<"overflow">>,
    NewId = <<"c2g:",(binary:encode_hex(crypto:hash(sha256,NewTarget)))/binary>>,
    NewSource = #{event_type => <<"message.c2g.accepted">>,schema_version => 1,
        partition_key => <<"c2g:31">>,event_id => NewId,idempotency_key => NewId,
        producer_id => <<"11">>,recipient_uids => [11,12,14],
        payload => iolist_to_binary(json:encode(#{<<"msg_id">> => NewTarget,
            <<"from_id">> => 11,<<"group_id">> => 31}))},
    ?assertMatch({ok,{error,dedup_capacity_exceeded},_},
        imboy_journal:append_group(NewSource,31,1,1,Proof,5000)),
    %% The recovered witness authorizes this new action, but its receipt also
    %% needs capacity. The rejected source never acquires a deletion witness.
    ?assertMatch({ok,{error,dedup_capacity_exceeded},_},
        imboy_journal:append_s2c_delete(<<"C2G_DEL_FOR_ME">>,31,<<"src">>,1,Proof,5000)),
    ?assertMatch({ok,{error,delete_source_witness_unavailable},_},
        imboy_journal:append_s2c_delete(<<"C2G_DEL_EVERYONE">>,31,NewTarget,1,Proof,5000)),
    {ok,After,_} = ra:consistent_query(Server,Query,5000),
    ?assertEqual(Before,After).

await_log(Server,Key,Minimum,Deadline) ->
    case ra:member_overview(Server,5000) of
        {ok,#{log := #{Key := Value}},_} when is_integer(Value),Value >= Minimum -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(25),await_log(Server,Key,Minimum,Deadline);
                false -> error({log_progress_timeout,Key,Minimum})
            end
    end.

c2c_flow() ->
    P = <<"c2c:11:12">>, T = <<"t">>, A = <<"C2C_DEL_EVERYONE">>,
    {ok,{ok,_},_} = imboy_journal:activate_partition_cutover(P,T,1,1,1,0,5000),
    Proof = proof(11,c2c_send), Other = proof(12,c2c_send),
    I = <<"c2c:11:1:d:3:src">>,
    E = #{event_type=><<"message.c2c.accepted">>, event_id=>I,idempotency_key=>I,
          schema_version=>1,partition_key=>P,producer_id=><<"11">>,payload=>iolist_to_binary(json:encode(
            #{<<"msg_id">>=><<"src">>,<<"from_id">>=>11,<<"to_id">>=>12,<<"sender_did">>=><<"d">>}))},
    {ok,{ok,committed,I,P,1},_} = imboy_journal:append_if_owner_and_lease(E,1,Proof,5000),
    ck(P,1),
    {ok,{ok,[#{event_id := I, partition_key := P, partition_seq := 1, cursor := Cursor}],false},_} =
        imboy_journal:c2c_replay_refs(proof(12,session),0,1,5000),
    ?assertMatch({ok,{ok,[],false},_},imboy_journal:c2c_replay_refs(proof(12,session),Cursor,1,5000)),
    ?assertMatch({ok,{ok,[],false},_},imboy_journal:c2c_replay_refs(proof(11,session),0,1,5000)),
    ?assertMatch({ok,{ok,[],false},_},imboy_journal:c2c_replay_refs(proof(13,session),0,1,5000)),
    ?assertMatch({ok,{error,delete_source_witness_unavailable},_},
                 imboy_journal:append_s2c_delete(A,12,<<"legacy">>,1,Proof,5000)),
    ?assertMatch({ok,{error,delete_unauthorized},_},imboy_journal:append_s2c_delete(A,11,<<"src">>,1,Other,5000)),
    {ok,{ok,committed,Id,DP,1},_} = imboy_journal:append_s2c_delete(A,12,<<"src">>,1,Proof,5000),
    {ok,{ok,#{payload := Pay}},_} = imboy_journal:get_event(Id,5000),
    #{recipients := [11,12],source_partition := P,source_seq := 1} = binary_to_term(Pay,[safe]),
    ck(DP,1),
    {ok,{ok,duplicate,Id,DP,1},_} = imboy_journal:append_s2c_delete(A,12,<<"src">>,1,Proof,5000),
    {ok,ok,_} = imboy_journal:set_lease_fence({relation,T,11,12},2,revoked,5000),
    ?assertMatch({ok,{error,lease_fence_mismatch},_},imboy_journal:append_s2c_delete(A,12,<<"src">>,1,Proof,5000)).

ck(P,N) ->
    {ok,{ok,checkpointed,N},_} = imboy_journal:checkpoint(<<"pg">>,P,N,5000).

proof(Uid,Aud) ->
    Base = #{tenant=><<"t">>,actor=>Uid,device=><<"d">>,session=><<"s">>},
    Identity = case {Aud,Uid} of
        {session,_} -> Base;
        {c2c_send,11} -> Base#{subject=>12};
        {c2c_send,12} -> Base#{subject=>11}
    end,
    {ok,{ok,Vs},_} = imboy_journal:ensure_lease_versions(Aud,Identity,5000),
    Now = erlang:system_time(millisecond),
    Identity#{aud=>Aud,versions=>Vs,issued_at_ms=>Now-50,expires_at_ms=>Now+60000}.

peer_run(Dir,F) ->
    Paths = [filename:absname(P) || P <- code:get_path(),filelib:is_dir(P)],
    {ok,Peer,_} = peer:start(#{connection=>standard_io,peer_down=>continue,
                               args=>["+S","2","-pa"|lists:reverse(Paths)]}),
    try
        {ok,_} = peer:call(Peer,imboy_journal_single_recovery_tests,open_store,
                           [Dir,[{required_consumers,[<<"pg">>]},{max_dedup_entries,5}]]),
        F(Peer)
    after peer:stop(Peer) end.
wait_halt(_,0) -> error(peer_alive);
wait_halt(P,N) ->
    case peer:get_state(P) of {down,_} -> ok; _ -> timer:sleep(25),wait_halt(P,N-1) end.

pre_upgrade_lookalike_is_never_authoritative_test() ->
    Id = <<"s2cdel:id">>, P = <<"s2cdel:c2c:1:2">>,
    E = #{event_id=>Id, idempotency_key=>Id, partition_key=>P,
          schema_version=>1,event_type=><<"message.s2c.delete.v1">>,payload=><<"lookalike">>},
    S = imboy_journal_wal_machine:init(#{name=>upgrade}),
    {Old,{ok,committed,Id,P,1}} = apply_at(17,10,{append,E},S),
    Digest = crypto:hash(sha256,term_to_binary(E,[deterministic,{minor_version,2}])),
    ?assertEqual({error,untrusted_delete_event},
                 imboy_journal_s2c_delete:verify_digest(Id,P,1,Digest,Old)),
    ?assertMatch({Old,{error,authorization_required}},apply_at(27,11,{append,E},Old)),
    Test = #{event_id=><<"x">>,idempotency_key=><<"x">>,partition_key=><<"x">>,
             event_type=><<"x">>,schema_version=>1,payload=><<"x">>},
    lists:foreach(fun(Key) ->
        E1 = Test#{Key=>maps:get(Key,E)},
        ?assertMatch({Old,{error,authorization_required}},apply_at(27,11,{append,E1},Old))
    end,[event_id,idempotency_key,partition_key,event_type]).

legacy_partition_pending_refuses_new_delete_test() ->
    T = <<"t">>, G = 31, P = <<"c2g:31">>, DP = <<"s2cdel:c2g:31">>,
    S0 = imboy_journal_wal_machine:init(#{name=>upgrade,required_consumers=>[<<"pg">>]}),
    %% Both the event ID and the key can be unrelated to the reserved prefix.
    Old = #{partition_key=>DP,event_id=><<"old-id">>,idempotency_key=><<"different-key">>,
            event_type=><<"older.other.type">>,schema_version=>1,payload=><<"legacy">>},
    {S1,{ok,committed,_,DP,1}} = apply_at(17,1,{append,Old},S0),
    Members = #{11=>#{version=>1,status=>active,muted_until_ms=>0}},
    {S2,{ok,_}} = apply_at(27,2,{activate_group_baseline,G,T,1,0,Members},S1),
    Identity = #{tenant=>T,actor=>11,device=><<"d">>,session=><<"s">>},
    {S3,{ok,V}} = apply_at(27,3,{ensure_lease_versions,session,Identity},S2),
    Proof = Identity#{aud=>session,issued_at_ms=>900,expires_at_ms=>2000,versions=>V},
    OldId = <<"existing">>, SourceId = <<"c2g:",(binary:encode_hex(crypto:hash(sha256,OldId)))/binary>>,
    E = #{partition_key=>P,event_id=>SourceId,idempotency_key=>SourceId,producer_id=><<"11">>,
          recipient_uids=>[11],event_type=><<"message.c2g.accepted">>,schema_version=>1,
          payload=>iolist_to_binary(json:encode(#{<<"from_id">>=>11,<<"group_id">>=>G,<<"msg_id">>=>OldId}))},
    {S4,{ok,committed,_,P,1}} = apply_at(27,4,{append_group,G,1,1,Proof,E},S3),
    Args = {prepare_s2c_delete,<<"C2G_DEL_FOR_ME">>,G,OldId,1,Proof},
    ?assertEqual({S4,{error,delete_legacy_partition_pending}},apply_at(27,5,Args,S4)),
    %% Even a caller bypassing preparation cannot commit behind the old event.
    ?assertEqual({S4,{error,delete_legacy_partition_pending}},apply_at(27,6,
        erlang:append_element(setelement(1,Args,append_s2c_delete),#{}),S4)),
    {S5,{ok,checkpointed,1},_} = apply_at(27,7,{checkpoint,<<"pg">>,DP,1},S4),
    {S5,{ok,Prepared}} = apply_at(27,8,Args,S5),
    ?assertMatch({_,{ok,committed,_,DP,2}},apply_at(27,9,
        erlang:append_element(setelement(1,Args,append_s2c_delete),Prepared),S5)).

ambiguous_source_and_capacity_do_not_create_delete_witness_test() ->
    T = <<"t">>, P = <<"c2c:1:2">>, Old = <<"x">>,
    S0 = imboy_journal_wal_machine:init(#{name=>conflict,max_dedup_entries=>2}),
    {Owned,{ok,_}} = apply_at(27,1,{activate_partition_cutover,P,T,1,1,1,0},S0),
    Gen = fun(D,Target,I,S) ->
        Identity = #{tenant=>T,actor=>1,device=>D,session=>D,subject=>2},
        {F,{ok,V}} = apply_at(27,I,{ensure_lease_versions,c2c_send,Identity},S),
        Proof = Identity#{aud=>c2c_send,issued_at_ms=>900,expires_at_ms=>2000,versions=>V},
        Id = <<"c2c:1:1:",D/binary,":1:",Target/binary>>,
        Ev = #{event_id=>Id,idempotency_key=>Id,partition_key=>P, producer_id=><<"1">>,
               event_type=><<"message.c2c.accepted">>,schema_version=>1,
               payload=>iolist_to_binary(json:encode(#{<<"from_id">>=>1,<<"to_id">>=>2,
                           <<"sender_did">>=>D,<<"msg_id">>=>Target}))},
        {Proof,apply_at(27,I+1,{append_if_owner_and_lease,1,Proof,Ev},F)}
    end,
    {_,{S1,{ok,committed,_,P,1}}} = Gen(<<"a">>,Old,2,Owned),
    {BProof,{S2,{ok,committed,_,P,2}}} = Gen(<<"b">>,Old,4,S1),
    ?assertEqual({S2,{error,ambiguous_delete_target}},apply_at(27,6,
        {prepare_s2c_delete,<<"C2C_DEL_EVERYONE">>,2,Old,1,BProof},S2)),
    {_,{S3,{error,dedup_capacity_exceeded}}} = Gen(<<"b">>,<<"y">>,7,S2),
    ?assertEqual(1,map_size(maps:get(delete_source_witnesses,S3))),
    ?assertEqual({S3,{error,delete_source_witness_unavailable}},apply_at(27,9,
        {prepare_s2c_delete,<<"C2C_DEL_EVERYONE">>,2,<<"y">>,1,BProof},S3)).

c2c_delete_witness_survives_replay_expiry_test() ->
    Tenant = <<"t">>,
    Partition = <<"c2c:11:12">>,
    SourceId = <<"c2c:11:1:d:3:src">>,
    S0 = imboy_journal_wal_machine:init(#{name => test, required_consumers => [<<"pg">>]}),
    {Owned, {ok, _}} = apply_at(29, 1, {activate_partition_cutover, Partition, Tenant, 1, 1, 1, 0}, S0),
    Identity = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"s">>, subject => 12},
    {Fenced, {ok, Versions}} = apply_at(29, 2, {ensure_lease_versions, c2c_send, Identity}, Owned),
    Proof = Identity#{aud => c2c_send, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Event = #{event_id => SourceId, idempotency_key => SourceId, partition_key => Partition,
        event_type => <<"message.c2c.accepted">>, schema_version => 1, producer_id => <<"11">>,
        payload => iolist_to_binary(json:encode(#{<<"msg_id">> => <<"src">>,
            <<"from_id">> => 11, <<"to_id">> => 12, <<"sender_did">> => <<"d">>}))},
    {Committed, {ok, committed, SourceId, Partition, 1}} =
        apply_at(29, 3, {append_if_owner_and_lease, 1, Proof, Event}, Fenced),
    assert_c2c_replay_pagination(Identity, Proof, Event, Committed),
    {Held, {ok, checkpointed, 1}, []} = apply_at(29, 4, {checkpoint, <<"pg">>, Partition, 1}, Committed),
    ExpiredAt = 3601000,
    {Reclaimed, ok, _} = imboy_journal_wal_machine:apply(
        #{machine_version => 29, index => 5, system_time => ExpiredAt},
        {reclaim_expired_c2c, Partition}, Held
    ),
    Recipient = maps:remove(subject, Identity#{actor => 12}),
    {Checked, {ok, SessionVersions}} = apply_at(29, 6, {ensure_lease_versions, session, Recipient}, Reclaimed),
    Session = Recipient#{aud => session, issued_at_ms => ExpiredAt,
                         expires_at_ms => ExpiredAt + 1000, versions => SessionVersions},
    ReadMeta = #{machine_version => 29, index => 7, system_time => ExpiredAt},
    ?assertEqual({Checked, {ok, [], false}},
        imboy_journal_wal_machine:apply(ReadMeta, {c2c_replay_refs, Session, 0, 64}, Checked)),
    ?assertEqual({Checked, {error, lease_expired}},
        imboy_journal_wal_machine:apply(ReadMeta#{system_time => ExpiredAt + 1000},
            {c2c_replay_refs, Session, 0, 64}, Checked)),
    {Revoked, ok} = apply_at(29, 8, {set_lease_fence, {device, Tenant, 12, <<"d">>}, 2, revoked}, Checked),
    ?assertEqual({Revoked, {error, lease_fence_mismatch}},
        imboy_journal_wal_machine:apply(ReadMeta#{index => 9}, {c2c_replay_refs, Session, 0, 64}, Revoked)),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(SourceId, Reclaimed)),
    FreshProof = Proof#{issued_at_ms => ExpiredAt, expires_at_ms => ExpiredAt + 1000},
    ?assertMatch({Reclaimed, {ok, _}}, imboy_journal_wal_machine:apply(
        #{machine_version => 29, index => 6, system_time => ExpiredAt},
        {prepare_s2c_delete, <<"C2C_DEL_EVERYONE">>, 12, <<"src">>, 1, FreshProof}, Reclaimed
    )).

assert_c2c_replay_pagination(Identity, SendProof, Event, State) ->
    Recipient = maps:remove(subject, Identity#{actor => 12}),
    {Fenced, {ok, Versions}} = apply_at(29, 4, {ensure_lease_versions, session, Recipient}, State),
    Session = Recipient#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Second = Event#{event_id => <<"second">>, idempotency_key => <<"second">>},
    {WithSecond, {ok, committed, <<"second">>, _, 2}} =
        apply_at(29, 5, {append_if_owner_and_lease, 1, SendProof, Second}, Fenced),
    {WithSecond, {ok, [#{cursor := First, partition_seq := 1}], true}} =
        apply_at(29, 6, {c2c_replay_refs, Session, 0, 1}, WithSecond),
    {WithSecond, {ok, [#{event_id := <<"second">>, partition_seq := 2}], false}} =
        apply_at(29, 7, {c2c_replay_refs, Session, First, 1}, WithSecond).

apply_at(V,I,C,S) ->
    imboy_journal_wal_machine:apply(#{machine_version=>V,index=>I,system_time=>1000},C,S).
