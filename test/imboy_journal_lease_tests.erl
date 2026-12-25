-module(imboy_journal_lease_tests).
-include_lib("eunit/include/eunit.hrl").

-define(T, <<"tenant-A">>).
-define(P, <<"c2c:101:202">>).
-define(E, #{partition_key=>?P, schema_version=>1, event_type=><<"message.c2c.accepted">>,
             event_id=><<"e1">>, idempotency_key=><<"m1">>, producer_id=><<"101">>, payload=><<"opaque">>}).

run(C,S) -> imboy_journal_wal_machine:apply(#{machine_version=>2,index=>10,system_time=>1000},C,S).
run_v5(Index, AdmissionTime, C, S) ->
    imboy_journal_wal_machine:apply(
        #{machine_version=>5,index=>Index,system_time=>AdmissionTime}, C, S
    ).
run_v6(Index, AdmissionTime, C, S) ->
    imboy_journal_wal_machine:apply(
        #{machine_version=>6,index=>Index,system_time=>AdmissionTime}, C, S
    ).
run_v7(Index, AdmissionTime, C, S) ->
    imboy_journal_wal_machine:apply(
        #{machine_version=>7,index=>Index,system_time=>AdmissionTime}, C, S
    ).
initial() -> imboy_journal_wal_machine:init(#{name=>lease}).
identity() -> #{tenant=>?T, actor=>101, device=><<"D1">>, session=><<"S1">>, subject=>202}.
versions() -> #{actor=>1,subject=>2,device=>3,session=>4,forward=>5,reverse=>6}.
proof() -> (identity())#{aud=>c2c_send, issued_at_ms=>900,expires_at_ms=>2000,versions=>versions()}.
scopes() -> [{{user,?T,101},1},{{user,?T,202},2},{{device,?T,101,<<"D1">>},3},
             {{session,?T,101,<<"S1">>},4},{{relation,?T,101,202},5},{{relation,?T,202,101},6}].
new_state() ->
    {Owned,{ok,{active,99}}}=run({transition_partition_owner,?P,unowned,{active,99}},initial()),
    {Bound,ok}=run({protect_partition,?P,?T},Owned),
    lists:foldl(fun({K,V},S)->{Next,ok}=run({set_lease_fence,K,V,active},S), Next end, Bound, scopes()).

fences_before_dedup_and_tombstones_test() ->
    S = new_state(), Event = ?E, Proof = proof(),
    C = {check_lease, c2c_send, Proof},
    {S, ok} = run(C, S),
    lists:foreach(fun({K,V}) ->
        {Rev,ok}=run({set_lease_fence,K,V+1,revoked},S),
        {Rev,ok}=run({set_lease_fence,K,V+1,revoked},Rev),
        {Rev,{error,stale_lease_fence}}=run({set_lease_fence,K,V,active},Rev),
        {Rev,{error,stale_lease_fence}}=run({set_lease_fence,K,V+1,active},Rev),
        {Rev,{error,lease_fence_mismatch}}=run(C,Rev),
        {Rev,{error,lease_fence_mismatch}}=run({current_lease_versions,c2c_send,identity()},Rev),
        {Renewed,ok}=run({set_lease_fence,K,V+2,active},Rev),
        {Renewed,{error,lease_fence_mismatch}}=run(C,Renewed)
    end,scopes()),
    {S,{error,authorization_required}}=run({append,Event},S),
    {S,{error,authorization_required}}=run({append_if_owner,99,Event},S),
    {S,{error,unsupported_command}}=run({append_with_lease,99,Proof,Event},S),
    {S,{error,lease_tenant_mismatch}}=run({protect_partition,?P,<<"other">>},S).

proof_and_scope_test() ->
    S=new_state(),V=versions(),Proof=proof(),
    {S,{ok,V}}=run({current_lease_versions,c2c_send,identity()},S),
    {S,ok}=run({check_lease,c2c_send,Proof},S),
    lists:foreach(fun(Bad)->
        {S,{error,invalid_lease_proof}}=run({check_lease,c2c_send,Bad},S)
    end,[Proof#{aud=>session},Proof#{secret=><<"not allowed">>},Proof#{expires_at_ms=>1800901},
         Proof#{versions=>maps:remove(reverse,V)},Proof#{subject=>101},Proof#{tenant=><<>>}]),
    {S,{error,lease_expired}}=run({check_lease,c2c_send,Proof#{expires_at_ms=>1000}},S),
    {S,{error,lease_not_yet_valid}}=run({check_lease,c2c_send,Proof#{issued_at_ms=>1001}},S),
    SID=maps:remove(subject,identity()), SV=maps:with([actor,session,device],V),
    {S,{ok,SV}}=run({current_lease_versions,session,SID},S),
    PS=SID#{aud=>session,issued_at_ms=>900,expires_at_ms=>2000,versions=>SV},
    {S,ok}=run({check_lease,session,PS},S),
    {S,{error,invalid_lease_proof}}=run({check_lease,session,Proof},S),
    {S,{error,lease_fence_mismatch}}=run({check_lease,session,PS#{session=><<"unknown">>}},S).

mixed_machine_test() ->
    S=initial(),
    lists:foreach(fun(Version)->
        Meta=#{machine_version=>Version,index=>1,system_time=>1000},
        {S,{error,unsupported_command}}=imboy_journal_wal_machine:apply(Meta,{protect_partition,?P,?T},S),
        {S,{error,unsupported_command}}=imboy_journal_wal_machine:apply(Meta,{check_lease,session,#{}},S),
        {S,{error,unsupported_command}}=imboy_journal_wal_machine:apply(Meta,{set_lease_fence,{user,?T,101},1,active},S)
    end,[0,1]),
    {S,ok}=run({machine_version,1,2},S),
    {S,{error,lease_fence_mismatch}}=run({check_lease,c2c_send,proof()},S).

leased_append_uses_replicated_ra_admission_time_test() ->
    S0 = new_state(),
    Proof = proof(),
    Command = {append_if_owner_and_lease, 99, Proof, ?E},
    %% Ra records Meta.system_time when the command is admitted to its log.
    %% The command may only be applied after quorum recovers and wall time has
    %% passed expiry; replay still sees the immutable admission timestamp 1999.
    {S1, {ok, committed, <<"e1">>, ?P, 1}} = run_v5(20, 1999, Command, S0),
    %% Same idempotency key after a lost response returns the original sequence.
    {S1, {ok, duplicate, <<"e1">>, ?P, 1}} = run_v5(21, 1999, Command, S1),
    %% A different new message admitted at expiry is not valid and allocates no sequence.
    BaseEvent = ?E,
    ExpiredEvent = BaseEvent#{event_id => <<"e2">>, idempotency_key => <<"m2">>},
    {S1, {error, lease_expired}} =
        run_v5(22, 2000, {append_if_owner_and_lease, 99, Proof, ExpiredEvent}, S1),
    ?assertEqual([{?P, 1}], imboy_journal_wal_machine:query_partitions(S1)),
    ?assertEqual([20], imboy_journal_wal_machine:live_indexes(S1)),
    %% A malformed event cannot claim another producer or another C2C pair.
    BadProducer = BaseEvent#{producer_id => <<"999">>},
    {S1, {error, lease_event_identity_mismatch}} =
        run_v5(23, 1999, {append_if_owner_and_lease, 99, Proof, BadProducer}, S1),
    BadPartition = BaseEvent#{partition_key => <<"c2c:101:303">>},
    {S1, {error, lease_event_identity_mismatch}} =
        run_v5(24, 1999, {append_if_owner_and_lease, 99, Proof, BadPartition}, S1),
    %% The command is unavailable to old negotiated machine versions.
    {S1, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(
            #{machine_version=>4,index=>25,system_time=>1999}, Command, S1
        ).

revocation_order_is_defined_by_the_same_ra_log_test() ->
    S0 = new_state(),
    Proof = proof(),
    Command = {append_if_owner_and_lease, 99, Proof, ?E},
    %% Append at index 20 precedes revocation at index 21: it remains committed.
    {S1, {ok, committed, <<"e1">>, ?P, 1}} = run_v5(20, 1999, Command, S0),
    Forward = {relation, ?T, 101, 202},
    {S2, ok} = run({set_lease_fence, Forward, 6, revoked}, S1),
    {S2, {ok, duplicate, <<"e1">>, ?P, 1}} = run_v5(22, 1999, Command, S2),
    %% If revocation is earlier in the Ra log, the same admitted-time proof is rejected.
    {R1, ok} = run({set_lease_fence, Forward, 6, revoked}, S0),
    {R1, {error, lease_fence_mismatch}} = run_v5(21, 1999, Command, R1),
    ?assertEqual([], imboy_journal_wal_machine:query_partitions(R1)).

lease_append_fails_closed_on_owner_or_tenant_mismatch_test() ->
    S0 = new_state(),
    Proof = proof(),
    Command = {append_if_owner_and_lease, 98, Proof, ?E},
    {S0, {error, partition_owner_mismatch}} = run_v5(20, 1999, Command, S0),
    {S0, {error, lease_partition_binding_mismatch}} =
        run_v5(21, 1999,
               {append_if_owner_and_lease, 99, Proof#{tenant => <<"other">>, versions => versions()}, ?E},
               S0).

retained_draft_entry_can_be_read_after_lease_revocation_test() ->
    E = ?E,
    Meta = #{machine_version => 3, index => 12, system_time => 1000},
    %% Both draft and ordinary appends used append_event/3 for their metadata.
    %% Recreate that snapshot state without enabling the withdrawn write form.
    {Recorded, {ok, committed, <<"e1">>, ?P, 1}} =
        imboy_journal_wal_machine:apply(Meta, {append, E}, initial()),
    {Owned, {ok, {active, 99}}} =
        run({transition_partition_owner, ?P, unowned, {active, 99}}, Recorded),
    {Bound, ok} = run({protect_partition, ?P, ?T}, Owned),
    {S, ok} = run({set_lease_fence, {relation, ?T, 101, 202}, 6, revoked}, Bound),
    Proof = proof(),
    Command = {append_if_owner_and_lease, 99, Proof, E},
    Event = E#{partition_seq => 1},
    Ref = make_ref(),
    {S, {ok, read_accepted}, [{log, [12], ReadOne}]} =
        run({read_event, <<"e1">>, self(), Ref}, S),
    ?assertEqual([{send_msg, self(), {imboy_journal_wal_reply, Ref, {ok, Event}}}],
                 ReadOne([Command])),
    {S, {ok, read_accepted}, [{log, [12], ReadPage}]} =
        run({read_partition_page, ?P, 1, 10, self(), Ref}, S),
    ?assertEqual([{send_msg, self(), {imboy_journal_wal_reply, Ref, {ok, [Event]}}}],
                 ReadPage([Command])),
    Other = {append_if_owner_and_lease, 99, Proof, E#{event_id => <<"other">>}},
    ?assertEqual([{send_msg, self(), {imboy_journal_wal_reply, Ref,
                                     {error, wal_log_entry_identity_mismatch}}}],
                 ReadPage([Other])).



trusted_db_snapshot_can_seed_only_missing_lease_fences_test() ->
    S0 = initial(),
    SessionIdentity = maps:remove(subject, identity()),
    {S1, {ok, SessionVersions}} =
        run_v7(50, 1000, {ensure_lease_versions, session, SessionIdentity}, S0),
    ?assertEqual(#{actor => 1, device => 1, session => 1}, SessionVersions),
    {S1, {ok, SessionVersions}} =
        run_v7(51, 1001, {ensure_lease_versions, session, SessionIdentity}, S1),
    Relation = {relation, ?T, 101, 202},
    {S2, ok} = run({set_lease_fence, Relation, 2, revoked}, S1),
    {S2, {error, lease_fence_mismatch}} =
        run_v7(52, 1002, {ensure_lease_versions, c2c_send, identity()}, S2),
    %% A missing reverse fence must not be seeded if another scope is revoked.
    ?assertEqual({ok, #{actor => 1, device => 1, session => 1}},
                 imboy_journal_lease:current_versions(session, SessionIdentity, S1)).

partition_cutover_mapping_is_replicated_with_owner_test() ->
    S0 = initial(),
    Command = {activate_partition_cutover, ?P, ?T, 99, 1, 44, 43},
    {S1, {ok, Mapping}} = run_v6(40, 1000, Command, S0),
    ?assertEqual(#{partition_key => ?P, tenant => ?T, cutover_epoch => 99,
                   journal_start_seq => 1, conv_start_seq => 44,
                   legacy_high_water_seq => 43}, Mapping),
    {S1, {ok, Mapping}} = run_v6(41, 1001, Command, S1),
    {S1, {ok, Mapping}} =
        run_v6(42, 1002, {partition_cutover, ?P}, S1),
    {S1, {ok, {active, 99}}} =
        run_v6(43, 1003, {partition_owner, ?P}, S1),
    {S1, {error, cutover_mapping_conflict}} =
        run_v6(44, 1004,
               {activate_partition_cutover, ?P, ?T, 99, 1, 45, 44}, S1),
    {S1, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(
            #{machine_version=>5,index=>45,system_time=>1005}, Command, S1),
    {S1, {error, invalid_cutover_sequence_origin}} =
        run_v6(46, 1006,
               {activate_partition_cutover, <<"c2c:101:303">>, ?T, 100, 1, 45, 43}, S1),
    {S1, {error, invalid_cutover_mapping}} =
        run_v6(47, 1007,
               {activate_partition_cutover, ?P, ?T, 100, 0, 44, 43}, S1).

partition_owner_read_requires_negotiated_version_four_test() ->
    S0 = initial(),
    S1 = new_state(),
    {S2, {ok, {retired, 99}}} =
        run({transition_partition_owner, ?P, {active, 99}, {retired, 99}}, S1),
    Command = {partition_owner, ?P},
    lists:foreach(fun(Version) ->
        Meta = #{index => 30, machine_version => Version},
        {S1, {error, unsupported_command}} = imboy_journal_wal_machine:apply(Meta, Command, S1)
    end, [0, 1, 2, 3]),
    ?assert(imboy_journal_wal_machine:version() >= 4),
    lists:foreach(fun(Version) ->
        Meta = #{index => 31, machine_version => Version, system_time => 1999},
        {S1, {error, unsupported_command}} =
            imboy_journal_wal_machine:apply(Meta, {append_if_owner_and_lease, 99, proof(), ?E}, S1)
    end, [0, 1, 2, 3, 4]),
    V4 = #{index => 31, machine_version => 4},
    {S1, ok} = imboy_journal_wal_machine:apply(V4, {machine_version, 3, 4}, S1),
    {S0, {ok, unowned}} = imboy_journal_wal_machine:apply(V4, Command, S0),
    {S1, {ok, {active, 99}}} = imboy_journal_wal_machine:apply(V4, Command, S1),
    {S2, {ok, {retired, 99}}} = imboy_journal_wal_machine:apply(V4, Command, S2),
    lists:foreach(fun(Invalid) ->
        {S1, {error, invalid_partition_key}} =
            imboy_journal_wal_machine:apply(V4, {partition_owner, Invalid}, S1)
    end, [<<>>, binary:copy(<<"x">>, 257), 42]),
    Limit = binary:copy(<<"x">>, 256),
    {S0, {ok, unowned}} = imboy_journal_wal_machine:apply(V4, {partition_owner, Limit}, S0),
    {S2, {ok, {retired, 99}}, [{release_cursor, 1000, S2}]} =
        imboy_journal_wal_machine:apply(V4#{index => 1000}, Command, S2).

rtc_signal_checks_lease_with_sequence_and_replays_test() ->
    State = new_state(),
    Proof = proof(),
    Part = imboy_journal:rtc_partition(?T, 101, 202),
    ?assertEqual(Part, imboy_journal:rtc_partition(?T, 202, 101)),
    Base = ?E,
    E = Base#{partition_key := Part, event_type := <<"rtc.signal.accepted">>},
    Meta = #{machine_version => 10, index => 20, system_time => 1000},
    Apply = fun(Cmd, S) -> imboy_journal_wal_machine:apply(Meta, Cmd, S) end,
    {State, {error, authorization_required}} = Apply({append, E}, State),
    {State, {error, authorization_required}} = Apply({append_if_sequence, 0, E}, State),
    {State, {error, lease_event_identity_mismatch}} =
        Apply({append_rtc_signal, 0, Proof, E#{producer_id := <<"999">>}}, State),
    Cmd = {append_rtc_signal, 0, Proof, E},
    {Protected, ok} = Apply({protect_partition, Part, ?T}, State),
    {Protected, {error, authorization_required}} = Apply(Cmd, Protected),
    {Live, {ok, committed, <<"e1">>, Part, 1}} = Apply(Cmd, State),
    {Live, {error, partition_sequence_mismatch}} = Apply(Cmd, Live),
    {Revoked, ok} = Apply({set_lease_fence, {relation, ?T, 202, 101}, 7, revoked}, Live),
    {Revoked, {error, lease_fence_mismatch}} = Apply({append_rtc_signal, 1, Proof, E}, Revoked),
    Ref = make_ref(),
    {Live, {ok, read_accepted}, [{log, [20], ReadFun}]} =
        Apply({read_partition_page, Part, 1, 1, self(), Ref}, Live),
    ?assertEqual(
        [{send_msg, self(), {imboy_journal_wal_reply, Ref, {ok, [E#{partition_seq => 1}]}}}],
        ReadFun([Cmd])
    ).

rtc_capacity_leaves_ordinary_wal_available_test() ->
    State = (new_state())#{max_events := 10},
    Part = imboy_journal:rtc_partition(?T, 101, 202),
    Base = ?E,
    Event = Base#{partition_key := Part, event_type := <<"rtc.signal.accepted">>},
    Proof = proof(),
    Meta = #{machine_version => 12, index => 20, system_time => 1000},
    {State, {error, rtc_capacity_exceeded}} = imboy_journal_wal_machine:apply(
        Meta, {append_rtc_signal, 0, Proof, Event#{payload := binary:copy(<<"x">>, 1025)}}, State
    ),
    {State, {error, invalid_rtc_event}} = imboy_journal_wal_machine:apply(
        Meta, {append_rtc_signal, 0, Proof, Event#{extra => <<"unexpected">>}}, State
    ),
    {First, {ok, committed, <<"e1">>, Part, 1}} =
        imboy_journal_wal_machine:apply(Meta, {append_rtc_signal, 0, Proof, Event}, State),
    {First, {error, rtc_call_index_unavailable}} = imboy_journal_wal_machine:apply(
        Meta#{machine_version := 13, index := 21},
        {read_rtc_call, ?T, 101, 202, binary:copy(<<"A">>, 64)}, First
    ),
    {First, {ok, duplicate, <<"e1">>, Part, 1}} =
        imboy_journal_wal_machine:apply(Meta#{index := 21}, {append_rtc_signal, 1, Proof, Event}, First),
    Next = Event#{event_id := <<"rtc-second">>, idempotency_key := <<"rtc-second">>},
    {First, {error, rtc_capacity_exceeded}} =
        imboy_journal_wal_machine:apply(Meta#{index := 22}, {append_rtc_signal, 1, Proof, Next}, First),
    Ordinary = Base#{event_id := <<"ordinary">>, idempotency_key := <<"ordinary">>,
        partition_key := <<"ordinary-partition">>},
    {_, {ok, committed, <<"ordinary">>, <<"ordinary-partition">>, 1}} =
        imboy_journal_wal_machine:apply(Meta#{index := 23}, {append, Ordinary}, First).

rtc_reclaim_retains_live_call_and_releases_admission_budget_test() ->
    State = (new_state())#{max_events := 20},
    Part = imboy_journal:rtc_partition(?T, 101, 202),
    OldKey = binary:copy(<<"A">>, 64),
    LiveKey = binary:copy(<<"B">>, 64),
    Old = rtc_retained_event(<<"old">>, Part, OldKey, 1000, 2000),
    Live = rtc_retained_event(<<"live">>, Part, LiveKey, 1000, 50000),
    Long = (proof())#{expires_at_ms := 50000},
    Apply = fun(Index, Time, Cmd, S) ->
        imboy_journal_wal_machine:apply(#{machine_version => 14, index => Index, system_time => Time}, Cmd, S)
    end,
    {First, {ok, committed, <<"old">>, Part, 1}} = Apply(20, 1000, {append_rtc_signal, 0, proof(), Old}, State),
    {Both, {ok, committed, <<"live">>, Part, 2}} = Apply(21, 1000, {append_rtc_signal, 1, Long, Live}, First),
    {Both, {error, rtc_retention_managed}} = Apply(22, 1000, {checkpoint, <<"pg">>, Part, 2}, Both),
    [] = imboy_journal_wal_machine:tick(37000, Both),
    [{append, {reclaim_expired_rtc, Part}, noreply}] = imboy_journal_wal_machine:tick(37001, Both),
    {Both, {ok, 0}} = Apply(23, 37000, {reclaim_expired_rtc, Part}, Both),
    {Clean, {ok, 1}, [{release_cursor, 24, Clean}]} = Apply(24, 37001, {reclaim_expired_rtc, Part}, Both),
    [] = imboy_journal_wal_machine:tick(37001, Clean),
    {Clean, {ok, 0}} = Apply(25, 37001, {reclaim_expired_rtc, Part}, Clean),
    {Clean, {ok, 2, []}} = Apply(26, 37001, {read_rtc_call, ?T, 101, 202, OldKey}, Clean),
    {Clean, {ok, 2, [#{event_id := <<"live">>}]}} =
        Apply(27, 37001, {read_rtc_call, ?T, 202, 101, LiveKey}, Clean),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(<<"old">>, Clean)),
    Fresh = rtc_retained_event(<<"fresh">>, Part, binary:copy(<<"C">>, 64), 37001, 50000),
    {_, {ok, committed, <<"fresh">>, Part, 3}} =
        Apply(28, 37001, {append_rtc_signal, 2, Long, Fresh}, Clean).

rtc_retained_event(Id, Part, Key, At, Expiry) ->
    Base = ?E,
    Base#{event_id := Id, idempotency_key := Id, event_type := <<"rtc.signal.accepted">>,
        partition_key := Part, payload := iolist_to_binary(json:encode(#{
            <<"call_key">> => Key, <<"actor">> => 101, <<"peer">> => 202,
            <<"action">> => <<"offer">>, <<"digest">> => binary:copy(<<"D">>, 64),
            <<"transition_at">> => At, <<"call_expires_at">> => Expiry
        }))}.

enterprise_c2c_authority_and_append_are_atomic_test() ->
    Meta = #{machine_version => 50, index => 15, system_time => 1000},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    {S1, ok} = Apply({enterprise_nonce_cutover, ?T, {begin_import, 1, 0}}, new_state()),
    {S2, ok} = Apply({enterprise_nonce_cutover, ?T, {ready, 1}}, S1),
    Key = <<"grant">>,
    Grant = <<"encrypted">>,
    Fence = <<"enterprise-source-authority:application:1">>,
    {S3, ok} = Apply({expiring_grant, ?T, {put, Key, missing, 1900, Grant}}, S2),
    {S4, ok} = Apply({revision_fence, ?T, {prepare, Fence, 1, <<>>}}, S3),
    {S5, ok} = Apply({revision_fence, ?T, {resolve, Fence, 1, <<1>>}}, S4),
    Credential = <<"enterprise-credential-authority:application:2">>,
    {S6, ok} = Apply({revision_fence, ?T, {prepare, Credential, 1, <<>>}}, S5),
    {S7, ok} = Apply({revision_fence, ?T, {resolve, Credential, 1, <<1>>}}, S6),
    Org = <<"organization-lifecycle:3">>,
    {S8, ok} = Apply({revision_fence, ?T, {prepare, Org, 1, <<>>}}, S7),
    {S9, ok} = Apply({revision_fence, ?T, {resolve, Org, 1, <<"active">>}}, S8),
    Directory = <<"enterprise-application-directory:1">>,
    {S10, ok} = Apply({revision_fence, ?T, {prepare, Directory, 1, <<>>}}, S9),
    {NoReceiptEpoch, ok} = Apply({revision_fence, ?T, {resolve, Directory, 1, <<"mapping-v1">>}}, S10),
    Response = #{resource_id => null, response_code => 200, response_body => <<"original-response">>},
    Receipt = #{key => <<"enterprise-message-idempotency:v1:", 3:256>>, digest => <<4:256>>,
        ttl_ms => 86400000, response => Response},
    Authority = #{credential_domain => application, organization_id => 3, organization_selection => explicit, receipt => Receipt, receipt_epoch => 7, nonce_epoch => 1, grant_key => Key, grant_digest => crypto:hash(sha256, Grant),
        nonce_key => <<"enterprise-nonce:v1:", 1:256>>, signed_at_ms => 1000,
        authority_revisions => [{Fence, 1, <<1>>}, {Credential, 1, <<1>>}, {Org, 1, <<"active">>}, {Directory, 1, <<"mapping-v1">>}]},
    Command = {append_enterprise_c2c, 99, proof(), Authority, ?E},
    {NoReceiptEpoch, {error, enterprise_receipt_not_ready}} = Apply(Command, NoReceiptEpoch),
    {Importing, ok} = Apply({enterprise_receipt_cutover, ?T, {begin_import, 7, 0, <<0:256>>}}, NoReceiptEpoch),
    {Importing, {error, enterprise_receipt_not_ready}} = Apply(Command, Importing),
    {Ready, ok} = Apply({enterprise_receipt_cutover, ?T, {ready, 7}}, Importing),
    {Ready, {error, enterprise_receipt_not_ready}} =
        Apply({append_enterprise_c2c, 99, proof(), Authority#{receipt_epoch := 8}, ?E}, Ready),
    {Ready, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 49}, Command, Ready),
    {Ready, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 51}, Command, Ready),
    {Ready, {error, unsupported_command}} =
        Apply({append_enterprise_c2c_bound, 99, proof(), Authority, ?E}, Ready),
    Partial = Authority#{authority_revisions := [{Fence, 1, <<1>>}]},
    {Ready, {error, invalid_enterprise_authority}} =
        Apply({append_enterprise_c2c, 99, proof(), Partial, ?E}, Ready),
    TooEarly = Authority#{signed_at_ms := 301001},
    {_, {error, invalid_credential}} =
        Apply({append_enterprise_c2c, 99, proof(), TooEarly, ?E}, Ready),
    {Rejected, {error, partition_owner_mismatch}} =
        Apply({append_enterprise_c2c, 98, proof(), Authority, ?E}, Ready),
    {Rejected, {error, nonce_replayed}} = Apply(Command, Rejected),
    RetryRejected = Authority#{nonce_key := <<"enterprise-nonce:v1:", 9:256>>},
    {_, {ok, committed, Response, {<<"e1">>, ?P, 1}}} =
        Apply({append_enterprise_c2c, 99, proof(), RetryRejected, ?E}, Rejected),
    Implicit = Authority#{organization_selection := implicit},
    {Ready, {error, invalid_enterprise_authority}} =
        Apply({append_enterprise_c2c, 99, proof(), Implicit, ?E}, Ready),
    GlobalKey = <<"enterprise-directory-organization-availability">>,
    {GlobalPending, ok} = Apply({revision_fence, ?T, {prepare, GlobalKey, 1, <<>>}}, Ready),
    {GlobalReady, ok} = Apply({revision_fence, ?T, {resolve, GlobalKey, 1, <<"organization-availability-v1">>}}, GlobalPending),
    ImplicitWitness = Implicit#{authority_revisions := maps:get(authority_revisions, Authority) ++
        [{GlobalKey, 1, <<"organization-availability-v1">>}]},
    {ImplicitCommitted, {ok, committed, Response, {<<"e1">>, ?P, 1}}} =
        Apply({append_enterprise_c2c, 99, proof(), ImplicitWitness, ?E}, GlobalReady),
    {AvailabilityChanging, ok} = Apply({revision_fence, ?T, {prepare, GlobalKey, 2, <<>>}}, ImplicitCommitted),
    {AvailabilityChanging, {error, enterprise_authority_stale}} = Apply(
        {append_enterprise_c2c, 99, proof(), ImplicitWitness#{nonce_key := <<"enterprise-nonce:v1:", 11:256>>}, ?E},
        AvailabilityChanging),
    {Committed, {ok, committed, Response, {<<"e1">>, ?P, 1}}} = Apply(Command, Ready),
    Original = ?E,
    Other = Original#{event_id := <<"e2">>, idempotency_key := <<"m2">>},
    {Committed, {error, nonce_replayed}} =
        Apply({append_enterprise_c2c, 99, proof(), Authority, Other}, Committed),
    NewNonce = Authority#{nonce_key := <<"enterprise-nonce:v1:", 2:256>>},
    {Retried, {ok, duplicate, Response}} =
        Apply({append_enterprise_c2c, 99, proof(), NewNonce, ?E}, Committed),
    {Revoking, ok} = Apply({revision_fence, ?T, {prepare, Fence, 2, <<>>}}, Ready),
    {Revoking, {error, enterprise_authority_stale}} = Apply(Command, Revoking),
    Conflicting = NewNonce#{nonce_key := <<"enterprise-nonce:v1:", 3:256>>,
        receipt := Receipt#{digest := <<5:256>>}},
    {AfterConflict, {error, idempotency_conflict}} =
        Apply({append_enterprise_c2c, 99, proof(), Conflicting, Other}, Retried),
    WrongOwner = NewNonce#{nonce_key := <<"enterprise-nonce:v1:", 4:256>>},
    {AfterWrongOwner, {error, partition_owner_mismatch}} =
        Apply({append_enterprise_c2c, 98, proof(), WrongOwner, ?E}, AfterConflict),
    ExpiredLease = (proof())#{expires_at_ms := 1000},
    FreshNonce = NewNonce#{nonce_key := <<"enterprise-nonce:v1:", 5:256>>},
    {AfterExpiredLease, {error, lease_expired}} =
        Apply({append_enterprise_c2c, 99, ExpiredLease, FreshNonce, ?E}, AfterWrongOwner),
    {CommittedRevoking, ok} = Apply({revision_fence, ?T, {prepare, Fence, 2, <<>>}}, AfterExpiredLease),
    {CommittedRevoking, {error, enterprise_authority_stale}} = Apply(Command, CommittedRevoking),
    {OrgPending, ok} = Apply({revision_fence, ?T, {prepare, Org, 2, <<>>}}, Committed),
    {OrgInactive, ok} = Apply({revision_fence, ?T, {resolve, Org, 2, <<"inactive">>}}, OrgPending),
    {NewDirectory, ok} = Apply({revision_fence, ?T, {prepare, Directory, 2, <<>>}}, Committed),
    {NewDirectory, {error, enterprise_authority_stale}} =
        Apply({append_enterprise_c2c, 99, proof(), NewNonce, ?E}, NewDirectory),
    {OrgInactive, {error, enterprise_authority_stale}} =
        Apply({append_enterprise_c2c, 99, proof(), NewNonce, ?E}, OrgInactive),
    Short = Authority#{receipt := Receipt#{ttl_ms := 1}},
    {ShortCommitted, {ok, committed, Response, {<<"e1">>, ?P, 1}}} =
        Apply({append_enterprise_c2c, 99, proof(), Short, ?E}, Ready),
    Later = Meta#{system_time := 1002, index := 16},
    LaterAuthority = NewNonce#{receipt := Receipt#{digest := <<6:256>>}},
    {_, {ok, committed, Response, {<<"e2">>, ?P, 2}}} =
        imboy_journal_wal_machine:apply(Later,
            {append_enterprise_c2c, 99, proof(), LaterAuthority, Other}, ShortCommitted).

enterprise_long_lease_is_versioned_and_keeps_revocation_test() ->
    Identity = (identity())#{device := <<"enterprise-http:v1">>},
    {State, {ok, Versions}} = imboy_journal_lease:ensure_versions(c2c_send, Identity, initial()),
    Issued = 1000,
    Lease = Identity#{aud => c2c_send, versions => Versions, issued_at_ms => Issued,
        expires_at_ms => Issued + 3600000},
    Meta = #{machine_version => 51, enterprise_bound_lease => true, system_time => Issued + 3000000},
    ?assertEqual(ok, imboy_journal_lease:check(c2c_send, Lease, Meta, State)),
    ?assertEqual({error, invalid_lease_proof}, imboy_journal_lease:check(
        c2c_send, Lease, Meta#{machine_version := 50}, State)),
    ?assertEqual({error, invalid_lease_proof}, imboy_journal_lease:check(
        c2c_send, Lease, maps:remove(enterprise_bound_lease, Meta), State)),
    ?assertEqual({error, lease_expired}, imboy_journal_lease:check(
        c2c_send, Lease, Meta#{system_time := Issued + 3600000}, State)),
    {Revoked, ok} = imboy_journal_lease:publish({user, ?T, 101}, maps:get(actor, Versions) + 1, revoked, State),
    ?assertEqual({error, lease_fence_mismatch}, imboy_journal_lease:check(c2c_send, Lease, Meta, Revoked)).

ordinary_long_lease_is_versioned_and_keeps_revocation_test() ->
    {State, {ok, Versions}} = imboy_journal_lease:ensure_versions(c2c_send, identity(), initial()),
    Issued = 1000,
    Long = 2040000,
    Lease = (identity())#{aud => c2c_send, versions => Versions, issued_at_ms => Issued,
        expires_at_ms => Issued + Long},
    Meta = #{machine_version => 59, system_time => Issued + 1999999},
    %% 2040 s is accepted only by the new effective machine version...
    ?assertEqual(ok, imboy_journal_lease:check(c2c_send, Lease, Meta, State)),
    %% ...while v58 keeps its 1800 s ceiling for replay determinism.
    ?assertEqual({error, invalid_lease_proof}, imboy_journal_lease:check(
        c2c_send, Lease, Meta#{machine_version := 58}, State)),
    %% One millisecond over the new ceiling is still rejected.
    ?assertEqual({error, invalid_lease_proof}, imboy_journal_lease:check(
        c2c_send, Lease#{expires_at_ms := Issued + Long + 1}, Meta, State)),
    %% Expiry follows the replicated Ra admission time.
    ?assertEqual({error, lease_expired}, imboy_journal_lease:check(
        c2c_send, Lease, Meta#{system_time := Issued + Long}, State)),
    %% Revocation still invalidates the longer lease immediately.
    {Revoked, ok} = imboy_journal_lease:publish({user, ?T, 101}, maps:get(actor, Versions) + 1, revoked, State),
    ?assertEqual({error, lease_fence_mismatch}, imboy_journal_lease:check(c2c_send, Lease, Meta, Revoked)).

lease_ceiling_is_versioned_in_wal_machine_test() ->
    S0 = new_state(),
    Proof = (proof())#{issued_at_ms => 1000, expires_at_ms => 1000 + 2040000},
    Meta59 = #{machine_version => 59, index => 30, system_time => 1000 + 1999999},
    ?assertEqual({S0, ok}, imboy_journal_wal_machine:apply(Meta59, {check_lease, c2c_send, Proof}, S0)),
    ?assertEqual(
        {S0, {error, invalid_lease_proof}},
        imboy_journal_wal_machine:apply(Meta59#{machine_version := 58}, {check_lease, c2c_send, Proof}, S0)
    ),
    ?assertEqual(
        {S0, {error, invalid_lease_proof}},
        imboy_journal_wal_machine:apply(
            Meta59#{index := 31},
            {check_lease, c2c_send, Proof#{expires_at_ms := 1000 + 2040001}},
            S0
        )
    ),
    ?assertEqual(
        {S0, {error, lease_expired}},
        imboy_journal_wal_machine:apply(
            Meta59#{index := 32, system_time := 1000 + 2040000},
            {check_lease, c2c_send, Proof},
            S0
        )
    ),
    {Revoked, ok} = run({set_lease_fence, {relation, ?T, 101, 202}, 6, revoked}, S0),
    ?assertEqual(
        {Revoked, {error, lease_fence_mismatch}},
        imboy_journal_wal_machine:apply(Meta59#{index := 33}, {check_lease, c2c_send, Proof}, Revoked)
    ).


session_leased_append_atomic_fence_and_binding_test() ->
    S0 = new_state(),
    SID = maps:remove(subject, identity()),
    SV = maps:with([actor, session, device], versions()),
    PS = SID#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => SV},
    Meta = #{machine_version => 62, index => 20, system_time => 1000},
    DE = #{
        partition_key => <<"devack:101:D1">>,
        schema_version => 1,
        event_type => <<"sync.device_ack.v1">>,
        event_id => <<"devack:101:2:D1:c2c:101:202:5">>,
        idempotency_key => <<"devack:101:2:D1:c2c:101:202:5">>,
        producer_id => <<"device_ack_service">>,
        payload => <<"{\"applied_seq\":5}">>
    },
    %% 1. Bound devack event commits atomically.
    {S1, {ok, committed, _, <<"devack:101:D1">>, 1}} =
        imboy_journal_wal_machine:apply(Meta, {append_if_session_lease, PS, DE}, S0),
    %% 2. Cross-user partition / wrong event_type / bad producer refused with zero state change.
    BadP1 = DE#{idempotency_key => <<"other-p">>, partition_key => <<"devack:102:D1">>},
    BadP2 = DE#{idempotency_key => <<"bad-type">>, event_type => <<"message.c2c.accepted">>},
    BadP3 = DE#{idempotency_key => <<"bad-prod">>, producer_id => <<"attacker">>},
    lists:foreach(
        fun(Bad) ->
            ?assertEqual({S1, {error, invalid_session_lease_event}},
                imboy_journal_wal_machine:apply(Meta#{index => 21}, {append_if_session_lease, PS, Bad}, S1))
        end,
        [BadP1, BadP2, BadP3]
    ),
    %% 3. Unbound act: prefix for another uid refused; own act: accepted.
    ActE = #{
        partition_key => <<"act:101:202">>,
        schema_version => 1,
        event_type => <<"message.c2c.action.v1">>,
        event_id => <<"act:101:202:read:t1">>,
        idempotency_key => <<"act:101:202:read:t1">>,
        producer_id => <<"c2c_action_service">>,
        payload => <<"{}">>
    },
    {S2, {ok, committed, _, <<"act:101:202">>, 1}} =
        imboy_journal_wal_machine:apply(Meta#{index => 22}, {append_if_session_lease, PS, ActE}, S1),
    BadAct = ActE#{partition_key => <<"act:202:101">>, idempotency_key => <<"cross-act">>},
    ?assertEqual({S2, {error, invalid_session_lease_event}},
        imboy_journal_wal_machine:apply(Meta#{index => 23}, {append_if_session_lease, PS, BadAct}, S2)),
    %% 4. Expired proof cannot create new write.
    ExpMeta = Meta#{index => 24, system_time => 2000},
    ?assertEqual({S2, {error, lease_expired}},
        imboy_journal_wal_machine:apply(ExpMeta, {append_if_session_lease, PS, DE#{idempotency_key => <<"exp-1">>}}, S2)),
    %% 5. Revoked device fence blocks new write but allows idempotent replay of committed event.
    {SRev, ok} = imboy_journal_wal_machine:apply(
        Meta, {set_lease_fence, {device, ?T, 101, <<"D1">>}, 4, revoked}, S2),
    NewE = DE#{event_id => <<"devack:new">>, idempotency_key => <<"devack:new">>},
    ?assertEqual({SRev, {error, lease_fence_mismatch}},
        imboy_journal_wal_machine:apply(Meta#{index => 25}, {append_if_session_lease, PS, NewE}, SRev)),
    ?assertMatch({_, {ok, duplicate, _, _, _}},
        imboy_journal_wal_machine:apply(Meta#{index => 26}, {append_if_session_lease, PS, DE}, SRev)),
    %% 6. Machine version gate: v61 refuses command shape.
    ?assertEqual({S2, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(Meta#{machine_version => 61}, {append_if_session_lease, PS, NewE}, S2)),
    ok.
