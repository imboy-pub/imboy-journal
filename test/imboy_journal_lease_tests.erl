-module(imboy_journal_lease_tests).
-include_lib("eunit/include/eunit.hrl").

-define(T, <<"tenant-A">>).
-define(P, <<"c2c:101:202">>).
-define(E, #{partition_key=>?P, schema_version=>1, event_type=><<"message.c2c.accepted">>,
             event_id=><<"e1">>, idempotency_key=><<"m1">>, producer_id=><<"101">>, payload=><<"opaque">>}).

run(C,S) -> imboy_journal_wal_machine:apply(#{machine_version=>2,index=>10,system_time=>1000},C,S).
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

append_requires_owner_and_lease_in_one_ra_command_test() ->
    S0 = new_state(),
    Event = ?E,
    Proof = proof(),
    Command = {append_if_owner_and_lease, 99, Proof, Event},
    {S1, {ok, committed, <<"e1">>, ?P, 1}} = run(Command, S0),
    %% An identical retry remains idempotent while the same lease is active.
    {S1, {ok, duplicate, <<"e1">>, ?P, 1}} = run(Command, S1),
    %% Revocation is ordered in the same Ra log. Once it commits, even a
    %% byte-identical retry is rejected before idempotency can report success.
    {S2, ok} = run({set_lease_fence, {relation, ?T, 101, 202}, 6, revoked}, S1),
    {S2, {error, lease_fence_mismatch}} = run(Command, S2),
    %% Expiry is evaluated from the Ra command's replicated system_time.
    ExpiredMeta = #{machine_version => 2, index => 20, system_time => 2000},
    {S0, {error, lease_expired}} =
        imboy_journal_wal_machine:apply(ExpiredMeta, Command, S0),
    %% Wrong owner epoch and wrong partition tenant cannot append.
    {S0, {error, partition_owner_mismatch}} =
        run({append_if_owner_and_lease, 100, Proof, Event}, S0),
    {S0, {error, lease_partition_binding_mismatch}} =
        run({append_if_owner_and_lease, 99, Proof#{tenant => <<"other">>}, Event}, S0),
    {S0, {error, lease_event_identity_mismatch}} =
        run({append_if_owner_and_lease, 99, Proof, Event#{producer_id => <<"999">>}}, S0),
    {S0, {error, lease_event_identity_mismatch}} =
        run({append_if_owner_and_lease, 99, Proof#{actor => 303}, Event}, S0).


partition_owner_query_reads_committed_raft_state_test() ->
    S0 = initial(),
    ?assertEqual({ok, unowned},
        imboy_journal_wal_machine:query_partition_owner(?P, S0)),
    S1 = new_state(),
    ?assertEqual({ok, {active, 99}},
        imboy_journal_wal_machine:query_partition_owner(?P, S1)),
    {S2, ok} = run({transition_partition_owner, ?P, {active, 99}, {retired, 99}}, S1),
    ?assertEqual({ok, {retired, 99}},
        imboy_journal_wal_machine:query_partition_owner(?P, S2)),
    ?assertEqual({error, invalid_partition_key},
        imboy_journal_wal_machine:query_partition_owner(<<>>, S2)).

