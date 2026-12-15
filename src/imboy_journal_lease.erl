%% Replicated control versions for a single WAL Ra group. Authentication,
%% signatures and permission evaluation are owned by the trusted caller.
-module(imboy_journal_lease).
-export([valid_control/3, valid_binding/2, valid_proof/2, valid_enterprise_proof/1, valid_enterprise_group_proof/1, valid_for_command/3, valid_identity/2, current_versions/3, ensure_versions/3, advance_fence/3,
         protect/3, publish/4, check/4, protected/2, rtc_partition/3, rtc_partitions/0]).

-define(MAX_INT, 16#7fffffffffffffff).
-define(MAX_EPOCH, ?MAX_INT).
-define(MAX_LEASE_MS, 1800000).
%% Effective machine version 59: 30 min PostgreSQL outage + 4 x 60 s client
%% heartbeat interval (up to one interval of age before the outage, the next
%% heartbeat after recovery, one tolerated miss, one interval of slack).
%% Commands at older machine versions keep MAX_LEASE_MS for replay determinism.
-define(MAX_LEASE_MS_V2, 2040000).
-define(MAX_LEASE_MS_V2_VERSION, 59).
-define(MAX_ENTERPRISE_LEASE_MS, 36000000).
%% Fixed in machine version 2; divergent per-node limits would break replay.
-define(MAX_SCOPES, 1000000).
-define(MAX_PARTITIONS, 100000).

-spec valid_control(term(), term(), term()) -> boolean().
valid_control(Key, Version, Status) ->
    valid_key(Key) andalso positive(Version) andalso (Status =:= active orelse Status =:= revoked).

valid_key({user, Tenant, User}) ->
    identifier(Tenant, 128) andalso positive(User);
valid_key({Kind, Tenant, User, ID}) when Kind =:= session; Kind =:= device ->
    identifier(Tenant, 128) andalso positive(User) andalso identifier(ID, 256);
valid_key({relation, Tenant, User, Peer}) ->
    identifier(Tenant, 128) andalso positive(User) andalso positive(Peer) andalso User =/= Peer;
valid_key(_) -> false.

-spec valid_binding(term(), term()) -> boolean().
valid_binding(Partition, Tenant) -> identifier(Partition, 256) andalso identifier(Tenant, 128).

-spec valid_proof(session | c2c_send, term()) -> boolean().
valid_proof(Aud, Proof) ->
    %% Shape bound for callers that do not carry a machine version (command
    %% intake prechecks). The replicated command still enforces the versioned
    %% ceiling in valid_for_command/3.
    valid_proof(Aud, Proof, ?MAX_LEASE_MS_V2).

valid_enterprise_proof(#{device := <<"enterprise-http:v1">>} = Proof) ->
    valid_proof(c2c_send, Proof, ?MAX_ENTERPRISE_LEASE_MS);
valid_enterprise_proof(Proof) ->
    valid_proof(c2c_send, Proof, ?MAX_LEASE_MS).

valid_enterprise_group_proof(#{device := <<"enterprise-http:v1">>} = Proof) ->
    valid_proof(session, Proof, ?MAX_ENTERPRISE_LEASE_MS);
valid_enterprise_group_proof(Proof) ->
    valid_proof(session, Proof, ?MAX_LEASE_MS).

valid_for_command(session, Proof, #{machine_version := V, enterprise_bound_group_lease := true}) when V >= 51 ->
    valid_enterprise_group_proof(Proof);
valid_for_command(c2c_send, Proof, #{machine_version := V, enterprise_bound_lease := true}) when V >= 51 ->
    valid_enterprise_proof(Proof);
valid_for_command(Aud, Proof, #{machine_version := V}) when V >= ?MAX_LEASE_MS_V2_VERSION ->
    valid_proof(Aud, Proof, ?MAX_LEASE_MS_V2);
valid_for_command(Aud, Proof, _) ->
    valid_proof(Aud, Proof, ?MAX_LEASE_MS).

valid_proof(Aud, #{aud := Aud, tenant := T, actor := U, device := D, session := S,
                   issued_at_ms := Issued, expires_at_ms := Expires, versions := Versions} = Proof, Limit)
    when is_map(Versions) ->
    identifier(T, 128) andalso positive(U) andalso identifier(D, 256) andalso identifier(S, 256)
        andalso positive(Issued) andalso positive(Expires) andalso Expires > Issued
        andalso Expires - Issued =< Limit andalso valid_shape(Aud, Proof, Versions);
valid_proof(_, _, _) -> false.

valid_shape(session, Proof, #{actor := A, device := D, session := S} = V) ->
    map_size(Proof) =:= 8 andalso map_size(V) =:= 3 andalso lists:all(fun positive/1, [A,D,S]);
valid_shape(c2c_send, #{actor := U, subject := Peer} = Proof,
            #{actor := A, device := D, session := S, subject := P, forward := F, reverse := R} = V) ->
    map_size(Proof) =:= 9 andalso map_size(V) =:= 6 andalso positive(Peer) andalso Peer =/= U
        andalso lists:all(fun positive/1, [A,D,S,P,F,R]);
valid_shape(_, _, _) -> false.

positive(N) -> is_integer(N) andalso N > 0 andalso N =< ?MAX_INT.
identifier(B, Max) -> is_binary(B) andalso byte_size(B) > 0 andalso byte_size(B) =< Max.

%% Fixed shard count is part of machine version 10's deterministic contract.
-spec rtc_partition(binary(), pos_integer(), pos_integer()) -> binary().
rtc_partition(Tenant, Actor, Peer) ->
    Bucket = erlang:phash2({Tenant, min(Actor, Peer), max(Actor, Peer)}, 64),
    rtc_bucket(Bucket).

-spec rtc_partitions() -> [binary()].
rtc_partitions() ->
    [rtc_bucket(Bucket) || Bucket <- lists:seq(0, 63)].

rtc_bucket(Bucket) ->
    <<"rtc:", (integer_to_binary(Bucket))/binary>>.

-spec protected(binary(), map()) -> boolean().
protected(Partition, State) -> maps:is_key(Partition, maps:get(lease_partitions, State, #{})).

-spec protect(term(), term(), map()) -> {map(), ok | {error, atom()}}.
protect(Partition, Tenant, State) ->
    case valid_binding(Partition, Tenant) of
        false -> {State, {error, invalid_lease_binding}};
        true ->
            Bindings = maps:get(lease_partitions, State, #{}),
            case maps:find(Partition, Bindings) of
                {ok, Tenant} -> {State, ok};
                {ok, _} -> {State, {error, lease_tenant_mismatch}};
                error when map_size(Bindings) >= ?MAX_PARTITIONS -> {State, {error, lease_capacity_exceeded}};
                error -> {State#{lease_partitions => Bindings#{Partition => Tenant}}, ok}
            end
    end.

-spec publish(term(), term(), term(), map()) -> {map(), ok | {error, atom()}}.
publish(Key, Version, Status, State) ->
    case valid_control(Key, Version, Status) of
        false -> {State, {error, invalid_lease_fence}};
        true ->
            Fences = maps:get(lease_fences, State, #{}),
            case maps:find(Key, Fences) of
                {ok, {Version, Status}} -> {State, ok};
                {ok, {Seen, _}} when Version =< Seen -> {State, {error, stale_lease_fence}};
                error when map_size(Fences) >= ?MAX_SCOPES -> {State, {error, lease_capacity_exceeded}};
                _ -> {State#{lease_fences => Fences#{Key => {Version,Status}}}, ok}
            end
    end.

%% system_time comes from the replicated Ra command, not from a local clock.
-spec check(session | c2c_send, term(), map(), map()) -> ok | {error, atom()}.
check(Aud, Proof, Meta, State) ->
    case valid_for_command(Aud, Proof, Meta) of
        false -> {error, invalid_lease_proof};
        true ->
            case maps:get(system_time, Meta, undefined) of
                Time when not is_integer(Time) -> {error, lease_time_unavailable};
                Time when Time < map_get(issued_at_ms, Proof) -> {error, lease_not_yet_valid};
                Time when Time >= map_get(expires_at_ms, Proof) -> {error, lease_expired};
                _ ->
                    Fences = maps:get(lease_fences, State, #{}),
                    Versions = maps:get(versions, Proof),
                    case lists:all(fun({Name, Key}) ->
                        maps:find(Key, Fences) =:= {ok, {maps:get(Name, Versions), active}}
                    end, keys(Aud, Proof)) of
                        true -> ok;
                        false -> {error, lease_fence_mismatch}
                    end
            end
    end.

-spec valid_identity(session | c2c_send, term()) -> boolean().
valid_identity(Aud, #{tenant := T, actor := U, device := D, session := S} = Identity) ->
    identifier(T, 128) andalso positive(U) andalso identifier(D, 256) andalso identifier(S, 256)
        andalso case {Aud, Identity} of
            {session, M} -> map_size(M) =:= 4;
            {c2c_send, #{subject := P}} -> map_size(Identity) =:= 5 andalso positive(P) andalso U =/= P;
            _ -> false
        end;
valid_identity(_, _) -> false.

-spec advance_fence(tuple(), active | revoked, map()) ->
    {map(), {ok, pos_integer()} | {error, atom()}}.
advance_fence(Key, Status, State) ->
    case valid_control(Key, 1, Status) of
        false ->
            {State, {error, invalid_lease_fence}};
        true ->
            Fences = maps:get(lease_fences, State, #{}),
            case maps:get(Key, Fences, {0, active}) of
                {Version, _Previous} when Version < ?MAX_EPOCH ->
                    Next = Version + 1,
                    {State#{lease_fences => Fences#{Key => {Next, Status}}}, {ok, Next}};
                _ ->
                    {State, {error, lease_fence_version_exhausted}}
            end
    end.

-spec ensure_versions(session | c2c_send, term(), map()) ->
    {map(), {ok, map()} | {error, atom()}}.
ensure_versions(Aud, Identity, State) ->
    case valid_identity(Aud, Identity) of
        false -> {State, {error, invalid_lease_identity}};
        true ->
            Keys = keys(Aud, Identity),
            case ensure_keys(Keys, maps:get(lease_fences, State, #{}), #{}) of
                {ok, Fences, Versions} ->
                    {State#{lease_fences => Fences}, {ok, Versions}};
                {error, Reason} ->
                    {State, {error, Reason}}
            end
    end.

ensure_keys([], Fences, Versions) ->
    {ok, Fences, Versions};
ensure_keys([{Name, Key} | Rest], Fences, Versions) ->
    case maps:find(Key, Fences) of
        {ok, {V, active}} ->
            ensure_keys(Rest, Fences, Versions#{Name => V});
        {ok, {_V, revoked}} ->
            {error, lease_fence_mismatch};
        error when map_size(Fences) >= ?MAX_SCOPES ->
            {error, lease_capacity_exceeded};
        error ->
            ensure_keys(Rest, Fences#{Key => {1, active}}, Versions#{Name => 1})
    end.

-spec current_versions(session | c2c_send, term(), map()) -> {ok, map()} | {error, atom()}.
current_versions(Aud, Identity, State) ->
    case valid_identity(Aud, Identity) of
        false -> {error, invalid_lease_identity};
        true -> read_versions(keys(Aud, Identity), maps:get(lease_fences, State, #{}), #{})
    end.

read_versions([], _Fences, Versions) -> {ok, Versions};
read_versions([{Name, Key} | Rest], Fences, Versions) ->
    case maps:find(Key, Fences) of
        {ok, {V,active}} -> read_versions(Rest, Fences, Versions#{Name => V});
        _ -> {error, lease_fence_mismatch}
    end.

keys(session, #{tenant := T, actor := U, device := D, session := S}) ->
    [{actor,{user,T,U}}, {device,{device,T,U,D}}, {session,{session,T,U,S}}];
keys(c2c_send, #{tenant := T, actor := U, subject := P} = Proof) ->
    [{subject,{user,T,P}}, {forward,{relation,T,U,P}}, {reverse,{relation,T,P,U}}
     | keys(session, Proof)].
