-module(imboy_journal_s2c_delete).
-moduledoc "Authorization and source witnesses for terminal S2C delete intents.".
-export([event_id/6, prepare/7, remember/5, member_transition/8, recipient_status/6, verify_digest/5]).
-export([receipt_event/2, receipt_partition/2, receipt_id/2, reserved_receipt/1, verify_receipt_digest/5]).

-define(TYPE, <<"message.s2c.delete.v1">>).
-spec event_id(binary(), pos_integer(), binary(), pos_integer(), pos_integer(), binary()) -> binary().
event_id(Tenant, Epoch, Action, Actor, Scope, Target) ->
    Hash = crypto:hash(sha256, encode({Tenant,Epoch,Action,Actor,Scope,Target})),
    <<"s2cdel:", (binary:encode_hex(Hash))/binary>>.

encode(Term) -> term_to_binary(Term, [deterministic, {minor_version,2}]).

-spec receipt_event(binary(), map()) -> {ok, map()} | {error, invalid_s2c_device_ack}.
receipt_event(Target,
              #{tenant := Tenant, actor := Actor, device := Device} = Proof)
  when byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Actor), Actor > 0, Actor =< 16#7fffffffffffffff,
       byte_size(Device) > 0, byte_size(Device) =< 256,
       (is_binary(Target) andalso
        (byte_size(Target) =:= 71 andalso
         (binary_part(Target, 0, 7) =:= <<"s2cdel:">> orelse binary_part(Target, 0, 7) =:= <<"c2cmut:">>) orelse
         byte_size(Target) =:= 74 andalso binary_part(Target, 0, 10) =:= <<"s2cnotice:">>)) ->
    Payload = receipt_payload(Target, Proof),
    Id = receipt_id(Target, Proof),
    {ok, #{event_id => Id, idempotency_key => Id,
           partition_key => receipt_partition(Tenant, Actor),
           event_type => <<"sync.s2c_device_ack.v1">>, schema_version => 1,
           producer_id => integer_to_binary(Actor), payload => Payload}};
receipt_event(_, _) ->
    {error, invalid_s2c_device_ack}.

-spec receipt_partition(binary(), pos_integer()) -> binary().
receipt_partition(Tenant, Actor) ->
    Bucket = integer_to_binary(erlang:phash2({Tenant, Actor}, 64)),
    <<"s2cack:", Bucket/binary>>.

-spec receipt_id(binary(), map()) -> binary().
receipt_id(Target, Proof) ->
    Hash = crypto:hash(sha256, receipt_payload(Target, Proof)),
    <<"s2c-device-ack:", (binary:encode_hex(Hash))/binary>>.

receipt_payload(Target, #{tenant := Tenant, actor := Actor, device := Device}) ->
    encode({Tenant, Actor, Device, Target}).

-spec reserved_receipt(map()) -> boolean().
reserved_receipt(#{event_id := <<"s2c-device-ack:", _/binary>>}) -> true;
reserved_receipt(#{idempotency_key := <<"s2c-device-ack:", _/binary>>}) -> true;
reserved_receipt(#{partition_key := <<"s2cack:", _/binary>>}) -> true;
reserved_receipt(#{event_type := <<"sync.s2c_device_ack.v1">>}) -> true;
reserved_receipt(_) -> false.

%% Called only for new, guarded source appends. The witness is a fixed-size
%% tuple per canonical source ID. No original payload or recipient list is retained.
%% Do not manufacture a witness for noncanonical envelopes from older callers.
%% append_within_global_capacity already reserved one dedup entry here. Those
%% source tombstones survive checkpoint reclamation, bounding this map by the
%% same max_dedup_entries limit throughout snapshot recovery.
-spec remember(map(), pos_integer(), map(), pos_integer(), map()) -> map().
remember(#{index := Index, machine_version := V, delete_source := {Tenant,Epoch,Actor,Scope,Kind}} = Meta,
         Seq, #{event_id := EId, partition_key := P, payload := Payload}, _Version, State) when V >= 27 ->
    try json:decode(Payload) of
        #{<<"msg_id">> := T, <<"from_id">> := Actor} = Body
          when is_binary(T), byte_size(T) > 0, byte_size(T) =< 40 ->
            case canonical(Kind, EId, Actor, Scope, T, Body) of
                true ->
                    K = {Tenant,Epoch,P,T},
                    All = maps:get(delete_source_witnesses, State, #{}),
                    W = case maps:is_key(K, All) of true -> ambiguous; false -> source_witness(Meta, Kind, Actor, Seq, Index) end,
                    %% ADR-0006: with reclamation enabled the witness joins the retention index.
                    imboy_journal_retention:track_witness(V, Meta, K, W,
                                                          State#{delete_source_witnesses => All#{K => W}});
                false -> State
            end;
        _ -> State
    catch error:_ -> State end;
remember(_, _, _, _, State) -> State.

%% Preserve the v27 witness shape when replaying old entries. On v34 the
%% ordered Ra admission clock remains available after the body is reclaimed.
source_witness(#{machine_version := V, system_time := AcceptedAt}, {c2c,_}, Actor, Seq, Index)
  when V >= 34, is_integer(AcceptedAt), AcceptedAt > 0 ->
    {Actor,Seq,Index,AcceptedAt};
source_witness(_, _, Actor, Seq, Index) ->
    {Actor,Seq,Index}.

canonical({c2c, <<>>}, EId, Actor, Scope, T,
          #{<<"to_id">> := Scope, <<"sender_did">> := <<>>, <<"enterprise_attribution">> := Attribution})
    when is_map(Attribution) ->
    EId =:= iolist_to_binary([<<"c2c:">>,integer_to_binary(Actor),<<":0::">>,integer_to_binary(byte_size(T)),$:,T]);
canonical({c2c,D}, EId, Actor, Scope, T, #{<<"to_id">> := Scope, <<"sender_did">> := D})
  when is_binary(D), byte_size(D) > 0 ->
    EId =:= iolist_to_binary([<<"c2c:">>,integer_to_binary(Actor),$:,
                              integer_to_binary(byte_size(D)),$:,D,$:,integer_to_binary(byte_size(T)),$:,T]);
canonical(c2g, EId, _, Scope, T, #{<<"group_id">> := Scope}) ->
    EId =:= <<"c2g:", (binary:encode_hex(crypto:hash(sha256,T)))/binary>>;
canonical(_, _, _, _, _, _) -> false.

%% An active member in a pre-v27 baseline predates every witnessed source.
%% After an inactive->active transition only sources from the new tenure qualify.
-spec member_transition(map(), integer(), binary(), integer(), integer(), map(), map(), tuple()) -> tuple().
member_transition(#{index := Index, machine_version := V}, G, _Tenant, Epoch, Uid,
                  #{status := active}, Before, {After,ok}) when V >= 27 ->
    Prev = maps:get(Uid, maps:get({G,Epoch}, maps:get(group_members,Before,#{}), #{}), #{}),
    case maps:get(status,Prev,absent) of
        active -> {After,ok};
        _ ->
            Since = maps:get(delete_member_since,After,#{}),
            {After#{delete_member_since => Since#{{G,Epoch,Uid} => Index}},ok}
    end;
member_transition(_,_,_,_,_,_,_,Result) -> Result.

-spec recipient_status(integer(),binary(),integer(),integer(),integer(),map()) -> {ok,boolean()} | {error,term()}.
recipient_status(G,Tenant,Epoch,Index,Uid,State)
  when is_integer(Index), Index > 0, is_integer(Uid), Uid > 0 ->
    case imboy_journal_group_auth:member_status(G,Tenant,Epoch,Uid,State) of
        {ok,active,_} -> {ok, same_tenure(G,Epoch,Uid,Index,State)};
        {ok,_,_} -> {ok,false};
        {ok,absent} -> {ok,false};
        Error -> Error
    end;
recipient_status(_,_,_,_,_,_) -> {error,invalid_recipient}.

same_tenure(G,Epoch,Uid,Index,State) ->
    maps:get({G,Epoch,Uid},maps:get(delete_member_since,State,#{}),0) =< Index.

-spec prepare(binary(),integer(),binary(),integer(),map(),map(),map()) -> term().
prepare(Action, Scope, Target, Epoch, #{actor := Actor, tenant := Tenant} = Proof, Meta, State)
  when is_integer(Scope), Scope > 0, Scope =< 16#7fffffffffffffff,
       is_integer(Actor), Actor > 0, Actor =< 16#7fffffffffffffff,
       is_binary(Target), byte_size(Target) > 0, byte_size(Target) =< 40,
       is_integer(Epoch), Epoch > 0, is_binary(Tenant), byte_size(Tenant) > 0 ->
    case context(Action, Actor, Scope, Epoch, Tenant, Proof, Meta, State) of
        {ok,Source,Current} ->
            Id = event_id(Tenant,Epoch,Action,Actor,Scope,Target),
            P = <<"s2cdel:",Source/binary>>,
            case maps:find(Id,maps:get(idempotency,State)) of
                {ok,{Id,{guarded_delete_v27,_},P,Seq}} -> {ok,duplicate,Id,P,Seq};
                {ok,_} -> {error,delete_identity_conflict};
                error ->
                    case clean_partition(P,State) of
                        false -> {error,delete_legacy_partition_pending};
                        true -> prepare_new(Action,Scope,Target,Epoch,Tenant,Actor,Source,Current,Id,P,State)
                    end
            end;
        Error -> Error
    end;
prepare(_,_,_,_,_,_,_) -> {error,invalid_s2c_delete}.

%% Before v27 generic append could use this future partition name. The
%% projector correctly refuses to execute that data. Never acknowledge a new
%% intent behind such a pending head. Once v27 starts, only this guarded
%% command can extend a clean partition, so checking its live tail is enough.
clean_partition(P,State) ->
    Entries = maps:get(P,maps:get(partition_index,State),gb_trees:empty()),
    case gb_trees:is_empty(Entries) of
        true -> true;
        false ->
            {Seq,{Id,_Index}} = gb_trees:largest(Entries),
            case maps:find(Id,maps:get(idempotency,State)) of
                {ok,{Id,{guarded_delete_v27,_},P,Seq}} -> true;
                _ -> false
            end
    end.

prepare_new(Action,Scope,Target,Epoch,Tenant,Actor,Source,Current,Id,P,State) ->
    case maps:get({Tenant,Epoch,Source,Target},maps:get(delete_source_witnesses,State,#{}),missing) of
        {Owner,Seq,Index,_AcceptedAt} ->
            build(Action,Scope,Target,Epoch,Tenant,Actor,Source,Current,Owner,Seq,Index,Id,P,State);
        {Owner,Seq,Index} ->
            build(Action,Scope,Target,Epoch,Tenant,Actor,Source,Current,Owner,Seq,Index,Id,P,State);
        ambiguous -> {error,ambiguous_delete_target};
        missing -> {error,delete_source_witness_unavailable}
    end.

context(<<"C2C_DEL_EVERYONE">>, Actor, Peer, Epoch, T, #{subject := Peer} = Proof, Meta, State)
  when Peer =/= Actor ->
    P = iolist_to_binary([<<"c2c:">>,integer_to_binary(min(Actor,Peer)),$:,integer_to_binary(max(Actor,Peer))]),
    case {maps:get(P,maps:get(partition_owners,State,#{}),undefined),
          maps:get(P,maps:get(lease_partitions,State,#{}),undefined)} of
        {{_,{active,Epoch}},T} ->
            case imboy_journal_lease:check(c2c_send,Proof,Meta,State) of
                ok -> {ok,P,lists:sort([Actor,Peer])};
                Error -> Error
            end;
        _ -> {error,partition_owner_mismatch}
    end;
context(A, _, G, Epoch, T, #{actor := Actor} = Proof, Meta, State)
  when A =:= <<"C2G_DEL_FOR_ME">>; A =:= <<"C2G_DEL_EVERYONE">> ->
    P = <<"c2g:",(integer_to_binary(G))/binary>>,
    case {imboy_journal_lease:check(session,Proof,Meta,State),
          imboy_journal_group_auth:member_status(G,T,Epoch,Actor,State)} of
        {ok,{ok,active,_}} when A =:= <<"C2G_DEL_FOR_ME">> -> {ok,P,[Actor]};
        {ok,{ok,active,_}} ->
            Members = maps:get({G,Epoch}, maps:get(group_members,State)),
            Current = lists:sort([U || {U,#{status := active}} <- maps:to_list(Members)]),
            {ok,P,Current};
        {{error,_} = Error,_} -> Error;
        _ -> {error,group_delivery_denied}
    end;
context(_,_,_,_,_,_,_,_) -> {error,delete_scope_mismatch}.

build(Action,Scope,Target,Epoch,T,Actor,Source,Current,Owner,Seq,I,Id,P,State) ->
    Recipients = case Action of
        <<"C2C_DEL_EVERYONE">> -> Current;
        _ -> [U || U <- Current, same_tenure(Scope,Epoch,U,I,State)]
    end,
    Authorized = case Action of
        <<"C2G_DEL_FOR_ME">> -> Recipients =:= [Actor];
        <<"C2G_DEL_EVERYONE">> -> Owner =:= Actor andalso same_tenure(Scope,Epoch,Actor,I,State);
        _ -> Owner =:= Actor
    end,
    case Authorized of
        false -> {error,delete_unauthorized};
        true ->
            Body = #{action => Action, actor => Actor, scope => Scope, target => Target,
                     recipients => Recipients, source_partition => Source, source_seq => Seq,
                     source_epoch => Epoch, source_index => I, tenant => T},
            {ok,#{event_id => Id,idempotency_key => Id,partition_key => P,schema_version => 1,
                  event_type => ?TYPE,producer_id => integer_to_binary(Actor),payload => encode(Body)}}
    end.


%% The tag belongs solely to a guarded commit. Earlier generic lookalikes do
%% not acquire this capability even if every public envelope byte matches.
-spec verify_receipt_digest(binary(), binary(), pos_integer(), binary(), map()) ->
    ok | {error, untrusted_s2c_receipt}.
verify_receipt_digest(Id, Partition, Seq, Digest, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_s2c_ack_v30, Digest}, Partition, Seq}} -> ok;
        _ -> {error, untrusted_s2c_receipt}
    end.

-spec verify_digest(binary(),binary(),pos_integer(),binary(),map()) -> ok | {error,atom()}.
verify_digest(Id,Partition,Seq,Digest,State) ->
    case maps:find(Id,maps:get(idempotency,State)) of
        {ok,{Id,{guarded_delete_v27,Digest},Partition,Seq}} -> ok;
        _ -> {error,untrusted_delete_event}
    end.
