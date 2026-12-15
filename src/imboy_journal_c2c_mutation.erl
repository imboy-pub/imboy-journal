-module(imboy_journal_c2c_mutation).
-moduledoc "Canonical envelopes and WAL source authorization for direct message mutations.".
-export([event/3, authorize/6, reserved/1, verify/6, accepted_at/2, read_source_positions/2, projected_read_source_positions/2, source_partition/2, owns_source/4]).

-define(TYPE, <<"message.c2c.mutation.v1">>).

event(Epoch, #{kind := Kind, target := Target, request_id := RequestId, content := Content} = Request,
      #{tenant := Tenant, actor := Actor, subject := Peer, device := Device})
  when is_integer(Epoch), Epoch > 0, Epoch =< 16#7fffffffffffffff,
       is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Actor), Actor > 0, Actor =< 16#7fffffffffffffff,
       is_integer(Peer), Peer > 0, Peer =< 16#7fffffffffffffff, Actor =/= Peer,
       is_binary(Device), byte_size(Device) > 0, byte_size(Device) =< 256,
       (Kind =/= read orelse byte_size(Device) =< 64),
       is_binary(RequestId), byte_size(RequestId) > 0, byte_size(RequestId) =< 40,
       is_binary(Content), byte_size(Content) =< 16384 ->
    case normalize_target(Kind, Target, Content) of
        {ok, Validated} ->
            Body = case Kind of read -> Device; _ -> Content end,
            build_event({Tenant, Epoch, Actor, Peer, Kind, Validated, RequestId}, Body, Request);
        error -> {error, invalid_c2c_mutation}
    end;
event(_, _, _) ->
    {error, invalid_c2c_mutation}.

normalize_target(read, Targets, <<>>) when is_list(Targets) ->
    case nonempty_bounded_targets(Targets, 64) of
        true -> {ok, lists:usort(Targets)};
        false -> error
    end;
normalize_target(Kind, Target, Content)
  when Kind =:= edit, byte_size(Content) > 0; Kind =:= revoke, Content =:= <<>> ->
    case valid_target(Target) of
        true -> {ok, Target};
        false -> error
    end;
normalize_target(_, _, _) -> error.

nonempty_bounded_targets([_ | _] = Targets, Limit) -> bounded_targets(Targets, Limit);
nonempty_bounded_targets(_, _) -> false.

bounded_targets([], _) -> true;
bounded_targets([Target | Rest], Limit) when Limit > 0 ->
    valid_target(Target) andalso bounded_targets(Rest, Limit - 1);
bounded_targets(_, _) -> false.

valid_target(Target) ->
    is_binary(Target) andalso byte_size(Target) > 0 andalso byte_size(Target) =< 40.

%% ADR-0006 1.7: an optional `request_time_ms` in the request travels into the
%% event, so it takes part in the fingerprint and a retry has to repeat it.
build_event({_, _, Actor, Peer, _, _, _} = Identity, Content, Request) ->
    Digest = crypto:hash(sha256, encode(Identity)),
    Id = <<"c2cmut:", (binary:encode_hex(Digest))/binary>>,
    Partition = iolist_to_binary([<<"c2cmut:">>, integer_to_binary(Actor), $:, integer_to_binary(Peer)]),
    {ok, maps:merge(#{event_id => Id, idempotency_key => Id, partition_key => Partition,
           event_type => ?TYPE, schema_version => 1, producer_id => integer_to_binary(Actor),
           payload => encode({Identity, Content})}, imboy_journal_retention:request_time_field(Request))}.

encode(Term) -> term_to_binary(Term, [deterministic, {minor_version, 2}]).

reserved(#{event_type := ?TYPE}) -> true;
reserved(#{event_id := <<"c2cmut:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"c2cmut:", _/binary>>}) -> true;
reserved(#{partition_key := <<"c2cmut:", _/binary>>}) -> true;
reserved(_) -> false.

authorize(Epoch, #{kind := Kind, target := Target},
          #{tenant := Tenant, actor := Actor, subject := Peer} = Proof,
          #{system_time := Now} = Meta, #{event_id := Id}, State)
  when is_integer(Now), Now > 0 ->
    Source = source_partition(Actor, Peer),
    case owns_source(Source, Tenant, Epoch, State) of
        true ->
            case imboy_journal_lease:check(c2c_send, Proof, Meta, State) of
                ok -> authorize_target(Kind, Target, Tenant, Epoch, Source, Actor, Peer, Now, Id, State);
                Error -> Error
            end;
        false -> {error, partition_owner_mismatch}
    end;
authorize(_, _, _, _, _, _) ->
    {error, invalid_c2c_mutation_clock}.

source_partition(Actor, Peer) ->
    iolist_to_binary([<<"c2c:">>, integer_to_binary(min(Actor, Peer)), $:,
                      integer_to_binary(max(Actor, Peer))]).

owns_source(Source, Tenant, Epoch, State) ->
    case {maps:get(Source, maps:get(partition_owners, State, #{}), undefined),
          maps:get(Source, maps:get(lease_partitions, State, #{}), undefined)} of
        {{_, {active, Epoch}}, Tenant} -> true;
        _ -> false
    end.

authorize_target(Kind, Target, Tenant, Epoch, Source, Actor, Peer, Now, Id, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_c2c_mutation_v34, _, _}, _, _}} -> ok;
        {ok, _} -> {error, c2c_mutation_identity_conflict};
        error -> check_source(Kind, Target, Tenant, Epoch, Source, Actor, Peer, Now, State)
    end.

check_source(read, Targets, Tenant, Epoch, Source, _, Peer, _, State) ->
    Witnesses = maps:get(delete_source_witnesses, State, #{}),
    case lists:all(fun(Target) ->
        case maps:get({Tenant, Epoch, Source, Target}, Witnesses, missing) of
            {Peer, _, _} -> true;
            {Peer, _, _, _} -> true;
            _ -> false
        end
    end, Targets) of
        true -> ok;
        false -> {error, c2c_mutation_source_unverified}
    end;
check_source(Kind, Target, Tenant, Epoch, Source, Actor, _, Now, State) ->
    Witness = maps:get({Tenant, Epoch, Source, Target}, maps:get(delete_source_witnesses, State, #{}), missing),
    case Witness of
        {Actor, _, _, AcceptedAt} when AcceptedAt =< Now ->
            case Now - AcceptedAt =< window(Kind) of
                true -> ok;
                false -> {error, window_expired}
            end;
        {Other, _, _, _} when Other =/= Actor -> {error, c2c_mutation_unauthorized};
        _ -> {error, c2c_mutation_source_unverified}
    end.

window(edit) -> 86400000;
window(revoke) -> 120000.

%% Verify the projection coordinates and the Ra timestamp against the
%% committed fingerprint, even after the payload has been reclaimed.
verify(Id, Partition, Seq, AcceptedAt, Digest, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_c2c_mutation_v34, Digest, AcceptedAt}, Partition, Seq}} -> ok;
        _ -> {error, untrusted_c2c_mutation}
    end.

accepted_at(Id, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_c2c_mutation_v34, _, AcceptedAt}, _, _}} -> {ok, AcceptedAt};
        _ -> {error, untrusted_c2c_mutation}
    end.

%% Resolve only sources named by a committed read. Callers must authorize the
%% requesting device before exposing the corresponding WAL bodies.
read_source_positions(Event, State) ->
    read_source_positions(Event, live, State).

%% Historical projection may inspect the originally authenticated epoch after
%% a partition changes owner. Live device replay still requires current ownership.
projected_read_source_positions(Event, State) ->
    read_source_positions(Event, projection, State).

read_source_positions(#{event_id := Id, partition_key := Partition, partition_seq := Seq,
                        accepted_at_ms := Accepted, payload := Payload} = Event, Mode, State) ->
    Digest = crypto:hash(sha256, encode(maps:without([partition_seq, accepted_at_ms], Event))),
    case verify(Id, Partition, Seq, Accepted, Digest, State) of
        ok -> read_source_positions_payload(Payload, Mode, State);
        Error -> Error
    end;
read_source_positions(_, _, _) ->
    {error, invalid_c2c_mutation}.

read_source_positions_payload(Payload, Mode, State) ->
    case binary_to_term(Payload, [safe]) of
        {{Tenant, Epoch, Reader, Sender, read, Targets, _}, _} ->
            Source = source_partition(Reader, Sender),
            case Mode =:= projection orelse owns_source(Source, Tenant, Epoch, State) of
                true ->
                    Witnesses = maps:get(delete_source_witnesses, State, #{}),
                    {ok, Source, [{Target, source_position(
                        maps:get({Tenant, Epoch, Source, Target}, Witnesses, missing), Sender)}
                        || Target <- Targets]};
                false -> {error, partition_owner_mismatch}
            end;
        _ -> {error, invalid_c2c_mutation}
    end.

source_position({Sender, Seq, _}, Sender) -> Seq;
source_position({Sender, Seq, _, _}, Sender) -> Seq;
source_position(_, _) -> unavailable.
