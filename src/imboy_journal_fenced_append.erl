-module(imboy_journal_fenced_append).
-moduledoc "Append opaque Backend events with an atomic lease, revision and partition-head precondition.".
-export([event/2, partition/2, authorize/5, reserved/1, verify/6]).

-define(TYPE, <<"event.fenced.v1">>).
-define(MAX_INT, 16#7fffffffffffffff).

event(#{scope := Scope, request_id := Request, payload := Payload}, #{tenant := Tenant, actor := Actor})
    when is_binary(Scope), byte_size(Scope) > 0, byte_size(Scope) =< 128,
         is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
         is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Request), byte_size(Request) > 0, byte_size(Request) =< 40,
         is_binary(Payload), byte_size(Payload) > 0 ->
    Id = <<"fenced-event:", (digest({Tenant, Scope, Actor, Request}))/binary>>,
    Partition = partition(Tenant, Scope),
    {ok, #{event_id => Id, idempotency_key => Id, partition_key => Partition,
        event_type => ?TYPE, schema_version => 1, producer_id => integer_to_binary(Actor),
        payload => Payload}};
event(_, _) -> {error, invalid_fenced_event_request}.

-spec partition(binary(), binary()) -> binary().
partition(Tenant, Scope) when is_binary(Tenant), is_binary(Scope) ->
    <<"fenced:", (digest({Tenant, Scope}))/binary>>.

digest(Term) ->
    binary:encode_hex(crypto:hash(sha256, term_to_binary(Term, [deterministic, {minor_version, 2}]))).

reserved(#{event_type := ?TYPE}) -> true;
reserved(#{event_id := <<"fenced-event:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"fenced-event:", _/binary>>}) -> true;
reserved(#{partition_key := <<"fenced:", _/binary>>}) -> true;
reserved(_) -> false.

authorize(#{expected_head := Head, expected_revisions := Revisions}, #{tenant := Tenant} = Proof,
          Meta, Event, State)
    when is_integer(Head), Head >= 0, Head =< ?MAX_INT,
         is_list(Revisions), Revisions =/= [], length(Revisions) =< 16 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Fences = maps:get(revision_fences, State, #{}),
            case lists:all(fun(Revision) -> matches(Tenant, Revision, Fences) end, Revisions) of
                true -> check_head(Head, Event, State);
                false -> {error, revision_precondition_failed}
            end;
        Error -> Error
    end;
authorize(_, _, _, _, _) -> {error, invalid_fenced_precondition}.

matches(Tenant, {Key, Revision, Value}, Fences)
    when is_binary(Key), byte_size(Key) > 0, byte_size(Key) =< 256,
         is_integer(Revision), Revision > 0, Revision =< ?MAX_INT,
         is_binary(Value), byte_size(Value) =< 256 ->
    maps:get({Tenant, Key}, Fences, missing) =:= {resolved, Revision, Value};
matches(_, _, _) -> false.

check_head(Head, #{event_id := Id, partition_key := Partition}, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_fenced_append_v44, _, _}, Partition, _} -> ok;
        missing ->
            case maps:get(Partition, maps:get(partition_seq, State), 0) of
                Head -> ok;
                _ -> {error, partition_sequence_mismatch}
            end;
        _ -> {error, fenced_event_identity_conflict}
    end.

verify(Id, Partition, Seq, Accepted, Hash, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_fenced_append_v44, Hash, Accepted}, Partition, Seq} -> ok;
        _ -> {error, untrusted_fenced_event}
    end.
