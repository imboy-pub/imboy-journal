-module(imboy_journal_cs_device_ack).
-moduledoc "Exact native-device receipts for customer-service WAL messages.".
-export([event/2, reserved/1, authorize/5, enrich/2, verify/6]).

-define(MAX_ID, 16#7fffffffffffffff).
-define(ID(N), (is_integer(N) andalso N > 0 andalso N =< ?MAX_ID)).
-define(TYPE, <<"sync.cs_device_ack.v1">>).

event(#{scope := Scope, session_id := Session, target_event_id := <<"fenced-event:", _:64/binary>> = Target,
        target_partition_seq := Seq}, #{tenant := Tenant, actor := Actor, device := Device})
    when ?ID(Session), ?ID(Seq), ?ID(Actor), is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Device), byte_size(Device) > 0, byte_size(Device) =< 256 ->
    case imboy_journal_fenced_append:valid_cs_scope(Scope) of
        true ->
            Payload = term_to_binary({cs_device_ack_v1, Tenant, Scope, Session, Actor, Device, Target, Seq},
                                     [deterministic, {minor_version, 2}]),
            Ack = <<"cs-device-ack:", (binary:encode_hex(crypto:hash(sha256, Payload)))/binary>>,
            Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
            <<"fenced:", Digest/binary>> = Partition,
            {ok, #{event_id => Ack, idempotency_key => Ack, partition_key => <<"csack:", Digest/binary>>,
                event_type => ?TYPE, schema_version => 1, producer_id => integer_to_binary(Actor), payload => Payload}};
        false -> {error, invalid_cs_device_ack}
    end;
event(_, _) ->
    {error, invalid_cs_device_ack}.

reserved(#{event_id := <<"cs-device-ack:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"cs-device-ack:", _/binary>>}) -> true;
reserved(#{partition_key := <<"csack:", _/binary>>}) -> true;
reserved(#{event_type := ?TYPE}) -> true;
reserved(_) -> false.

authorize(#{scope := Scope, expected_revisions := Revisions} = Request, #{actor := Actor} = Proof, Meta, Receipt, State) ->
    case imboy_journal_fenced_append:authorize_cs_response(Request, Proof, Meta, State) of
        ok ->
            case native_fences(Scope, Actor, Revisions) of
                true ->
                    {Scope, _, <<1, 1, Actor:64, Identity:64>>} = lists:keyfind(Scope, 1, Revisions),
                    check_target_or_duplicate(Request, Proof, Identity, Receipt, State);
                false -> {error, invalid_cs_device_ack_authority}
            end;
        Error -> Error
    end;
authorize(_, _, _, _, _) ->
    {error, invalid_cs_device_ack}.

native_fences(<<"cs-conversation:", Suffix/binary>>, Actor, Revisions) ->
    [Org, Workspace, _] = binary:split(Suffix, <<":">>, [global]),
    User = integer_to_binary(Actor),
    Life = <<"organization-lifecycle:", Org/binary>>,
    OrgMember = <<"organization-member:", Org/binary, $:, User/binary>>,
    WorkspaceMember = <<"workspace-member:", Workspace/binary, $:, User/binary>>,
    Policy = <<"cs-retention:", Org/binary, $:, Workspace/binary>>,
    case {value(Life, Revisions), value(OrgMember, Revisions), value(Policy, Revisions)} of
        {<<"active">>, Role, <<1, PolicyId:64, Version:32, Days:32>>}
            when ?ID(PolicyId), Version > 0, Version =< 16#7fffffff, Days > 0, Days =< 16#7fffffff ->
            allowed_member(Role, WorkspaceMember, Revisions);
        _ -> false
    end.

allowed_member(<<"owner">>, _, _) -> true;
allowed_member(<<"admin">>, _, _) -> true;
allowed_member(<<"member">>, WorkspaceMember, Revisions) -> value(WorkspaceMember, Revisions) =:= <<1>>;
allowed_member(_, _, _) -> false.

value(Key, Revisions) ->
    case lists:keyfind(Key, 1, Revisions) of
        {Key, _, Value} -> Value;
        _ -> missing
    end.

%% An existing guarded receipt itself attests the originally visible target.
%% Reauthorize the duplicate even when the original legacy body was trimmed.
check_target_or_duplicate(Request, Proof, Identity, #{event_id := Id, partition_key := Partition} = Receipt, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_cs_device_ack_v58, Hash, _, Message, Identity}, Partition, Seq} ->
            case {expected_message(Request, Message), event_hash(enrich(Receipt, {Message, Identity}))} of
                {ok, Hash} -> {ok, duplicate, Id, Partition, Seq};
                {{error, _} = Error, _} -> Error;
                _ -> {error, idempotency_conflict}
            end;
        missing ->
            case check_target(Request, Proof, State) of
                {ok, Message} ->
                    case expected_message(Request, Message) of
                        ok -> {ok, {Message, Identity}};
                        Error -> Error
                    end;
                Error -> Error
            end;
        _ -> {error, idempotency_conflict}
    end.

expected_message(Request, Message) ->
    case maps:get(target_message_id, Request, Message) of
        Message -> ok;
        _ -> {error, cs_ack_target_mismatch}
    end.

check_target(#{scope := Scope, session_id := Session, target_event_id := Id, target_partition_seq := Seq} = Request,
             #{tenant := Tenant}, State) ->
    Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {cs_widget_receipt_v57, _, _, Session, Compact}, Partition, Seq} -> compact_message(Compact);
        {Id, {cs_seat_receipt_v58, _, _, Session, Compact}, Partition, Seq} -> compact_message(Compact);
        {Id, {cs_receipt_v53, Fingerprint, Producer, _}, Partition, Seq} ->
            check_legacy(Id, Partition, Seq, Session, Scope, Producer, Fingerprint, Request, State);
        _ -> {error, cs_ack_target_unavailable}
    end.

compact_message(#{value := <<1, Message:64>>}) when ?ID(Message) -> {ok, Message};
compact_message(_) -> {error, cs_ack_target_unavailable}.

check_legacy(Id, Partition, Seq, Session, Scope, Producer, {guarded_fenced_append_v44, Hash, Accepted}, Request, State) ->
    case maps:get(Id, maps:get(events, State), missing) of
        #{partition_key := Partition, partition_seq := Seq, accepted_at_ms := Accepted} ->
            case maps:find(legacy_target, Request) of
                {ok, Source} -> verify_legacy(Source, Id, Partition, Seq, Session, Scope, Producer, Accepted, Hash);
                error -> {error, cs_ack_legacy_target_required}
            end;
        _ -> {error, cs_ack_target_unavailable}
    end;
check_legacy(_, _, _, _, _, _, _, _, _) ->
    {error, cs_ack_target_unavailable}.

verify_legacy(#{event_id := Id, idempotency_key := Id, event_type := <<"event.fenced.v1">>, schema_version := 1,
                partition_key := Partition, partition_seq := Seq, accepted_at_ms := Accepted, producer_id := Producer,
                payload := <<"imboy-cs-accepted:", 1, Org:64, Workspace:64, Conversation:64, Session:64,
                             Message:64, Actor:64, Identity:64, _:64, _:64, _:64, _:32, _:32, _:32, _:128/binary,
                             _:8, _:64, _:64, ClientLen:16, CipherLen:32, Assets:8, Rest/binary>>}
                = Source, Id, Partition, Seq, Session, Scope, Producer, Accepted, Hash)
    when ?ID(Org), ?ID(Workspace), ?ID(Conversation), ?ID(Message), ?ID(Actor), ?ID(Identity),
         ClientLen > 0, ClientLen =< 256, CipherLen > 0, CipherLen =< 131072,
         Assets =< 64, byte_size(Rest) =:= ClientLen + CipherLen + Assets * 8 ->
    ExpectedScope = <<"cs-conversation:", (integer_to_binary(Org))/binary, $:,
                      (integer_to_binary(Workspace))/binary, $:, (integer_to_binary(Conversation))/binary>>,
    Original = maps:without([partition_seq, accepted_at_ms], Source),
    case Scope =:= ExpectedScope andalso Producer =:= integer_to_binary(Actor)
         andalso event_hash(Original) =:= Hash of
        true -> {ok, Message};
        false -> {error, cs_ack_target_unavailable}
    end;
verify_legacy(_, _, _, _, _, _, _, _, _) ->
    {error, cs_ack_target_unavailable}.

enrich(#{payload := Base} = Receipt, {Message, Identity}) ->
    Fact = erlang:append_element(erlang:append_element(binary_to_term(Base, [safe]), Message), Identity),
    Receipt#{payload := term_to_binary(Fact, [deterministic, {minor_version, 2}])}.

verify(Id, Partition, Seq, AcceptedAt, Digest, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_cs_device_ack_v58, Digest, AcceptedAt, _, _}, Partition, Seq} -> ok;
        _ -> {error, untrusted_cs_device_ack}
    end.

event_hash(Event) ->
    crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])).
