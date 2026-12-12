-module(imboy_journal_c2c_receipt).
-moduledoc "Deterministic identity for an exact C2C device receipt.".

-export([confirmed/2, confirmed_devices/5, event/2, event_id/2, reserved/1, wire_message_id/4]).

-spec event(binary(), map()) -> {ok, map()} | {error, invalid_c2c_device_ack}.
event(Target, #{tenant := Tenant, actor := Actor, device := Device} = Proof)
  when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Actor), Actor > 0, Actor =< 16#7fffffffffffffff,
       is_binary(Device), byte_size(Device) > 0, byte_size(Device) =< 256,
       is_binary(Target), byte_size(Target) > 0, byte_size(Target) =< 256 ->
    Payload = payload(Target, Proof),
    Id = digest_id(Payload),
    Bucket = integer_to_binary(erlang:phash2({Tenant, Actor}, 64)),
    {ok, #{event_id => Id, idempotency_key => Id,
           partition_key => <<"c2cack:", Bucket/binary>>,
           event_type => <<"sync.c2c_device_ack.v1">>, schema_version => 1,
           producer_id => integer_to_binary(Actor), payload => Payload}};
event(_, _) ->
    {error, invalid_c2c_device_ack}.

-spec event_id(binary(), map()) -> binary().
event_id(Target, Proof) ->
    digest_id(payload(Target, Proof)).

payload(Target, #{tenant := Tenant, actor := Actor, device := Device}) ->
    term_to_binary({Tenant, Actor, Device, Target}, [deterministic, {minor_version, 2}]).

digest_id(Payload) ->
    <<"c2c-device-ack:", (binary:encode_hex(crypto:hash(sha256, Payload)))/binary>>.

-spec reserved(map()) -> boolean().
reserved(#{event_id := <<"c2c-device-ack:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"c2c-device-ack:", _/binary>>}) -> true;
reserved(#{partition_key := <<"c2cack:", _/binary>>}) -> true;
reserved(#{event_type := <<"sync.c2c_device_ack.v1">>}) -> true;
reserved(_) -> false.


%% Only a canonical payload and event ID may be bound to a legacy wire ID.
-spec wire_message_id(map(), pos_integer(), pos_integer(), binary()) -> {ok, binary()} | error.
wire_message_id(#{payload := Payload, event_id := EventId}, Sender, Recipient, SenderDid) ->
    try json:decode(Payload) of
        #{<<"from_id">> := Sender, <<"to_id">> := Recipient, <<"sender_did">> := SenderDid,
          <<"msg_id">> := Id} when is_binary(Id), byte_size(Id) > 0, byte_size(Id) =< 40 ->
            Expected = iolist_to_binary([<<"c2c:">>, integer_to_binary(Sender), $:,
                integer_to_binary(byte_size(SenderDid)), $:, SenderDid, $:,
                integer_to_binary(byte_size(Id)), $:, Id]),
            case EventId of
                Expected -> {ok, Id};
                _ -> error
            end;
        _ -> error
    catch
        error:_ -> error
    end.

confirmed(Id, Dedup) ->
    case maps:find(Id, Dedup) of
        {ok, {Id, {guarded_c2c_ack_v29, _}, _, _}} -> true;
        _ -> false
    end.

confirmed_devices(Target, Tenant, Actor, Devices, State) ->
    Dedup = maps:get(idempotency, State),
    [D || D <- Devices,
          confirmed(event_id(Target, #{tenant => Tenant, actor => Actor, device => D}), Dedup)].
