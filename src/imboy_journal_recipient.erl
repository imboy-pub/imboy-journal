-module(imboy_journal_recipient).

-export([event/4, event_at/5, reserved/1, verify/5, peer_leave_status/8]).

%% SourceId identifies a committed producer occurrence. The caller must reuse
%% it on retries. Payload changes for that occurrence conflict at WAL admission.
-spec event(binary(), pos_integer(), binary(), binary()) ->
    {ok, map()} | {error, invalid_recipient_event}.
event(Tenant, Recipient, SourceId, Payload)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_integer(Recipient), Recipient > 0, Recipient =< 16#7fffffffffffffff,
         is_binary(SourceId), byte_size(SourceId) > 0, byte_size(SourceId) =< 256,
         is_binary(Payload) ->
    %% Use fixed shards. Empty partitions retain sequence watermarks, so a
    %% partition per recipient would exhaust the cluster's partition budget.
    <<Bucket:1/binary, _/binary>> = hash({recipient_v1, Tenant, Recipient}),
    EventKey = binary:encode_hex(hash({recipient_event_v1, Tenant, Recipient, SourceId})),
    Id = <<"s2cnotice:", EventKey/binary>>,
    {ok, #{
        event_id => Id,
        idempotency_key => Id,
        partition_key => <<"s2cnotice:", (binary:encode_hex(Bucket))/binary>>,
        schema_version => 1,
        event_type => <<"delivery.recipient.v1">>,
        payload => Payload
    }};
event(_, _, _, _) ->
    {error, invalid_recipient_event}.

-spec event_at(binary(), pos_integer(), binary(), binary(), pos_integer()) ->
    {ok, map()} | {error, invalid_recipient_event}.
event_at(Tenant, Recipient, Source, Payload, Due)
    when is_integer(Due), Due > 0, Due =< 16#7fffffffffffffff ->
    case event(Tenant, Recipient, Source, Payload) of
        {ok, Event} -> {ok, Event#{not_before_ms => Due}};
        Error -> Error
    end;
event_at(_, _, _, _, _) ->
    {error, invalid_recipient_event}.

hash(Value) ->
    crypto:hash(sha256, term_to_binary(Value, [{minor_version, 1}])).


-spec reserved(term()) -> boolean().
reserved(#{event_id := <<"s2cnotice:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"s2cnotice:", _/binary>>}) -> true;
reserved(#{partition_key := <<"s2cnotice:", _/binary>>}) -> true;
reserved(#{event_type := <<"delivery.recipient.v1">>}) -> true;
reserved(_) -> false.


-spec verify(binary(), binary(), pos_integer(), binary(), map()) ->
    {ok, {binary(), pos_integer()}} | {error, untrusted_recipient_event}.
verify(Id, Partition, Seq, Hash, #{idempotency := Idempotency, events := Events}) ->
    case {maps:find(Id, Idempotency), maps:find(Id, Events)} of
        {{ok, {Id, {guarded_recipient_v31, Hash}, Partition, Seq}},
         {ok, #{s2c_delete_scope := #{lane := recipient}, s2c_delete_inbox_keys := [{Tenant, User, _}]}}} ->
            {ok, {Tenant, User}};
        _ ->
            {error, untrusted_recipient_event}
    end.

%% Bind the control occurrence and both tenures to a single consistent snapshot.
-spec peer_leave_status(binary(), binary(), pos_integer(), pos_integer(), pos_integer(),
    pos_integer(), pos_integer(), map()) -> {ok, pos_integer() | false} | {error, term()}.
peer_leave_status(Id, Tenant, Recipient, Group, Epoch, Actor, Version, #{events := Events} = State)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_integer(Recipient), Recipient > 0, Recipient =< 16#7fffffffffffffff,
         Recipient =/= Actor, is_integer(Version), Version > 1 ->
    case {imboy_journal_group_auth:leave_event(Group, Epoch, Version - 1, #{actor => Actor}),
          maps:find(Id, Events)} of
        {{ok, Source}, {ok, #{raft_index := Index, s2c_delete_inbox_keys := [{Tenant, Recipient, Index}],
                              partition_key := Partition, partition_seq := Seq}}} ->
            Notice = imboy_journal_group_auth:leave_notice(Tenant, Source, Recipient),
            Hash = crypto:hash(sha256, term_to_binary(Notice, [deterministic, {minor_version, 2}])),
            case {maps:get(event_id, Notice), verify(Id, Partition, Seq, Hash, State)} of
                {Id, {ok, {Tenant, Recipient}}} ->
                    peer_tenure(Group, Tenant, Epoch, Actor, Version, Recipient, Index, State);
                _ -> {error, untrusted_recipient_event}
            end;
        _ -> {error, untrusted_recipient_event}
    end;
peer_leave_status(_, _, _, _, _, _, _, _) ->
    {error, invalid_peer_leave}.

peer_tenure(Group, Tenant, Epoch, Actor, Version, Recipient, Index, State) ->
    case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State) of
        {ok, revoked, Version} ->
            case imboy_journal_s2c_delete:recipient_status(Group, Tenant, Epoch, Index, Recipient, State) of
                {ok, true} ->
                    {ok, active, Current} = imboy_journal_group_auth:member_status(
                        Group, Tenant, Epoch, Recipient, State),
                    {ok, Current};
                Other -> Other
            end;
        {error, group_owner_mismatch} = Error ->
            %% Only a definitive retirement or a later ownership epoch is terminal.
            Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
            case maps:get(Partition, maps:get(partition_owners, State, #{}), undefined) of
                {_, {retired, Epoch}} -> {ok, false};
                {_, {Status, New}} when (Status =:= active orelse Status =:= retired),
                        is_integer(New), New > Epoch, New =< 16#7fffffffffffffff ->
                    {ok, false};
                _ -> Error
            end;
        {error, _} = Error -> Error;
        _ -> {ok, false}
    end.
