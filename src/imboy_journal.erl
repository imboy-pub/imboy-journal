-module(imboy_journal).

-export([
    append/1,
    append/2,
    append/3,
    append_if_owner/3,
    append_if_owner_and_lease/4,
    transition_partition_owner/4,
    partition_owner/2,
    activate_partition_cutover/7,
    partition_cutover/2,
    current_lease_versions/3, ensure_lease_versions/3, set_lease_fence/4, protect_partition/3, check_session_lease/2, check_c2c_lease/2,
    get_event/1,
    get_event/2,
    get_event/3,
    read_partition/2,
    read_partition/3,
    read_partition/4,
    read_partition_page/4,
    checkpoint/3,
    checkpoint/4,
    checkpoint_position/2,
    list_partitions/0,
    overview/0,
    storage_engine/0,
    health/0,
    health/1,
    server_id/0
]).

-type server_id() :: {atom(), node()}.
-type event() :: map().
-type timeout_ms() :: pos_integer() | infinity.

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    try imboy_journal_cluster:server_id()
    catch
        exit:_ -> {error, not_started}
    end.

-spec append(event()) -> term().
append(Event) ->
    append(Event, default_timeout()).

-spec append(event(), timeout_ms()) -> term().
append(Event, Timeout) ->
    with_server(fun(ServerId) -> append(ServerId, Event, Timeout) end).

-spec append(server_id(), event(), timeout_ms()) -> term().
append(ServerId, Event, Timeout) ->
    case validate(Event) of
        ok ->
            Command = case storage_engine() of
                legacy -> {append_v2, Event};
                wal -> {append, Event}
            end,
            append_command(ServerId, Command, Event, Timeout);
        Error ->
            Error
    end.

-type partition_owner() :: unowned | {active | retired, pos_integer()}.

-spec append_if_owner(event(), pos_integer(), timeout_ms()) -> term().
append_if_owner(Event, Epoch, Timeout) ->
    case validate(Event) of
        ok ->
            case storage_engine() of
                legacy -> {error, unsupported_storage_engine};
                wal -> with_server(fun(ServerId) ->
                    append_command(ServerId, {append_if_owner, Epoch, Event}, Event, Timeout)
                end)
            end;
        Error -> Error
    end.

%% A legacy hash mismatch can result from the atom order in the VM that wrote
%% the snapshot. The append has already checked the partition owner/protection.
%% Only a complete retained WAL event equal to the request proves a duplicate.
append_command(ServerId, Command, Event, Timeout) ->
    Deadline = deadline(Timeout),
    case ra:process_command(ServerId, Command, Timeout) of
        {ok, {error, legacy_idempotency_unverified}, _Leader} = Result ->
            case storage_engine() of
                legacy -> Result;
                wal -> verify_historical_retry(ServerId, Event, Deadline, Result)
            end;
        Result -> Result
    end.

verify_historical_retry(ServerId, #{event_id := Id, partition_key := P} = Event, Deadline, Fallback) ->
    case wal_read_command(ServerId, fun(Ref) -> {read_event, Id, self(), Ref} end,
                          remaining(Deadline)) of
        {ok, {ok, #{partition_seq := Seq} = Stored}, ReadServer} ->
            case maps:remove(partition_seq, Stored) =:= Event of
                true -> {ok, {ok, duplicate, Id, P, Seq}, ReadServer};
                false -> {ok, {error, idempotency_conflict}, ReadServer}
            end;
        {ok, {error, not_found}, _} -> Fallback;
        Error -> Error
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

remaining(infinity) -> infinity;
remaining(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

%% Lease validity is linearized at the replicated Ra command admission
%% timestamp (Meta.system_time), not at local enqueue or delayed apply time.
%% A command admitted before expiry may commit after expiry when quorum returns.
%% Revocation is ordered by the same Ra log: a revocation before this command
%% rejects it; a revocation after it cannot retroactively revoke the append.
-spec append_if_owner_and_lease(event(), pos_integer(), map(), timeout_ms()) -> term().
append_if_owner_and_lease(Event, Epoch, Proof, Timeout)
    when is_integer(Epoch), Epoch > 0, is_map(Proof) ->
    case {validate(Event), imboy_journal_lease:valid_proof(c2c_send, Proof)} of
        {ok, true} ->
            case storage_engine() of
                legacy -> {error, unsupported_storage_engine};
                wal ->
                    with_server(fun(ServerId) ->
                        append_command(
                            ServerId,
                            {append_if_owner_and_lease, Epoch, Proof, Event},
                            Event,
                            Timeout
                        )
                    end)
            end;
        {{error, _} = Error, _} -> Error;
        {_, false} -> {error, invalid_lease_proof}
    end;
append_if_owner_and_lease(_, _, _, _) ->
    {error, invalid_owner_lease_append}.

%% Ownership is a routing fence. A minority or an older machine must never
%% answer "unowned" and send the caller to a second writer.
-spec partition_owner(binary(), timeout_ms()) -> term().
partition_owner(Partition, Timeout)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    wal_owner_command({partition_owner, Partition}, Timeout);
partition_owner(_, _) ->
    {error, invalid_partition_key}.

%% Persist the legacy sequence bridge beside ownership in the same Ra log.
%% Backend must never need PostgreSQL to recover the conversation sequence offset.
-spec activate_partition_cutover(binary(), binary(), pos_integer(), pos_integer(),
                                  pos_integer(), non_neg_integer(), timeout_ms()) -> term().
activate_partition_cutover(Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater, Timeout) ->
    wal_owner_command(
        {activate_partition_cutover, Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater},
        Timeout
    ).

-spec partition_cutover(binary(), timeout_ms()) -> term().
partition_cutover(Partition, Timeout)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    wal_owner_command({partition_cutover, Partition}, Timeout);
partition_cutover(_, _) ->
    {error, invalid_partition_key}.

-spec transition_partition_owner(binary(), partition_owner(), partition_owner(), timeout_ms()) -> term().
transition_partition_owner(Partition, From, To, Timeout) ->
    wal_owner_command({transition_partition_owner, Partition, From, To}, Timeout).

%% Trusted internal callers only. Validate proofs before putting anything in the Ra log.
-spec set_lease_fence(tuple(), pos_integer(), active | revoked, timeout_ms()) -> term().
set_lease_fence(Key, Version, Status, Timeout) ->
    case imboy_journal_lease:valid_control(Key, Version, Status) of
        true -> wal_owner_command({set_lease_fence, Key, Version, Status}, Timeout);
        false -> {error, invalid_lease_fence}
    end.

-spec protect_partition(binary(), binary(), timeout_ms()) -> term().
protect_partition(Partition, Tenant, Timeout) ->
    case imboy_journal_lease:valid_binding(Partition, Tenant) of
        true -> wal_owner_command({protect_partition, Partition, Tenant}, Timeout);
        false -> {error, invalid_lease_binding}
    end.

-spec current_lease_versions(session | c2c_send, map(), timeout_ms()) -> term().
current_lease_versions(Audience, Identity, Timeout) ->
    case imboy_journal_lease:valid_identity(Audience, Identity) of
        true -> wal_owner_command({current_lease_versions, Audience, Identity}, Timeout);
        false -> {error, invalid_lease_identity}
    end.

-spec ensure_lease_versions(session | c2c_send, map(), timeout_ms()) -> term().
ensure_lease_versions(Audience, Identity, Timeout) ->
    wal_owner_command({ensure_lease_versions, Audience, Identity}, Timeout).

-spec check_session_lease(map(), timeout_ms()) -> term().
check_session_lease(Proof, Timeout) -> check_lease(session, Proof, Timeout).

-spec check_c2c_lease(map(), timeout_ms()) -> term().
check_c2c_lease(Proof, Timeout) -> check_lease(c2c_send, Proof, Timeout).

check_lease(Aud, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(Aud, Proof) of
        true -> wal_owner_command({check_lease, Aud, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

wal_owner_command(Command, Timeout) ->
    case storage_engine() of
        legacy -> {error, unsupported_storage_engine};
        wal -> with_server(fun(ServerId) -> ra:process_command(ServerId, Command, Timeout) end)
    end.

-spec get_event(binary()) -> term().
get_event(EventId) ->
    get_event(EventId, default_timeout()).

-spec get_event(binary(), timeout_ms()) -> term().
get_event(EventId, Timeout) ->
    with_server(fun(ServerId) -> get_event(ServerId, EventId, Timeout) end).

-spec get_event(server_id(), binary(), timeout_ms()) -> term().
get_event(ServerId, EventId, Timeout) ->
    case storage_engine() of
        legacy ->
            ra:leader_query(ServerId, {imboy_journal_machine, query_event, [EventId]}, Timeout);
        wal ->
            wal_read_command(ServerId, fun(Ref) ->
                {read_event, EventId, self(), Ref}
            end, Timeout)
    end.

-spec read_partition(binary(), pos_integer()) -> term().
read_partition(Partition, FromSeq) ->
    read_partition(Partition, FromSeq, default_timeout()).

-spec read_partition(binary(), pos_integer(), timeout_ms()) -> term().
read_partition(Partition, FromSeq, Timeout) ->
    with_server(fun(ServerId) -> read_partition(ServerId, Partition, FromSeq, Timeout) end).

-spec read_partition(server_id(), binary(), pos_integer(), timeout_ms()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    case storage_engine() of
        legacy ->
            ra:leader_query(
                ServerId,
                {imboy_journal_machine, query_partition, [Partition, FromSeq]},
                Timeout
            );
        wal ->
            wal_read_command(ServerId, fun(Ref) ->
                {read_partition_page, Partition, FromSeq, max_read_page_size(), self(), Ref}
            end, Timeout)
    end.

-spec read_partition_page(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(Partition, FromSeq, Limit, Timeout) ->
    with_server(
        fun(ServerId) ->
            case storage_engine() of
                legacy ->
                    ra:leader_query(
                        ServerId,
                        {imboy_journal_machine, query_partition_page, [Partition, FromSeq, Limit]},
                        Timeout
                    );
                wal ->
                    wal_read_command(ServerId, fun(Ref) ->
                        {read_partition_page, Partition, FromSeq, Limit, self(), Ref}
                    end, Timeout)
            end
        end
    ).

-spec checkpoint(binary(), binary(), non_neg_integer()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq) ->
    checkpoint(ConsumerId, Partition, ThroughSeq, default_timeout()).

-spec checkpoint(binary(), binary(), non_neg_integer(), timeout_ms()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq, Timeout) ->
    case storage_engine() of
        legacy ->
            {error, unsupported_storage_engine};
        wal ->
            with_server(
                fun(ServerId) ->
                    ra:process_command(
                        ServerId,
                        {checkpoint, ConsumerId, Partition, ThroughSeq},
                        Timeout
                    )
                end
            )
    end.

-spec checkpoint_position(binary(), binary()) -> term().
checkpoint_position(ConsumerId, Partition) ->
    case storage_engine() of
        legacy ->
            {error, unsupported_storage_engine};
        wal ->
            with_server(
                fun(ServerId) ->
                    ra:leader_query(
                        ServerId,
                        {imboy_journal_wal_machine, query_checkpoint, [ConsumerId, Partition]},
                        default_timeout()
                    )
                end
            )
    end.

-spec list_partitions() -> term().
list_partitions() ->
    with_server(
        fun(ServerId) ->
            Machine = case storage_engine() of
                legacy -> imboy_journal_machine;
                wal -> imboy_journal_wal_machine
            end,
            ra:leader_query(ServerId, {Machine, query_partitions, []}, default_timeout())
        end
    ).

-spec overview() -> term().
overview() ->
    with_server(
        fun(ServerId) ->
            Machine = case storage_engine() of
                legacy -> imboy_journal_machine;
                wal -> imboy_journal_wal_machine
            end,
            ra:leader_query(ServerId, {Machine, overview, []}, default_timeout())
        end
    ).

-spec storage_engine() -> legacy | wal.
storage_engine() ->
    try imboy_journal_cluster:storage_engine()
    catch
        exit:_ -> application:get_env(imboy_journal, storage_engine, legacy)
    end.

wal_read_command(ServerId, CommandFun, Timeout) ->
    Deadline = deadline(Timeout),
    Ref = make_ref(),
    Command = CommandFun(Ref),
    case ra:process_command(ServerId, Command, Timeout) of
        {ok, {ok, read_accepted}, _Leader} ->
            receive
                {imboy_journal_wal_reply, Ref, Result} ->
                    {ok, Result, ServerId}
            after remaining(Deadline) ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end.

max_read_page_size() ->
    application:get_env(imboy_journal, max_read_page_size, 1000).

-spec health() -> term().
health() ->
    with_server(fun health/1).

-spec health(server_id()) -> term().
health(ServerId) ->
    ra:members(ServerId).

-spec default_timeout() -> timeout_ms().
default_timeout() ->
    application:get_env(imboy_journal, default_timeout, 5000).

with_server(Fun) ->
    case server_id() of
        {ok, ServerId} ->
            try Fun(ServerId)
            catch
                exit:Reason -> {error, {journal_unavailable, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

validate(Event) when is_map(Event) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case maps:is_key(partition_seq, Event) orelse maps:is_key(raft_index, Event) of
        true ->
            {error, reserved_field};
        false ->
            case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
                true -> ok;
                false -> {error, missing_required_field}
            end
    end;
validate(_) ->
    {error, invalid_event}.
