-module(imboy_journal).

-export([
    append/1, append/2, append/3,
    get_event/1, get_event/2, get_event/3,
    read_partition/2, read_partition/3, read_partition/4,
    read_partition_page/4, read_partition_page/5,
    read_page/3, read_page/4,
    register_consumer/2, register_consumer/3,
    consumer_checkpoint/2, consumer_checkpoint/3,
    ack_consumer/3, ack_consumer/4,
    compact/2, compact/3,
    snapshot/1, snapshot/2,
    append_if_owner/3, append_if_owner_and_lease/4,
    transition_partition_owner/4, partition_owner/2,
    activate_partition_cutover/7, partition_cutover/2,
    current_lease_versions/3, ensure_lease_versions/3, set_lease_fence/4,
    protect_partition/3, check_session_lease/2, check_c2c_lease/2,
    checkpoint/3, checkpoint/4, checkpoint_position/2,
    list_partitions/0, overview/0, storage_engine/0,
    health/0, health/1, server_id/0
]).

-type server_id() :: {atom(), node()}.
-type event() :: map().
-type timeout_ms() :: pos_integer() | infinity.

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    try imboy_journal_cluster:server_id()
    catch exit:_ -> {error, not_started}
    end.

-spec append(event()) -> term().
append(Event) -> append(Event, default_timeout()).

-spec append(event(), timeout_ms()) -> term().
append(Event, Timeout) ->
    with_server(fun(ServerId) -> append_for(storage_engine(), ServerId, Event, Timeout) end).

-spec append(server_id(), event(), timeout_ms()) -> term().
append(ServerId, Event, Timeout) ->
    with_target_engine(ServerId, Timeout, fun(Engine, Leader, Left) ->
        append_for(Engine, Leader, Event, Left)
    end).

append_for(legacy, ServerId, Event, Timeout) when is_integer(Timeout), Timeout > 0 ->
    Limits = #{max_payload_bytes => application:get_env(imboy_journal, max_payload_bytes, 1048576)},
    case imboy_journal_machine:validate_event(Event, Limits) of
        ok -> guarded_append(ServerId, {append_v2, Event}, Timeout);
        Error -> Error
    end;
append_for(wal, ServerId, Event, Timeout) ->
    case validate_wal(Event) of
        ok -> append_command(ServerId, {append, Event}, Event, Timeout);
        Error -> Error
    end;
append_for(_Engine, _ServerId, _Event, _Timeout) -> {error, invalid_timeout}.

guarded_append(ServerId, Command, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    Bytes = erlang:external_size(Command),
    %% Admission executes on the quorum-checked leader for both storage engines.
    case safe_call(fun() -> ra:consistent_aux(ServerId, {admit, Bytes}, Timeout) end) of
        {ok, ok, Leader} ->
            case remaining(Deadline) of
                0 -> {timeout, ServerId};
                Left -> safe_call(fun() -> ra:process_command(Leader, Command, Left) end)
            end;
        {ok, {error, _} = Error, _Leader} -> Error;
        Other -> Other
    end;
guarded_append(_, _, _) -> {error, invalid_timeout}.

%% An explicit ServerId may be on a different cluster or on a client without
%% a local Journal process. Select its engine from the addressed Ra member.
with_target_engine(ServerId, Timeout, Fun)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    case safe_call(fun() -> ra:consistent_aux(ServerId, storage_engine, Timeout) end) of
        {ok, Engine, Leader} when Engine =:= legacy; Engine =:= wal ->
            case remaining(Deadline) of
                0 -> {timeout, ServerId};
                Left -> safe_call(fun() -> Fun(Engine, Leader, Left) end)
            end;
        {ok, {error, _} = Error, _Leader} -> Error;
        Other -> Other
    end;
with_target_engine(_, _, _) -> {error, invalid_timeout}.

-spec get_event(binary()) -> term().
get_event(EventId) -> get_event(EventId, default_timeout()).

-spec get_event(binary(), timeout_ms()) -> term().
get_event(EventId, Timeout) ->
    with_server(fun(ServerId) -> engine_read(storage_engine(), ServerId, {event, EventId}, Timeout) end).

-spec get_event(server_id(), binary(), timeout_ms()) -> term().
get_event(ServerId, EventId, Timeout) ->
    with_target_engine(ServerId, Timeout, fun(Engine, Leader, Left) ->
        engine_read(Engine, Leader, {event, EventId}, Left)
    end).

-spec read_partition(binary(), pos_integer()) -> term().
read_partition(Partition, FromSeq) -> read_partition(Partition, FromSeq, default_timeout()).

-spec read_partition(binary(), pos_integer(), timeout_ms()) -> term().
read_partition(Partition, FromSeq, Timeout) ->
    with_server(fun(ServerId) -> engine_read(storage_engine(), ServerId, {legacy_partition, Partition, FromSeq}, Timeout) end).

-spec read_partition(server_id(), binary(), pos_integer(), timeout_ms()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    %% Preserve complete legacy results only while they fit a bounded page.
    %% Large legacy reads fail explicitly, never silently truncate the result.
    with_target_engine(ServerId, Timeout, fun(Engine, Leader, Left) ->
        engine_read(Engine, Leader, {legacy_partition, Partition, FromSeq}, Left)
    end).

-spec read_partition_page(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(Partition, FromSeq, Limit, Timeout) ->
    with_server(fun(ServerId) -> engine_read(storage_engine(), ServerId, {partition, Partition, FromSeq, Limit}, Timeout) end).

-spec read_partition_page(server_id(), binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) ->
    with_target_engine(ServerId, Timeout, fun(Engine, Leader, Left) ->
        engine_read(Engine, Leader, {partition, Partition, FromSeq, Limit}, Left)
    end).

engine_read(legacy, ServerId, Request, Timeout) ->
    read_command(ServerId, Request, Timeout);
engine_read(wal, ServerId, {event, EventId}, Timeout) ->
    wal_read_command(ServerId, fun(Ref) -> {read_event, EventId, self(), Ref} end, Timeout);
engine_read(wal, ServerId, {legacy_partition, Partition, FromSeq}, Timeout) ->
    engine_read(wal, ServerId, {partition, Partition, FromSeq, max_read_page_size()}, Timeout);
engine_read(wal, ServerId, {partition, Partition, FromSeq, Limit}, Timeout) ->
    wal_read_command(ServerId, fun(Ref) ->
        {read_partition_page, Partition, FromSeq, Limit, self(), Ref}
    end, Timeout).

-spec read_page(non_neg_integer(), pos_integer(), timeout_ms()) -> term().
read_page(AfterSeq, Limit, Timeout) ->
    with_server(fun(ServerId) -> read_page(ServerId, AfterSeq, Limit, Timeout) end).

-spec read_page(server_id(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
read_page(ServerId, AfterSeq, Limit, Timeout) ->
    case read_command(ServerId, {page, AfterSeq, Limit}, Timeout) of
        {ok, {{_Index, _Term}, Result}, _Leader} -> Result;
        Other -> normalize_failure(Other)
    end.

-spec register_consumer(binary(), timeout_ms()) -> term().
register_consumer(Name, Timeout) ->
    with_server(fun(ServerId) -> register_consumer(ServerId, Name, Timeout) end).

-spec register_consumer(server_id(), binary(), timeout_ms()) -> term().
register_consumer(ServerId, Name, Timeout) ->
    command(ServerId, {register_consumer, Name}, Timeout).

-spec consumer_checkpoint(binary(), timeout_ms()) -> term().
consumer_checkpoint(Name, Timeout) ->
    with_server(fun(ServerId) -> consumer_checkpoint(ServerId, Name, Timeout) end).

-spec consumer_checkpoint(server_id(), binary(), timeout_ms()) -> term().
consumer_checkpoint(ServerId, Name, Timeout) when is_integer(Timeout), Timeout > 0 ->
    normalize_command(safe_call(fun() ->
        ra:consistent_query(ServerId, {imboy_journal_machine, query_consumer, [Name]}, Timeout)
    end));
consumer_checkpoint(_ServerId, _Name, _Timeout) -> {error, invalid_timeout}.

-spec ack_consumer(binary(), non_neg_integer(), timeout_ms()) -> term().
ack_consumer(Name, Seq, Timeout) ->
    with_server(fun(ServerId) -> ack_consumer(ServerId, Name, Seq, Timeout) end).

-spec ack_consumer(server_id(), binary(), non_neg_integer(), timeout_ms()) -> term().
ack_consumer(ServerId, Name, Seq, Timeout) ->
    command(ServerId, {ack_consumer, Name, Seq}, Timeout).

-spec compact(non_neg_integer(), timeout_ms()) -> term().
compact(ThroughSeq, Timeout) ->
    with_server(fun(ServerId) -> compact(ServerId, ThroughSeq, Timeout) end).

-spec compact(server_id(), non_neg_integer(), timeout_ms()) -> term().
compact(ServerId, ThroughSeq, Timeout) ->
    command(ServerId, {compact, ThroughSeq}, Timeout).

-spec snapshot(timeout_ms()) -> term().
snapshot(Timeout) -> with_server(fun(ServerId) -> snapshot(ServerId, Timeout) end).

-spec snapshot(server_id(), timeout_ms()) -> term().
snapshot(ServerId, Timeout) -> command(ServerId, snapshot, Timeout).

-spec health() -> term().
health() -> with_server(fun health/1).

-spec health(server_id()) -> term().
health(ServerId) -> safe_call(fun() -> ra:members(ServerId) end).

-spec default_timeout() -> timeout_ms().
default_timeout() -> application:get_env(imboy_journal, default_timeout, 5000).

command(ServerId, Command, Timeout) when is_integer(Timeout), Timeout > 0 ->
    normalize_command(safe_call(fun() -> ra:process_command(ServerId, Command, Timeout) end));
command(_ServerId, _Command, _Timeout) -> {error, invalid_timeout}.

normalize_command({ok, Result, _Leader}) -> Result;
normalize_command(Other) -> normalize_failure(Other).

normalize_failure({timeout, _ServerId}) -> {error, timeout_unknown};
normalize_failure(Other) -> Other.

read_command(ServerId, Request, Timeout) when is_integer(Timeout), Timeout > 0 ->
    case safe_call(fun() -> ra:consistent_aux(ServerId, {read, Request}, Timeout) end) of
        {ok, {read_result, Position, Result}, Leader} ->
            {ok, {Position, Result}, Leader};
        {ok, {error, _} = Error, _Leader} -> Error;
        Other -> Other
    end;
read_command(_ServerId, _Request, _Timeout) -> {error, invalid_timeout}.

with_server(Fun) ->
    case server_id() of
        {ok, ServerId} -> safe_call(fun() -> Fun(ServerId) end);
        {error, _} = Error -> Error
    end.

safe_call(Fun) ->
    try Fun()
    catch exit:Reason -> {error, {journal_unavailable, Reason}}
    end.

-type partition_owner() :: unowned | {active | retired, pos_integer()}.

-spec append_if_owner(event(), pos_integer(), timeout_ms()) -> term().
append_if_owner(Event, Epoch, Timeout) ->
    case validate_wal(Event) of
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
append_command(ServerId, Command, Event, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    case guarded_append(ServerId, Command, Timeout) of
        {ok, {error, legacy_idempotency_unverified}, _Leader} = Result ->
            verify_historical_retry(ServerId, Event, Deadline, Result);
        Result -> Result
    end;
append_command(_, _, _, _) -> {error, invalid_timeout}.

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
    case {validate_wal(Event), imboy_journal_lease:valid_proof(c2c_send, Proof)} of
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

wal_owner_command(Command, Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    case storage_engine() of
        legacy -> {error, unsupported_storage_engine};
        wal -> with_server(fun(ServerId) -> ra:process_command(ServerId, Command, Timeout) end)
    end;
wal_owner_command(_, _) -> {error, invalid_timeout}.

-spec checkpoint(binary(), binary(), non_neg_integer()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq) ->
    checkpoint(ConsumerId, Partition, ThroughSeq, default_timeout()).

-spec checkpoint(binary(), binary(), non_neg_integer(), timeout_ms()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq, Timeout) ->
    wal_owner_command({checkpoint, ConsumerId, Partition, ThroughSeq}, Timeout).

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

wal_read_command(ServerId, CommandFun, Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    Deadline = deadline(Timeout),
    Ref = make_ref(),
    Command = CommandFun(Ref),
    case safe_call(fun() -> ra:process_command(ServerId, Command, Timeout) end) of
        {ok, {ok, read_accepted}, _Leader} ->
            receive
                {imboy_journal_wal_reply, Ref, Result} ->
                    {ok, Result, ServerId}
            after remaining(Deadline) ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end;
wal_read_command(_, _, _) -> {error, invalid_timeout}.

max_read_page_size() ->
    application:get_env(imboy_journal, max_read_page_size, 1000).

validate_wal(Event) when is_map(Event) ->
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
validate_wal(_) ->
    {error, invalid_event}.
