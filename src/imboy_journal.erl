-module(imboy_journal).

-export([
    append/2,
    append/3,
    get_event/2,
    get_event/3,
    read_partition/3,
    read_partition/4,
    health/0,
    health/1,
    server_id/0
]).

-type server_id() :: {atom(), node()}.
-type event() :: map().

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    try imboy_journal_cluster:server_id()
    catch
        exit:_ -> {error, not_started}
    end.

-spec append(event(), timeout()) -> term().
append(Event, Timeout) ->
    with_server(fun(ServerId) -> append(ServerId, Event, Timeout) end).

-spec append(server_id(), event(), timeout()) -> term().
append(ServerId, Event, Timeout) ->
    case validate(Event) of
        ok ->
            ra:process_command(ServerId, {append, Event}, Timeout);
        Error ->
            Error
    end.

-spec get_event(binary(), timeout()) -> term().
get_event(EventId, Timeout) ->
    with_server(fun(ServerId) -> get_event(ServerId, EventId, Timeout) end).

-spec get_event(server_id(), binary(), timeout()) -> term().
get_event(ServerId, EventId, Timeout) ->
    ra:leader_query(ServerId, {imboy_journal_machine, query_event, [EventId]}, Timeout).

-spec read_partition(binary(), pos_integer(), timeout()) -> term().
read_partition(Partition, FromSeq, Timeout) ->
    with_server(fun(ServerId) -> read_partition(ServerId, Partition, FromSeq, Timeout) end).

-spec read_partition(server_id(), binary(), pos_integer(), timeout()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    ra:leader_query(
        ServerId,
        {imboy_journal_machine, query_partition, [Partition, FromSeq]},
        Timeout
    ).

-spec health() -> term().
health() ->
    with_server(fun health/1).

-spec health(server_id()) -> term().
health(ServerId) ->
    ra:members(ServerId).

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
    case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
        true -> ok;
        false -> {error, missing_required_field}
    end;
validate(_) ->
    {error, invalid_event}.
