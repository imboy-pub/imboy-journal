-module(imboy_journal).

-export([append/3, get_event/3, read_partition/4, health/1]).

-type server_id() :: {atom(), node()}.
-type event() :: map().

-spec append(server_id(), event(), timeout()) -> term().
append(ServerId, Event, Timeout) ->
    case validate(Event) of
        ok ->
            ra:process_command(ServerId, {append, Event}, Timeout);
        Error ->
            Error
    end.

-spec get_event(server_id(), binary(), timeout()) -> term().
get_event(ServerId, EventId, Timeout) ->
    ra:leader_query(ServerId, {imboy_journal_machine, query_event, [EventId]}, Timeout).

-spec read_partition(server_id(), binary(), pos_integer(), timeout()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    ra:leader_query(
      ServerId,
      {imboy_journal_machine, query_partition, [Partition, FromSeq]},
      Timeout).

-spec health(server_id()) -> term().
health(ServerId) ->
    ra:members(ServerId).

validate(Event) when is_map(Event) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case lists:all(fun(K) -> maps:is_key(K, Event) end, Required) of
        true -> ok;
        false -> {error, missing_required_field}
    end;
validate(_) ->
    {error, invalid_event}.
