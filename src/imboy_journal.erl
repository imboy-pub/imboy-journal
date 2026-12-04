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
    health/0, health/1, server_id/0
]).

-type server_id() :: {atom(), node()}.
-type event() :: map().
-type timeout_ms() :: pos_integer().

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    try imboy_journal_cluster:server_id()
    catch exit:_ -> {error, not_started}
    end.

-spec append(event()) -> term().
append(Event) -> append(Event, default_timeout()).

-spec append(event(), timeout_ms()) -> term().
append(Event, Timeout) ->
    with_server(fun(ServerId) -> append(ServerId, Event, Timeout) end).

-spec append(server_id(), event(), timeout_ms()) -> term().
append(ServerId, Event, Timeout) when is_integer(Timeout), Timeout > 0 ->
    Limits = #{max_payload_bytes => application:get_env(imboy_journal, max_payload_bytes, 1048576)},
    case imboy_journal_machine:validate_event(Event, Limits) of
        ok -> guarded_append(ServerId, Event, Timeout);
        Error -> Error
    end;
append(_ServerId, _Event, _Timeout) -> {error, invalid_timeout}.

guarded_append(ServerId, Event, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    Bytes = erlang:external_size({append_v2, Event}),
    %% Admission executes on the quorum-checked leader. A client node cannot
    %% disable the member's guard by changing its own application environment.
    case safe_call(fun() -> ra:consistent_aux(ServerId, {admit, Bytes}, Timeout) end) of
        {ok, ok, Leader} ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true -> safe_call(fun() -> ra:process_command(Leader, {append_v2, Event}, Remaining) end);
                false -> {timeout, ServerId}
            end;
        {ok, {error, _} = Error, _Leader} -> Error;
        Other -> Other
    end.

-spec get_event(binary()) -> term().
get_event(EventId) -> get_event(EventId, default_timeout()).

-spec get_event(binary(), timeout_ms()) -> term().
get_event(EventId, Timeout) ->
    with_server(fun(ServerId) -> get_event(ServerId, EventId, Timeout) end).

-spec get_event(server_id(), binary(), timeout_ms()) -> term().
get_event(ServerId, EventId, Timeout) ->
    read_command(ServerId, {event, EventId}, Timeout).

-spec read_partition(binary(), pos_integer()) -> term().
read_partition(Partition, FromSeq) -> read_partition(Partition, FromSeq, default_timeout()).

-spec read_partition(binary(), pos_integer(), timeout_ms()) -> term().
read_partition(Partition, FromSeq, Timeout) ->
    with_server(fun(ServerId) -> read_partition(ServerId, Partition, FromSeq, Timeout) end).

-spec read_partition(server_id(), binary(), pos_integer(), timeout_ms()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    %% Preserve complete legacy results only while they fit a bounded page.
    %% Large legacy reads fail explicitly, never silently truncate the result.
    read_command(ServerId, {legacy_partition, Partition, FromSeq}, Timeout).

-spec read_partition_page(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(Partition, FromSeq, Limit, Timeout) ->
    with_server(fun(ServerId) -> read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) end).

-spec read_partition_page(server_id(), binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) ->
    read_command(ServerId, {partition, Partition, FromSeq, Limit}, Timeout).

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
