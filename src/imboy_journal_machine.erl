-module(imboy_journal_machine).
-behaviour(ra_machine).

-export([init/1, apply/3, query_event/2, query_partition/3, overview/1]).

-define(DEFAULT_MAX_EVENTS, 100000).

init(Conf) ->
    #{name => maps:get(name, Conf),
      max_events => maps:get(max_events, Conf, ?DEFAULT_MAX_EVENTS),
      count => 0,
      events => #{},
      idempotency => #{},
      partition_seq => #{}}.

apply(_Meta, {append, Event}, State) when is_map(Event) ->
    case validate_event(Event) of
        ok -> append_event(Event, State);
        {error, _} = Error -> {State, Error}
    end;
apply(_Meta, _Command, State) ->
    {State, {error, unsupported_command}}.

append_event(Event, State) ->
    EventId = maps:get(event_id, Event),
    IdemKey = maps:get(idempotency_key, Event),
    Partition = maps:get(partition_key, Event),
    Idem = maps:get(idempotency, State),
    case maps:find(IdemKey, Idem) of
        {ok, ExistingId} ->
            {State, {ok, duplicate, ExistingId}};
        error ->
            Count = maps:get(count, State),
            Max = maps:get(max_events, State),
            case Count >= Max of
                true ->
                    {State, {error, capacity_exceeded}};
                false ->
                    Seqs = maps:get(partition_seq, State),
                    Seq = maps:get(Partition, Seqs, 0) + 1,
                    Stored = Event#{partition_seq => Seq},
                    Events = maps:put(EventId, Stored, maps:get(events, State)),
                    {State#{count => Count + 1,
                            events => Events,
                            idempotency => maps:put(IdemKey, EventId, Idem),
                            partition_seq => maps:put(Partition, Seq, Seqs)},
                     {ok, committed, EventId, Partition, Seq}}
            end
    end.

query_event(State, EventId) ->
    maps:find(EventId, maps:get(events, State)).

query_partition(State, Partition, FromSeq) ->
    Events = maps:values(maps:get(events, State)),
    lists:sort(
      fun(A, B) -> maps:get(partition_seq, A) =< maps:get(partition_seq, B) end,
      [E || E <- Events,
            maps:get(partition_key, E) =:= Partition,
            maps:get(partition_seq, E) >= FromSeq]).

overview(State) ->
    #{event_count => maps:get(count, State),
      max_events => maps:get(max_events, State),
      partitions => map_size(maps:get(partition_seq, State))}.

validate_event(Event) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case lists:all(fun(K) -> maps:is_key(K, Event) end, Required) of
        false -> {error, missing_required_field};
        true ->
            case is_binary(maps:get(event_id, Event))
                 andalso is_binary(maps:get(idempotency_key, Event))
                 andalso is_binary(maps:get(partition_key, Event))
                 andalso is_integer(maps:get(schema_version, Event))
                 andalso maps:get(schema_version, Event) > 0 of
                true -> ok;
                false -> {error, invalid_event}
            end
    end.
