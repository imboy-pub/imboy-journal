-module(imboy_journal_machine).
-behaviour(ra_machine).

-export([init/1, apply/3, query_event/2, query_partition/3, query_partition_page/4,
         query_partitions/1, overview/1]).

-define(DEFAULT_MAX_EVENTS, 100000).
-define(DEFAULT_MAX_PAYLOAD_BYTES, 1048576).

-spec init(map()) -> map().
init(Conf) ->
    #{
        name => maps:get(name, Conf),
        max_events => maps:get(max_events, Conf, ?DEFAULT_MAX_EVENTS),
        max_payload_bytes => maps:get(max_payload_bytes, Conf, ?DEFAULT_MAX_PAYLOAD_BYTES),
        max_read_page_size => maps:get(max_read_page_size, Conf, 1000),
        count => 0,
        events => #{},
        idempotency => #{},
        partition_seq => #{},
        partition_index => #{}
    }.

-spec apply(term(), term(), map()) -> {map(), term()}.
apply(_Meta, {append, Event}, State) when is_map(Event) ->
    case validate_event(Event, State) of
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
    Events = maps:get(events, State),
    case maps:find(IdemKey, Idem) of
        {ok, ExistingId} ->
            Existing = maps:get(ExistingId, Events),
            case maps:remove(partition_seq, Existing) =:= Event of
                true -> {State, {ok, duplicate, ExistingId}};
                false -> {State, {error, idempotency_conflict}}
            end;
        error ->
            case maps:is_key(EventId, Events) of
                true ->
                    {State, {error, event_id_conflict}};
                false ->
                    append_new_event(Event, EventId, IdemKey, Partition, State)
            end
    end.

append_new_event(Event, EventId, IdemKey, Partition, State) ->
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
            Idem = maps:put(IdemKey, EventId, maps:get(idempotency, State)),
            PartitionIndex = maps:get(partition_index, State),
            PartitionEntries = maps:get(Partition, PartitionIndex, #{}),
            UpdatedPartitionEntries = maps:put(Seq, EventId, PartitionEntries),
            {State#{
                count => Count + 1,
                events => Events,
                idempotency => Idem,
                partition_seq => maps:put(Partition, Seq, Seqs),
                partition_index => maps:put(Partition, UpdatedPartitionEntries, PartitionIndex)
            }, {ok, committed, EventId, Partition, Seq}}
    end.

-spec query_event(binary(), map()) -> {ok, map()} | error.
query_event(EventId, State) ->
    maps:find(EventId, maps:get(events, State)).

-spec query_partition(binary(), pos_integer(), map()) -> [map()].
query_partition(Partition, FromSeq, State) ->
    Events = maps:values(maps:get(events, State)),
    lists:sort(
        fun(A, B) -> maps:get(partition_seq, A) < maps:get(partition_seq, B) end,
        [
            Event
         || Event <- Events,
            maps:get(partition_key, Event) =:= Partition,
            maps:get(partition_seq, Event) >= FromSeq
        ]
    ).

-spec query_partition_page(binary(), pos_integer(), pos_integer(), map()) -> [map()].
query_partition_page(Partition, FromSeq, Limit, State)
    when is_binary(Partition), is_integer(FromSeq), FromSeq > 0,
         is_integer(Limit), Limit > 0 ->
    MaxPageSize = maps:get(max_read_page_size, State, 1000),
    case Limit =< MaxPageSize of
        false ->
            {error, page_size_exceeded};
        true ->
            PartitionIndex = maps:get(partition_index, State, #{}),
            Events = maps:get(events, State),
            case maps:find(Partition, PartitionIndex) of
                error ->
                    [];
                {ok, SequenceIndex} ->
                    read_sequence_range(FromSeq, Limit, SequenceIndex, Events, [])
            end
    end;
query_partition_page(_Partition, _FromSeq, _Limit, _State) ->
    {error, invalid_page_request}.

read_sequence_range(_Seq, 0, _SequenceIndex, _Events, Acc) ->
    lists:reverse(Acc);
read_sequence_range(Seq, Remaining, SequenceIndex, Events, Acc) ->
    case maps:find(Seq, SequenceIndex) of
        {ok, EventId} ->
            Event = maps:get(EventId, Events),
            read_sequence_range(Seq + 1, Remaining - 1, SequenceIndex, Events, [Event | Acc]);
        error ->
            lists:reverse(Acc)
    end.

-spec query_partitions(map()) -> [{binary(), non_neg_integer()}].
query_partitions(State) ->
    lists:sort(maps:to_list(maps:get(partition_seq, State))).

-spec overview(map()) -> map().
overview(State) ->
    #{
        event_count => maps:get(count, State),
        max_events => maps:get(max_events, State),
        partitions => map_size(maps:get(partition_seq, State))
    }.

validate_event(Event, State) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case maps:is_key(partition_seq, Event) of
        true -> {error, reserved_field};
        false -> validate_required_fields(Event, State, Required)
    end.

validate_required_fields(Event, State, Required) ->
    case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
        false ->
            {error, missing_required_field};
        true ->
            EventId = maps:get(event_id, Event),
            IdemKey = maps:get(idempotency_key, Event),
            Partition = maps:get(partition_key, Event),
            SchemaVersion = maps:get(schema_version, Event),
            EventType = maps:get(event_type, Event),
            Payload = maps:get(payload, Event),
            Valid =
                is_binary(EventId) andalso byte_size(EventId) > 0 andalso
                is_binary(IdemKey) andalso byte_size(IdemKey) > 0 andalso
                is_binary(Partition) andalso byte_size(Partition) > 0 andalso
                is_integer(SchemaVersion) andalso SchemaVersion > 0 andalso
                is_binary(EventType) andalso byte_size(EventType) > 0 andalso
                is_binary(Payload),
            MaxPayloadBytes = maps:get(max_payload_bytes, State),
            case Valid of
                false ->
                    {error, invalid_event};
                true when byte_size(Payload) > MaxPayloadBytes ->
                    {error, payload_too_large};
                true ->
                    ok
            end
    end.
