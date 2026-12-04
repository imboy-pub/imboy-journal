-module(imboy_journal_machine).
-behaviour(ra_machine).

-export([
    init/1, apply/3, init_aux/1, handle_aux/5, live_indexes/1, overview/1,
    query_event/2, query_partition/3, query_partition_page/4,
    query_consumer/2, validate_event/2
]).

-define(FORMAT_VERSION, 2).

-spec init(map()) -> map().
init(Conf) ->
    #{
        format_version => ?FORMAT_VERSION,
        name => maps:get(name, Conf),
        max_events => maps:get(max_events, Conf, 100000),
        max_payload_bytes => maps:get(max_payload_bytes, Conf, 1048576),
        max_total_payload_bytes => maps:get(max_total_payload_bytes, Conf, 268435456),
        max_read_page_size => maps:get(max_read_page_size, Conf, 1000),
        max_read_bytes => maps:get(max_read_bytes, Conf, 4194304),
        max_dedup_entries => maps:get(max_dedup_entries, Conf, 1000000),
        max_partitions => maps:get(max_partitions, Conf, 100000),
        max_compact_batch => maps:get(max_compact_batch, Conf, 1000),
        count => 0,
        payload_bytes => 0,
        last_seq => 0,
        released_seq => 0,
        events => #{},
        idempotency => #{},
        dedup => #{},
        sequence_index => #{},
        partition_seq => #{},
        partition_released => #{},
        partition_index => #{},
        consumers => maps:from_list([
            {Name, 0} || Name <- maps:get(required_consumers, Conf, [])
        ])
    }.

-spec apply(map(), term(), map()) -> {map(), term()} | {map(), term(), list()}.
apply(Meta, Command, #{format_version := ?FORMAT_VERSION} = State) ->
    apply_command(Meta, Command, State);
apply(_Meta, _Command, State) ->
    %% A prototype v1 snapshot/log needs an explicit migration. Never silently
    %% reinterpret accepted records under the stricter v2 input/capacity rules.
    {State, {error, {unsupported_storage_format, maps:get(format_version, State, 1)}}}.

apply_command(_Meta, {append, _LegacyEvent}, State) ->
    {State#{format_version => 1}, {error, {unsupported_storage_format, 1}}};
apply_command(#{index := Index}, {append_v2, Event}, State)
    when is_integer(Index), Index > 0, is_map(Event) ->
    case validate_event(Event, State) of
        ok -> append_event(Index, Event, State);
        {error, _} = Error -> {State, Error}
    end;
apply_command(_Meta, {register_consumer, Name}, State) ->
    register_consumer(Name, State);
apply_command(_Meta, {ack_consumer, Name, Sequence}, State) ->
    acknowledge_consumer(Name, Sequence, State);
apply_command(#{index := Index}, {compact, ThroughSeq}, State) ->
    compact(Index, ThroughSeq, State);
apply_command(#{index := Index}, snapshot, State) ->
    {State, ok, snapshot_effects(Index, State)};
apply_command(_Meta, _Command, State) ->
    {State, {error, unsupported_command}}.

append_event(Index, Event, State) ->
    EventId = maps:get(event_id, Event),
    IdemKey = maps:get(idempotency_key, Event),
    Fingerprint = fingerprint(Event),
    case maps:find(IdemKey, maps:get(idempotency, State)) of
        {ok, ExistingId} ->
            Existing = maps:get(ExistingId, maps:get(dedup, State)),
            case maps:get(fingerprint, Existing) =:= Fingerprint of
                true -> {State, {ok, duplicate, ExistingId}};
                false -> {State, {error, idempotency_conflict}}
            end;
        error ->
            case maps:is_key(EventId, maps:get(dedup, State)) of
                true -> {State, {error, event_id_conflict}};
                false -> append_new_event(Index, Event, Fingerprint, State)
            end
    end.

append_new_event(Index, Event, Fingerprint, State) ->
    Partition = binary:copy(maps:get(partition_key, Event)),
    Bytes = byte_size(maps:get(payload, Event)),
    case admission(Partition, Bytes, State) of
        {error, _} = Error ->
            {State, Error};
        ok ->
            %% Identifier sub-binaries may reference an entire decoded frame;
            %% detach them before putting compact metadata into long-lived state.
            EventId = binary:copy(maps:get(event_id, Event)),
            IdemKey = binary:copy(maps:get(idempotency_key, Event)),
            PartitionSeqs = maps:get(partition_seq, State),
            PartitionSeq = maps:get(Partition, PartitionSeqs, 0) + 1,
            JournalSeq = maps:get(last_seq, State) + 1,
            Metadata = #{
                event_id => EventId,
                idempotency_key => IdemKey,
                partition_key => Partition,
                event_type => binary:copy(maps:get(event_type, Event)),
                schema_version => maps:get(schema_version, Event),
                partition_seq => PartitionSeq,
                journal_seq => JournalSeq,
                raft_index => Index,
                payload_bytes => Bytes,
                fingerprint => Fingerprint
            },
            PartitionIndex = maps:get(partition_index, State),
            Entries = maps:get(Partition, PartitionIndex, #{}),
            DedupEntry = maps:with([fingerprint, journal_seq, partition_seq, partition_key], Metadata),
            NewState = State#{
                count => maps:get(count, State) + 1,
                payload_bytes => maps:get(payload_bytes, State) + Bytes,
                last_seq => JournalSeq,
                events => maps:put(EventId, Metadata, maps:get(events, State)),
                idempotency => maps:put(IdemKey, EventId, maps:get(idempotency, State)),
                dedup => maps:put(EventId, DedupEntry, maps:get(dedup, State)),
                sequence_index => maps:put(JournalSeq, EventId, maps:get(sequence_index, State)),
                partition_seq => maps:put(Partition, PartitionSeq, PartitionSeqs),
                partition_index => maps:put(Partition, maps:put(PartitionSeq, EventId, Entries), PartitionIndex)
            },
            {NewState, {ok, committed, EventId, Partition, PartitionSeq}}
    end.

admission(Partition, Bytes, State) ->
    Count = maps:get(count, State),
    PayloadBytes = maps:get(payload_bytes, State),
    Dedup = maps:get(dedup, State),
    Partitions = maps:get(partition_seq, State),
    case Count < maps:get(max_events, State) andalso
         PayloadBytes + Bytes =< maps:get(max_total_payload_bytes, State) of
        false -> {error, capacity_exceeded};
        true ->
            case map_size(Dedup) < maps:get(max_dedup_entries, State) of
                false -> {error, dedup_capacity_exceeded};
                true ->
                    case maps:is_key(Partition, Partitions) orelse
                         map_size(Partitions) < maps:get(max_partitions, State) of
                        true -> ok;
                        false -> {error, partition_capacity_exceeded}
                    end
            end
    end.

%% Query callbacks expose metadata only. Payload APIs use consistent_aux and
%% bounded ra_aux log reads; compaction cannot race the serialized selection/read.
-spec query_event(binary(), map()) -> {ok, map()} | error | {error, term()}.
query_event(EventId, #{format_version := ?FORMAT_VERSION} = State) ->
    case maps:find(EventId, maps:get(events, State)) of
        {ok, _} = Found -> Found;
        error ->
            case maps:is_key(EventId, maps:get(dedup, State)) of
                true -> {error, event_released};
                false -> error
            end
    end;
query_event(_EventId, _State) ->
    {error, unsupported_storage_format}.

-spec query_partition(binary(), pos_integer(), map()) -> [map()] | {error, term()}.
query_partition(Partition, FromSeq, State) ->
    case query_partition_page(Partition, FromSeq, maps:get(max_read_page_size, State), State) of
        {error, _} = Error -> Error;
        Entries ->
            Last = maps:get(Partition, maps:get(partition_seq, State), 0),
            case Entries of
                [] -> [];
                _ ->
                    case maps:get(partition_seq, lists:last(Entries)) =:= Last of
                        true -> Entries;
                        false -> {error, use_bounded_read_api}
                    end
            end
    end.

-spec query_partition_page(binary(), pos_integer(), pos_integer(), map()) ->
    [map()] | {error, term()}.
query_partition_page(Partition, FromSeq, Limit, State)
    when is_binary(Partition), is_integer(FromSeq), FromSeq > 0,
         is_integer(Limit), Limit > 0 ->
    Released = maps:get(Partition, maps:get(partition_released, State), 0),
    case Limit =< maps:get(max_read_page_size, State) of
        false -> {error, page_size_exceeded};
        true when FromSeq =< Released -> {error, {cursor_expired, Released + 1}};
        true ->
            Index = maps:get(Partition, maps:get(partition_index, State), #{}),
            LastSequence = maps:get(Partition, maps:get(partition_seq, State), 0),
            read_sequence_range(FromSeq, Limit, maps:get(max_read_bytes, State),
                                LastSequence, Index, maps:get(events, State), [])
    end;
query_partition_page(_Partition, _FromSeq, _Limit, _State) ->
    {error, invalid_page_request}.

query_page(AfterSeq, Limit, State)
    when is_integer(AfterSeq), AfterSeq >= 0, is_integer(Limit), Limit > 0 ->
    Released = maps:get(released_seq, State),
    Last = maps:get(last_seq, State),
    case Limit =< maps:get(max_read_page_size, State) of
        false -> {error, page_size_exceeded};
        true when AfterSeq < Released -> {error, {cursor_expired, Released + 1}};
        true when AfterSeq > Last -> {error, cursor_ahead};
        true ->
            Events = read_sequence_range(AfterSeq + 1, Limit, maps:get(max_read_bytes, State),
                                        Last, maps:get(sequence_index, State), maps:get(events, State), []),
            case Events of
                {error, _} = Error -> Error;
                _ ->
                    Next = case Events of
                        [] -> AfterSeq;
                        _ -> maps:get(journal_seq, lists:last(Events))
                    end,
                    {ok, #{events => Events, next_seq => Next,
                           first_available_seq => Released + 1,
                           last_seq => Last}}
            end
    end;
query_page(_AfterSeq, _Limit, _State) ->
    {error, invalid_page_request}.

read_sequence_range(_Seq, 0, _Bytes, _LastSequence, _Index, _Events, Acc) ->
    lists:reverse(Acc);
read_sequence_range(Seq, _Remaining, _Bytes, LastSequence, _Index, _Events, Acc)
    when Seq > LastSequence ->
    lists:reverse(Acc);
read_sequence_range(Seq, Remaining, Bytes, LastSequence, Index, Events, Acc) ->
    case maps:find(Seq, Index) of
        {ok, EventId} ->
            case maps:find(EventId, Events) of
                {ok, Event} ->
                    EventBytes = maps:get(payload_bytes, Event),
                    case EventBytes =< Bytes of
                        true ->
                            read_sequence_range(Seq + 1, Remaining - 1, Bytes - EventBytes,
                                                LastSequence, Index, Events, [Event | Acc]);
                        false when Acc =:= [] ->
                            {error, read_byte_limit_exceeded};
                        false ->
                            lists:reverse(Acc)
                    end;
                error ->
                    {error, {sequence_metadata_missing, Seq, EventId}}
            end;
        error ->
            %% Never turn an index hole inside the retained range into a
            %% successful short/empty page. Consumers must see corruption.
            {error, {sequence_index_gap, Seq, LastSequence}}
    end.

-spec init_aux(atom()) -> map().
init_aux(_Name) -> #{}.

-spec handle_aux(atom(), term(), term(), map(), ra_aux:internal_state()) -> tuple().
handle_aux(leader, {call, _From}, {admit, Bytes}, Aux, Internal)
    when is_integer(Bytes), Bytes >= 0 ->
    Overhead = application:get_env(imboy_journal, disk_append_overhead_bytes, 4096),
    ClusterName = maps:get(name, ra_aux:machine_state(Internal)),
    Result = case {maps:get(format_version, ra_aux:machine_state(Internal), 1),
                   imboy_journal_cluster:admission_ready(ClusterName),
                   is_integer(Overhead) andalso Overhead >= 0} of
        {?FORMAT_VERSION, false, _} -> {error, member_not_ready};
        {?FORMAT_VERSION, true, true} -> imboy_journal_disk_guard:admit(Bytes + Overhead);
        {?FORMAT_VERSION, true, false} -> {error, invalid_disk_guard_configuration};
        {Format, _, _} -> {error, {unsupported_storage_format, Format}}
    end,
    {reply, Result, Aux, Internal};
handle_aux(leader, {call, _From}, {read, Request}, Aux, Internal)
    ->
    State = ra_aux:machine_state(Internal),
    case maps:get(format_version, State, 1) of
        ?FORMAT_VERSION ->
            Position = {ra_aux:last_applied(Internal), ra_aux:current_term(Internal)},
            {Result, NewInternal} = read_payloads(Request, State, Internal),
            {reply, {read_result, Position, Result}, Aux, NewInternal};
        _ -> {reply, {error, unsupported_storage_format}, Aux, Internal}
    end;
handle_aux(_Role, {call, _From}, _Command, Aux, Internal) ->
    {reply, {error, unavailable}, Aux, Internal};
handle_aux(_Role, cast, _Command, Aux, Internal) ->
    {no_reply, Aux, Internal}.

read_payloads(Request, State, Internal) ->
    {Selection, Shape} = select_read(Request, State),
    case Selection of
        {error, _} = Error -> {Error, Internal};
        error -> {error, Internal};
        [] -> {shape_response(Shape, []), Internal};
        Entries ->
            %% ra_aux:log_fetch/2 is Ra's public callback API. Reads stay on the
            %% quorum-checked leader, are limited by both count and bytes, and
            %% do not rely on leader-only effects from consistent_aux callbacks.
            case fetch_commands(Entries, Internal, []) of
                {ok, Commands, NewInternal} ->
                    case hydrate(Commands, Entries, []) of
                        {ok, Events} -> {shape_response(Shape, Events), NewInternal};
                        {error, _} = Error -> {Error, NewInternal}
                    end;
                {error, NewInternal} -> {{error, journal_integrity_error}, NewInternal}
            end
    end.

fetch_commands([], Internal, Acc) -> {ok, lists:reverse(Acc), Internal};
fetch_commands([#{raft_index := Index} | Entries], Internal, Acc) ->
    case ra_aux:log_fetch(Index, Internal) of
        {{_Term, _Meta, Command}, NewInternal} ->
            fetch_commands(Entries, NewInternal, [Command | Acc]);
        {undefined, NewInternal} -> {error, NewInternal}
    end.

select_read({event, Id}, State) when is_binary(Id) ->
    case query_event(Id, State) of
        {ok, Entry} -> {[Entry], event};
        Other -> {Other, event}
    end;
select_read({partition, Partition, FromSeq, Limit}, State) ->
    {query_partition_page(Partition, FromSeq, Limit, State), partition};
select_read({legacy_partition, Partition, FromSeq}, State) ->
    {query_partition(Partition, FromSeq, State), partition};
select_read({page, AfterSeq, Limit}, State) ->
    case query_page(AfterSeq, Limit, State) of
        {ok, #{events := Entries} = Page} -> {Entries, {page, maps:remove(events, Page)}};
        Error -> {Error, page}
    end;
select_read(_Request, _State) ->
    {{error, invalid_read_request}, invalid}.

shape_response(event, [Event]) -> {ok, Event};
shape_response(partition, Events) -> Events;
shape_response({page, Page}, Events) -> {ok, Page#{events => Events}}.

hydrate([], [], Acc) ->
    {ok, lists:reverse(Acc)};
hydrate([{append_v2, Event} | Commands], [Metadata | Entries], Acc) when is_map(Event) ->
    case fingerprint(Event) =:= maps:get(fingerprint, Metadata) of
        true ->
            Stored = Event#{
                partition_seq => maps:get(partition_seq, Metadata),
                journal_seq => maps:get(journal_seq, Metadata)
            },
            hydrate(Commands, Entries, [Stored | Acc]);
        false -> {error, journal_integrity_error}
    end;
hydrate(_Commands, _Entries, _Acc) ->
    {error, journal_integrity_error}.

-spec query_consumer(binary(), map()) -> {ok, non_neg_integer()} | {error, term()}.
query_consumer(Name, #{format_version := ?FORMAT_VERSION} = State) ->
    case maps:find(Name, maps:get(consumers, State)) of
        {ok, _} = Found -> Found;
        error -> {error, unknown_consumer}
    end;
query_consumer(_Name, _State) ->
    {error, unsupported_storage_format}.

register_consumer(Name, State) ->
    Consumers = maps:get(consumers, State),
    case valid_identifier(Name) of
        false -> {State, {error, invalid_consumer}};
        true ->
            case maps:find(Name, Consumers) of
                {ok, Seq} -> {State, {ok, Seq}};
                error ->
                    case {maps:get(released_seq, State), map_size(Consumers) < 32} of
                        {0, true} -> {State#{consumers => maps:put(binary:copy(Name), 0, Consumers)}, {ok, 0}};
                        {0, false} -> {State, {error, consumer_capacity_exceeded}};
                        _ -> {State, {error, history_already_released}}
                    end
            end
    end.

acknowledge_consumer(Name, Sequence, State) when is_integer(Sequence), Sequence >= 0 ->
    case query_consumer(Name, State) of
        {ok, Previous} ->
            Last = maps:get(last_seq, State),
            case Sequence =< Last of
                false -> {State, {error, checkpoint_ahead}};
                true ->
                    Next = erlang:max(Previous, Sequence),
                    {State#{consumers => maps:put(Name, Next, maps:get(consumers, State))}, {ok, Next}}
            end;
        Error -> {State, Error}
    end;
acknowledge_consumer(_Name, _Sequence, State) ->
    {State, {error, invalid_checkpoint}}.

compact(Index, ThroughSeq, State) when is_integer(ThroughSeq), ThroughSeq >= 0 ->
    Consumers = maps:get(consumers, State),
    Released = maps:get(released_seq, State),
    case map_size(Consumers) of
        0 -> {State, {error, no_required_consumers}};
        _ ->
            SafeThrough = lists:min(maps:values(Consumers)),
            case ThroughSeq =< SafeThrough of
                false -> {State, {error, consumer_lagging}};
                true when ThroughSeq =< Released -> {State, {ok, Released}};
                true ->
                    Target = erlang:min(ThroughSeq, Released + maps:get(max_compact_batch, State)),
                    NewState = retire_range(Released + 1, Target, State),
                    {NewState, {ok, Target}, snapshot_effects(Index, NewState)}
            end
    end;
compact(_Index, _ThroughSeq, State) ->
    {State, {error, invalid_checkpoint}}.

retire_range(Seq, Target, State) when Seq > Target -> State;
retire_range(Seq, Target, State) ->
    EventId = maps:get(Seq, maps:get(sequence_index, State)),
    Event = maps:get(EventId, maps:get(events, State)),
    Partition = maps:get(partition_key, Event),
    PartitionSeq = maps:get(partition_seq, Event),
    PartitionIndex = maps:get(partition_index, State),
    Entries = maps:remove(PartitionSeq, maps:get(Partition, PartitionIndex)),
    NewState = State#{
        count => maps:get(count, State) - 1,
        payload_bytes => maps:get(payload_bytes, State) - maps:get(payload_bytes, Event),
        released_seq => Seq,
        events => maps:remove(EventId, maps:get(events, State)),
        sequence_index => maps:remove(Seq, maps:get(sequence_index, State)),
        partition_index => maps:put(Partition, Entries, PartitionIndex),
        partition_released => maps:put(Partition, PartitionSeq, maps:get(partition_released, State))
    },
    retire_range(Seq + 1, Target, NewState).

snapshot_effects(Index, State) ->
    [{release_cursor, Index, State,
      #{condition => [{written, Index}, no_snapshot_sends]}}].

-spec live_indexes(map()) -> [pos_integer()].
live_indexes(#{format_version := ?FORMAT_VERSION, events := Events}) ->
    lists:sort([maps:get(raft_index, E) || E <- maps:values(Events)]);
live_indexes(_LegacyState) ->
    [].

-spec overview(map()) -> map().
overview(#{format_version := ?FORMAT_VERSION} = State) ->
    #{
        format_version => ?FORMAT_VERSION,
        event_count => maps:get(count, State),
        payload_bytes => maps:get(payload_bytes, State),
        max_events => maps:get(max_events, State),
        max_total_payload_bytes => maps:get(max_total_payload_bytes, State),
        dedup_entries => map_size(maps:get(dedup, State)),
        partitions => map_size(maps:get(partition_seq, State)),
        last_seq => maps:get(last_seq, State),
        released_seq => maps:get(released_seq, State),
        consumer_checkpoints => maps:get(consumers, State)
    };
overview(State) ->
    #{format_version => maps:get(format_version, State, 1), error => unsupported_storage_format}.

-spec validate_event(term(), map()) -> ok | {error, term()}.
validate_event(Event, State) when is_map(Event) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case lists:any(fun(Key) -> maps:is_key(Key, Event) end,
                   [partition_seq, journal_seq, raft_index]) of
        true -> {error, reserved_field};
        false ->
            case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
                false -> {error, missing_required_field};
                true when map_size(Event) =/= 6 -> {error, unknown_field};
                true -> validate_values(Event, State)
            end
    end;
validate_event(_Event, _State) ->
    {error, invalid_event}.

validate_values(#{event_id := Id, idempotency_key := Key, partition_key := Partition,
                  schema_version := Schema, event_type := Type, payload := Payload}, State) ->
    Valid = valid_identifier(Id) andalso valid_identifier(Key) andalso
            valid_identifier(Partition) andalso valid_identifier(Type) andalso is_binary(Payload),
    case Valid of
        false -> {error, invalid_event};
        true when Schema =/= 1 -> {error, unsupported_schema_version};
        true ->
            case byte_size(Payload) =< maps:get(max_payload_bytes, State, 1048576) of
                true -> ok;
                false -> {error, payload_too_large}
            end
    end.

valid_identifier(Value) ->
    is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 256.

fingerprint(Event) ->
    crypto:hash(sha256, term_to_binary(Event, [deterministic])).
