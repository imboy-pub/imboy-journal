-module(imboy_journal_wal_machine).
-behaviour(ra_machine).

-export([
    init/1,
    init_aux/1,
    handle_aux/5,
    version/0,
    apply/3,
    query_event_metadata/2,
    query_partition_metadata/4,
    query_checkpoint/3,
    query_partition_owner/2,
    query_live_indexes/1,
    query_partitions/1,
    live_indexes/1,
    overview/1
]).

-define(DEFAULT_MAX_EVENTS, 100000).
-define(DEFAULT_MAX_PAYLOAD_BYTES, 1048576).
-define(DEFAULT_MAX_READ_PAGE_SIZE, 1000).
-define(DEFAULT_MAX_PENDING_PAYLOAD_BYTES, 1073741824).

%% Ra negotiates the effective version in its log before owner commands can run.
-define(MACHINE_VERSION, 7).
-spec version() -> pos_integer().
version() -> ?MACHINE_VERSION.

-define(MAX_EPOCH, 16#7fffffffffffffff).

%% Prototype state deliberately excludes event payload binaries.
-spec init(map()) -> map().
init(Conf) ->
    #{
        name => maps:get(name, Conf),
        required_consumers => lists:usort(maps:get(required_consumers, Conf, [])),
        max_events => maps:get(max_events, Conf, ?DEFAULT_MAX_EVENTS),
        max_payload_bytes => maps:get(max_payload_bytes, Conf, ?DEFAULT_MAX_PAYLOAD_BYTES),
        max_read_page_size => maps:get(max_read_page_size, Conf, ?DEFAULT_MAX_READ_PAGE_SIZE),
        max_pending_payload_bytes => maps:get(
            max_pending_payload_bytes, Conf, ?DEFAULT_MAX_PENDING_PAYLOAD_BYTES
        ),
        max_dedup_entries => maps:get(max_dedup_entries, Conf, 1000000),
        max_partitions => maps:get(max_partitions, Conf, 100000),
        snapshot_interval => maps:get(snapshot_interval, Conf, 1000),
        pending_count => 0,
        pending_payload_bytes => 0,
        events => #{},
        event_ids => #{},
        idempotency => #{},
        partition_seq => #{},
        partition_index => #{},
        checkpoints => #{},
        reclaimed_through => #{},
        partition_cutovers => #{}
    }.

-spec init_aux(atom()) -> map().
init_aux(_Name) -> #{}.

-spec handle_aux(atom(), term(), term(), map(), ra_aux:internal_state()) -> tuple().
handle_aux(leader, {call, _From}, {admit, Bytes}, Aux, Internal)
    when is_integer(Bytes), Bytes >= 0 ->
    Overhead = application:get_env(imboy_journal, disk_append_overhead_bytes, 4096),
    ClusterName = maps:get(name, ra_aux:machine_state(Internal)),
    Result = case {imboy_journal_cluster:admission_ready(ClusterName),
                   is_integer(Overhead) andalso Overhead >= 0} of
        {false, _} -> {error, member_not_ready};
        {true, true} -> imboy_journal_disk_guard:admit(Bytes + Overhead);
        {true, false} -> {error, invalid_disk_guard_configuration}
    end,
    {reply, Result, Aux, Internal};
handle_aux(_Role, {call, _From}, _Command, Aux, Internal) ->
    {reply, {error, unavailable}, Aux, Internal};
handle_aux(_Role, cast, _Command, Aux, Internal) ->
    {no_reply, Aux, Internal}.

-spec apply(map(), term(), map()) -> {map(), term()} | {map(), term(), list()}.
apply(#{machine_version := V}, {machine_version, Old, V}, State)
    when is_integer(Old), Old >= 0, Old < V, V =< ?MACHINE_VERSION ->
    {State, ok};
apply(Meta, {append, Event}, State) when is_map(Event) ->
    append_with_owner(Meta, unowned, Event, State);
apply(#{machine_version := V} = Meta, {append_if_owner, Epoch, Event}, State)
    when V >= 1, is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH, is_map(Event) ->
    append_with_owner(Meta, {active, Epoch}, Event, State);
apply(#{machine_version := V}, {append_if_owner, _, _}, State) when V >= 1 ->
    {State, {error, invalid_owner_append}};
apply(#{machine_version := V}, {transition_partition_owner, Partition, From, To}, State)
    when V >= 1, is_binary(Partition), byte_size(Partition) > 0 ->
    transition_owner(Partition, From, To, State);
apply(#{machine_version := V}, {transition_partition_owner, _, _, _}, State) when V >= 1 ->
    {State, {error, invalid_owner_transition}};
apply(#{machine_version := V} = Meta, {partition_owner, Partition}, State) when V >= 4 ->
    control_result(Meta, {State, query_partition_owner(Partition, State)});
apply(#{machine_version := V} = Meta,
      {activate_partition_cutover, Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater},
      State)
    when V >= 6 ->
    control_result(Meta, activate_partition_cutover(
        Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater, State
    ));
apply(#{machine_version := V} = Meta, {partition_cutover, Partition}, State) when V >= 6 ->
    control_result(Meta, {State, query_partition_cutover(Partition, State)});
apply(#{machine_version := V} = Meta,
      {append_if_owner_and_lease, Epoch, Proof, Event}, State)
    when V >= 5, is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_map(Proof), is_map(Event) ->
    append_if_owner_and_lease(Meta, Epoch, Proof, Event, State);
apply(#{machine_version := V}, {append_if_owner_and_lease, _, _, _}, State)
    when V >= 5 ->
    {State, {error, invalid_owner_lease_append}};
apply(#{machine_version := V} = Meta, {set_lease_fence, Key, Version, Status}, State) when V >= 2 ->
    control_result(Meta, imboy_journal_lease:publish(Key, Version, Status, State));
apply(#{machine_version := V} = Meta, {protect_partition, P, Tenant}, State) when V >= 2 ->
    control_result(Meta, imboy_journal_lease:protect(P, Tenant, State));
apply(#{machine_version := V} = Meta, {current_lease_versions, Aud, Identity}, State) when V >= 2 ->
    control_result(Meta, {State, imboy_journal_lease:current_versions(Aud, Identity, State)});
apply(#{machine_version := V} = Meta, {check_lease, Aud, Proof}, State) when V >= 2 ->
    control_result(Meta, {State, imboy_journal_lease:check(Aud, Proof, Meta, State)});
apply(#{machine_version := V} = Meta, {ensure_lease_versions, Aud, Identity}, State) when V >= 7 ->
    control_result(Meta, imboy_journal_lease:ensure_versions(Aud, Identity, State));
apply(_Meta, {read_partition_page, Partition, FromSeq, Limit, ReplyTo, Ref}, State) ->
    read_partition_page(_Meta, Partition, FromSeq, Limit, ReplyTo, Ref, State);
apply(Meta, {read_event, EventId, ReplyTo, Ref}, State) ->
    read_event(Meta, EventId, ReplyTo, Ref, State);
apply(Meta, {checkpoint, ConsumerId, Partition, ThroughSeq}, State) ->
    checkpoint(Meta, ConsumerId, Partition, ThroughSeq, State);
apply(#{index := Index}, snapshot, State) ->
    {State, ok, [{release_cursor, Index, State}]};
apply(_Meta, _Command, State) ->
    {State, {error, unsupported_command}}.

%% Heartbeats and control-only workloads also need release-cursor opportunities.
%% The business sequence and machine state remain unchanged by read checks.
control_result(#{index := Index}, {State, Reply}) ->
    case Index rem maps:get(snapshot_interval, State, 1000) of
        0 -> {State, Reply, [{release_cursor, Index, State}]};
        _ -> {State, Reply}
    end.

append_if_owner_and_lease(Meta, Epoch, Proof, Event, State) ->
    Partition = maps:get(partition_key, Event, undefined),
    Tenant = maps:get(tenant, Proof, undefined),
    Actor = maps:get(actor, Proof, undefined),
    Subject = maps:get(subject, Proof, undefined),
    ExpectedPartition = case is_integer(Actor) andalso Actor > 0 andalso
                             is_integer(Subject) andalso Subject > 0 andalso Actor =/= Subject of
        true -> iolist_to_binary([
            <<"c2c:">>, integer_to_binary(min(Actor, Subject)), <<":">>,
            integer_to_binary(max(Actor, Subject))
        ]);
        false -> undefined
    end,
    IdentityMatches =
        imboy_journal_lease:valid_proof(c2c_send, Proof) andalso
        maps:get(event_type, Event, undefined) =:= <<"message.c2c.accepted">> andalso
        maps:get(producer_id, Event, undefined) =:= integer_to_binary(Actor) andalso
        Partition =:= ExpectedPartition,
    Owners = maps:get(partition_owners, State, #{}),
    Bindings = maps:get(lease_partitions, State, #{}),
    Owner = maps:get(Partition, Owners, {undefined, unowned}),
    Binding = maps:get(Partition, Bindings, undefined),
    case IdentityMatches of
        false ->
            {State, {error, lease_event_identity_mismatch}};
        true ->
            case Owner of
                {_From, {active, Epoch}} ->
                    case Binding =:= Tenant andalso is_binary(Tenant) andalso byte_size(Tenant) > 0 of
                        false ->
                            {State, {error, lease_partition_binding_mismatch}};
                        true ->
                            case validate_event(Event, State) of
                                {error, _} = Error ->
                                    {State, Error};
                                ok ->
                                    %% A retry of an already committed identical event only
                                    %% recovers its original receipt; it does not perform a new
                                    %% authorized send. Keep owner/identity checks above, then
                                    %% let the idempotency fingerprint decide exact match.
                                    IdemKey = maps:get(idempotency_key, Event),
                                    case maps:is_key(IdemKey, maps:get(idempotency, State)) of
                                        true ->
                                            append_event(Meta, Event, State);
                                        false ->
                                            case imboy_journal_lease:check(c2c_send, Proof, Meta, State) of
                                                ok -> append_event(Meta, Event, State);
                                                {error, _} = LeaseError -> {State, LeaseError}
                                            end
                                    end
                            end
                    end;
                {_From, {active, _OtherEpoch}} ->
                    {State, {error, partition_owner_mismatch}};
                _ ->
                    {State, {error, partition_owner_mismatch}}
            end
    end.

append_with_owner(Meta, Expected, Event, State) ->
    case imboy_journal_lease:protected(maps:get(partition_key, Event, undefined), State) of
        true -> {State, {error, authorization_required}};
        false -> append_owned(Meta, Expected, Event, State)
    end.

append_owned(Meta, Expected, Event, State) ->
    case validate_event(Event, State) of
        ok ->
            Partition = maps:get(partition_key, Event),
            Owners = maps:get(partition_owners, State, #{}),
            case maps:get(Partition, Owners, {undefined, unowned}) of
                {_From, Expected} ->
                    append_event(Meta, Event, State);
                _ ->
                    {State, {error, partition_owner_mismatch}}
            end;
        {error, _} = Error ->
            {State, Error}
    end.

transition_owner(Partition, From, To, State) ->
    Owners = maps:get(partition_owners, State, #{}),
    case valid_transition(From, To) of
        false ->
            {State, {error, invalid_owner_transition}};
        true ->
            case maps:get(Partition, Owners, {undefined, unowned}) of
                {From, To} ->
                    {State, {ok, To}};
                {_, From} ->
                    NextOwners = Owners#{Partition => {From, To}},
                    {State#{partition_owners => NextOwners}, {ok, To}};
                _ ->
                    {State, {error, partition_owner_mismatch}}
            end
    end.

valid_transition(unowned, {active, Epoch}) ->
    valid_epoch(Epoch);
valid_transition({active, Epoch}, {retired, Epoch}) ->
    valid_epoch(Epoch);
valid_transition({retired, Old}, {active, New}) ->
    valid_epoch(Old) andalso valid_epoch(New) andalso New > Old;
valid_transition(_, _) ->
    false.

valid_epoch(Epoch) -> is_integer(Epoch) andalso Epoch > 0 andalso Epoch =< ?MAX_EPOCH.

read_event(_Meta, EventId, ReplyTo, Ref, State)
    when is_binary(EventId), is_pid(ReplyTo), is_reference(Ref) ->
    case maps:find(EventId, maps:get(events, State)) of
        error ->
            {State, {error, not_found}};
        {ok, Metadata} ->
            RaIndex = maps:get(raft_index, Metadata),
            Effect = {log, [RaIndex],
                fun(Commands) ->
                    Result = case decode_append_commands(Commands, [
                        {maps:get(partition_seq, Metadata), EventId}
                    ]) of
                        {ok, [Event]} -> {ok, Event};
                        {ok, _} -> {error, wal_event_unavailable};
                        {error, _} = Error -> Error
                    end,
                    [{send_msg, ReplyTo, {imboy_journal_wal_reply, Ref, Result}}]
                end},
            {State, {ok, read_accepted}, [Effect]}
    end;
read_event(_Meta, _EventId, _ReplyTo, _Ref, State) ->
    {State, {error, invalid_event_id}}.

append_event(Meta, Event, State) ->
    EventId = maps:get(event_id, Event),
    Key = maps:get(idempotency_key, Event),
    Version = maps:get(machine_version, Meta, 0),
    case maps:find(Key, maps:get(idempotency, State)) of
        {ok, Tombstone} ->
            {State, check_tombstone(Version, Event, Tombstone, State)};
        error ->
            case maps:is_key(EventId, maps:get(event_ids, State)) of
                true -> {State, {error, event_id_conflict}};
                false -> append_new_event(Meta, Event, Version, State)
            end
    end.

check_tombstone(V, #{event_id := Id, partition_key := P} = Event, {Id, Hash, P, Seq}, _State) ->
    compare_fingerprint(V, Event, Hash, {ok, duplicate, Id, P, Seq});
check_tombstone(V, #{event_id := Id} = Event, {Id, Hash}, State) ->
    %% Snapshots from before sequence tombstones can still have live metadata.
    Match = case maps:find(Id, maps:get(events, State)) of
        {ok, #{partition_key := P, partition_seq := Seq}} -> {ok, duplicate, Id, P, Seq};
        error -> {error, duplicate_sequence_unavailable}
    end,
    compare_fingerprint(V, Event, Hash, Match);
check_tombstone(_V, _Event, _DifferentIdentity, _State) ->
    {error, idempotency_conflict}.

compare_fingerprint(_V, Event, {canonical_etf_v1, Hash}, Match) ->
    case canonical_hash(Event) =:= Hash of
        true -> Match;
        false -> {error, idempotency_conflict}
    end;
compare_fingerprint(V, Event, LegacyHash, Match) ->
    case crypto:hash(sha256, term_to_binary(Event)) =:= LegacyHash of
        true -> Match;
        false when V >= 3 -> {error, legacy_idempotency_unverified};
        false -> {error, idempotency_conflict}
    end.

canonical_hash(Event) ->
    crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])).

new_fingerprint(V, Event) when V >= 3 ->
    Hash = canonical_hash(Event),
    {Hash, {canonical_etf_v1, Hash}};
new_fingerprint(_V, Event) ->
    Hash = crypto:hash(sha256, term_to_binary(Event)),
    {Hash, Hash}.

append_new_event(#{index := RaftIndex}, Event, Version, State) ->
    PendingCount = maps:get(pending_count, State),
    PendingBytes = maps:get(pending_payload_bytes, State),
    MaxEvents = maps:get(max_events, State),
    Payload = maps:get(payload, Event),
    PayloadBytes = byte_size(Payload),
    MaxPendingBytes = maps:get(max_pending_payload_bytes, State),
    Idempotency = maps:get(idempotency, State),
    Partition = maps:get(partition_key, Event),
    PartitionSeqs = maps:get(partition_seq, State),
    DedupFull = map_size(Idempotency) >= maps:get(max_dedup_entries, State, 1000000),
    NewPartition = not maps:is_key(Partition, PartitionSeqs),
    PartitionFull = NewPartition andalso
        map_size(PartitionSeqs) >= maps:get(max_partitions, State, 100000),
    case {PendingCount >= MaxEvents,
          PendingBytes + PayloadBytes =< MaxPendingBytes,
          DedupFull, PartitionFull} of
        {true, _, _, _} ->
            {State, {error, {capacity_exceeded, event_count}}};
        {false, false, _, _} ->
            {State, {error, {capacity_exceeded, payload_bytes}}};
        {false, true, true, _} ->
            {State, {error, dedup_capacity_exceeded}};
        {false, true, false, true} ->
            {State, {error, partition_capacity_exceeded}};
        {false, true, false, false} ->
            Seqs = maps:get(partition_seq, State),
            Seq = maps:get(Partition, Seqs, 0) + 1,
            EventId = maps:get(event_id, Event),
            IdemKey = maps:get(idempotency_key, Event),
            {EventHash, Fingerprint} = new_fingerprint(Version, Event),
            Metadata = (maps:without([payload], Event))#{
                partition_seq => Seq,
                raft_index => RaftIndex,
                payload_bytes => PayloadBytes,
                payload_sha256 => EventHash
            },
            Events = maps:put(EventId, Metadata, maps:get(events, State)),
            EventIds = maps:put(EventId, EventHash, maps:get(event_ids, State)),
            UpdatedIdempotency = maps:put(
                IdemKey, {EventId, Fingerprint, Partition, Seq}, Idempotency
            ),
            PartitionIndex = maps:get(partition_index, State),
            PartitionEntries = maps:get(Partition, PartitionIndex, gb_trees:empty()),
            UpdatedEntries = gb_trees:insert(Seq, {EventId, RaftIndex}, PartitionEntries),
            State1 = State#{
                pending_count => PendingCount + 1,
                pending_payload_bytes => PendingBytes + PayloadBytes,
                events => Events,
                event_ids => EventIds,
                idempotency => UpdatedIdempotency,
                partition_seq => maps:put(Partition, Seq, Seqs),
                partition_index => maps:put(Partition, UpdatedEntries, PartitionIndex)
            },
            maybe_release_cursor(
                RaftIndex, State1, {ok, committed, EventId, Partition, Seq}
            )
    end.

maybe_release_cursor(RaftIndex, State, Reply) ->
    Interval = maps:get(snapshot_interval, State, 1000),
    case maps:get(pending_count, State) rem Interval of
        0 ->
            {State, Reply, [{release_cursor, RaftIndex, State}]};
        _ ->
            {State, Reply}
    end.


read_partition_page(_Meta, Partition, FromSeq, Limit, ReplyTo, Ref, State)
    when is_binary(Partition), is_integer(FromSeq), FromSeq > 0,
         is_integer(Limit), Limit > 0 ->
    MaxPageSize = maps:get(max_read_page_size, State),
    case Limit =< MaxPageSize of
        false ->
            {State, {error, page_size_exceeded}};
        true ->
            ReclaimedThrough = maps:get(
                Partition, maps:get(reclaimed_through, State, #{}), 0
            ),
            case FromSeq =< ReclaimedThrough of
                true ->
                    {State, {error, {sequence_reclaimed, ReclaimedThrough}}};
                false ->
                    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
                    Events = maps:get(events, State),
                    MaxSeq = maps:get(Partition, maps:get(partition_seq, State), 0),
                    case page_entries(FromSeq, Limit, MaxSeq, Index, Events, []) of
                        {error, _} = Error ->
                            {State, Error};
                        {ok, []} ->
                            {State, {ok, []}};
                        {ok, Entries} ->
                            RaIndexes = [RaIndex || {_Seq, _EventId, RaIndex} <- Entries],
                            EventPositions = [{Seq, EventId} || {Seq, EventId, _RaIndex} <- Entries],
                            Effect = {log, RaIndexes,
                                fun(Commands) ->
                                    Result = case decode_append_commands(Commands, EventPositions) of
                                        {ok, PayloadEvents} -> {ok, PayloadEvents};
                                        {error, _} = Error -> Error
                                    end,
                                    [{send_msg, ReplyTo,
                                      {imboy_journal_wal_reply, Ref, Result}}]
                                end},
                            {State, {ok, read_accepted}, [Effect]}
                    end
            end
    end;
read_partition_page(_Meta, _Partition, _FromSeq, _Limit, _ReplyTo, _Ref, State) ->
    {State, {error, invalid_page_request}}.

page_entries(_Seq, 0, _MaxSeq, _Index, _Events, Acc) ->
    {ok, lists:reverse(Acc)};
page_entries(Seq, _Remaining, MaxSeq, _Index, _Events, Acc) when Seq > MaxSeq ->
    {ok, lists:reverse(Acc)};
page_entries(Seq, Remaining, MaxSeq, Index, Events, Acc) ->
    case gb_trees:lookup(Seq, Index) of
        {value, {EventId, RaIndex}} ->
            case maps:is_key(EventId, Events) of
                true ->
                    page_entries(Seq + 1, Remaining - 1, MaxSeq, Index, Events,
                                 [{Seq, EventId, RaIndex} | Acc]);
                false ->
                    {error, {sequence_metadata_missing, Seq, EventId}}
            end;
        none ->
            {error, {sequence_index_gap, Seq, MaxSeq}};
        error ->
            {error, {sequence_index_error, Seq}}
    end.

decode_append_commands(Commands, EventPositions) when length(Commands) =:= length(EventPositions) ->
    decode_append_commands(Commands, EventPositions, []);
decode_append_commands(_Commands, _EventPositions) ->
    {error, wal_log_entry_count_mismatch}.

decode_append_commands([], [], Acc) ->
    {ok, lists:reverse(Acc)};
decode_append_commands(
    [{append, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_if_owner, Epoch, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_if_owner_and_lease, Epoch, Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH, is_map(Proof) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(_Commands, _Positions, _Acc) ->
    {error, wal_log_entry_identity_mismatch}.

checkpoint(Meta, ConsumerId, Partition, ThroughSeq, State)
    when is_binary(ConsumerId), is_binary(Partition),
         is_integer(ThroughSeq), ThroughSeq >= 0 ->
    Required = maps:get(required_consumers, State),
    case lists:member(ConsumerId, Required) of
        false ->
            {State, {error, unknown_consumer}};
        true ->
            Current = maps:get({ConsumerId, Partition}, maps:get(checkpoints, State), 0),
            MaxSeq = maps:get(Partition, maps:get(partition_seq, State), 0),
            case ThroughSeq >= Current andalso ThroughSeq =< MaxSeq of
                false ->
                    {State, {error, invalid_checkpoint}};
                true ->
                    Checkpoints = maps:put(
                        {ConsumerId, Partition}, ThroughSeq, maps:get(checkpoints, State)
                    ),
                    State1 = State#{checkpoints => Checkpoints},
                    {State2, Reclaimed} = reclaim_partition(Partition, State1),
                    Effects = case Reclaimed of
                        true -> [{release_cursor, maps:get(index, Meta), State2}];
                        false -> []
                    end,
                    {State2, {ok, checkpointed, ThroughSeq}, Effects}
            end
    end;
checkpoint(_Meta, _ConsumerId, _Partition, _ThroughSeq, State) ->
    {State, {error, invalid_checkpoint}}.

reclaim_partition(Partition, State) ->
    Required = maps:get(required_consumers, State),
    case Required of
        [] ->
            {State, false};
        _ ->
            Checkpoints = maps:get(checkpoints, State),
            Values = [maps:get({Consumer, Partition}, Checkpoints, 0) || Consumer <- Required],
            SafeThrough = lists:min(Values),
            reclaim_through(Partition, SafeThrough, State)
    end.

reclaim_through(_Partition, 0, State) ->
    {State, false};
reclaim_through(Partition, ThroughSeq, State) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    Events0 = maps:get(events, State),
    {Index1, Events1, CountRemoved, BytesRemoved} =
        reclaim_index_through(ThroughSeq, Index, Events0, 0, 0),
    PartitionIndex0 = maps:get(partition_index, State),
    PartitionIndex1 = case gb_trees:is_empty(Index1) of
        true -> maps:remove(Partition, PartitionIndex0);
        false -> maps:put(Partition, Index1, PartitionIndex0)
    end,
    Reclaimed0 = maps:get(reclaimed_through, State, #{}),
    Reclaimed1 = maps:update_with(
        Partition, fun(Current) -> erlang:max(Current, ThroughSeq) end,
        ThroughSeq, Reclaimed0
    ),
    {State#{
        events => Events1,
        partition_index => PartitionIndex1,
        reclaimed_through => Reclaimed1,
        pending_count => maps:get(pending_count, State) - CountRemoved,
        pending_payload_bytes => maps:get(pending_payload_bytes, State) - BytesRemoved
    }, CountRemoved > 0}.

reclaim_index_through(ThroughSeq, Index, Events, Count, Bytes) ->
    case gb_trees:is_empty(Index) of
        true ->
            {Index, Events, Count, Bytes};
        false ->
            {SmallestSeq, _} = gb_trees:smallest(Index),
            case SmallestSeq =< ThroughSeq of
                false ->
                    {Index, Events, Count, Bytes};
                true ->
                    {_Seq, {EventId, _RaIndex}, Index1} = gb_trees:take_smallest(Index),
                    case maps:take(EventId, Events) of
                        {Metadata, Events1} ->
                            reclaim_index_through(
                                ThroughSeq,
                                Index1,
                                Events1,
                                Count + 1,
                                Bytes + maps:get(payload_bytes, Metadata)
                            );
                        error ->
                            reclaim_index_through(ThroughSeq, Index1, Events, Count, Bytes)
                    end
            end
    end.

-spec query_event_metadata(binary(), map()) -> {ok, map()} | error.
query_event_metadata(EventId, State) ->
    maps:find(EventId, maps:get(events, State)).

query_live_indexes(State) ->
    live_indexes(State).

-spec query_checkpoint(binary(), binary(), map()) -> non_neg_integer().
query_checkpoint(ConsumerId, Partition, State) ->
    maps:get({ConsumerId, Partition}, maps:get(checkpoints, State), 0).

-spec query_partition_metadata(binary(), pos_integer(), pos_integer(), map()) ->
    [map()] | {error, {sequence_index_gap, pos_integer(), non_neg_integer()} |
                    {sequence_metadata_missing, pos_integer(), binary()} |
                    {sequence_index_error, pos_integer()}}.
query_partition_metadata(Partition, FromSeq, Limit, State) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    Events = maps:get(events, State),
    MaxSeq = maps:get(Partition, maps:get(partition_seq, State), 0),
    %% This diagnostic lists retained metadata. A missing index above the
    %% retention watermark still indicates corruption.
    Reclaimed = maps:get(Partition, maps:get(reclaimed_through, State, #{}), 0),
    case page_entries(max(FromSeq, Reclaimed + 1), Limit, MaxSeq, Index, Events, []) of
        {ok, Entries} ->
            [maps:get(EventId, Events) || {_Seq, EventId, _RaIndex} <- Entries];
        {error, _} = Error -> Error
    end.

-spec live_indexes(map()) -> [non_neg_integer()].
live_indexes(State) ->
    lists:sort(lists:usort([
        RaIndex
     || Entries <- maps:values(maps:get(partition_index, State)),
        {_Seq, {_EventId, RaIndex}} <- gb_trees:to_list(Entries)
    ])).

%% Ownership is part of committed Ra state, not a PostgreSQL lookup.
-spec query_partition_owner(binary(), map()) ->
    {ok, unowned | {active | retired, pos_integer()}} | {error, term()}.
query_partition_owner(Partition, State)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    case maps:find(Partition, maps:get(partition_owners, State, #{})) of
        {ok, {_From, Owner}} -> {ok, Owner};
        error -> {ok, unowned}
    end;
query_partition_owner(_, _) ->
    {error, invalid_partition_key}.

-spec activate_partition_cutover(binary(), binary(), pos_integer(), pos_integer(),
                                  pos_integer(), non_neg_integer(), map()) ->
    {map(), {ok, map()} | {error, atom()}}.
activate_partition_cutover(Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater, State)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256,
         is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_integer(Epoch), Epoch > 0, is_integer(JournalStart), JournalStart > 0,
         is_integer(ConvStart), ConvStart > 0,
         is_integer(LegacyHighWater), LegacyHighWater >= 0 ->
    Mapping = #{
        partition_key => Partition,
        tenant => Tenant,
        cutover_epoch => Epoch,
        journal_start_seq => JournalStart,
        conv_start_seq => ConvStart,
        legacy_high_water_seq => LegacyHighWater
    },
    Cutovers = maps:get(partition_cutovers, State, #{}),
    case maps:find(Partition, Cutovers) of
        {ok, Mapping} ->
            {State, {ok, Mapping}};
        {ok, _Other} ->
            {State, {error, cutover_mapping_conflict}};
        error ->
            activate_new_cutover(Mapping, State)
    end;
activate_partition_cutover(_, _, _, _, _, _, State) ->
    {State, {error, invalid_cutover_mapping}}.

activate_new_cutover(#{partition_key := Partition, tenant := Tenant,
                       cutover_epoch := Epoch, journal_start_seq := JournalStart,
                       conv_start_seq := ConvStart, legacy_high_water_seq := HighWater} = Mapping,
                    State) ->
    CurrentJournalSeq = maps:get(Partition, maps:get(partition_seq, State, #{}), 0),
    case JournalStart =:= CurrentJournalSeq + 1 andalso ConvStart =:= HighWater + 1 of
        false ->
            {State, {error, invalid_cutover_sequence_origin}};
        true ->
            case imboy_journal_lease:protect(Partition, Tenant, State) of
                {State1, ok} ->
                    Owners = maps:get(partition_owners, State1, #{}),
                    Current = maps:get(Partition, Owners, {undefined, unowned}),
                    Transition = case Current of
                        {undefined, unowned} ->
                            transition_owner(Partition, unowned, {active, Epoch}, State1);
                        {_From, {retired, OldEpoch}} when Epoch > OldEpoch ->
                            transition_owner(
                                Partition, {retired, OldEpoch}, {active, Epoch}, State1
                            );
                        {_From, {active, Epoch}} ->
                            {State1, {error, cutover_mapping_missing}};
                        _ ->
                            {State1, {error, partition_owner_mismatch}}
                    end,
                    case Transition of
                        {State2, {ok, _}} ->
                            Next = maps:get(partition_cutovers, State2, #{}),
                            {State2#{partition_cutovers => Next#{Partition => Mapping}},
                             {ok, Mapping}};
                        {_State2, {error, _} = Error} ->
                            {State, Error}
                    end;
                {State1, {error, _} = Error} ->
                    {State1, Error}
            end
    end.

-spec query_partition_cutover(binary(), map()) -> {ok, map() | unowned} | {error, atom()}.
query_partition_cutover(Partition, State)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    case maps:find(Partition, maps:get(partition_cutovers, State, #{})) of
        {ok, Mapping} ->
            ExpectedEpoch = maps:get(cutover_epoch, Mapping),
            case maps:get(Partition, maps:get(partition_owners, State, #{}), undefined) of
                {_From, {active, ExpectedEpoch}} ->
                    {ok, Mapping};
                _ ->
                    {error, partition_owner_mismatch}
            end;
        error ->
            {ok, unowned}
    end;
query_partition_cutover(_, _) ->
    {error, invalid_partition_key}.

-spec query_partitions(map()) -> [{binary(), non_neg_integer()}].
query_partitions(State) ->
    lists:sort(maps:to_list(maps:get(partition_seq, State))).

-spec overview(map()) -> map().
overview(State) ->
    #{
        pending_count => maps:get(pending_count, State),
        pending_payload_bytes => maps:get(pending_payload_bytes, State),
        max_pending_payload_bytes => maps:get(max_pending_payload_bytes, State),
        retained_events => map_size(maps:get(events, State)),
        partitions => map_size(maps:get(partition_seq, State)),
        required_consumers => maps:get(required_consumers, State)
    }.

validate_event(Event, _State) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case maps:is_key(partition_seq, Event) orelse maps:is_key(raft_index, Event) of
        true -> {error, reserved_field};
        false ->
            case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
                false -> {error, missing_required_field};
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
                    MaxPayloadBytes = maps:get(max_payload_bytes, _State),
                    case Valid of
                        false -> {error, invalid_event};
                        true when byte_size(Payload) > MaxPayloadBytes ->
                            {error, payload_too_large};
                        true -> ok
                    end
            end
    end.
