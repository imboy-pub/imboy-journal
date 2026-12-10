-module(imboy_journal_wal_machine).
-behaviour(ra_machine).

-export([
    init/1,
    init_aux/1,
    handle_aux/5,
    version/0,
    apply/3,
    tick/2,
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
-define(MACHINE_VERSION, 29).
-define(C2C_REPLAY_WINDOW_MS, 3600000).
-define(C2G_REPLAY_WINDOW_MS, 3600000).
-define(RTC_RECLAIM_LIMIT, 128).
-define(RTC_RECLAIM_GRACE_MS, 35001).
-define(RTC_CALL_EVENTS_MAX, 257).
-define(RTC_MAX_PAYLOAD, 1024).
-define(RTC_BUDGET_DIVISOR, 10).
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
        partition_cutovers => #{},
        group_conv_seq => #{}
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
    when is_integer(Old), Old >= 0, Old < 23, (V =:= 23 orelse V =:= 24) ->
    Groups = maps:get(partition_index, State),
    Scheduled = maps:fold(fun(Partition, _Index, Acc) -> schedule_group_reclaim(Partition, Acc) end,
        State, Groups),
    case V of
        23 -> {Scheduled, ok};
        24 -> {backfill_group_action_targets(Scheduled), ok}
    end;
apply(#{machine_version := 24}, {machine_version, Old, 24}, State) when Old =:= 23 ->
    {backfill_group_action_targets(State), ok};
apply(#{machine_version := V}, {machine_version, Old, V}, State)
    when (V =:= 28 orelse V =:= 29), is_integer(Old), Old >= 0, Old < 28 ->
    {backfill_group_conv_seq(State), ok};
apply(#{machine_version := V}, {machine_version, Old, V}, State)
    when is_integer(Old), Old >= 0, Old < V, V =< ?MACHINE_VERSION ->
    {State, ok};
apply(Meta, {append, Event}, State) when is_map(Event) ->
    append_with_owner(Meta, unowned, Event, State);
apply(#{machine_version := V} = Meta, {append_if_sequence, ExpectedSeq, Event}, State)
    when V >= 10, is_integer(ExpectedSeq), ExpectedSeq >= 0, is_map(Event) ->
    Partition = maps:get(partition_key, Event, undefined),
    case maps:get(Partition, maps:get(partition_seq, State), 0) of
        ExpectedSeq -> append_with_owner(Meta, unowned, Event, State);
        _ -> {State, {error, partition_sequence_mismatch}}
    end;
apply(#{machine_version := V} = Meta, {append_rtc_signal, ExpectedSeq, Proof, Event}, State)
    when V >= 10, is_integer(ExpectedSeq), ExpectedSeq >= 0, is_map(Proof), is_map(Event) ->
    append_rtc_signal(Meta, ExpectedSeq, Proof, Event, State);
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
apply(#{machine_version := V} = Meta, {check_rtc_delivery_leases, Sender, Recipient, Sequence}, State)
    when V >= 11, is_integer(Sequence), Sequence > 0 ->
    control_result(Meta, {State, check_rtc_delivery_leases(Sender, Recipient, Sequence, Meta, State)});
apply(#{machine_version := V} = Meta, {check_rtc_sibling_leases, Winner, Sibling, Sequence}, State)
    when V >= 16, is_integer(Sequence), Sequence > 0 ->
    control_result(Meta, {State, check_rtc_sibling_leases(Winner, Sibling, Sequence, Meta, State)});
apply(#{machine_version := V} = Meta, {check_rtc_sender_at_head, Proof, Sequence}, State)
    when V >= 17, is_integer(Sequence), Sequence > 0 ->
    control_result(Meta, {State, check_rtc_sender_at_head(Proof, Sequence, Meta, State)});
apply(#{machine_version := V} = Meta, {ensure_lease_versions, Aud, Identity}, State) when V >= 7 ->
    control_result(Meta, imboy_journal_lease:ensure_versions(Aud, Identity, State));
apply(#{machine_version := V} = Meta,
      {activate_group_cutover, Group, Tenant, Epoch, HighWater}, State)
    when V >= 8, is_integer(Group), Group > 0, Group =< ?MAX_EPOCH,
         is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(HighWater), HighWater >= 0, HighWater < ?MAX_EPOCH ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    control_result(Meta, activate_partition_cutover(
        Partition, Tenant, Epoch, 1, HighWater + 1, HighWater, State
    ));
apply(#{machine_version := V} = Meta,
      {activate_group_baseline, Group, Tenant, Epoch, HighWater, Members}, State)
    when V >= 8, is_integer(Group), Group > 0, Group =< ?MAX_EPOCH,
         is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(HighWater), HighWater >= 0, HighWater < ?MAX_EPOCH ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case imboy_journal_group_auth:bootstrap(Group, Epoch, Members, State) of
        {WithMembers, ok} ->
            case activate_partition_cutover(Partition, Tenant, Epoch, 1, HighWater + 1, HighWater,
                                            WithMembers) of
                {Activated, {ok, _} = Ok} -> control_result(Meta, {Activated, Ok});
                {_, Error} -> control_result(Meta, {State, Error})
            end;
        {_, Error} ->
            control_result(Meta, {State, Error})
    end;
apply(#{machine_version := V}, {activate_group_baseline, _, _, _, _, _}, State) when V >= 8 ->
    {State, {error, invalid_group_cutover}};
apply(#{machine_version := V}, {activate_group_cutover, _, _, _, _}, State) when V >= 8 ->
    {State, {error, invalid_group_cutover}};
apply(#{machine_version := V} = Meta,
      {set_group_member, Group, Tenant, Epoch, Actor, Member}, State) when V >= 8 ->
    {Updated, Result} = record_group_generation(
        V, Group, Epoch, Actor, Member, State,
        imboy_journal_group_auth:set_member(Group, Tenant, Epoch, Actor, Member, State)
    ),
    control_result(Meta, imboy_journal_s2c_delete:member_transition(
        Meta, Group, Tenant, Epoch, Actor, Member, State, {Updated, Result}
    ));
apply(#{machine_version := V} = Meta,
      {leave_group, Group, Epoch, Version, Proof}, State) when V >= 8 ->
    control_result(Meta, imboy_journal_group_auth:leave(Group, Epoch, Version, Proof, Meta, State));
apply(#{machine_version := V} = Meta,
      {leave_group_and_append, Group, Epoch, Version, Proof, Event}, State) when V >= 9 ->
    leave_group_and_append(Meta, Group, Epoch, Version, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {group_member_status, Group, Tenant, Epoch, Actor}, State) when V >= 9 ->
    Result = imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {group_member_status_batch, Tenant, Actor, Groups}, State)
  when V >= 9, is_list(Groups), Groups =/= [], length(Groups) =< 1000 ->
    Active = lists:all(fun
        ({Group, Epoch}) ->
            imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State) =:= {ok, active, 1};
        (_) -> false
    end, Groups),
    control_result(Meta, {State, {ok, Active}});
apply(#{machine_version := V} = Meta,
      {check_group_send, Group, Epoch, MemberVersion, Proof}, State) when V >= 8 ->
    Result = imboy_journal_group_auth:check_send(Group, Epoch, MemberVersion, Proof, Meta, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta, {group_send_context, Group, Epoch, Proof}, State) when V >= 8 ->
    Result = imboy_journal_group_auth:send_context(Group, Epoch, Proof, Meta, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {check_group_delivery, Group, Epoch, Event, Proof}, State) when V >= 8 ->
    Result = check_group_delivery(V, Meta, Group, Epoch, Event, Proof, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {check_group_delivery_batch, Group, Epoch, Event, Proofs}, State)
  when V >= 8, is_list(Proofs), Proofs =/= [], length(Proofs) =< 256 ->
    Result = case committed_group_delivery(V, Group, Epoch, Event, State) of
        {ok, ConvSeq, Recipients} ->
            {ok, ConvSeq, [check_group_recipient(V, Meta, Group, Epoch, Event, Recipients, Proof, State)
                  || Proof <- Proofs]};
        Error -> Error
    end,
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta, {c2c_ack_target, MsgId, Proof}, State) when V >= 29 ->
    control_result(Meta, {State, c2c_ack_target(MsgId, Proof, Meta, State)});
apply(#{machine_version := V} = Meta, {append_c2c_message_ack, MsgId, Target, Proof, Event}, State)
    when V >= 29 ->
    case c2c_ack_target(MsgId, Proof, Meta, State) of
        {ok, Target} -> append_c2c_device_ack(Target, Proof, Event, Meta, State);
        {ok, _} -> {State, {error, c2c_ack_target_changed}};
        Error -> {State, Error}
    end;
apply(#{machine_version := V} = Meta, {append_c2c_device_ack, Target, Proof, Event}, State) when V >= 29 ->
    append_c2c_device_ack(Target, Proof, Event, Meta, State);
apply(#{machine_version := V} = Meta, {c2c_replay_refs, Proof, After, Limit}, State) when V >= 29 ->
    control_result(Meta, {State, c2c_replay_refs(Proof, After, Limit, Meta, State)});
apply(#{machine_version := V} = Meta, {group_replay_ranges, Proof}, State) when V >= 22 ->
    Result = group_replay_ranges(Proof, Meta, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {group_action_recipients, Group, Epoch, Proof}, State) when V >= 25 ->
    Result = group_action_recipients(Group, Epoch, Proof, Meta, State),
    control_result(Meta, {State, Result});
%% PG30-C2G-ACTION-REPLAY: an offline device replays the action log of the
%% generations it belongs to. Both commands are read-only owner commands, so they
%% never mutate the replicated state.
apply(#{machine_version := V} = Meta, {group_action_replay_ranges, Proof}, State) when V >= 26 ->
    control_result(Meta, {State, group_action_replay_ranges(Proof, Meta, State)});
apply(#{machine_version := V} = Meta,
      {check_group_action_replay, Group, Epoch, Event, Proof}, State) when V >= 26 ->
    Result = check_group_action_replay(V, Group, Epoch, Event, Proof, Meta, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {check_group_replay, Group, Epoch, Event, Proof}, State) when V >= 20 ->
    Result = case check_group_delivery(V, Meta, Group, Epoch, Event, Proof, State) of
        {ok, ConvSeq} -> group_replay_status(V, Group, Epoch, Event, Proof, ConvSeq, State);
        Error -> Error
    end,
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {append_group_action, Group, Epoch, Request, Proof, Event}, State) when V >= 24 ->
    append_group_action(Meta, Group, Epoch, Request, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {append_group_device_ack, Group, Epoch, Target, Proof, Event}, State) when V >= 18 ->
    append_group_device_ack(V, Meta, Group, Epoch, Target, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {append_group, Group, Epoch, MemberVersion, Proof, Event}, State) when V >= 8 ->
    append_group(Meta, Group, Epoch, MemberVersion, Proof, Event, State);
apply(#{machine_version := V} = Meta, {prepare_s2c_delete,A,S,T,E,Proof}, State) when V >= 27 ->
    control_result(Meta,{State,imboy_journal_s2c_delete:prepare(A,S,T,E,Proof,Meta,State)});
apply(#{machine_version := V} = Meta, {append_s2c_delete,A,S,T,E,Proof,Event}, State) when V >= 27 ->
    case imboy_journal_s2c_delete:prepare(A,S,T,E,Proof,Meta,State) of
        {ok,Event} ->
            case validate_event(Event,State) of
                ok ->
                    Id = maps:get(event_id,Event),
                    case maps:is_key(Id,maps:get(event_ids, State)) orelse
                         maps:is_key(Id,maps:get(idempotency,State)) of
                        true -> {State,{error,delete_identity_conflict}};
                        false -> append_valid_event(Meta#{s2c_action => true},Event,State)
                    end;
                Error -> {State,Error}
            end;
        {ok,Changed} when is_map(Changed) -> {State,{error,delete_audience_changed}};
        Other -> {State,Other}
    end;
apply(#{machine_version := V} = Meta, {check_s2c_group_recipient,G,E,I,#{actor := U,tenant := T}=Proof}, State)
  when V >= 27 ->
    Result = case imboy_journal_s2c_delete:recipient_status(G,T,E,I,U,State) of
        {ok,true} -> imboy_journal_lease:check(session,Proof,Meta,State);
        _ -> {error,group_delivery_denied}
    end,
    control_result(Meta,{State,Result});
apply(#{machine_version := V} = Meta, {read_rtc_call, Tenant, Actor, Peer, CallKey}, State)
    when V >= 13, is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_integer(Actor), Actor > 0, is_integer(Peer), Peer > 0, Actor =/= Peer,
         is_binary(CallKey), byte_size(CallKey) =:= 64 ->
    control_result(Meta, {State, rtc_call_snapshot(Tenant, Actor, Peer, CallKey, State)});
apply(_Meta, {read_partition_page, Partition, FromSeq, Limit, ReplyTo, Ref}, State) ->
    read_partition_page(_Meta, Partition, FromSeq, Limit, ReplyTo, Ref, State);
apply(Meta, {read_event, EventId, ReplyTo, Ref}, State) ->
    read_event(Meta, EventId, ReplyTo, Ref, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"c2g:", _/binary>> = Partition}, State)
  when V >= 23, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"c2gact:", _/binary>> = Partition}, State)
  when V >= 26, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_c2c, <<"c2c:", _/binary>> = Partition}, State)
  when V >= 29, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now} = Meta, {reclaim_expired_rtc, Partition}, State)
    when V >= 14, is_integer(Now), Now > 0 ->
    reclaim_expired_rtc(Meta, Partition, State);
apply(#{machine_version := V}, {checkpoint, _, <<"rtc:", _/binary>>, _}, State) when V >= 14 ->
    {State, {error, rtc_retention_managed}};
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
                                                ok -> append_event(Meta#{delete_source => {Tenant,Epoch,Actor,Subject,{c2c,maps:get(device,Proof)}}}, Event, State);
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

append_group(Meta, Group, Epoch, Version, #{actor := Actor} = Proof, Event, State)
    when is_integer(Group), Group > 0, is_integer(Actor), Actor > 0, is_map(Event) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case {maps:get(partition_key, Event, undefined), maps:get(event_type, Event, undefined),
          maps:get(producer_id, Event, undefined)} of
        {Partition, <<"message.c2g.accepted">>, Producer} ->
            case Producer =:= integer_to_binary(Actor) of
                true -> append_group_authorized(Meta, Group, Epoch, Version, Proof, Event, State);
                false -> {State, {error, group_event_identity_mismatch}}
            end;
        _ ->
            {State, {error, group_event_identity_mismatch}}
    end;
append_group(_, _, _, _, _, _, State) ->
    {State, {error, invalid_group_append}}.

%% Ra index orders all incoming messages for one recipient, independent of
%% conversation sequence and without scanning unrelated partitions.
c2c_replay_refs(#{tenant := Tenant, actor := Actor} = Proof, After, Limit, Meta, State)
    when is_integer(After), After >= 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Inbox = maps:get(c2c_replay_inbox, State, gb_trees:empty()),
            Iterator = gb_trees:iterator_from({Tenant, Actor, After + 1}, Inbox),
            collect_c2c_refs(Iterator, Proof, Limit, maps:get(idempotency, State), []);
        Error -> Error
    end;
c2c_replay_refs(_, _, _, _, _) ->
    {error, invalid_c2c_replay_request}.

collect_c2c_refs(Iterator, #{tenant := Tenant, actor := Actor} = Proof, Limit, Dedup, Acc) ->
    case gb_trees:next(Iterator) of
        {{Tenant, Actor, _}, _, _} when Limit =:= 0 ->
            {ok, lists:reverse(Acc), true};
        {{Tenant, Actor, Index}, #{event_id := Target} = Ref, Rest} ->
            Id = imboy_journal_c2c_receipt:event_id(Target, Proof),
            Confirmed = case maps:find(Id, Dedup) of
                {ok, {Id, {guarded_c2c_ack_v29, _}, _, _}} -> true;
                _ -> false
            end,
            collect_c2c_refs(Rest, Proof, Limit - 1, Dedup,
                [Ref#{cursor => Index, acknowledged => Confirmed} | Acc]);
        _ ->
            {ok, lists:reverse(Acc), false}
    end.

c2c_ack_target(MsgId, #{tenant := Tenant, actor := Actor} = Proof, Meta, State)
    when is_binary(MsgId), byte_size(MsgId) > 0, byte_size(MsgId) =< 40 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            case maps:find({Tenant, Actor, MsgId}, maps:get(c2c_wire_ack_targets, State, #{})) of
                {ok, ambiguous} -> {error, ambiguous_c2c_ack_target};
                {ok, Target} -> {ok, Target};
                error -> {error, c2c_ack_target_unavailable}
            end;
        Error -> Error
    end;
c2c_ack_target(_, _, _, _) ->
    {error, invalid_c2c_device_ack}.

%% Keep ambiguity after payload reclamation. There is at most one alias key
%% per source event already charged to the Journal deduplication budget.
remember_c2c_wire_target(#{delete_source := {Tenant, _, Sender, Recipient, {c2c, Did}}},
        #{c2c_inbox_key := {Tenant, Recipient, _}, event_id := Target}, Event, State) ->
    case imboy_journal_c2c_receipt:wire_message_id(Event, Sender, Recipient, Did) of
        {ok, MsgId} ->
            Key = {Tenant, Recipient, MsgId},
            Targets = maps:get(c2c_wire_ack_targets, State, #{}),
            Binding = case maps:get(Key, Targets, Target) of
                Target -> Target;
                _ -> ambiguous
            end,
            State#{c2c_wire_ack_targets => Targets#{Key => Binding}};
        error -> State
    end;
remember_c2c_wire_target(_, _, _, State) ->
    State.

append_c2c_device_ack(Target, Proof, Event, Meta, State) ->
    case imboy_journal_c2c_receipt:event(Target, Proof) of
        {ok, #{event_id := Id, partition_key := Partition} = Event} ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok -> check_c2c_receipt_target(Target, Proof, Event, Id, Partition, Meta, State);
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_c2c_device_ack}}
    end.

check_c2c_receipt_target(Target, #{tenant := Tenant, actor := Actor}, Event, Id, Partition, Meta, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_c2c_ack_v29, Hash}, Partition, Seq}} ->
            {State, compare_fingerprint(29, Event, {canonical_etf_v1, Hash},
                {ok, duplicate, Id, Partition, Seq})};
        {ok, _} ->
            {State, {error, c2c_receipt_conflict}};
        error ->
            case maps:find(Target, maps:get(events, State)) of
                {ok, #{c2c_inbox_key := {Tenant, Actor, Index}}} ->
                    append_indexed_c2c_receipt({Tenant, Actor, Index}, Target, Event, Meta, State);
                _ -> {State, {error, c2c_delivery_denied}}
            end
    end.

append_indexed_c2c_receipt(Key, Target, Event, Meta, State) ->
    Inbox = maps:get(c2c_replay_inbox, State, gb_trees:empty()),
    case gb_trees:lookup(Key, Inbox) of
        {value, #{event_id := Target}} ->
            case validate_event(Event, State) of
                ok -> append_valid_event(Meta#{c2c_receipt => true}, Event, State);
                Error -> {State, Error}
            end;
        _ -> {State, {error, c2c_delivery_denied}}
    end.

remember_c2c_replay(#{c2c_inbox_key := Key, event_id := Id, partition_key := Partition,
                     partition_seq := Seq}, State) ->
    Inbox = maps:get(c2c_replay_inbox, State, gb_trees:empty()),
    Ref = #{event_id => Id, partition_key => Partition, partition_seq => Seq},
    State#{c2c_replay_inbox => gb_trees:insert(Key, Ref, Inbox)};
remember_c2c_replay(_, State) ->
    State.

group_replay_ranges(#{tenant := Tenant, actor := Actor} = Proof, Meta, State) ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Groups = maps:get(group_members, State, #{}),
            Ranges = maps:fold(fun({Group, Epoch}, _Members, Acc) ->
                case group_replay_range(Group, Epoch, Actor, Tenant, State) of
                    none -> Acc;
                    Range -> [Range | Acc]
                end
            end, [], Groups),
            {ok, lists:sort(Ranges)};
        Error -> Error
    end;
group_replay_ranges(_, _, _) ->
    {error, invalid_lease_proof}.

%% Active recipients of the acting generation. Read-only: the caller fans out a
%% committed action with it and decides whether a replaying device may see the
%% action log at all. Per-recipient authority is still check_receive.
group_action_recipients(Group, Epoch, Proof, Meta, State)
  when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok -> imboy_journal_group_auth:action_recipients(Group, Epoch, Proof, State);
        Error -> Error
    end;
group_action_recipients(_, _, _, _, _) ->
    {error, invalid_group_action}.

%% Ranges of the action log a reconnecting device may pull: exactly the
%% generations in which it is an active member, and only the bodies still
%% retained. The message lane cannot be reused here because a `c2gact:` position
%% and a `c2g:` position are different counters, so comparing one against the
%% other generation floor either denies fresh actions or admits stale ones.
group_action_replay_ranges(#{actor := Actor} = Proof, Meta, State) ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Ranges = maps:fold(
                fun({Group, Epoch}, _Members, Acc) ->
                    case action_replay_range(Group, Epoch, Actor, Proof, State) of
                        none -> Acc;
                        Range -> [Range | Acc]
                    end
                end,
                [],
                maps:get(group_members, State, #{})
            ),
            {ok, lists:sort(Ranges)};
        Error ->
            Error
    end;
group_action_replay_ranges(_, _, _) ->
    {error, invalid_lease_proof}.

action_replay_range(Group, Epoch, Actor, Proof, State) ->
    case imboy_journal_group_auth:action_recipients(Group, Epoch, Proof, State) of
        {ok, Recipients} ->
            case lists:member(Actor, Recipients) of
                true ->
                    Partition = <<"c2gact:", (integer_to_binary(Group))/binary>>,
                    Head = maps:get(Partition, maps:get(partition_seq, State), 0),
                    Reclaimed = maps:get(Partition, maps:get(reclaimed_through, State, #{}), 0),
                    case 1 + Reclaimed =< Head of
                        true -> {Group, Epoch, 1 + Reclaimed, Head};
                        false -> none
                    end;
                false ->
                    none
            end;
        _ ->
            none
    end.

%% A device confirms an action with the same receipt lane as a message: the
%% receipt key is (reader, device, target event id), so an action confirmation and
%% a message confirmation never collide, and replay knows when to stop resending.
check_group_action_replay(V, Group, Epoch, Event, Proof, Meta, State)
  when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            case action_replay_viewer(Group, Epoch, Event, Proof, State) of
                ok ->
                    group_replay_status(
                        V, Group, Epoch, Event, Proof, maps:get(partition_seq, Event), State
                    );
                Error ->
                    Error
            end;
        Error ->
            Error
    end;
check_group_action_replay(_, _, _, _, _, _, _) ->
    {error, invalid_group_action}.

action_replay_viewer(Group, Epoch, #{partition_key := Partition, partition_seq := Seq}, Proof,
        State)
  when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0, is_integer(Seq), Seq > 0 ->
    case Partition =:= <<"c2gact:", (integer_to_binary(Group))/binary>> of
        false ->
            {error, group_delivery_denied};
        true ->
            case imboy_journal_group_auth:action_recipients(Group, Epoch, Proof, State) of
                {ok, Recipients} ->
                    case lists:member(maps:get(actor, Proof), Recipients) of
                        true -> ok;
                        false -> {error, group_delivery_denied}
                    end;
                Error ->
                    Error
            end
    end;
action_replay_viewer(_, _, _, _, _) ->
    {error, invalid_group_action}.

group_replay_range(Group, Epoch, Actor, Tenant, State) ->
    case group_generation_floor(Group, Epoch, Actor, Tenant, State) of
        {ok, GenerationFloor} ->
            Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
            {ok, #{journal_start_seq := Start}} = query_partition_cutover(Partition, State),
            Reclaimed = maps:get(Partition, maps:get(reclaimed_through, State, #{}), 0),
            Head = maps:get(Partition, maps:get(partition_seq, State), 0),
            Floor = max(Start, 1 + max(Reclaimed, GenerationFloor)),
            case Floor =< Head of
                true -> {Group, Epoch, Floor, Head};
                false -> none
            end;
        _ ->
            none
    end.

append_group_action(Meta, Group, Epoch, Request, #{actor := Actor, tenant := Tenant} = Proof,
        Event, State) ->
    case {imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof),
          imboy_journal_lease:check(session, Proof, Meta, State),
          group_generation_floor(Group, Epoch, Actor, Tenant, State)} of
        {{ok, Event}, ok, {ok, Floor}} ->
            case validate_event(Event, State) of
                ok -> authorize_group_action(Meta, Group, Request, Actor, Floor, Event, State);
                Error -> {State, Error}
            end;
        {_, {error, _} = Error, _} -> {State, Error};
        _ -> {State, {error, group_action_denied}}
    end;
append_group_action(_, _, _, _, _, _, State) ->
    {State, {error, invalid_group_action}}.

authorize_group_action(Meta, Group, #{target := Target, kind := Kind} = Request, Actor,
        Floor, #{idempotency_key := Key} = Event, State) ->
    case maps:find(Key, maps:get(idempotency, State)) of
        {ok, Tombstone} ->
            case group_action_retry_target(Group, Target, Floor, State) of
                true -> {State, check_tombstone(maps:get(machine_version, Meta), Event, Tombstone, State)};
                false -> {State, {error, group_action_target_unavailable}}
            end;
        error ->
            case group_action_target(Group, Request, Actor, Floor, Meta, State) of
                ok ->
                    Updated = mark_group_action(Kind, Target, State),
                    case append_valid_event(Meta, Event, Updated) of
                        {_, {error, _} = Error} -> {State, Error};
                        Result -> Result
                    end;
                Error -> {State, Error}
            end
    end.

group_action_retry_target(Group, Id, Floor, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case maps:get(Id, maps:get(group_action_targets, State, #{}), undefined) of
        {Partition, Seq, _, _, _} -> Seq > Floor;
        _ -> false
    end.

group_action_target(Group, #{kind := read, target := Id}, Actor, Floor, _Meta, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case maps:find(Id, maps:get(events, State)) of
        {ok, #{partition_key := Partition, partition_seq := Seq,
            event_type := <<"message.c2g.accepted">>, recipient_uids := Uids}} when Seq > Floor ->
            case lists:member(Actor, Uids) of
                true -> ok;
                false -> {error, group_action_denied}
            end;
        _ -> {error, group_action_target_unavailable}
    end;
group_action_target(Group, #{target := Id, window_ms := Window}, Actor, Floor,
        #{system_time := Now}, State) ->
    P = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case maps:get(Id, maps:get(group_action_targets, State, #{}), undefined) of
        {P, Seq, Producer, Accepted, active} when Seq > Floor, is_integer(Now), Now >= Accepted ->
            case {Producer =:= integer_to_binary(Actor), Window =:= 0 orelse Now - Accepted =< Window} of
                {true, true} -> ok;
                {true, false} -> {error, group_action_window_expired};
                _ -> {error, group_action_denied}
            end;
        _ -> {error, group_action_target_unavailable}
    end.

mark_group_action(revoke, Id, State) ->
    Targets = maps:get(group_action_targets, State),
    {P, Seq, Producer, Accepted, active} = maps:get(Id, Targets),
    State#{group_action_targets => Targets#{Id => {P, Seq, Producer, Accepted, revoked}}};
mark_group_action(_, _, State) ->
    State.

backfill_group_action_targets(State) ->
    maps:fold(fun(_Id, Metadata, Acc) ->
        record_group_action_target(Metadata, prior_group_accepted_at(Metadata), Acc)
    end, State, maps:get(events, State)).

prior_group_accepted_at(#{group_replay_until_ms := Until}) -> Until - ?C2G_REPLAY_WINDOW_MS;
prior_group_accepted_at(_) -> 0.

%% These compact facts share the bounded lifetime of the existing dedup index,
%% independent of log-body reclamation. A recovered original is never re-aged.
record_group_action_target(#{event_type := <<"message.c2g.accepted">>,
        partition_key := <<"c2g:", _/binary>> = P, partition_seq := Seq,
        event_id := Id, producer_id := Producer}, Accepted, State)
  when is_integer(Accepted), Accepted > 0 ->
    Targets = maps:get(group_action_targets, State, #{}),
    case maps:is_key(Id, Targets) of
        true -> State;
        false -> State#{group_action_targets => Targets#{Id => {P, Seq, Producer, Accepted, active}}}
    end;
record_group_action_target(_, _, State) ->
    State.

group_replay_status(V, Group, Epoch, Target, Proof, ConvSeq, State) ->
    case imboy_journal_group_auth:receipt_event(Group, Epoch, Target, Proof) of
        {ok, #{idempotency_key := Key} = Receipt} ->
            case maps:find(Key, maps:get(idempotency, State)) of
                error -> {ok, pending, ConvSeq};
                {ok, Tombstone} ->
                    case check_tombstone(V, Receipt, Tombstone, State) of
                        {ok, duplicate, _, _, _} -> {ok, acknowledged, ConvSeq};
                        _ -> {error, group_receipt_conflict}
                    end
            end;
        Error -> Error
    end.

append_group_device_ack(V, Meta, Group, Epoch, Target,
        #{actor := Actor, tenant := Tenant} = Proof, Event, State) ->
    case V >= 19 orelse
         imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State) =:= {ok, active, 1} of
        true ->
            case receipt_target_authority(V, Meta, Group, Epoch, Target, Proof, State) of
                {ok, _} -> append_checked_group_receipt(Meta, Group, Epoch, Target, Proof, Event, State);
                Error -> {State, Error}
            end;
        false ->
            {State, {error, group_delivery_denied}}
    end;
append_group_device_ack(_, _, _, _, _, _, _, State) ->
    {State, {error, invalid_group_device_ack}}.

%% A device confirms an action through the same receipt lane as a message, but the
%% authority comes from the action log: running a `c2gact:` target through
%% `check_group_delivery` would compare its position against the `c2g:` generation
%% floor and reject every action confirmation.
receipt_target_authority(V, _Meta, Group, Epoch,
        #{partition_key := <<"c2gact:", _/binary>>} = Target, Proof, State) when V >= 26 ->
    case action_replay_viewer(Group, Epoch, Target, Proof, State) of
        ok -> {ok, maps:get(partition_seq, Target)};
        Error -> Error
    end;
receipt_target_authority(V, Meta, Group, Epoch, Target, Proof, State) ->
    check_group_delivery(V, Meta, Group, Epoch, Target, Proof, State).

append_checked_group_receipt(Meta, Group, Epoch, Target, Proof, Event, State) ->
    case imboy_journal_group_auth:receipt_event(Group, Epoch, Target, Proof) of
        {ok, Event} ->
            case validate_event(Event, State) of
                ok -> append_valid_event(Meta, Event, State);
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_group_device_ack}}
    end.

check_group_delivery(V, Meta, Group, Epoch, Event, Proof, State) ->
    case committed_group_delivery(V, Group, Epoch, Event, State) of
        {ok, ConvSeq, Recipients} ->
            case check_group_recipient(V, Meta, Group, Epoch, Event, Recipients, Proof, State) of
                ok -> {ok, ConvSeq};
                Error -> Error
            end;
        Error -> Error
    end.

%% Store the last committed group position when a membership version becomes
%% active. Identical member-update retries must keep their original boundary.
record_group_generation(V, Group, Epoch, Actor, #{version := Version, status := active},
        Previous, {Next, ok}) when V >= 19, Next =/= Previous ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    Position = maps:get(Partition, maps:get(partition_seq, Next), 0),
    Generations = maps:get(group_receipt_generations, Next, #{}),
    {Next#{group_receipt_generations => Generations#{{Group, Epoch, Actor} => {Version, Position}}}, ok};
record_group_generation(_, _, _, _, _, _, Result) ->
    Result.

check_group_recipient(V, Meta, Group, Epoch, #{partition_seq := Seq}, Recipients,
        #{actor := Actor, tenant := Tenant} = Proof, State) when V >= 19 ->
    case group_generation_floor(Group, Epoch, Actor, Tenant, State) of
        {ok, Position} when Seq > Position ->
            imboy_journal_group_auth:check_receive(Group, Epoch, Recipients, Proof, Meta, State);
        _ ->
            {error, group_delivery_denied}
    end;
check_group_recipient(_, Meta, Group, Epoch, _, Recipients, Proof, State) ->
    imboy_journal_group_auth:check_receive(Group, Epoch, Recipients, Proof, Meta, State).

group_generation_floor(Group, Epoch, Actor, Tenant, State) ->
    Generations = maps:get(group_receipt_generations, State, #{}),
    Status = imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
    case {Status, maps:find({Group, Epoch, Actor}, Generations)} of
        {{ok, active, Version}, {ok, {Version, Position}}} -> {ok, Position};
        {{ok, active, 1}, error} -> {ok, 0};
        _ -> {error, group_delivery_denied}
    end.

committed_group_delivery(V, Group, Epoch, #{
        event_type := <<"message.c2g.accepted">>, partition_key := Partition,
        idempotency_key := Key, recipient_uids := Recipients, partition_seq := Seq
    } = Event, State) when is_integer(Group), Group > 0, is_list(Recipients) ->
    GroupPartition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case {Partition =:= GroupPartition, maps:find(Key, maps:get(idempotency, State))} of
        {true, {ok, Tombstone}} ->
            case check_tombstone(V, maps:remove(partition_seq, Event), Tombstone, State) of
                {ok, duplicate, _, Partition, Seq} ->
                    case query_partition_cutover(Partition, State) of
                        {ok, #{cutover_epoch := Epoch, journal_start_seq := Start,
                               conv_start_seq := Base}} when Seq >= Start ->
                            {ok, Base + Seq - Start, sets:from_list(Recipients, [{version, 2}])};
                        _ -> {error, group_delivery_denied}
                    end;
                _ -> {error, group_delivery_denied}
            end;
        _ -> {error, group_delivery_denied}
    end;
committed_group_delivery(_, _, _, _, _) ->
    {error, group_delivery_denied}.

leave_group_and_append(Meta, Group, Epoch, Version, Proof, Event, State) ->
    case imboy_journal_group_auth:leave_event(Group, Epoch, Version, Proof) of
        {ok, Event} ->
            case imboy_journal_group_auth:leave(Group, Epoch, Version, Proof, Meta, State) of
                {Changed, {ok, revoked, NewVersion}} ->
                    case append_leave_event(Meta, Event, Changed) of
                        {Next, {ok, committed, _, _, _}} -> {Next, {ok, revoked, NewVersion}};
                        {Next, {ok, committed, _, _, _}, Effects} ->
                            {Next, {ok, revoked, NewVersion}, Effects};
                        {_, {error, _} = Error} -> {State, Error};
                        _ -> {State, {error, group_leave_event_conflict}}
                    end;
                {State, {ok, already_revoked, _} = Reply} ->
                    Key = maps:get(idempotency_key, Event),
                    case maps:find(Key, maps:get(idempotency, State)) of
                        {ok, Tombstone} ->
                            case check_tombstone(maps:get(machine_version, Meta), Event, Tombstone, State) of
                                {ok, duplicate, _, _, _} -> control_result(Meta, {State, Reply});
                                _ -> {State, {error, group_leave_receipt_unavailable}}
                            end;
                        error -> {State, {error, group_leave_receipt_unavailable}}
                    end;
                {State, {error, _} = Error} -> {State, Error}
            end;
        _ -> {State, {error, invalid_group_leave_event}}
    end.

append_leave_event(Meta, Event, State) ->
    case validate_event(Event, State) of
        ok -> append_valid_event(Meta, Event, State);
        Error -> {State, Error}
    end.

append_group_authorized(Meta, Group, Epoch, Version, Proof, Event, State) ->
    case imboy_journal_group_auth:check_send(Group, Epoch, Version, Proof, Meta, State) of
        ok ->
            case validate_event(Event, State) of
                ok -> append_group_snapshot(Meta#{delete_source => {maps:get(tenant,Proof),Epoch,maps:get(actor,Proof),Group,c2g}}, Group, Epoch, Event, State);
                Error -> {State, Error}
            end;
        Error -> {State, Error}
    end.

append_group_snapshot(Meta, Group, Epoch, Event, State) ->
    Key = maps:get(idempotency_key, Event),
    case maps:is_key(Key, maps:get(idempotency, State)) of
        true ->
            %% The fingerprint requires the original recipient list for a retry.
            append_event(Meta, Event, State);
        false ->
            Recipients = maps:get(recipient_uids, Event, undefined),
            case imboy_journal_group_auth:recipients_match(Group, Epoch, Recipients, State) of
                true -> append_event(Meta, Event, State);
                false -> {State, {error, group_recipient_snapshot_mismatch}}
            end
    end.

check_rtc_delivery_leases(#{tenant := Tenant, actor := Sender, subject := Recipient} = SenderProof,
        #{tenant := Tenant, actor := Recipient, subject := Sender} = RecipientProof, Sequence, Meta, State)
    when Sender =/= Recipient ->
    check_rtc_leases_at_head(Tenant, Sender, Recipient, SenderProof, RecipientProof, Sequence, Meta, State);
check_rtc_delivery_leases(_, _, _, _, _) ->
    {error, lease_event_identity_mismatch}.

check_rtc_sibling_leases(#{tenant := Tenant, actor := Callee, subject := Caller, device := Winner} = WinnerProof,
        #{tenant := Tenant, actor := Callee, subject := Caller, device := Sibling} = SiblingProof, Sequence, Meta, State)
    when Callee =/= Caller, Winner =/= Sibling ->
    check_rtc_leases_at_head(Tenant, Callee, Caller, WinnerProof, SiblingProof, Sequence, Meta, State);
check_rtc_sibling_leases(_, _, _, _, _) ->
    {error, lease_event_identity_mismatch}.

check_rtc_sender_at_head(#{tenant := Tenant, actor := Actor, subject := Peer} = Proof, Sequence, Meta, State) ->
    case imboy_journal_lease:valid_proof(c2c_send, Proof) of
        true ->
            Partition = imboy_journal_lease:rtc_partition(Tenant, Actor, Peer),
            case maps:get(Partition, maps:get(partition_seq, State), 0) of
                Sequence -> imboy_journal_lease:check(c2c_send, Proof, Meta, State);
                _ -> {error, partition_sequence_mismatch}
            end;
        false -> {error, invalid_lease_proof}
    end;
check_rtc_sender_at_head(_, _, _, _) ->
    {error, invalid_lease_proof}.

check_rtc_leases_at_head(Tenant, Actor, Peer, First, Second, Sequence, Meta, State) ->
    case imboy_journal_lease:check(c2c_send, First, Meta, State) of
        ok ->
            Partition = imboy_journal_lease:rtc_partition(Tenant, Actor, Peer),
            case maps:get(Partition, maps:get(partition_seq, State), 0) of
                Sequence -> imboy_journal_lease:check(c2c_send, Second, Meta, State);
                _ -> {error, partition_sequence_mismatch}
            end;
        {error, _} = Error -> Error
    end.

append_rtc_signal(Meta, ExpectedSeq, #{tenant := Tenant, actor := Actor, subject := Peer} = Proof,
        #{event_type := <<"rtc.signal.accepted">>, schema_version := 1,
          partition_key := Partition, producer_id := Producer} = Event, State) ->
    IdentityMatches = imboy_journal_lease:valid_proof(c2c_send, Proof) andalso
        Producer =:= integer_to_binary(Actor) andalso
        Partition =:= imboy_journal_lease:rtc_partition(Tenant, Actor, Peer),
    case {IdentityMatches, imboy_journal_lease:protected(Partition, State)} of
        {false, _} -> {State, {error, lease_event_identity_mismatch}};
        {true, true} -> {State, {error, authorization_required}};
        {true, false} ->
            case imboy_journal_lease:check(c2c_send, Proof, Meta, State) of
                ok ->
                    case maps:get(Partition, maps:get(partition_seq, State), 0) of
                        ExpectedSeq ->
                            Context = Meta#{rtc_pair => {Tenant, Actor, Peer},
                                            rtc_proof_expiry => maps:get(expires_at_ms, Proof),
                                            rtc_proof => Proof},
                            append_owned(Context, unowned, Event, State);
                        _ -> {State, {error, partition_sequence_mismatch}}
                    end;
                {error, _} = Error -> {State, Error}
            end
    end;
append_rtc_signal(_, _, _, _, State) ->
    {State, {error, lease_event_identity_mismatch}}.

append_with_owner(#{machine_version := V}, _Expected, #{partition_key := <<"rtc:", _/binary>>}, State)
    when V >= 10 ->
    {State, {error, authorization_required}};
append_with_owner(#{machine_version := V}, _Expected, #{event_type := <<"rtc.signal.accepted">>}, State)
    when V >= 10 ->
    {State, {error, authorization_required}};
append_with_owner(#{machine_version := V}, _Expected, #{event_type := <<"message.c2g.accepted">>}, State) when V >= 8 ->
    {State, {error, authorization_required}};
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

append_event(#{machine_version := V} = Meta, Event, State) when V >= 9 ->
    case (reserved_leave_event(Event) orelse (V >= 18 andalso reserved_group_receipt(Event)) orelse
          (V >= 24 andalso reserved_group_action(Event)) orelse
          (V >= 27 andalso reserved_s2c_event(Event)) orelse
          (V >= 29 andalso imboy_journal_c2c_receipt:reserved(Event))) of
        true -> {State, {error, authorization_required}};
        false -> append_valid_event(Meta, Event, State)
    end;
append_event(Meta, Event, State) ->
    append_valid_event(Meta, Event, State).

reserved_s2c_event(#{event_id := <<"s2cdel:",_/binary>>}) -> true;
reserved_s2c_event(#{idempotency_key := <<"s2cdel:",_/binary>>}) -> true;
reserved_s2c_event(#{partition_key := <<"s2cdel:",_/binary>>}) -> true;
reserved_s2c_event(#{event_type := <<"message.s2c.delete.v1">>}) -> true;
reserved_s2c_event(_) -> false.

reserved_leave_event(#{event_id := <<"group-leave:", _/binary>>}) -> true;
reserved_leave_event(#{idempotency_key := <<"group-leave:", _/binary>>}) -> true;
reserved_leave_event(#{partition_key := <<"c2gctl:", _/binary>>}) -> true;
reserved_leave_event(#{event_type := <<"group.member.left">>}) -> true;
reserved_leave_event(_) -> false.

reserved_group_receipt(#{event_id := <<"group-device-ack:", _/binary>>}) -> true;
reserved_group_receipt(#{idempotency_key := <<"group-device-ack:", _/binary>>}) -> true;
reserved_group_receipt(#{partition_key := <<"c2gack:", _/binary>>}) -> true;
reserved_group_receipt(#{event_type := <<"sync.c2g_device_ack.v1">>}) -> true;
reserved_group_receipt(_) -> false.

reserved_group_action(#{event_id := <<"group-action:", _/binary>>}) -> true;
reserved_group_action(#{idempotency_key := <<"group-action:", _/binary>>}) -> true;
reserved_group_action(#{partition_key := <<"c2gact:", _/binary>>}) -> true;
reserved_group_action(#{event_type := <<"message.c2g.action.v1">>}) -> true;
reserved_group_action(_) -> false.

append_valid_event(Meta, Event, State) ->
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

append_new_event(Meta, #{event_type := <<"rtc.signal.accepted">>} = Event, Version, State)
    when Version >= 12 ->
    case rtc_capacity(Event, Version, State) of
        ok when Version >= 13 -> append_indexed_rtc(Meta, Event, Version, State);
        ok -> append_within_global_capacity(Meta, Event, Version, State);
        {error, _} = Error -> {State, Error}
    end;
append_new_event(Meta, Event, Version, State) ->
    append_within_global_capacity(Meta, Event, Version, State).

append_indexed_rtc(#{rtc_pair := {Tenant, Actor, Peer}} = Meta, #{partition_key := Partition, payload := Payload,
                           producer_id := Producer} = Event, Version, State) ->
    case rtc_call_metadata(Payload) of
        {ok, CallKey, #{<<"actor">> := Actor, <<"peer">> := Peer} = Metadata} ->
            Head = maps:get(Partition, maps:get(partition_seq, State), 0),
            Calls = maps:get(rtc_calls, State, #{}),
            Complete = maps:get(rtc_indexed_heads, State, #{}),
            Position = rtc_call_position(Tenant, Actor, Peer, CallKey),
            Entries = maps:get(Position, Calls, []),
            IndexedHead = maps:get(Partition, Complete, 0) =:= Head andalso length(Entries) < ?RTC_CALL_EVENTS_MAX,
            Retainable = rtc_retention_metadata(Version, Meta, Metadata, Entries, State),
            case {IndexedHead andalso Retainable, rtc_sender_authorized(Version, Meta, Metadata, Entries)} of
                {true, true} ->
                    Indexed = maps:with([event_id, event_type, schema_version, partition_key], Event),
                    BaseEntry = Indexed#{partition_seq => Head + 1, producer_id => Producer, rtc_metadata => Metadata},
                    Entry = index_connection(Version, Meta, BaseEntry),
                    IndexedState = State#{
                        rtc_calls => Calls#{Position => [Entry | Entries]},
                        rtc_indexed_heads => Complete#{Partition => Head + 1}
                    },
                    Retained = track_rtc_retention(Version, Event, Position, Metadata, IndexedState),
                    case append_within_global_capacity(Meta, Event, Version, Retained) of
                        {_, {error, _} = Error} -> {State, Error};
                        Result -> Result
                    end;
                {true, false} ->
                    {State, {error, rtc_sender_mismatch}};
                {false, _} ->
                    {State, {error, rtc_call_index_unavailable}}
            end;
        _ ->
            {State, {error, invalid_rtc_event}}
    end.

rtc_sender_authorized(Version, _, _, _) when Version < 17 ->
    true;
rtc_sender_authorized(_, #{rtc_proof := Proof}, #{<<"actor">> := Actor, <<"action">> := Action}, Entries) ->
    %% Before a callee answers, any prepared device may accept. Once a binding
    %% exists, only the session recorded by the OFFER or ANSWER may advance it.
    case lists:search(fun(#{rtc_metadata := #{<<"actor">> := EventActor, <<"action">> := Kind}}) ->
        EventActor =:= Actor andalso (Kind =:= <<"offer">> orelse Kind =:= <<"answer">>)
    end, Entries) of
        {value, #{rtc_connection_key := Connection}} ->
            Action =/= <<"answer">> andalso Connection =:= imboy_journal:rtc_connection_key(Proof);
        {value, _} -> false;
        false -> true
    end.

index_connection(Version, #{rtc_proof := Proof}, Entry) when Version >= 15 ->
    Entry#{rtc_connection_key => imboy_journal:rtc_connection_key(Proof)};
index_connection(_, _, Entry) ->
    Entry.

rtc_retention_metadata(Version, _, _, _, _) when Version < 14 ->
    true;
rtc_retention_metadata(_, #{system_time := Now, rtc_proof_expiry := ProofExpiry},
                       #{<<"transition_at">> := At, <<"call_expires_at">> := Expires,
                         <<"action">> := Action}, Entries, State) ->
    Fresh = Now >= maps:get(rtc_reclaim_floor, State, 0) andalso
        At >= Now - 30000 andalso At =< Now + 5000 andalso Expires > Now,
    Fresh andalso case Entries of
        [] -> Action =:= <<"offer">> andalso Expires =< ProofExpiry;
        [#{rtc_metadata := #{<<"call_expires_at">> := Expires}} | _] -> Action =/= <<"offer">>;
        _ -> false
    end.

track_rtc_retention(Version, _, _, _, State) when Version < 14 ->
    State;
track_rtc_retention(_, #{event_id := Id, idempotency_key := Key}, Position,
                    #{<<"call_expires_at">> := Expiry}, State) ->
    Tracked = maps:get(rtc_retention, State, #{}),
    State#{rtc_retention => Tracked#{Id => {Key, Position, Expiry + ?RTC_RECLAIM_GRACE_MS}}}.

rtc_call_metadata(Payload) ->
    try json:decode(Payload) of
        #{<<"call_key">> := Key, <<"actor">> := Actor, <<"peer">> := Peer,
          <<"action">> := Action, <<"digest">> := Digest, <<"transition_at">> := At,
          <<"call_expires_at">> := Expires} = Meta
            when map_size(Meta) =:= 7, is_binary(Key), byte_size(Key) =:= 64,
                 is_integer(Actor), Actor > 0, is_integer(Peer), Peer > 0, Actor =/= Peer,
                 is_binary(Action), byte_size(Action) =< 16, is_binary(Digest), byte_size(Digest) =:= 64,
                 is_integer(At), At >= 0, is_integer(Expires), Expires > At ->
            <<_:256>> = binary:decode_hex(Key),
            <<_:256>> = binary:decode_hex(Digest),
            true = lists:member(Action, [<<"offer">>, <<"answer">>, <<"ringing">>,
                <<"candidate">>, <<"busy">>, <<"bye">>, <<"track_state">>]),
            {ok, Key, Meta};
        _ -> {error, invalid_rtc_event}
    catch
        error:_ -> {error, invalid_rtc_event}
    end.

rtc_call_snapshot(Tenant, Actor, Peer, CallKey, State) ->
    Partition = imboy_journal_lease:rtc_partition(Tenant, Actor, Peer),
    Head = maps:get(Partition, maps:get(partition_seq, State), 0),
    case maps:get(Partition, maps:get(rtc_indexed_heads, State, #{}), 0) of
        Head ->
            Position = rtc_call_position(Tenant, Actor, Peer, CallKey),
            Entries = maps:get(Position, maps:get(rtc_calls, State, #{}), []),
            {ok, Head, lists:reverse(Entries)};
        _ ->
            {error, rtc_call_index_unavailable}
    end.

rtc_call_position(Tenant, Actor, Peer, CallKey) ->
    {Tenant, min(Actor, Peer), max(Actor, Peer), CallKey}.

%% Bound historical RTC occupancy even before RTC reclamation is enabled.
%% Counting shard high-water marks also accounts for persistent dedup entries.
rtc_capacity(#{partition_key := Partition, payload := Payload,
               event_id := Id, idempotency_key := Key} = Event, Version, State)
    when map_size(Event) =:= 7, byte_size(Id) =< 128, byte_size(Key) =< 128 ->
    Seqs = maps:get(partition_seq, State),
    Shards = [Shard || Shard <- imboy_journal_lease:rtc_partitions(), maps:is_key(Shard, Seqs)],
    EventCount = rtc_budget_count(Version, Shards, State),
    MaxEvents = lists:min([
        maps:get(max_events, State) div ?RTC_BUDGET_DIVISOR,
        maps:get(max_pending_payload_bytes, State) div (?RTC_BUDGET_DIVISOR * ?RTC_MAX_PAYLOAD),
        maps:get(max_dedup_entries, State, 1000000) div ?RTC_BUDGET_DIVISOR
    ]),
    MaxPartitions = maps:get(max_partitions, State, 100000) div ?RTC_BUDGET_DIVISOR,
    case byte_size(Payload) =< ?RTC_MAX_PAYLOAD andalso EventCount < MaxEvents andalso
        (maps:is_key(Partition, Seqs) orelse length(Shards) < MaxPartitions) of
        true -> ok;
        false -> {error, rtc_capacity_exceeded}
    end;
rtc_capacity(_, _, _) ->
    {error, invalid_rtc_event}.

rtc_budget_count(Version, Shards, State) when Version >= 14 ->
    Indexes = maps:get(partition_index, State),
    lists:sum([gb_trees:size(maps:get(Shard, Indexes, gb_trees:empty())) || Shard <- Shards]);
rtc_budget_count(_, Shards, State) ->
    Seqs = maps:get(partition_seq, State),
    lists:sum([maps:get(Shard, Seqs) || Shard <- Shards]).

%% Ra runs this callback on its leader. The tick only proposes work; the
%% replicated reclaim command decides eligibility with its own admission time.
-spec tick(non_neg_integer(), map()) -> [ra_machine:effect()].
tick(Now, State) ->
    group_reclaim_tick(Now, State) ++ rtc_reclaim_tick(Now, State).

group_reclaim_tick(Now, State) ->
    Queue = maps:get(group_reclaim_queue, State, gb_sets:empty()),
    case gb_sets:is_empty(Queue) of
        true -> [];
        false ->
            case gb_sets:smallest(Queue) of
                {Until, Partition} when Until =< Now ->
                    [{append, reclaim_expired_command(Partition), noreply}];
                _ -> []
            end
    end.

reclaim_expired_command(<<"c2c:", _/binary>> = Partition) ->
    {reclaim_expired_c2c, Partition};
reclaim_expired_command(Partition) ->
    {reclaim_expired_group, Partition}.

rtc_reclaim_tick(Now, State) ->
    Tracked = maps:get(rtc_retention, State, #{}),
    case map_size(Tracked) of
        0 -> [];
        _ ->
            Shards = lists:sort(imboy_journal_lease:rtc_partitions()),
            Last = maps:get(rtc_reclaim_after, State, <<>>),
            {Previous, Following} = lists:splitwith(fun(Shard) -> Shard =< Last end, Shards),
            Indexes = maps:get(partition_index, State),
            case lists:search(fun(Shard) -> rtc_prefix_expired(Shard, Indexes, Tracked, Now) end,
                              Following ++ Previous) of
                {value, Shard} -> [{append, {reclaim_expired_rtc, Shard}, noreply}];
                false -> []
            end
    end.

rtc_prefix_expired(Shard, Indexes, Tracked, Now) ->
    case maps:find(Shard, Indexes) of
        {ok, Index} ->
            {_, {Id, _}} = gb_trees:smallest(Index),
            case maps:find(Id, Tracked) of
                {ok, {_, _, Until}} -> Now >= Until;
                error -> false
            end;
        error -> false
    end.

reclaim_expired_rtc(#{index := RaIndex, system_time := Now}, Partition, State) ->
    case lists:member(Partition, imboy_journal_lease:rtc_partitions()) of
        false -> {State, {error, invalid_partition_key}};
        true ->
            Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
            Tracked = maps:get(rtc_retention, State, #{}),
            Candidates = rtc_expired_prefix(gb_trees:iterator(Index), Tracked, Now, ?RTC_RECLAIM_LIMIT, []),
            case Candidates of
                [] -> {State, {ok, 0}};
                [{Through, _, _, _} | _] ->
                    {Pruned, true} = reclaim_through(Partition, Through, State),
                    Updated = lists:foldl(fun rtc_remove_metadata/2, Pruned, Candidates),
                    Next = Updated#{rtc_reclaim_floor => max(Now, maps:get(rtc_reclaim_floor, State, 0)),
                                    rtc_reclaim_after => Partition},
                    {Next, {ok, length(Candidates)}, [{release_cursor, RaIndex, Next}]}
            end
    end.

rtc_expired_prefix(_, _, _, 0, Acc) ->
    Acc;
rtc_expired_prefix(Iterator, Tracked, Now, Remaining, Acc) ->
    case gb_trees:next(Iterator) of
        {Seq, {Id, _}, Next} ->
            case maps:get(Id, Tracked, undefined) of
                {Key, Position, RetainUntil} when Now >= RetainUntil ->
                    rtc_expired_prefix(Next, Tracked, Now, Remaining - 1, [{Seq, Id, Key, Position} | Acc]);
                _ -> Acc
            end;
        none -> Acc
    end.

rtc_remove_metadata({_Seq, Id, Key, Position}, State) ->
    Calls = maps:get(rtc_calls, State),
    Remaining = [Entry || #{event_id := EventId} = Entry <- maps:get(Position, Calls), EventId =/= Id],
    Live = case Remaining of
        [] -> maps:remove(Position, Calls);
        _ -> Calls#{Position := Remaining}
    end,
    State#{
        rtc_calls := Live,
        rtc_retention := maps:remove(Id, maps:get(rtc_retention, State)),
        event_ids := maps:remove(Id, maps:get(event_ids, State)),
        idempotency := maps:remove(Key, maps:get(idempotency, State))
    }.

append_within_global_capacity(#{index := RaftIndex} = Meta, Event, Version, State) ->
    PendingCount = maps:get(pending_count, State),
    PendingBytes = maps:get(pending_payload_bytes, State),
    MaxEvents = maps:get(max_events, State),
    Payload = maps:get(payload, Event),
    PayloadBytes = byte_size(Payload) + case maps:get(event_type, Event) of
        <<"message.c2g.accepted">> when Version >= 8 -> erlang:external_size(maps:get(recipient_uids, Event, []));
        _ -> 0
    end,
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
            Metadata0 = (maps:without([payload], Event))#{
                partition_seq => Seq,
                raft_index => RaftIndex,
                payload_bytes => PayloadBytes,
                payload_sha256 => EventHash
            },
            %% PG30-C2G-CONV-SEQ: one conversation counter per group, consumed by
            %% both the message lane and the action lane. Two allocators over the
            %% same conversation (the projector's `high_water + seq` and anything
            %% the action lane invents) collide the moment an action lands between
            %% two messages, so the machine becomes the single allocator.
            {Metadata, ConvState} = declare_group_conv_seq(Version, Meta, Event, Metadata0, State),
            ReplayMetadata = case Version >= 29 of
                true -> maps:remove(c2c_inbox_key, Metadata);
                false -> Metadata
            end,
            Stored = group_replay_metadata(Version, Meta, ReplayMetadata),
            Events = maps:put(EventId, Stored, maps:get(events, State)),
            EventIds = maps:put(EventId, EventHash, maps:get(event_ids, State)),
            StoredFingerprint = stored_fingerprint(Meta, EventHash, Fingerprint),
            UpdatedIdempotency = maps:put(
                IdemKey, {EventId, StoredFingerprint, Partition, Seq}, Idempotency
            ),
            PartitionIndex = maps:get(partition_index, State),
            PartitionEntries = maps:get(Partition, PartitionIndex, gb_trees:empty()),
            UpdatedEntries = gb_trees:insert(Seq, {EventId, RaftIndex}, PartitionEntries),
            Witnessed = imboy_journal_s2c_delete:remember(Meta, Seq, Event, Version, ConvState),
            State1 = Witnessed#{
                pending_count => PendingCount + 1,
                pending_payload_bytes => PendingBytes + PayloadBytes,
                events => Events,
                event_ids => EventIds,
                idempotency => UpdatedIdempotency,
                partition_seq => maps:put(Partition, Seq, Seqs),
                partition_index => maps:put(Partition, UpdatedEntries, PartitionIndex)
            },
            Indexed = case Version >= 29 of
                true -> remember_c2c_wire_target(Meta, Stored, Event, remember_c2c_replay(Stored, State1));
                false -> State1
            end,
            State2 = case Version >= 24 of
                true -> record_group_action_target(Stored, prior_group_accepted_at(Stored), Indexed);
                false -> Indexed
            end,
            maybe_release_cursor(
                RaftIndex, State2, {ok, committed, EventId, Partition, Seq}
            )
    end.

stored_fingerprint(#{s2c_action := true}, Hash, _) -> {guarded_delete_v27, Hash};
stored_fingerprint(#{c2c_receipt := true}, Hash, _) -> {guarded_c2c_ack_v29, Hash};
stored_fingerprint(_, _, Fingerprint) -> Fingerprint.

%% Only the guarded C2C append can create a recipient index entry.
group_replay_metadata(V, #{system_time := Now, index := Index,
                          delete_source := {Tenant, _, _, Recipient, {c2c, _}}},
        #{event_type := <<"message.c2c.accepted">>, partition_key := <<"c2c:", _/binary>>} = Metadata)
  when V >= 29, is_integer(Now), Now > 0 ->
    Metadata#{c2c_replay_until_ms => Now + ?C2C_REPLAY_WINDOW_MS,
              c2c_inbox_key => {Tenant, Recipient, Index}};
%% Retention starts at ordered Ra admission, independent of client timestamps.
group_replay_metadata(V, #{system_time := Now},
        #{event_type := <<"message.c2c.accepted">>, partition_key := <<"c2c:", _/binary>>} = Metadata)
  when V >= 29, is_integer(Now), Now > 0 ->
    Metadata#{c2c_replay_until_ms => Now + ?C2C_REPLAY_WINDOW_MS};
group_replay_metadata(V, #{system_time := Now}, #{event_type := <<"message.c2g.accepted">>} = Metadata)
  when V >= 21, is_integer(Now) ->
    Metadata#{group_replay_until_ms => Now + ?C2G_REPLAY_WINDOW_MS};
%% PG30-C2G-ACTION-REPLAY: a committed action is only useful to a device that was
%% offline when it landed. Without this stamp the action lane falls through the
%% reclaim fallback in `group_reclaim_limit/4` and loses its bodies the moment the
%% projector acknowledges them, so the offline action page is permanently empty.
group_replay_metadata(V, #{system_time := Now}, #{event_type := <<"message.c2g.action.v1">>} = Metadata)
  when V >= 26, is_integer(Now) ->
    Metadata#{group_replay_until_ms => Now + ?C2G_REPLAY_WINDOW_MS};
group_replay_metadata(_, _, Metadata) ->
    Metadata.

%% PG30-C2G-CONV-SEQ: the conversation sequence a group hands to its next ordered
%% event. The floor is the already-projected message lane top
%% (`legacy_high_water_seq + c2g partition seq`), so a v27 snapshot and a v28
%% machine agree on every message appended so far; the counter only moves ahead
%% when an action lands between two messages.
declare_group_conv_seq(Version, _Meta, _Event, Metadata, State) when Version < 28 ->
    {Metadata, State};
declare_group_conv_seq(Version, Meta, Event, Metadata, State) when Version >= 28 ->
    case conv_group(Event) of
        undefined ->
            {Metadata, State};
        Group ->
            case group_conv_floor(Group, State) of
                undefined ->
                    %% No cutover mapping yet: there is no conversation space to
                    %% allocate from, so the event stays position-less instead of
                    %% inventing one.
                    {Metadata, State};
                Floor ->
                    Counters = maps:get(group_conv_seq, State, #{}),
                    Next = max(Floor, maps:get(Group, Counters, Floor)) + 1,
                    %% A projected conversation row needs the trusted acceptance
                    %% time too; the action event is built inside the machine, so
                    %% this is the only place that can stamp it.
                    Accepted = accepted_at_metadata(Meta, Metadata#{conv_seq => Next}),
                    {Accepted,
                     State#{group_conv_seq => maps:put(Group, Next, Counters)}}
            end
    end.

accepted_at_metadata(#{system_time := Now}, Metadata)
    when is_integer(Now), Now > 0 ->
    case maps:is_key(accepted_at_ms, Metadata) of
        true -> Metadata;
        false -> Metadata#{accepted_at_ms => Now}
    end;
accepted_at_metadata(_Meta, Metadata) ->
    Metadata.

%% Only the two conversation-ordered lanes share the counter. Device receipts and
%% delete witnesses keep their own sequence spaces.
conv_group(#{event_type := <<"message.c2g.accepted">>, partition_key := <<"c2g:", Rest/binary>>}) ->
    conv_group_id(Rest);
conv_group(#{
    event_type := <<"message.c2g.action.v1">>, partition_key := <<"c2gact:", Rest/binary>>
}) ->
    conv_group_id(Rest);
conv_group(_) ->
    undefined.

conv_group_id(Bin) ->
    try binary_to_integer(Bin) of
        Group when Group > 0 -> Group;
        _ -> undefined
    catch
        error:badarg -> undefined
    end.

group_conv_floor(Group, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case maps:find(Partition, maps:get(partition_cutovers, State, #{})) of
        {ok, #{legacy_high_water_seq := HighWater}} ->
            HighWater + maps:get(Partition, maps:get(partition_seq, State, #{}), 0);
        error ->
            undefined
    end.

%% An upgraded snapshot has no counter yet; rebuild it from what the message lane
%% has already consumed so the next append cannot reuse a projected position.
backfill_group_conv_seq(State) ->
    Cutovers = maps:get(partition_cutovers, State, #{}),
    Seqs = maps:get(partition_seq, State, #{}),
    Counters = maps:fold(
        fun
            (<<"c2g:", Rest/binary>>, #{legacy_high_water_seq := HighWater}, Acc) ->
                Partition = <<"c2g:", Rest/binary>>,
                case conv_group_id(Rest) of
                    undefined ->
                        Acc;
                    Group ->
                        maps:put(Group, HighWater + maps:get(Partition, Seqs, 0), Acc)
                end;
            (_, _, Acc) ->
                Acc
        end,
        maps:get(group_conv_seq, State, #{}),
        Cutovers
    ),
    State#{group_conv_seq => Counters}.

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
    [{append_rtc_signal, ExpectedSeq, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(ExpectedSeq), ExpectedSeq >= 0, Seq =:= ExpectedSeq + 1 ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_if_sequence, ExpectedSeq, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(ExpectedSeq), ExpectedSeq >= 0, Seq =:= ExpectedSeq + 1 ->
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
decode_append_commands(
    [{append_s2c_delete,_,_,_,_,_,#{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_group, _Group, _Epoch, _Version, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{leave_group_and_append, _Group, _Epoch, _Version, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_c2c_message_ack, _MsgId, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_c2c_device_ack, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_group_device_ack, _Group, _Epoch, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_group_action, _Group, _Epoch, _Request, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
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
                    {Pruned, Reclaimed} = reclaim_partition(Meta, Partition, State1),
                    State2 = schedule_checkpoint_reclaim(Meta, Partition, Pruned),
                    Effects = case Reclaimed of
                        true -> [{release_cursor, maps:get(index, Meta), State2}];
                        false -> []
                    end,
                    {State2, {ok, checkpointed, ThroughSeq}, Effects}
            end
    end;
checkpoint(_Meta, _ConsumerId, _Partition, _ThroughSeq, State) ->
    {State, {error, invalid_checkpoint}}.

reclaim_partition(Meta, Partition, State) ->
    SafeThrough = projected_through(Partition, State),
    Through = group_reclaim_limit(Meta, Partition, SafeThrough, State),
    reclaim_through(Partition, Through, State).

%% Shared by the message and the action lane: prune what every required consumer
%% has projected and what the replay window has released, then keep the timer.
reclaim_group_partition(Meta, Partition, Index, State) ->
    {Pruned, Reclaimed} = reclaim_partition(Meta, Partition, State),
    Next = schedule_checkpoint_reclaim(Meta, Partition, Pruned),
    case Reclaimed of
        true -> {Next, ok, [{release_cursor, Index, Next}]};
        false -> {Next, ok}
    end.

projected_through(Partition, State) ->
    case maps:get(required_consumers, State) of
        [] -> 0;
        Required ->
            Checkpoints = maps:get(checkpoints, State),
            lists:min([maps:get({Consumer, Partition}, Checkpoints, 0) || Consumer <- Required])
    end.

schedule_checkpoint_reclaim(#{machine_version := V}, <<"c2c:", _/binary>> = Partition, State)
    when V >= 29 ->
    schedule_reclaim(Partition, State);
schedule_checkpoint_reclaim(#{machine_version := V}, Partition, State) when V >= 23 ->
    schedule_group_reclaim(Partition, State);
schedule_checkpoint_reclaim(_, _, State) ->
    State.

%% One deadline per eligible group. The leader tick need only inspect the
%% earliest deadline; Ra still checks the live projection and clock on apply.
schedule_group_reclaim(<<"c2g:", _/binary>> = Partition, State) ->
    schedule_reclaim(Partition, State);
%% Action bodies also expire on a timer, not only on the next projection
%% checkpoint: a quiet group would otherwise keep them until another event lands
%% on the same partition.
schedule_group_reclaim(<<"c2gact:", _/binary>> = Partition, State) ->
    schedule_reclaim(Partition, State);
schedule_group_reclaim(_, State) ->
    State.

schedule_reclaim(Partition, State) ->
    Keys = maps:get(group_reclaim_keys, State, #{}),
    Queue = maps:get(group_reclaim_queue, State, gb_sets:empty()),
    {NextKeys, NextQueue} = case maps:take(Partition, Keys) of
        {Old, Rest} -> {Rest, gb_sets:delete(Old, Queue)};
        error -> {Keys, Queue}
    end,
    case group_reclaim_deadline(Partition, State) of
        {ok, Deadline} ->
            Key = {Deadline, Partition},
            State#{group_reclaim_keys => NextKeys#{Partition => Key},
                group_reclaim_queue => gb_sets:add(Key, NextQueue)};
        none ->
            State#{group_reclaim_keys => NextKeys, group_reclaim_queue => NextQueue}
    end.

group_reclaim_deadline(Partition, State) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    case gb_trees:is_empty(Index) of
        true -> none;
        false ->
            {Seq, {Id, _}} = gb_trees:smallest(Index),
            case Seq =< projected_through(Partition, State) of
                true -> {ok, maps:get(replay_deadline_key(Partition), maps:get(Id, maps:get(events, State)), 0)};
                false -> none
            end
    end.

group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"c2c:", _/binary>> = Partition,
        SafeThrough, State) when V >= 29, is_integer(Now), Now > 0 ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"c2c:", _/binary>>, _, _) when V >= 29 ->
    0;
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"c2g:", _/binary>> = Partition,
        SafeThrough, State) when V >= 21, is_integer(Now) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"c2g:", _/binary>>, _, _) when V >= 21 ->
    0;
%% PG30-C2G-ACTION-REPLAY: the action lane keeps the same bounded retention as the
%% message lane. Before v26 these partitions fell through to the last clause below
%% and were pruned as soon as every required consumer had projected them.
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"c2gact:", _/binary>> = Partition,
        SafeThrough, State) when V >= 26, is_integer(Now) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"c2gact:", _/binary>>, _, _) when V >= 26 ->
    0;
group_reclaim_limit(_, _, SafeThrough, _) ->
    SafeThrough.

replay_reclaim_prefix(Iterator, Events, DeadlineKey, Now, SafeThrough) ->
    case gb_trees:next(Iterator) of
        {Seq, {Id, _}, Rest} when Seq =< SafeThrough ->
            case maps:get(DeadlineKey, maps:get(Id, Events), 0) > Now of
                true -> Seq - 1;
                false -> replay_reclaim_prefix(Rest, Events, DeadlineKey, Now, SafeThrough)
            end;
        _ ->
            SafeThrough
    end.

replay_deadline_key(<<"c2c:", _/binary>>) ->
    c2c_replay_until_ms;
replay_deadline_key(_) ->
    group_replay_until_ms.

reclaim_through(_Partition, 0, State) ->
    {State, false};
reclaim_through(Partition, ThroughSeq, State) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    Events0 = maps:get(events, State),
    Inbox0 = maps:get(c2c_replay_inbox, State, gb_trees:empty()),
    {Index1, Events1, Inbox1, CountRemoved, BytesRemoved} =
        reclaim_index_through(ThroughSeq, Index, Events0, Inbox0, 0, 0),
    Next = case Inbox1 =:= Inbox0 of
        true -> State;
        false -> State#{c2c_replay_inbox => Inbox1}
    end,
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
    {Next#{
        events => Events1,
        partition_index => PartitionIndex1,
        reclaimed_through => Reclaimed1,
        pending_count => maps:get(pending_count, State) - CountRemoved,
        pending_payload_bytes => maps:get(pending_payload_bytes, State) - BytesRemoved
    }, CountRemoved > 0}.

reclaim_index_through(ThroughSeq, Index, Events, Inbox, Count, Bytes) ->
    case gb_trees:is_empty(Index) of
        true ->
            {Index, Events, Inbox, Count, Bytes};
        false ->
            {SmallestSeq, _} = gb_trees:smallest(Index),
            case SmallestSeq =< ThroughSeq of
                false ->
                    {Index, Events, Inbox, Count, Bytes};
                true ->
                    {_Seq, {EventId, _RaIndex}, Index1} = gb_trees:take_smallest(Index),
                    case maps:take(EventId, Events) of
                        {Metadata, Events1} ->
                            reclaim_index_through(
                                ThroughSeq,
                                Index1,
                                Events1,
                                remove_c2c_replay(Metadata, Inbox),
                                Count + 1,
                                Bytes + maps:get(payload_bytes, Metadata)
                            );
                        error ->
                            reclaim_index_through(ThroughSeq, Index1, Events, Inbox, Count, Bytes)
                    end
            end
    end.

remove_c2c_replay(#{c2c_inbox_key := Key, event_id := Id}, Inbox) ->
    case gb_trees:lookup(Key, Inbox) of
        {value, #{event_id := Id}} -> gb_trees:delete(Key, Inbox);
        _ -> Inbox
    end;
remove_c2c_replay(_, Inbox) ->
    Inbox.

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
