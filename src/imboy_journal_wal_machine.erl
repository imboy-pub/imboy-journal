-module(imboy_journal_wal_machine).
-behaviour(ra_machine).

-export([
    init/1,
    init_aux/1,
    handle_aux/5,
    version/0,
    apply/3,
    apply_verified_checkpoint/4,
    tick/2,
    query_event_metadata/2,
    query_scheduled_recipient_holds/4,
    query_partition_metadata/4,
    query_checkpoint/3,
    query_partition_owner/2,
    query_live_indexes/1,
    query_partitions/1,
    query_partition_head/2,
    query_partition_progress/3,
    live_indexes/1,
    overview/1
]).

-define(DEFAULT_MAX_EVENTS, 100000).
-define(DEFAULT_MAX_PAYLOAD_BYTES, 1048576).
-define(DEFAULT_MAX_READ_PAGE_SIZE, 1000).
-define(DEFAULT_MAX_PENDING_PAYLOAD_BYTES, 1073741824).

%% Ra negotiates the effective version in its log before owner commands can run.
-define(MACHINE_VERSION, 68).
-define(C2C_REPLAY_WINDOW_MS, 3600000).
-define(C2G_REPLAY_WINDOW_MS, 3600000).
-define(FENCED_REPLAY_WINDOW_MS, 3600000).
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
handle_aux(Role,{call,_},{workspace_human_capability,Server},Aux,Internal)
  when Role=:=leader; Role=:=follower ->
    Info=ra_aux:members_info(Internal),
    Result=case {application:get_env(imboy_journal,mode,single),ra_aux:effective_machine_version(Internal),
                 maps:keys(Info),maps:get(Server,Info,undefined)} of
        {single,68,[Server],#{voter_status:=#{membership:=voter}}} when element(2,Server)=:=node() ->
            case imboy_journal_member_receipt:workspace_bundle() of {ok,D}->{ready,68,D}; _->unknown end;
        _->unknown
    end,
    {reply,Result,Aux,Internal};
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
%% The revision check and original C2C lease/append are one Ra transition.
%% The immutable expected-revision digest participates in event idempotency.
apply(#{machine_version := V} = Meta,
      {append_if_owner_and_revisions, Epoch, Proof, Expected, Event}, State)
    when V >= 67, is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_map(Proof), is_map(Event) ->
    append_if_owner_and_revisions(Meta,Epoch,Proof,Expected,Event,State);
apply(_, {append_if_owner_and_lease, _, _, Event}, State)
    when is_map_key(revision_preconditions_required,Event);
         is_map_key(revision_precondition_digest,Event) ->
    {State,{error,revision_precondition_required}};
apply(#{machine_version := V} = Meta,
      {append_if_owner_and_lease, Epoch, Proof, Event}, State)
    when V >= 5, is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_map(Proof), is_map(Event) ->
    append_if_owner_and_lease(Meta, Epoch, Proof, Event, State);
apply(#{machine_version := V}, {append_if_owner_and_lease, _, _, _}, State)
    when V >= 5 ->
    {State, {error, invalid_owner_lease_append}};
apply(#{machine_version := V} = Meta, {append_if_session_lease, Proof, Event}, State)
    when V >= 62, is_map(Proof), is_map(Event) ->
    append_if_session_lease(Meta, Proof, Event, State);
apply(#{machine_version := V}, {append_if_session_lease, _, _}, State)
    when V >= 62 ->
    {State, {error, invalid_session_lease_event}};
%% Keep v50 replay semantics while requiring the bound command for new writes.
apply(#{machine_version := 50} = Meta, {append_enterprise_c2c, Epoch, Lease, Authority, Event}, State) ->
    enterprise_c2c_apply(Meta, Epoch, Lease, Authority, Event, State);
apply(#{machine_version := V} = Meta, {append_enterprise_c2c_bound, Epoch, Lease, Authority, Event}, State)
    when V >= 51 ->
    enterprise_c2c_apply(Meta#{enterprise_bound_lease => true}, Epoch, Lease, Authority, Event, State);
apply(#{machine_version := V} = Meta, {append_enterprise_channel, Request, Proof, Authority, Event}, State)
    when V >= 51 ->
    enterprise_channel_apply(Meta#{enterprise_bound_group_lease => true}, Request, Proof, Authority, Event, State);
apply(#{machine_version := V} = Meta, {append_cs_device_ack, Request, Proof, Receipt}, State)
    when V >= 58 ->
    append_cs_device_ack(Meta, Request, Proof, Receipt, State);
apply(#{machine_version := V} = Meta, {verify_cs_device_ack, Id, Partition, Seq, Accepted, Digest}, State)
    when V >= 58 ->
    Result = imboy_journal_cs_device_ack:verify(Id, Partition, Seq, Accepted, Digest, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta, {append_cs_widget_event, Request, Proof}, State)
    when V >= 57 ->
    append_cs_widget_event(Meta, Request, Proof, State);
apply(#{machine_version := V} = Meta, {cs_widget_receipt, Request, Proof}, State)
    when V >= 57 ->
    control_result(Meta, {State, query_cs_widget_receipt(Meta, Request, Proof, State)});
apply(#{machine_version := V} = Meta, {cs_widget_response, Request, Proof}, State)
    when V >= 57 ->
    control_result(Meta, {State, query_cs_widget_response(Meta, Request, Proof, State)});
apply(#{machine_version := V} = Meta, {cs_widget_replay, Request, Proof, ReplyTo, Ref}, State)
    when V >= 57 ->
    cs_widget_replay(Meta, Request, Proof, ReplyTo, Ref, State);
apply(#{machine_version := V} = Meta, {cs_response_seed, Tenant, Scope, #{consumer := Consumer} = Seed}, State)
    when V >= 56, is_binary(Tenant), is_binary(Scope) ->
    Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
    Progress = query_partition_progress(Consumer, Partition, State),
    control_result(Meta, imboy_journal_cs_response:seed(Tenant, Scope, Seed, Progress, State));
apply(#{machine_version := V} = Meta, {cs_response_state, Request, Proof}, State)
    when V >= 56 ->
    control_result(Meta, {State, query_cs_response(Request, Proof, Meta, State)});
apply(#{machine_version := V} = Meta, {cs_conversation_replay, Request, Proof, ReplyTo, Ref}, State)
    when V >= 55 ->
    cs_conversation_replay(Meta, Request, Proof, ReplyTo, Ref, State);
apply(#{machine_version := V, system_time := Now} = Meta,
      {cs_legacy_reservation, Tenant, Scope, {reserve_batch, _, Ids} = Operation}, State)
  when V >= 60, is_integer(Now), Now > 0, is_list(Ids), length(Ids) =< 128 ->
    %% New cutover reservations join the retention index with their own reservation time.
    Seen = maps:get(idempotency, State),
    {Next, Entry} = imboy_journal_cs_legacy:apply(Tenant, Scope, Operation, State),
    Reserved = [Id || Id <- Ids, maps:is_key(Id, maps:get(idempotency, Next)), not maps:is_key(Id, Seen)],
    control_result(Meta, {imboy_journal_retention:track_reservations(Now, Reserved, Next), Entry});
apply(#{machine_version := V} = Meta, {cs_legacy_reservation, Tenant, Scope, Operation}, State)
  when V >= 54 ->
    control_result(Meta, imboy_journal_cs_legacy:apply(Tenant, Scope, Operation, State));
apply(#{machine_version := V}, {append_fenced_event, #{scope := <<"cs-conversation:", _/binary>>}, _, _}, State)
    when V >= 53 ->
    {State, {error, invalid_idempotency_profile}};
apply(#{machine_version := V},
      {append_fenced_event_with_receipt, #{scope := <<"cs-conversation:", _/binary>>}, _, _}, State)
    when V >= 53 ->
    {State, {error, invalid_idempotency_profile}};
apply(#{machine_version := 53} = Meta, {append_cs_conversation_event, Request, Proof, Event}, State) ->
    append_cs_conversation_fenced(Meta, Request, Proof, Event, State);
apply(#{machine_version := V}, {Command, #{minimum_accepted_at_ms := Min}, _, _}, State)
    when ((V >= 54 andalso V < 56 andalso Command =:= append_cs_conversation_event_v54) orelse
          (V >= 56 andalso Command =:= append_cs_conversation_event_v56)),
         (not is_integer(Min) orelse Min < 0 orelse Min > 16#7fffffffffffffff) ->
    {State, {error, invalid_cs_acceptance_clock}};
apply(#{machine_version := V} = Meta, {Command, Request, Proof, Event}, State)
    when (V >= 54 andalso V < 56 andalso Command =:= append_cs_conversation_event_v54) orelse
         (V >= 56 andalso Command =:= append_cs_conversation_event_v56) ->
    append_cs_conversation_fenced(Meta, Request, Proof, Event, State);
apply(#{machine_version := V} = Meta, {Command, Request, Proof}, State)
    when is_map(Request),
         ((V =:= 53 andalso Command =:= cs_conversation_event_receipt) orelse
          (V >= 54 andalso V < 56 andalso Command =:= cs_conversation_event_receipt_v54) orelse
          (V >= 56 andalso Command =:= cs_conversation_event_receipt_v56)) ->
    Reply = case imboy_journal_fenced_append:cs_event(Request#{payload => <<0>>}, Proof) of
        {ok, Event} -> imboy_journal_fenced_append:cs_receipt(Request, Proof, Meta, Event, State);
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta, {append_fenced_event, Request, Proof, Event}, State) when V >= 44 ->
    append_fenced(Meta, Request, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {append_fenced_event_with_receipt, #{receipt := Receipt} = Request, Proof, Event}, State)
    when V >= 52 ->
    case imboy_journal_fenced_append:valid_receipt(Receipt) of
        true -> append_fenced(Meta#{fenced_receipt => Receipt}, Request, Proof, Event, State);
        false -> {State, {error, invalid_fenced_receipt}}
    end;
apply(#{machine_version := V} = Meta, {fenced_event_receipt, Request, Proof}, State)
    when V >= 52, is_map(Request) ->
    Reply = case imboy_journal_fenced_append:event(Request#{payload => <<0>>}, Proof) of
        {ok, Event} -> imboy_journal_fenced_append:receipt(Request, Proof, Meta, Event, State);
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta, {verify_fenced_event, Id, Partition, Seq, Accepted, Hash}, State)
  when V >= 44 ->
    Result = verify_fenced_provenance(Id, Partition, Seq, Accepted, Hash, false, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta, {verify_enterprise_channel, Id, Partition, Seq, Accepted, Hash}, State)
    when V >= 51 ->
    Result = verify_fenced_provenance(Id, Partition, Seq, Accepted, Hash, true, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := 34}, {append_c2c_mutation, _, #{kind := read}, _, _}, State) ->
    {State, {error, unsupported_command}};
apply(#{machine_version := V} = Meta,
      {append_c2c_mutation, Epoch, Request, Proof, Event}, State) when V >= 34 ->
    case imboy_journal_c2c_mutation:event(Epoch, Request, Proof) of
        {ok, Event} ->
            case imboy_journal_c2c_mutation:authorize(Epoch, Request, Proof, Meta, Event, State) of
                ok ->
                    case validate_event(Event, State) of
                        ok -> append_valid_event(Meta#{c2c_mutation => {Epoch, Proof}}, Event, State);
                        Error -> {State, Error}
                    end;
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_c2c_mutation}}
    end;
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
%% Only the replicated successful V68 decision returns its own authoritative
%% timestamp. No caller timestamp, backdating or tolerance is accepted.
apply(#{machine_version := 68, system_time := Issued} = Meta,
      {ensure_enterprise_lease_versions_at, Aud, #{device := <<"enterprise-http:v1">>} = Identity}, State)
    when is_integer(Issued), Issued > 0, Issued =< ?MAX_EPOCH ->
    case imboy_journal_lease:ensure_versions(Aud, Identity, State) of
        {Next, {ok, Versions}} -> control_result(Meta, {Next, {ok, Versions, Issued}});
        {_, {error, _} = Error} -> control_result(Meta, {State, Error})
    end;
apply(#{machine_version := 68, system_time := Issued},
      {ensure_enterprise_lease_versions_at, _, _}, State)
    when is_integer(Issued), Issued > 0, Issued =< ?MAX_EPOCH ->
    {State, {error, invalid_lease_identity}};
apply(#{machine_version := 68}, {ensure_enterprise_lease_versions_at, _, _}, State) ->
    {State, {error, lease_time_unavailable}};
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
      {activate_parent_group_baseline, Group, Tenant, Epoch, HighWater, Members, Token}, State)
    when V >= 42, is_integer(Group), Group > 0, Group =< ?MAX_EPOCH,
         is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(HighWater), HighWater >= 0, HighWater < ?MAX_EPOCH ->
    Result = case activate_group_baseline(Group, Tenant, Epoch, HighWater, Members, State) of
        {Activated, {ok, _} = Mapping} ->
            case imboy_journal_parent_auth:initial_hold(Tenant, Group, Epoch, Token, Activated) of
                {Held, ok} -> {Held, Mapping};
                {_, Error} -> {State, Error}
            end;
        Error -> Error
    end,
    control_result(Meta, Result);
apply(#{machine_version := V} = Meta,
      {activate_group_baseline, Group, Tenant, Epoch, HighWater, Members}, State)
    when V >= 8, is_integer(Group), Group > 0, Group =< ?MAX_EPOCH,
         is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(HighWater), HighWater >= 0, HighWater < ?MAX_EPOCH ->
    control_result(Meta, activate_group_baseline(Group, Tenant, Epoch, HighWater, Members, State));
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
    %% A personal first admission is an ordinary member, never a role update.
    Ranked = case {V >= 64, Member, Result, Updated =/= State} of
        {true, #{status := active, version := 1}, ok, true} ->
            case maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined) of
                {Tenant, Epoch} ->
                    imboy_journal_group_auth:rejoin_moderation_role(Group, Epoch, {Actor, 1}, Updated);
                _ -> Updated
            end;
        _ -> Updated
    end,
    control_result(Meta, imboy_journal_s2c_delete:member_transition(
        Meta, Group, Tenant, Epoch, Actor, Member, State, {Ranked, Result}
    ));
apply(#{machine_version := V} = Meta,
      {record_personal_group_scope, Tenant, Group, Epoch}, State)
    when V >= 39, is_integer(Group), Group > 0 ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    Cutovers = maps:get(partition_cutovers, State, #{}),
    case {maps:get(Partition, Cutovers, undefined), query_partition_owner(Partition, State)} of
        {#{tenant := Tenant, cutover_epoch := Epoch}, {ok, {active, Epoch}}} ->
            Scopes = maps:get(personal_group_scopes, State, #{}),
            control_result(Meta, {State#{personal_group_scopes => Scopes#{Group => {Tenant, Epoch}}}, ok});
        _ -> {State, {error, group_owner_mismatch}}
    end;
apply(#{machine_version := V} = Meta,
      {personal_group_scope_ready, Tenant, Group, Epoch}, State)
    when V >= 39, is_integer(Group), Group > 0 ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
    Ready = Scope =:= {Tenant, Epoch} andalso
        query_partition_owner(Partition, State) =:= {ok, {active, Epoch}},
    control_result(Meta, {State, {ok, Ready}});
apply(#{machine_version := V} = Meta,
      {group_alias_member_context, Group, Proof}, State) when V >= 39, is_integer(Group), Group > 0 ->
    control_result(Meta, {State, group_alias_member_context(Group, Proof, Meta, State)});
apply(#{machine_version := V} = Meta,
      {check_group_alias_notice, Tenant, Group, Epoch, Actor, ActorVersion, Recipient, RecipientVersion}, State)
    when V >= 39 ->
    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
    Allowed = Scope =:= {Tenant, Epoch} andalso
        imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State) =:= {ok, active, ActorVersion}
        andalso imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Recipient, State)
            =:= {ok, active, RecipientVersion},
    control_result(Meta, {State, {ok, Allowed}});
apply(#{machine_version := V} = Meta,
      {group_alias_context, Group, Epoch, Version, Proof}, State) when V >= 39 ->
    Reply = case imboy_journal_group_auth:alias_audience(Group, Epoch, Version, Proof, Meta, State) of
        {ok, Audience} -> {ok, group_control_seq(Group, State) + 1, Audience};
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {append_group_alias, Group, Epoch, Version, Proof, Request, Event, Revision, Index}, State)
    when V >= 39, is_map(Index), map_size(Index) =< 5000 ->
    append_group_alias(Meta, Group, Epoch, Version, Proof, Request, Event, Revision, Index, State);
apply(#{machine_version := V} = Meta,
      {check_group_mute_notice, Tenant, Group, Epoch, Target, TargetVersion, Recipient, RecipientVersion},
      State) when V >= 41 ->
    Allowed = imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Target, State)
            =:= {ok, active, TargetVersion} andalso
        imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Recipient, State)
            =:= {ok, active, RecipientVersion},
    control_result(Meta, {State, {ok, Allowed}});
apply(#{machine_version := V} = Meta, {hold_group_parent_authority, Tenant, Group, Epoch, Revision, Token}, State)
    when V >= 41 ->
    control_result(Meta, imboy_journal_parent_auth:hold(Tenant, Group, Epoch, Revision, Token, State));
apply(#{machine_version := V} = Meta, supports_read_only_group_parent, State) when V >= 42 ->
    control_result(Meta, {State, ok});
apply(#{machine_version := V} = Meta, supports_workspace_group_activation, State) when V >= 46 ->
    control_result(Meta, {State, ok});
apply(#{machine_version:=68}=Meta,{publish_workspace_rejoin_parent,T,G,E,Rev,Token,Grants},State)->
    control_result(Meta,publish_workspace_rejoin_parent(T,G,E,Rev,Token,Grants,Meta,State));
%% This prefix is reserved for the new V68 command; an old generic publish
%% cannot create a predecessor grant consumable without the scoped marker.
apply(#{machine_version:=V},{publish_group_parent_authority,_,_,_,_,<<"workspace-refresh:qr-rejoin:",_/binary>>,_},State)
  when V>=41->{State,{error,invalid_group_parent_grants}};
apply(#{machine_version := V} = Meta, {publish_group_parent_authority, Tenant, Group, Epoch, Revision, Token, Grants}, State)
    when V >= 41 ->
    control_result(Meta, publish_ordinary_parent(Tenant,Group,Epoch,Revision,Token,Grants,Meta,State));
apply(#{machine_version := V, system_time := Now} = Meta, {check_group_parent_authority, Tenant, Group, Epoch, Uid}, State)
    when V >= 41 ->
    control_result(Meta, {State, imboy_journal_parent_auth:check(Tenant, Group, Epoch, Uid, Now, State)});
apply(#{machine_version := V} = Meta, {group_parent_departure_ready, Tenant, Group, Epoch, Token}, State)
    when V >= 41 ->
    Ready = imboy_journal_parent_auth:departure_ready(Tenant, Group, Epoch, Token, State),
    control_result(Meta, {State, {ok, Ready}});
apply(#{machine_version := V} = Meta,
      {group_parent_departure_snapshot, Tenant, Group, Epoch, Revision, Token, Uid}, State)
    when V >= 41 ->
    Reply = imboy_journal_parent_auth:departure_snapshot(Tenant, Group, Epoch, Revision, Token, Uid, State),
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {revoke_group_parent_member, Tenant, Group, Epoch, Uid, Version, Revision, Token, Event}, State)
    when V >= 41 ->
    revoke_group_parent_member(Meta, Tenant, Group, Epoch, Uid, Version, Revision, Token, Event, State);
apply(#{machine_version := V} = Meta, supports_channel_admission, State) when V >= 43 ->
    control_result(Meta, {State, ok});
apply(#{machine_version := V} = Meta,
      {admit_channel_group_member, Tenant, Group, Epoch, Actor, Capacity, Revision,
       <<"channel-admit:", _/binary>> = Token}, State) when V >= 43 ->
    admit_channel_group_member(Meta, Tenant, Group, Epoch, Actor, Capacity, Revision, Token, State);
apply(#{machine_version := V} = Meta, {bind_group_moderation_roles, Tenant, Group, Epoch, Roles}, State)
    when V >= 41, is_map(Roles), map_size(Roles) =< 5000 ->
    control_result(Meta, imboy_journal_group_auth:bind_moderation_roles(Group, Tenant, Epoch, Roles, State));
apply(#{machine_version := V} = Meta, {authorized_group_mute_context, Group, Target, Proof}, State)
    when V >= 41, is_integer(Group), Group > 0 ->
    Reply = case authorized_mute_context(Group, Target, Proof, Meta, State) of
        {ok, Epoch, ActorVersion, TargetVersion, Audience} ->
            {ok, Epoch, ActorVersion, TargetVersion, group_control_seq(Group, State) + 1, Audience};
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {authorized_group_mute, #{tenant := Tenant, actor := Actor} = Proof,
       {append_group_mute, Tenant, Group, Epoch,
        #{actor := Actor, actor_version := ActorVersion, target := Target,
          target_version := TargetVersion} = Request, Event, Revision, Index}}, State)
    when V >= 41, is_map(Index), map_size(Index) =< 5000, is_integer(Group), Group > 0 ->
    case authorized_mute_context(Group, Target, Proof, Meta, State) of
        {ok, Epoch, ActorVersion, TargetVersion, _} ->
            append_group_mute(Meta, Tenant, Group, Epoch, Request, Event, Revision, Index, State);
        {error, _} = Error -> {State, Error};
        _ -> {State, {error, group_moderation_authority_changed}}
    end;
apply(#{machine_version := V} = Meta, {parent_group_moderation_roles_ready, Tenant, Group, Epoch, Scope}, State)
    when V >= 46, (Scope =:= workspace orelse Scope =:= channel) ->
    Reply = case imboy_journal_group_auth:parent_moderation_roles_ready(Group, Tenant, Epoch, State) of
        {ok, true} when Scope =:= channel ->
            Channels = maps:get(channel_discussion_role_scopes, State, #{}),
            {ok, maps:get({Group, Epoch}, Channels, undefined) =:= Tenant};
        Result -> Result
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta, {bind_channel_group_moderation_roles, Tenant, Group, Epoch, Roles}, State)
    when V >= 46, is_map(Roles), map_size(Roles) =< 5000 ->
    control_result(Meta, imboy_journal_group_auth:bind_channel_moderation_roles(Group, Tenant, Epoch, Roles, State));
apply(#{machine_version := V} = Meta, {bind_parent_group_moderation_roles, Tenant, Group, Epoch, Roles}, State)
    when V >= 46, is_map(Roles), map_size(Roles) =< 5000 ->
    control_result(Meta, imboy_journal_group_auth:bind_parent_moderation_roles(Group, Tenant, Epoch, Roles, State));
apply(#{machine_version := V} = Meta, {check_group_role_notice, Tenant, Group, Epoch, Members}, State)
    when V >= 46, is_list(Members), length(Members) >= 2, length(Members) =< 3 ->
    Current = [check_role_notice_member(Tenant, Group, Epoch, Member, Meta, State) || Member <- Members],
    Reply = case lists:member(unavailable, Current) of
        true -> {error, group_parent_authority_unavailable};
        false -> {ok, Current}
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta, {group_role_receipt, Group, Input, Proof}, State)
    when V >= 47 ->
    control_result(Meta, {State, group_role_receipt(Group, Input, Proof, Meta, State)});
apply(#{machine_version := V} = Meta, {group_role_request_context, Group, Input, Proof}, State)
    when V >= 47 ->
    Reply = case group_role_receipt(Group, Input, Proof, Meta, State) of
        {ok, missing} -> group_role_change_context(Group, maps:get(target, Input), Proof, Meta, State);
        Result -> Result
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta, {group_role_change_context, Group, Target, Proof}, State)
    when V >= 46, is_integer(Group), Group > 0, is_integer(Target), Target > 0 ->
    control_result(Meta, {State, group_role_change_context(Group, Target, Proof, Meta, State)});
apply(#{machine_version := V} = Meta,
      {append_group_role_change, Group, Epoch, Request, Proof, Event, Revision, Index}, State)
    when V >= 46, is_integer(Group), Group > 0, is_map(Index), map_size(Index) =< 5000 ->
    append_group_role_change(Meta, Group, Epoch, Request, Proof, Event, Revision, Index, State);
apply(#{machine_version := V} = Meta, {group_mute_context, Tenant, Group, Epoch}, State)
    when V >= 41 ->
    Reply = case imboy_journal_group_auth:mute_audience(Tenant, Group, Epoch, State) of
        {ok, Audience} -> {ok, group_control_seq(Group, State) + 1, Audience};
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {append_group_mute, Tenant, Group, Epoch, Request, Event, Revision, Index}, State)
    when V >= 41, is_map(Index), map_size(Index) =< 5000 ->
    append_group_mute(Meta, Tenant, Group, Epoch, Request, Event, Revision, Index, State);
apply(#{machine_version := V} = Meta,
      {group_rejoin_context, Tenant, Group, Epoch, Actor}, State) when V >= 38 ->
    Reply = case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State) of
        {ok, revoked, Version} -> {ok, Version, group_position(Group, State)};
        {ok, _, _} -> {error, group_member_version_mismatch};
        {ok, absent} -> {error, group_member_version_mismatch};
        Error -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := 68}=Meta,
      {rejoin_workspace_group,T,G,E,U,V,Position,Capacity,Authority,Event},State) ->
    case imboy_journal_group_auth:rejoin_event(T,G,E,U,V,Position) of
        {ok,Event}->workspace_rejoin(Meta,T,G,E,U,V,Position,Capacity,Authority,Event,State);
        _->{State,{error,invalid_group_rejoin_event}}
    end;
apply(#{machine_version := V} = Meta,
      {rejoin_group, Tenant, Group, Epoch, Actor, Version, Position, MaxMembers, Authority, Event}, State) when V >= 38 ->
    case imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, Actor, Version, Position) of
        {ok, Event} -> rejoin_group(Meta, Tenant, Group, Epoch, Actor, Version, Position, MaxMembers, Authority, Event, State);
        _ -> {State, {error, invalid_group_rejoin_event}}
    end;
apply(#{machine_version := V} = Meta,
      {leave_group, Group, Epoch, Version, Proof}, State) when V >= 8, V < 36 ->
    control_result(Meta, imboy_journal_group_auth:leave(Group, Epoch, Version, Proof, Meta, State));
apply(#{machine_version := V} = Meta,
      {leave_group_and_append, Group, Epoch, Version, Proof, Event}, State) when V >= 9, V < 36 ->
    leave_group_and_append(Meta, Group, Epoch, Version, Proof, Event, State);
%% Dedicated V68 workspace command identities preserve the historical
%% personal-only command outcomes. Only replicated dispatch stamps this flag.
apply(#{machine_version := 68}=Meta,{workspace_group_batch_audience,G,E,Rows,P},State) ->
    ?MODULE:apply(Meta#{workspace_human_removal=>true},{group_batch_audience,G,E,Rows,P},State);
apply(#{machine_version := 68}=Meta,{remove_workspace_group_batch,G,E,Items,P},State) ->
    ?MODULE:apply(Meta#{workspace_human_removal=>true},{remove_group_batch,G,E,Items,P},State);
apply(#{machine_version := 68}=Meta,{workspace_group_removal_audience,G,E,R,P},State) ->
    ?MODULE:apply(Meta#{workspace_human_removal=>true},{group_removal_audience,G,E,R,P},State);
apply(#{machine_version := 68}=Meta,{remove_workspace_group_with_notices,G,E,R,P,Event,Index},State) ->
    ?MODULE:apply(Meta#{workspace_human_removal=>true},{remove_group_with_notices,G,E,R,P,Event,Index},State);
apply(#{machine_version := V} = Meta, {group_batch_audience,G,E,Rows,P}, State) when V >= 65 ->
    case imboy_journal_group_removal:valid_batch(Rows,G,E) of
        true -> control_result(Meta,{State,batch_audience(Rows,G,E,P,Meta,State)});
        false -> {State,{error,invalid_group_removal}}
    end;
apply(#{machine_version := V} = Meta, {remove_group_batch,G,E,Items,P}, State)
        when V >= 65, is_list(Items), length(Items) =< 128 ->
    Rows = [R || {R,_,Index} <- Items, is_map(Index)],
    case length(Rows) =:= length(Items) andalso imboy_journal_group_removal:valid_batch(Rows,G,E) of
        true ->
            case apply_removals(Items,G,E,P,Meta,State,already_revoked) of
                {error,_} = Error -> {State,Error};
                {Next,Reply} -> maybe_release_cursor(maps:get(index,Meta),Next,Reply)
            end;
        false -> {State,{error,invalid_group_removal}}
    end;
apply(#{machine_version := V} = Meta, {group_removal_audience, G, E, R, P}, State) when V >= 64 ->
    Reply = case removal_transition(G, E, R, P, Meta, State) of
        {_, {ok, revoked, _}} -> {ok, imboy_journal_group_auth:active_recipients(G, E, State)};
        {_, {ok, retry, _}} -> {ok, []};
        {_, Error} -> Error
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {remove_group_with_notices, G, E, R, P, Event, Index}, State) when V >= 64 ->
    case imboy_journal_group_removal:event(G, E, R, P) of
        {ok, Event} -> remove_group_with_notices(Meta, G, E, R, P, Event, Index, State);
        _ -> {State, {error, invalid_group_removal_event}}
    end;
%% New callers must not prepare a leave until Ra has activated the owner fence.
apply(#{machine_version := V} = Meta, {group_self_leave_audience, Group, Epoch, Version, Proof}, State) when V >= 48 ->
    control_result(Meta, {State, group_leave_audience(Meta, Group, Epoch, Version, Proof, State)});
apply(#{machine_version := V} = Meta, {group_leave_audience, Group, Epoch, Version, Proof}, State) when V >= 36 ->
    control_result(Meta, {State, group_leave_audience(Meta, Group, Epoch, Version, Proof, State)});
apply(#{machine_version := V} = Meta,
      {leave_group_with_notices, Group, Epoch, Version, Proof, Event, Index}, State) when V >= 36 ->
    leave_group_with_notices(Meta, Group, Epoch, Version, Proof, Event, Index, State);
apply(#{machine_version := V} = Meta,
      {dissolve_group, Tenant, Group, Epoch, Actor, Event}, State) when V >= 33, V < 36 ->
    dissolve_group(Meta, Tenant, Group, Epoch, Actor, Event, State);
apply(#{machine_version := V} = Meta, group_control_ready, State) when V >= 36 ->
    control_result(Meta, {State, {ok, V}});
apply(#{machine_version := V} = Meta, {group_dissolution_audience, Tenant, Group, Epoch}, State) when V >= 36 ->
    control_result(Meta, {State, group_dissolution_audience(Tenant, Group, Epoch, State)});
apply(#{machine_version := V} = Meta,
      {dissolve_group_with_notices, Tenant, Group, Epoch, Actor, Event, Notices}, State) when V >= 36 ->
    dissolve_group_with_notices(Meta, Tenant, Group, Epoch, Actor, Event, Notices, State);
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
apply(#{machine_version := V} = Meta, {enterprise_group_send_context, Group, Epoch, Proof}, State) when V >= 51 ->
    Result = imboy_journal_group_auth:send_context(Group, Epoch, Proof,
        Meta#{enterprise_bound_group_lease => true}, State),
    control_result(Meta, {State, Result});
apply(#{machine_version := V} = Meta,
      {enterprise_system_group_send_context, Group, Epoch, Proof, Source, Display, Authority}, State)
    when V >= 68 ->
    enterprise_system_group_context(Meta#{enterprise_bound_group_lease => true},
        Group, Epoch, Proof, Source, Display, Authority, State);
apply(#{machine_version := V} = Meta, {enable_group_encryption, Tenant, Group, Epoch, Actor}, State)
    when V >= 61, is_binary(Tenant), byte_size(Tenant) > 0,
         is_integer(Group), Group > 0, Group =< ?MAX_EPOCH,
         is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(Actor), Actor > 0, Actor =< ?MAX_EPOCH ->
    enable_group_encryption(Meta, Tenant, Group, Epoch, Actor, State);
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
apply(#{machine_version := V} = Meta, {append_recipient, Tenant, Recipient, Source, Event}, State)
    when V >= 31 ->
    case V >= 46 andalso reserved_role_recipient(Source, Event) of
        true -> {State, {error, authorization_required}};
        false -> append_recipient(Tenant, Recipient, Source, Event, Meta, State)
    end;
apply(#{machine_version := V, system_time := Now} = Meta,
      {cancel_scheduled_recipient, Tenant, Recipient, Id}, State)
    when V >= 31, is_integer(Now), Now > 0 ->
    control_result(Meta, cancel_scheduled_recipient(Tenant, Recipient, Id, Now, State));
apply(#{machine_version := V, system_time := Now} = Meta,
      {scheduled_recipient_mutation, Tenant, Recipient, Id, Action, Token}, State)
    when V >= 31, is_integer(Now), Now > 0, is_binary(Token),
         byte_size(Token) > 0, byte_size(Token) =< 64 ->
    control_result(Meta, scheduled_recipient_mutation(Tenant, Recipient, Id, Action, Token, Now, State));
apply(#{machine_version := V, system_time := Now} = Meta, {due_recipient_hints, Limit}, State)
    when V >= 31, is_integer(Now), Now > 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    control_result(Meta, due_recipient_hints(Now, Limit, State));
apply(#{machine_version := V, system_time := Now} = Meta, {complete_recipient_hint, Due, Id}, State)
    when V >= 31, is_integer(Now), is_integer(Due), Due > 0, Now >= Due, is_binary(Id) ->
    control_result(Meta, {remove_recipient_hint(Due, Id, State), ok});
apply(#{machine_version := 30}, {append_s2c_device_ack, <<"s2cnotice:", _/binary>>, _, _}, State) ->
    {State, {error, invalid_s2c_device_ack}};
apply(#{machine_version := V}, {append_s2c_device_ack, <<"c2cmut:", _/binary>>, _, _}, State)
  when V >= 30, V < 34 ->
    {State, {error, invalid_s2c_device_ack}};
apply(#{machine_version := V} = Meta, {append_s2c_device_ack, Target, Proof, Event}, State)
    when V >= 30 ->
    append_s2c_device_ack(Target, Proof, Event, Meta, State);
apply(#{machine_version := V} = Meta, {c2c_mutation_replay_refs, Proof, After, Limit}, State)
  when V >= 34 ->
    control_result(Meta, {State, s2c_replay_refs(c2c_mutation, Proof, After, Limit, Meta, State)});
apply(#{machine_version := V} = Meta, {s2c_replay_refs, Proof, After, Limit}, State) when V >= 31 ->
    control_result(Meta, {State, s2c_replay_refs(all, Proof, After, Limit, Meta, State)});
apply(#{machine_version := V} = Meta, {recipient_replay_refs, Proof, After, Limit}, State) when V >= 31 ->
    control_result(Meta, {State, s2c_replay_refs(recipient, Proof, After, Limit, Meta, State)});
apply(#{machine_version := V} = Meta, {s2c_delete_replay_refs, Proof, After, Limit}, State) when V >= 30 ->
    control_result(Meta, {State, s2c_replay_refs(delete, Proof, After, Limit, Meta, State)});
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
    control_result(Meta, {State, group_replay_result(V, Meta, Group, Epoch, Event, Proof, State)});
apply(#{machine_version := V} = Meta,
      {check_group_replay_tenure, Group, Epoch, Event, Proof}, State) when V >= 38 ->
    Result = group_replay_result(V, Meta, Group, Epoch, Event, Proof, State),
    Reply = case {Result, Proof} of
        {{ok, pending, ConvSeq}, #{tenant := Tenant, actor := Actor}} ->
            {ok, active, Version} = imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
            {ok, pending, ConvSeq, Version};
        _ -> Result
    end,
    control_result(Meta, {State, Reply});
apply(#{machine_version := V} = Meta,
      {append_group_action, Group, Epoch, Request, Proof, #{schema_version := 2} = Event}, State)
  when V >= 40 ->
    append_group_read_batch(Meta, Group, Epoch, Request, Proof, Event, State);
apply(#{machine_version := V},
      {append_group_action, _, _, _, _, #{schema_version := 2}}, State) when V < 40 ->
    {State, {error, unsupported_machine_version}};
apply(#{machine_version := V} = Meta,
      {append_group_action, Group, Epoch, Request, Proof, Event}, State) when V >= 24 ->
    append_group_action(Meta, Group, Epoch, Request, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {append_group_device_ack, Group, Epoch, Target, Proof, Event}, State) when V >= 18 ->
    append_group_device_ack(V, Meta, Group, Epoch, Target, Proof, Event, State);
apply(#{machine_version := V} = Meta,
      {append_enterprise_group, Group, Epoch, MemberVersion, Proof, Authority, Event}, State)
    when V >= 51 ->
    enterprise_group_apply(Meta#{enterprise_bound_group_lease => true},
        Group, Epoch, MemberVersion, Proof, Authority, Event, State);
apply(#{machine_version := V} = Meta,
      {append_enterprise_system_group, Group, Epoch, Proof, Authority,
       Event, Fingerprint, ReaderEpoch}, State) when V >= 68 ->
    case imboy_journal_reader_floor:admitted_system(Fingerprint, ReaderEpoch, State) of
        true -> enterprise_system_group_apply(Meta#{enterprise_bound_group_lease => true},
            Group, Epoch, Proof, Authority, Event, State);
        false -> {State, {error, reader_admission_required}}
    end;
%% Typed enterprise membership has a distinct command and receipt. The
%% shared schema-5 reader cohort also needs explicit member-control attestation.
apply(#{machine_version := 68}=Meta,
      {enterprise_system_group_member_context, Command, Fingerprint, ReaderEpoch}, State) ->
    case imboy_journal_enterprise_group_member_authority:admitted_reader(Fingerprint,ReaderEpoch,State) of
        true -> system_member_context(Meta,Command,State);
        false -> {State,{error,reader_admission_required}}
    end;
apply(#{machine_version := 68}=Meta,
      {mutate_enterprise_system_group_members, Command, Receipt, Events, Fingerprint, ReaderEpoch}, State) ->
    case imboy_journal_enterprise_group_member_authority:admitted_reader(Fingerprint,ReaderEpoch,State) of
        true -> system_member_apply(Meta,Command,Receipt,Events,State);
        false -> {State,{error,reader_admission_required}}
    end;
apply(#{machine_version := 68}=Meta,
      {enterprise_system_group_member_receipt,Group,Epoch,Intent},State) ->
    control_result(Meta,{State,imboy_journal_enterprise_group_member_authority:receipt(Group,Epoch,Intent,State)});
apply(#{machine_version := 68}=Meta,
      {enterprise_system_group_member_publication,Intent,Digest},State) ->
    control_result(Meta,{State,imboy_journal_enterprise_group_member_authority:published(Intent,Digest,State)});
apply(#{machine_version := 68}=Meta,
      {settle_enterprise_system_group_member_receipt,Intent,Digest,Token},State) ->
    control_result(Meta,imboy_journal_enterprise_group_member_authority:settle(Intent,Digest,Token,State));
%% Deployment controller only: do not expose installation over Backend wire.
apply(#{machine_version := 68}=Meta,
      {install_enterprise_group_member_control_floor,Epoch,Digest},State) ->
    control_result(Meta,imboy_journal_enterprise_group_member_authority:install_reader_control(Epoch,Digest,State));
apply(#{machine_version := V} = Meta,
      {install_c2g_system_reader_floor, ReaderEpoch, Cohort, Retiring, ReceiptDigest}, State)
    when V >= 68 ->
    control_result(Meta, imboy_journal_reader_floor:install_system(ReaderEpoch, Cohort, Retiring, ReceiptDigest, State));
%% Only the trusted deployment controller can commit the certificate cohort.
%% Do not expose this command as a backend/read-only transport operation.
apply(#{machine_version := V} = Meta,
      {install_c2g_reader_floor, ReaderEpoch, Cohort, ReceiptDigest}, State) when V >= 67 ->
    control_result(Meta, imboy_journal_reader_floor:install(ReaderEpoch, Cohort, ReceiptDigest, State));
apply(#{machine_version := V} = Meta,
      {install_c2g_reader_floor, ReaderEpoch, Cohort, Retiring, ReceiptDigest}, State) when V >= 67 ->
    control_result(Meta, imboy_journal_reader_floor:install(ReaderEpoch, Cohort, Retiring, ReceiptDigest, State));
apply(#{machine_version := V} = Meta,
      {append_group_with_reader_epoch, Group, Epoch, MemberVersion, Proof,
       #{schema_version := 4} = Event, Fingerprint, ReaderEpoch}, State) when V >= 67 ->
    case imboy_journal_reader_floor:admitted(Fingerprint, ReaderEpoch, State) of
        true -> group_append_sequence(append_group(Meta, Group, Epoch, MemberVersion, Proof, Event, State));
        false -> {State, {error, reader_admission_required}}
    end;
%% System schema must never pass the human/member append API.
apply(_, {C, _, _, _, _, #{schema_version := 5}}, State)
  when C =:= append_group_with_sequence; C =:= append_group ->
    {State, {error, reader_admission_required}};
%% Legacy/stale callers cannot create a new schema event through the old
%% group operation. The new transport derives the admission from mTLS.
apply(_, {C, _, _, _, _, #{schema_version := 4}}, State)
  when C =:= append_group_with_sequence; C =:= append_group ->
    {State, {error, reader_admission_required}};
apply(#{machine_version := V} = Meta,
      {append_group_with_sequence, Group, Epoch, MemberVersion, Proof, Event}, State) when V >= 42 ->
    group_append_sequence(append_group(Meta, Group, Epoch, MemberVersion, Proof, Event, State));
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
                        false when V >= 30 ->
                            Body = binary_to_term(maps:get(payload, Event), [safe]),
                            append_valid_event(Meta#{s2c_action => true, s2c_replay_body => Body}, Event, State);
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
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"s2cdel:", _/binary>> = Partition}, State)
  when V >= 30, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"c2cmut:", _/binary>> = Partition}, State)
  when V >= 34, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"s2cnotice:", _/binary>> = Partition}, State)
  when V >= 31, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_group, <<"fenced:", _/binary>> = Partition}, State)
  when V >= 45, is_integer(Now), Now > 0 ->
    reclaim_group_partition(Meta, Partition, Index, State);
apply(#{machine_version := V, system_time := Now} = Meta, {reclaim_expired_rtc, Partition}, State)
    when V >= 14, is_integer(Now), Now > 0 ->
    reclaim_expired_rtc(Meta, Partition, State);
apply(#{machine_version := V}, {checkpoint, _, <<"rtc:", _/binary>>, _}, State) when V >= 14 ->
    {State, {error, rtc_retention_managed}};
%% Never let a legacy command advance a registered partition or trigger
%% reclaim. v62 creates no owner records and replays its original commands.
apply(_, {checkpoint, C, P, _}, #{checkpoint_owners := Owners} = State)
  when not is_map(Owners) orelse is_map_key({C, P}, Owners) ->
    {State, {error, owner_required}};
apply(Meta, {checkpoint, ConsumerId, Partition, ThroughSeq}, State) ->
    checkpoint(Meta, ConsumerId, Partition, ThroughSeq, State);
apply(#{machine_version := V} = Meta, {channel_audience, Tenant, Operation}, State) when V >= 51 ->
    control_result(Meta, imboy_journal_fenced_append:channel_audience(Tenant, Operation, State));
apply(#{machine_version := V} = Meta, {revision_fence, Tenant, Operation}, State) when V >= 51 ->
    Result = imboy_journal_revision_fence:apply(Tenant, Operation, State),
    control_result(Meta, imboy_journal_fenced_append:invalidate_audience(Tenant, Operation, State, Result));
apply(#{machine_version := V} = Meta, {revision_fence, Tenant, Operation}, State) when V >= 32 ->
    control_result(Meta, imboy_journal_revision_fence:apply(Tenant, Operation, State));
apply(#{machine_version := V, system_time := Now} = Meta,
      {publish_enterprise_resource, Tenant, Request}, State)
  when V >= 51, is_integer(Now), Now > 0 ->
    control_result(Meta, imboy_journal_expiring_grant:publish_reusable_resource(Tenant, Request, Now, State));
apply(#{machine_version := V},
      {expiring_grant, _, {put, <<"enterprise-direct-reuse:v1:", _:32/binary>>, _, _, _}}, State) when V >= 51 ->
    {State, {error, invalid_expiring_grant}};
apply(#{machine_version := V, system_time := Now} = Meta, {expiring_grant, Tenant, Operation}, State)
  when V >= 49, is_integer(Now), Now > 0 ->
    control_result(Meta, imboy_journal_expiring_grant:apply(Tenant, Operation, Now, State));
apply(#{machine_version := V, system_time := Now} = Meta,
      {reserve_enterprise_nonce, Tenant, Key, SignedAt}, State)
  when V >= 49, is_integer(Now), Now > 0 ->
    control_result(Meta, imboy_journal_expiring_grant:reserve_enterprise_nonce(Tenant, Key, SignedAt, Now, State));
apply(#{machine_version := V, system_time := Now} = Meta,
      {enterprise_nonce_cutover, Tenant, Operation}, State)
  when V >= 49, is_integer(Now), Now > 0 ->
    control_result(Meta, imboy_journal_expiring_grant:nonce_cutover(Tenant, Operation, Now, State));
apply(#{machine_version := V, system_time := Now} = Meta,
      {enterprise_receipt_cutover, Tenant, Operation}, State)
  when V >= 50, is_integer(Now), Now > 0 ->
    control_result(Meta, imboy_journal_enterprise_receipt_cutover:apply(Tenant, Operation, Now, State));
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {claim_external_enterprise_receipt, Tenant, Epoch, Request}, State)
  when V >= 50, is_integer(Now), Now > 0 ->
    case imboy_journal_enterprise_receipt_cutover:ready(Tenant, Epoch, State) of
        true -> control_result(Meta, imboy_journal_expiring_grant:claim_external_receipt(
            Tenant, Request, Index, Now, State));
        false -> {State, {error, enterprise_receipt_not_ready}}
    end;
apply(#{machine_version := V, system_time := Now} = Meta,
      {settle_external_enterprise_receipt, Tenant, Epoch, Request}, State)
  when V >= 50, is_integer(Now), Now > 0 ->
    case imboy_journal_enterprise_receipt_cutover:ready(Tenant, Epoch, State) of
        true -> control_result(Meta, imboy_journal_expiring_grant:settle_external_receipt(
            Tenant, Request, Now, State));
        false -> {State, {error, enterprise_receipt_not_ready}}
    end;
apply(#{machine_version := V, system_time := Now, index := Index} = Meta, reclaim_expired_grants, State)
  when V >= 49, is_integer(Now), Now > 0 ->
    {Next, Count} = imboy_journal_expiring_grant:reclaim(Now, State),
    case Count > 0 andalso imboy_journal_expiring_grant:empty(Next) of
        true -> {Next, {ok, Count}, [{release_cursor, Index, Next}]};
        false -> control_result(Meta, {Next, {ok, Count}})
    end;
%% ADR-0006: the leader tick only proposes. Tombstones and delete witnesses leave
%% the authoritative state exclusively through this replicated command.
apply(#{machine_version := V, system_time := Now, index := Index} = Meta,
      {reclaim_expired_idempotency, Limit}, State)
  when V >= 60, is_integer(Now), Now > 0, is_integer(Limit), Limit > 0 ->
    case Limit > imboy_journal_retention:max_reclaim_limit() of
        true -> {State, {error, invalid_reclaim_limit}};
        false ->
            {Next, Count} = imboy_journal_retention:reclaim(Meta, Limit, State),
            case Count > 0 of
                true -> {Next, {ok, Count}, [{release_cursor, Index, Next}]};
                false -> {Next, {ok, 0}}
            end
    end;
apply(#{machine_version := V} = Meta, {set_retention_policy, Policy}, State) when V >= 60 ->
    case imboy_journal_retention:set_policy(Policy, maps:get(system_time, Meta, 0), State) of
        {ok, Next, _Restarted} -> control_result(Meta, {Next, ok});
        {error, _} = Error -> {State, Error}
    end;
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

activate_group_baseline(Group, Tenant, Epoch, HighWater, Members, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case imboy_journal_group_auth:bootstrap(Group, Epoch, Members, State) of
        {WithMembers, ok} ->
            case activate_partition_cutover(Partition, Tenant, Epoch, 1, HighWater + 1, HighWater, WithMembers) of
                {_, {ok, _}} = Success -> Success;
                {_, Error} -> {State, Error}
            end;
        {_, Error} -> {State, Error}
    end.

enterprise_c2c_apply(Meta, Epoch, #{tenant := Tenant} = Lease, Authority, Event, State)
    when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH ->
    enterprise_apply(Meta, Tenant, Authority, Event, State, fun(Receipt, Current) ->
        enterprise_c2c_with_receipt(Meta, Tenant, Epoch, Lease, Authority, Event, Receipt, Current)
    end);
enterprise_c2c_apply(_, _, _, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

verify_fenced_provenance(Id, Partition, Seq, Accepted, Hash, Enterprise, State) ->
    Tombstone = maps:get(Id, maps:get(idempotency, State), missing),
    case enterprise_provenance(Id, Tombstone, State) =:= Enterprise of
        true -> imboy_journal_fenced_append:verify(Id, Partition, Seq, Accepted, Hash, State);
        false -> {error, untrusted_fenced_event}
    end.

append_fenced(Meta, Request, Proof, Event, State) ->
    case imboy_journal_fenced_append:event(Request, Proof) of
        {ok, Event} ->
            case imboy_journal_fenced_append:authorize(Request, Proof, Meta, Event, State) of
                ok ->
                    case validate_event(Event, State) of
                        ok -> append_valid_event(Meta#{fenced_event => true}, Event, State);
                        Error -> {State, Error}
                    end;
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_fenced_event}}
    end.

append_cs_device_ack(Meta, Request, Proof, Receipt, State) ->
    case imboy_journal_cs_device_ack:event(Request, Proof) of
        {ok, Receipt} ->
            case imboy_journal_cs_device_ack:authorize(Request, Proof, Meta, Receipt, State) of
                {ok, Facts} ->
                    Accepted = imboy_journal_cs_device_ack:enrich(Receipt, Facts),
                    case validate_event(Accepted, State) of
                        ok -> append_valid_event(Meta#{cs_device_ack => Facts}, Accepted, State);
                        Error -> {State, Error}
                    end;
                Reply -> {State, Reply}
            end;
        _ -> {State, {error, invalid_cs_device_ack}}
    end.

append_cs_widget_event(Meta, #{expected_head := Head, receipt := Receipt} = Request, Proof, State)
    when is_integer(Head), Head >= 0, Head =< 16#7fffffffffffffff ->
    case imboy_journal_cs_widget:authorize(send, Request, Proof, Meta, State) of
        {ok, Contact} ->
            case {imboy_journal_cs_widget:event(Request, Proof, Contact),
                  imboy_journal_fenced_append:valid_receipt(Receipt)} of
                {{ok, Event}, true} -> append_authorized_widget(Meta, Request, Proof, Event, Contact, Receipt, State);
                _ -> {State, {error, invalid_cs_widget_payload}}
            end;
        Error -> {State, Error}
    end;
append_cs_widget_event(_, _, _, State) ->
    {State, {error, invalid_cs_widget_payload}}.

append_authorized_widget(Meta, #{expected_head := Head, session_id := Session} = Request,
                         Proof, Event, Contact, Receipt, State) ->
    case imboy_journal_fenced_append:check_head(Head, Event, State) of
        ok ->
            case imboy_journal_fenced_append:cs_widget_existing(Receipt, Event, Session, State) of
                missing -> append_new_widget(Meta, Request, Proof, Event, Contact, Receipt, State);
                {ok, #{event_id := Id, partition_key := Partition, partition_seq := Seq}} ->
                    {State, {ok, duplicate, Id, Partition, Seq}};
                Error -> {State, Error}
            end;
        Error -> {State, Error}
    end.

append_new_widget(#{system_time := Now} = Meta, #{scope := Scope, session_id := Session} = Request,
                  #{tenant := Tenant}, #{producer_id := Producer} = Event, Contact, Receipt, State) ->
    case validate_event(Event, State) of
        ok ->
            case imboy_journal_cs_widget:response_fact(Request, Event, Receipt, Contact) of
                {ok, Message, Tag} ->
                    case imboy_journal_cs_response:widget_transition(Tenant, Scope, Session, Message, {Tag, Now}, State) of
                        {ok, WithResponse} ->
                            Committed = append_valid_event(Meta#{fenced_event => true,
                                cs_widget_receipt => {Producer, Session, Receipt}}, Event, WithResponse),
                            keep_cs_response_on_commit(Committed, State);
                        Error -> {State, Error}
                    end;
                Error -> {State, Error}
            end;
        Error -> {State, Error}
    end.

query_cs_widget_receipt(Meta, #{session_id := Session, request_sha256 := <<_:256>>} = Request, Proof, State) ->
    case imboy_journal_cs_widget:authorize(read, Request, Proof, Meta, State) of
        {ok, Contact} ->
            case imboy_journal_cs_widget:event(Request#{payload => <<0>>}, Proof, Contact) of
                {ok, Event} -> imboy_journal_fenced_append:cs_widget_existing(Request, Event, Session, State);
                Error -> Error
            end;
        Error -> Error
    end;
query_cs_widget_receipt(_, _, _, _) ->
    {error, invalid_fenced_receipt}.

query_cs_widget_response(Meta, #{scope := Scope, session_id := Session} = Request, #{tenant := Tenant} = Proof, State) ->
    case imboy_journal_cs_widget:authorize(send, Request, Proof, Meta, State) of
        {ok, _} ->
            Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
            imboy_journal_cs_response:read({Tenant, Scope}, Session, query_partition_head(Partition, State), State);
        Error -> Error
    end;
query_cs_widget_response(_, _, _, _) ->
    {error, invalid_widget_proof}.

append_cs_conversation_fenced(Meta, #{receipt := Receipt} = Request, Proof,
                              #{producer_id := Producer} = Event, State) ->
    case {imboy_journal_fenced_append:cs_event(Request, Proof),
          imboy_journal_fenced_append:valid_receipt(Receipt)} of
        {{ok, Event}, true} ->
            case imboy_journal_fenced_append:authorize(Request, Proof, Meta, Event, State) of
                ok ->
                    Lookup = maps:merge(Receipt, maps:with([session_id], Request)),
                    case imboy_journal_fenced_append:cs_existing(Lookup, Event, State) of
                        missing ->
                            append_new_cs_event(Meta, Request, Proof, Event, Producer, Receipt, State);
                        {ok, #{event_id := Id, partition_key := Partition, partition_seq := Seq}} ->
                            {State, {ok, duplicate, Id, Partition, Seq}};
                        Error -> {State, Error}
                    end;
                Error -> {State, Error}
            end;
        {_, false} -> {State, {error, invalid_fenced_receipt}};
        _ -> {State, {error, invalid_fenced_event}}
    end;
append_cs_conversation_fenced(_, _, _, _, State) ->
    {State, {error, invalid_fenced_event}}.

append_new_cs_event(Meta, Request, Proof, Event, Producer, Receipt, State) ->
    case cs_acceptance_time(Meta, Request) of
        ok ->
            case validate_event(Event, State) of
                ok -> append_cs_with_response(Meta#{fenced_event => true, cs_receipt => {Producer, Receipt}},
                    Request, Proof, Event, Receipt, State);
                Error -> {State, Error}
            end;
        Error -> {State, Error}
    end.

append_cs_with_response(#{machine_version := V} = Meta, _, _, Event, _, State) when V < 56 ->
    append_valid_event(Meta, Event, State);
append_cs_with_response(Meta, Request, Proof, Event, Receipt, State) ->
    case imboy_journal_cs_response:transition(Meta, Request, Proof, Event, Receipt, State) of
        {ok, WithResponse} ->
            Bound = Meta#{cs_receipt_session => maps:get(session_id, Request)},
            keep_cs_response_on_commit(append_valid_event(Bound, Event, WithResponse), State);
        Error -> {State, Error}
    end.

%% Stage the response in the successful snapshot effect. Only a fresh commit
%% may advance the fact independently of the original, authorized retry.
keep_cs_response_on_commit({_, {ok, committed, _, _, _}} = Committed, _) -> Committed;
keep_cs_response_on_commit({_, {ok, committed, _, _, _}, _} = Committed, _) -> Committed;
keep_cs_response_on_commit({_, Reply}, State) -> {State, Reply};
keep_cs_response_on_commit({_, Reply, _}, State) -> {State, Reply}.

query_cs_response(#{scope := Scope, session_id := Session} = Request, #{tenant := Tenant} = Proof, Meta, State)
    when is_binary(Tenant) ->
    case imboy_journal_fenced_append:authorize_cs_response(Request, Proof, Meta, State) of
        ok ->
            Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
            imboy_journal_cs_response:read({Tenant, Scope}, Session, query_partition_head(Partition, State), State);
        Error -> Error
    end;
query_cs_response(_, _, _, _) ->
    {error, invalid_fenced_event_request}.

cs_acceptance_time(#{machine_version := V}, _) when V < 54 -> ok;
cs_acceptance_time(#{system_time := Now}, Request) ->
    case Now >= maps:get(minimum_accepted_at_ms, Request, 0) of
        true -> ok;
        false -> {error, cs_acceptance_clock_before_minimum}
    end.

enterprise_channel_apply(#{system_time := Now} = Meta, Request, #{tenant := Tenant, actor := Actor} = Proof, Authority, Event, State) ->
    enterprise_apply(Meta, Tenant, Authority, Event, State, fun(Receipt, Current) ->
        case imboy_journal_fenced_append:enterprise_channel(Request, Actor, Now, Authority) of
            {ok, Channel} ->
                Head = maps:get(maps:get(partition_key, Event, undefined), maps:get(partition_seq, Current), 0),
                CurrentRequest = Request#{expected_head => Head},
                case {imboy_journal_fenced_append:event(Request, Proof),
                      imboy_journal_fenced_append:authorize(CurrentRequest, Proof, Meta, Event, Current)} of
                    {{ok, Event}, ok} ->
                        Append = fun(Staged) ->
                            append_fenced(Meta#{enterprise_channel_admitted => true}, Request, Proof, Event, Staged)
                        end,
                        enterprise_receipt_commit(Meta, Tenant, Receipt,
                            {maps:get(partition_key, Event), Actor, Channel}, Current, Append);
                    {{ok, Event}, {error, _} = Error} -> control_result(Meta, {Current, Error});
                    _ -> control_result(Meta, {Current, {error, invalid_fenced_event}})
                end;
            {error, _} = Error -> control_result(Meta, {Current, Error})
        end
    end);
enterprise_channel_apply(_, _, _, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

enterprise_group_apply(Meta, Group, Epoch, MemberVersion, #{tenant := Tenant, actor := Actor} = Proof,
        Authority, Event, State) when is_integer(Group), Group > 0, is_integer(Actor), Actor > 0 ->
    enterprise_apply(Meta, Tenant, Authority, Event, State, fun(Receipt, Current) ->
        case {valid_enterprise_group_event(Event, Authority, Group, Actor),
              imboy_journal_group_auth:check_send(Group, Epoch, MemberVersion, Proof, Meta, Current)} of
            {true, ok} ->
                Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
                Append = fun(Staged) ->
                    group_append_sequence(append_group(Meta#{enterprise_group_admitted => true},
                        Group, Epoch, MemberVersion, Proof, Event, Staged))
                end,
                enterprise_receipt_commit(Meta, Tenant, Receipt, {Partition, Actor, Group},
                    Current, Append);
            {true, {error, _} = Error} -> control_result(Meta, {Current, Error});
            {false, _} -> control_result(Meta, {Current, {error, invalid_enterprise_source}})
        end
    end);
enterprise_group_apply(_, _, _, _, _, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

valid_enterprise_group_event(#{payload := Payload, partition_key := Partition, event_id := Id,
        idempotency_key := Id, schema_version := 1, accepted_at_ms := Accepted,
        event_type := <<"message.c2g.accepted">>, producer_id := Producer},
        #{organization_id := Org, credential_domain := Domain, authority_revisions := Revisions,
            receipt := #{response := #{resource_id := RowId}}}, Group, Actor)
    when is_binary(Payload), is_integer(Accepted), Accepted > 0, is_integer(RowId), RowId > 0 ->
    Partition =:= <<"c2g:", (integer_to_binary(Group))/binary>> andalso
        Producer =:= integer_to_binary(Actor) andalso
        valid_enterprise_group_payload(Payload, Org, Domain, Group, Actor, RowId, Id, Revisions);
valid_enterprise_group_event(_, _, _, _) -> false.

valid_enterprise_group_payload(Payload, Org, Domain, Group, Actor, RowId, Id, Revisions) ->
    SourceKind = atom_to_binary(Domain, utf8),
    try json:decode(Payload) of
        #{<<"group_id">> := Group, <<"from_id">> := Actor, <<"sender_did">> := <<"enterprise-http:v1">>,
            <<"msg_id">> := MsgId, <<"created_at">> := Created, <<"text">> := Text,
            <<"enterprise_attribution">> := #{<<"organization_id">> := Org, <<"source_kind">> := SourceKind,
                <<"source_id">> := Source, <<"sender_kind">> := <<"human">>, <<"row_id">> := RowId}} = Body
            when map_size(Body) =:= 7, is_binary(MsgId), byte_size(MsgId) > 0, byte_size(MsgId) =< 40,
                 is_integer(Created), Created > 0, is_binary(Text), byte_size(Text) > 0, byte_size(Text) =< 4000,
                 is_integer(Source), Source > 0 ->
            SourceKey = <<"enterprise-source-authority:", SourceKind/binary, ":", (integer_to_binary(Source))/binary>>,
            Id =:= <<"c2g:", (binary:encode_hex(crypto:hash(sha256, MsgId)))/binary>> andalso
                lists:any(fun({Key, _, <<1>>}) -> Key =:= SourceKey; (_) -> false end, Revisions);
        _ -> false
    catch error:_ -> false end.

%% Initial context has no event yet; verify current signed credential and
%% exact source/account/target rules before disclosing the canonical roster
%% to the trusted producer. Append repeats the checks atomically below.
enterprise_system_group_context(#{system_time := Now} = Meta, Group, Epoch,
        #{tenant := Tenant, actor := Shadow} = Proof, Source, Display,
        #{organization_id := Org, resource_revisions := Rules} = Authority, State) ->
    Bound = imboy_journal_enterprise_system_group:identity_bound(Org, Source, Group, Shadow, Display, Authority)
        andalso enterprise_identity_fences(Authority, max(Now, maps:get(expiring_grant_time, State, 0)), Meta)
        andalso system_context_rules_current(Tenant, Rules, State),
    case Bound of
        true ->
            case imboy_journal_expiring_grant:authorize_enterprise(Tenant, Authority, Now, State) of
                {Observed, ok} ->
                    control_result(Meta, {Observed,
                        imboy_journal_group_auth:enterprise_system_send_context(Group, Epoch, Proof, Meta, Observed)});
                {Observed, {error, _} = Error} -> control_result(Meta, {Observed, Error})
            end;
        false -> control_result(Meta, {State, {error, enterprise_resource_stale}})
    end;
enterprise_system_group_context(_, _, _, _, _, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

system_context_rules_current(Tenant, Rules, State) ->
    Expected = maps:from_list([{Key, {resolved, Version, Value}} ||
        {Key, Version, Value} <- Rules, is_integer(Version), Version > 0, is_binary(Value)]),
    map_size(Expected) =:= length(Rules) andalso
        case imboy_journal_revision_fence:apply(Tenant, {read_many, maps:keys(Expected)}, State) of
            {_, {ok, Expected}} -> true;
            _ -> false
        end.

enterprise_system_group_apply(Meta, Group, Epoch, #{tenant := Tenant, actor := Shadow} = Proof,
        Authority, Event, State) when is_integer(Group), Group > 0, is_integer(Shadow), Shadow > 0 ->
    enterprise_apply(Meta, Tenant, Authority, Event, State, fun(Receipt, Current) ->
        case {valid_enterprise_system_event(Event, Authority, Group, Shadow),
              imboy_journal_group_auth:enterprise_system_send_context(Group, Epoch, Proof, Meta, Current),
              group_body_allowed(Group, Epoch, Shadow, maps:get(device, Proof, undefined), Event, Current)} of
            {true, {ok, _}, true} ->
                Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
                Append = fun(Staged) ->
                    case validate_event(Event, Staged) of
                        ok -> group_append_sequence(append_group_snapshot(
                            Meta#{enterprise_group_admitted => true, delete_source => {Tenant,Epoch,Shadow,Group,c2g}},
                            Group, Epoch, Event, Staged));
                        Error -> {Staged, Error}
                    end
                end,
                enterprise_receipt_commit(Meta, Tenant, Receipt, {Partition, Shadow, Group}, Current, Append);
            {true, {error, _} = Error, _} -> control_result(Meta, {Current, Error});
            {true, _, false} -> control_result(Meta, {Current, {error, encrypted_message_required}});
            _ -> control_result(Meta, {Current, {error, invalid_enterprise_source}})
        end
    end);
enterprise_system_group_apply(_, _, _, _, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

valid_enterprise_system_event(#{payload := Payload, partition_key := Partition, event_id := Id,
        idempotency_key := Id, schema_version := 5, accepted_at_ms := Accepted,
        event_type := <<"message.c2g.accepted">>, producer_id := Producer},
        #{organization_id := Org, credential_domain := integration_system,
          receipt := #{key := ReceiptKey, response := #{resource_id := RowId}}} = Authority, Group, Shadow)
    when is_binary(Payload), is_integer(Accepted), Accepted > 0, is_integer(RowId), RowId > 0 ->
    Partition =:= <<"c2g:", (integer_to_binary(Group))/binary>> andalso
        Producer =:= integer_to_binary(Shadow) andalso
        try json:decode(Payload) of
            #{<<"group_id">> := Group, <<"from_id">> := Shadow,
              <<"sender_did">> := <<"enterprise-http:v1">>, <<"msg_id">> := MsgId,
              <<"created_at">> := Created, <<"text">> := Text,
              <<"enterprise_attribution">> := #{
                <<"organization_id">> := Org, <<"source_kind">> := <<"integration_system">>,
                <<"source_id">> := Source, <<"sender_kind">> := <<"system">>,
                <<"row_id">> := RowId, <<"display_name">> := Display,
                <<"correlation_id">> := Correlation} = Attribution} = Body
              when map_size(Body) =:= 7, map_size(Attribution) =:= 7,
                   is_binary(MsgId), byte_size(MsgId) > 0, byte_size(MsgId) =< 40,
                   is_integer(Created), Created > 0, is_binary(Text), byte_size(Text) > 0, byte_size(Text) =< 4000,
                   is_binary(Display), byte_size(Display) > 0, byte_size(Display) =< 256,
                   is_binary(Correlation), byte_size(Correlation) > 0, byte_size(Correlation) =< 128 ->
                Id =:= <<"c2g:", (binary:encode_hex(crypto:hash(sha256, MsgId)))/binary>> andalso
                    system_correlation_matches(Org, Source, Correlation, ReceiptKey) andalso
                    imboy_journal_enterprise_system_group:identity_bound(Org, Source, Group, Shadow, Display, Authority);
            _ -> false
        catch error:_ -> false end;
valid_enterprise_system_event(_, _, _, _) -> false.

%% Same signed idempotency scope as Backend. Audit correlation is not an
%% arbitrary unsigned display label or a value borrowed from another request.
system_correlation_matches(Org, Source, Correlation, ReceiptKey) ->
    lists:all(fun(C)-> C >= 32 andalso C =< 126 end,binary_to_list(Correlation)) andalso
        ReceiptKey =:= <<"enterprise-message-idempotency:v1:",
            (crypto:hash(sha256,term_to_binary({Org,integration_system,Source,Correlation},[deterministic])))/binary>>.


%% Read-only canonical context; exact bundle goes in Ra command for log
%% decoding. Replan and compare against current state on actual apply.
%% Exact positive readiness probe; only reached through the V68 typed
%% member-context + current admitted reader/marker guard above.  This
%% never creates a business intent, receipt, parent hold or event.
system_member_context(Meta,#{<<"capability_probe">> := <<"member-control-v68">>}=Probe,State)
    when map_size(Probe)=:=1 ->
    control_result(Meta,{State,<<"member-control-v68">>});
system_member_context(Meta,#{intent:=Intent}=Command,State) ->
    Auth=imboy_journal_enterprise_group_member_authority,
    case Auth:replay(Intent,State) of
        {ok,Receipt}->control_result(Meta,{State,{ok,duplicate,Receipt}});
        missing ->
            case Auth:authorize_plan(Meta,Command,State) of
                {ok,Plan}->
                    control_result(Meta,{State,system_member_bundle(Intent,Plan,State)});
                {rejected,Reason}->control_result(Meta,{State,{rejected,Reason}});
                {error,_}=Error->control_result(Meta,{State,Error})
            end;
        {error,_}=Error->control_result(Meta,{State,Error})
    end;
system_member_context(Meta,_,State)->control_result(Meta,{State,{error,invalid_system_member_authority}}).

system_member_bundle(#{identity:=#{group_id:=Group}=I},#{effects:=Effects},State)->
    Seqs=maps:get(partition_seq,State,#{}),
    Control = <<"c2gctl:",(integer_to_binary(Group))/binary>>,
    Data = <<"c2g:",(integer_to_binary(Group))/binary>>,
    First=maps:get(Control,Seqs,0)+1, Position=maps:get(Data,Seqs,0),
    imboy_journal_enterprise_group_member_event:build(I,Effects,First,Position).

system_member_apply(Meta,#{intent:=Intent}=Command,Receipt,Events,State)->
    Auth=imboy_journal_enterprise_group_member_authority,
    case Auth:replay(Intent,State) of
        {ok,Existing}->control_result(Meta,{State,{ok,duplicate,Existing}});
        missing->
            case Auth:authorize_plan(Meta,Command,State) of
                {ok,Plan}->
                    case system_member_bundle(Intent,Plan,State) of
                        {ok,Receipt,Events}->system_member_commit(Meta,Intent,Plan,Receipt,Events,State);
                        {ok,_,_}->control_result(Meta,{State,{error,system_member_context_changed}});
                        {error,_}=Error->control_result(Meta,{State,Error})
                    end;
                {rejected,Reason}->
                    %% Conclusively rejected only after exact capability+held
                    %% parent verified. Persist rejection, zero member events.
                    Result0=#{decision=>rejected,identity=>maps:get(identity,Intent),reason=>Reason},
                    Result=Result0#{receipt_digest=>crypto:hash(sha256,term_to_binary(Result0,[deterministic,{minor_version,2}]))},
                    case Auth:record(Intent,Result,State) of
                        {ok,Next}->control_result(Meta,{Next,{ok,rejected,Result}});
                        {error,_}=Error->control_result(Meta,{State,Error})
                    end;
                {error,_}=Error->control_result(Meta,{State,Error})
            end;
        {error,_}=Error->control_result(Meta,{State,Error})
    end;
system_member_apply(Meta,_,_,_,State)->control_result(Meta,{State,{error,invalid_system_member_authority}}).

system_member_commit(#{machine_version:=V}=Meta,
        #{identity:=#{tenant:=Tenant,group_id:=Group,epoch:=Epoch}}=Intent,
        #{effects:=Effects,members:=ExpectedMembers,roles:=ExpectedRoles}=Plan,Receipt,Events,State)->
    K={Group,Epoch},
    case lists:foldl(fun
        (Effect,{ok,Current})->system_member_effect(V,Meta,Tenant,Group,Epoch,Effect,Current);
        (_, {error,_}=Error)->Error
    end,{ok,State},Effects) of
        {ok,Tentative}->
            %% Cross-check provisional pure planner vs existing member/generation
            %% primitives before ANY control append; discard all intermediate
            %% ownership/receipt/cursor effects if any mismatch or append fails.
            case {maps:get(K,maps:get(group_members,Tentative,#{}),undefined),
                  maps:get(K,maps:get(group_moderation_roles,Tentative,#{}),undefined),
                  maps:get(group_member_count,Tentative,0)} of
                {ExpectedMembers,ExpectedRoles,Count} when Count=:=map_get(global_retained,Plan)->
                    case system_member_append_all(Meta,Events,Tentative) of
                        {ok,Appended}->
                            Result=#{decision=>committed,receipt=>Receipt,receipt_digest=>maps:get(receipt_digest,Receipt)},
                            case imboy_journal_enterprise_group_member_authority:record(Intent,Result,Appended) of
                                {ok,Final}->control_result(Meta,{Final,{ok,committed,Result}});
                                {error,_}=Error->control_result(Meta,{State,Error})
                            end;
                        {error,_}=Error->control_result(Meta,{State,Error})
                    end;
                _->control_result(Meta,{State,{error,system_member_plan_mismatch}})
            end;
        {error,_}=Error->control_result(Meta,{State,Error})
    end.

system_member_effect(_,_,_,_,_,#{changed:=false},State)->{ok,State};
system_member_effect(_,_,_,Group,Epoch,#{kind:=role_changed,uid:=Uid,'after':={active,V,Rank}},State)->
    K={Group,Epoch}, Bindings=maps:get(group_moderation_roles,State), Roles=maps:get(K,Bindings),
    {ok,State#{group_moderation_roles:=Bindings#{K:=Roles#{Uid:={V,Rank}}}}};
system_member_effect(V,Meta,Tenant,Group,Epoch,#{kind:=Kind,uid:=Uid,'after':=After},State)
    when Kind=:=admit;Kind=:=rejoin;Kind=:=revoke->
    {Status,Version}=case After of {active,N,1}->{active,N};{revoked,N}->{revoked,N} end,
    Member=#{version=>Version,status=>Status,muted_until_ms=>0},
    Changed=record_group_generation(V,Group,Epoch,Uid,Member,State,
        imboy_journal_group_auth:set_member(Group,Tenant,Epoch,Uid,Member,State)),
    case imboy_journal_s2c_delete:member_transition(Meta,Group,Tenant,Epoch,Uid,Member,State,Changed) of
        {Updated,ok}->
            K={Group,Epoch}, Bindings=maps:get(group_moderation_roles,Updated), Roles=maps:get(K,Bindings),
            NewRoles=case Status of active->Roles#{Uid=>{Version,1}};revoked->maps:remove(Uid,Roles) end,
            {ok,Updated#{group_moderation_roles:=Bindings#{K:=NewRoles}}};
        {_,{error,_}=Error}->Error
    end;
system_member_effect(_,_,_,_,_,_,_)->{error,system_member_plan_mismatch}.

system_member_append_all(_,[],State)->{ok,State};
system_member_append_all(Meta,[{Seq,#{event_id:=Id,partition_key:=P}=Event}|Rest],State)->
    case append_leave_event(Meta,Event,State) of
        {Next,{ok,committed,Id,P,Seq}}->system_member_append_all(Meta,Rest,Next);
        {Next,{ok,committed,Id,P,Seq},_CursorEffects}->system_member_append_all(Meta,Rest,Next);
        {_,{error,_}=Error}->Error;
        _->{error,system_member_event_conflict}
    end.

enterprise_apply(#{system_time := Now} = Meta, Tenant,
        #{nonce_key := Nonce, signed_at_ms := SignedAt, receipt := Receipt, receipt_epoch := ReceiptEpoch} = Authority,
        Event, State, Apply) when is_map(Event) ->
    case {enterprise_identity_fences(Authority, max(Now, maps:get(expiring_grant_time, State, 0)), Meta),
          imboy_journal_enterprise_receipt_cutover:ready(Tenant, ReceiptEpoch, State)} of
        {true, true} ->
            case imboy_journal_expiring_grant:authorize_enterprise(Tenant, Authority, Now, State) of
                {Observed, ok} ->
                    enterprise_resource_then_nonce(Meta, Tenant, Authority, Event, Receipt, Nonce,
                        SignedAt, Observed, Apply);
                {Observed, {error, _} = Error} -> control_result(Meta, {Observed, Error})
            end;
        {true, false} -> {State, {error, enterprise_receipt_not_ready}};
        {false, _} -> {State, {error, invalid_enterprise_authority}}
    end;
enterprise_apply(_, _, _, _, State, _) ->
    {State, {error, invalid_enterprise_authority}}.

enterprise_resource_then_nonce(#{machine_version := V, system_time := Now} = Meta,
        Tenant, Authority, Event, Receipt, Nonce, SignedAt, State, Apply) ->
    Resource = case V of
        50 -> {State, ok};
        _ -> imboy_journal_expiring_grant:authorize_enterprise_resource(Tenant, Authority, Event, Now, State)
    end,
    case Resource of
        {Observed, ok} ->
            case imboy_journal_expiring_grant:reserve_enterprise_nonce(Tenant, Nonce, SignedAt, Now, Observed) of
                {Admitted, ok} -> Apply(Receipt, Admitted);
                {Next, {error, _} = Error} -> control_result(Meta, {Next, Error})
            end;
        {Next, {error, _} = Error} -> control_result(Meta, {Next, Error})
    end.

enterprise_c2c_with_receipt(Meta, Tenant, Epoch, Lease, Authority, Event, Receipt, State) ->
    case c2c_append_context(Meta, Epoch, Lease, Event, State) of
        {ok, Partition, Tenant, Actor, Subject} ->
            case imboy_journal_lease:check(c2c_send, Lease, Meta, State) of
                ok ->
                    case enterprise_c2c_source_meta(Meta, Authority, Event, Actor, Subject) of
                        {ok, SourceMeta} ->
                            Append = fun(Staged) ->
                                append_if_owner_and_lease(SourceMeta, Epoch, Lease, Event, Staged)
                            end,
                            enterprise_receipt_commit(SourceMeta, Tenant, Receipt,
                                {Partition, Actor, Subject}, State, Append);
                        {error, _} = Error -> control_result(Meta, {State, Error})
                    end;
                {error, _} = Error -> control_result(Meta, {State, Error})
            end;
        {error, _} = Error -> control_result(Meta, {State, Error})
    end.

enterprise_c2c_source_meta(#{machine_version := 50} = Meta, _, _, _, _) -> {ok, Meta};
enterprise_c2c_source_meta(Meta, #{organization_id := Org, credential_domain := Domain},
        #{payload := Payload} = Event, Actor, Subject) ->
    case imboy_journal_c2c_receipt:wire_message_id(Event, Actor, Subject, <<>>) of
        {ok, _} ->
            SourceKind = atom_to_binary(Domain, utf8),
            case json:decode(Payload) of
                #{<<"enterprise_attribution">> := #{<<"organization_id">> := Org,
                    <<"source_kind">> := SourceKind} = Attribution} ->
                    WakeHuman = maps:get(<<"sender_kind">>, Attribution, undefined) =:= <<"human">>,
                    {ok, Meta#{enterprise_bound_source => true, enterprise_recipient_wake => WakeHuman}};
                _ -> {error, invalid_enterprise_source}
            end;
        error -> {error, invalid_enterprise_source}
    end.

enterprise_receipt_commit(#{system_time := Now} = Meta, Tenant, Receipt, Conversation, State, Append)
    when is_map(Receipt) ->
    Bound = Receipt#{conversation => Conversation},
    case imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Bound, Now, State) of
        {new, Staged, Response} ->
            case Append(Staged) of
                {Next, {ok, committed, Id, Partition, Seq}} ->
                    {Next, {ok, committed, Response, {Id, Partition, Seq}}};
                {Next, {ok, committed, Id, Partition, Seq}, Effects} ->
                    {Next, {ok, committed, Response, {Id, Partition, Seq}}, Effects};
                {Next, {ok, committed, Id, Partition, Position, ConvSeq}} ->
                    {Next, {ok, committed, Response, {Id, Partition, Position, ConvSeq}}};
                {Next, {ok, committed, Id, Partition, Position, ConvSeq}, Effects} ->
                    {Next, {ok, committed, Response, {Id, Partition, Position, ConvSeq}}, Effects};
                {_, {ok, duplicate, _, _, _, _}} -> control_result(Meta, {State, {error, receipt_missing}});
                {_, {ok, duplicate, _, _, _, _}, _} -> control_result(Meta, {State, {error, receipt_missing}});
                {_, {ok, duplicate, _, _, _}} -> control_result(Meta, {State, {error, receipt_missing}});
                {_, {ok, duplicate, _, _, _}, _} -> control_result(Meta, {State, {error, receipt_missing}});
                {_, {error, _} = Error} -> control_result(Meta, {State, Error});
                {_, {error, _} = Error, _} -> control_result(Meta, {State, Error})
            end;
        {replay, Current, Response} -> control_result(Meta, {Current, {ok, duplicate, Response}});
        {rejected, Current, Error} -> control_result(Meta, {Current, Error})
    end;
enterprise_receipt_commit(Meta, _, _, _, State, _) ->
    control_result(Meta, {State, {error, invalid_enterprise_receipt}}).

enterprise_identity_fences(#{organization_id := Org, authority_revisions := Revisions} = Authority, Now, Meta)
    when is_integer(Org), Org > 0, Org =< ?MAX_EPOCH, is_list(Revisions), length(Revisions) =< 16 ->
    OrgKey = <<"organization-lifecycle:", (integer_to_binary(Org))/binary>>,
    lists:any(fun
        ({Key, _, <<"active">>}) -> Key =:= OrgKey;
        (_) -> false
    end, Revisions) andalso enterprise_domain_fences(Authority, Now, Meta);
enterprise_identity_fences(_, _, _) ->
    false.

enterprise_domain_fences(#{credential_domain := application, organization_selection := Selection,
    authority_revisions := Revisions}, _, _)
    when is_list(Revisions), length(Revisions) >= 2, length(Revisions) =< 16 ->
    has_active_fence(<<"enterprise-credential-authority:application:">>, Revisions) andalso
        has_application_directory(Revisions) andalso application_selection(Selection, Revisions);
enterprise_domain_fences(#{credential_domain := integration_system, organization_id := Org,
    authority_revisions := Revisions}, Now, Meta)
    when is_list(Revisions), length(Revisions) >= 3, length(Revisions) =< 16 ->
    has_active_fence(<<"enterprise-credential-authority:integration_system:">>, Revisions) andalso
        has_integration_binding(Revisions, Org, Now, binding_key_version(Meta));
enterprise_domain_fences(_, _, _) ->
    false.

application_selection(explicit, _) -> true;
application_selection(implicit, Revisions) ->
    lists:any(fun
        ({<<"enterprise-directory-organization-availability">>, _, <<"organization-availability-v1">>}) -> true;
        (_) -> false
    end, Revisions);
application_selection(_, _) -> false.

has_application_directory(Revisions) ->
    lists:any(fun
        ({<<"enterprise-source-authority:application:", App/binary>>, _, <<1>>}) when byte_size(App) > 0 ->
            Directory = <<"enterprise-application-directory:", App/binary>>,
            lists:any(fun
                ({Key, _, <<"mapping-v1">>}) -> Key =:= Directory;
                (_) -> false
            end, Revisions);
        (_) -> false
    end, Revisions).

%% V68 is the first unpublished decision version using the Backend's canonical
%% lowercase hex key namespace. Retain raw32 exactly for historical replay;
%% admitting raw and hex together would let an old grant evade hex revocation.
%% The wrapper marks only existing delegated enterprise append shapes because
%% the V67/V66 delegation intentionally lowers machine_version for old behavior.
binding_key_version(#{enterprise_binding_key_version := 68}) -> 68;
binding_key_version(#{machine_version := V}) -> V.

has_integration_binding(Revisions, Org, Now, Version) ->
    lists:any(fun
        ({<<"enterprise-source-authority:integration_system:", System/binary>>, _, <<1>>})
            when byte_size(System) > 0 ->
            Prefix = <<"enterprise-organization-binding:", System/binary, $:>>,
            Size = byte_size(Prefix),
            lists:any(fun
                ({<<This:Size/binary, Suffix/binary>>, _, <<1, BoundOrg:64, Expires:64>>}) ->
                    This =:= Prefix andalso integration_binding_digest(Version, Suffix) andalso
                        BoundOrg =:= Org andalso (Expires =:= 0 orelse Now < Expires);
                (_) -> false
            end, Revisions);
        (_) -> false
    end, Revisions).

integration_binding_digest(V, <<_:32/binary>>) when V < 68 -> true;
integration_binding_digest(V, <<Hex:64/binary>>) when V >= 68 ->
    lists:all(fun(C) -> (C >= $0 andalso C =< $9) orelse (C >= $a andalso C =< $f) end,
        binary_to_list(Hex));
integration_binding_digest(_, _) -> false.

has_active_fence(Prefix, Revisions) ->
    Size = byte_size(Prefix),
    lists:any(fun
        ({<<This:Size/binary, Id/binary>>, _, <<1>>}) -> This =:= Prefix andalso Id =/= <<>>;
        (_) -> false
    end, Revisions).

append_if_owner_and_revisions(Meta,Epoch,#{tenant:=Tenant}=Proof,Expected,
    #{revision_preconditions_required:=true}=Event,State)
    when not is_map_key(revision_precondition_digest,Event) ->
    case imboy_journal_revision_fence:valid_expected(Expected) of
        true ->
            Bound=Event#{revision_precondition_digest=>imboy_journal_revision_fence:expected_digest(Expected)},
            Idem=maps:get(idempotency_key,Bound,undefined),
            case maps:is_key(Idem,maps:get(idempotency,State)) orelse
                 imboy_journal_revision_fence:matches_expected(Tenant,Expected,State) of
                true -> append_if_owner_and_lease_checked(Meta,Epoch,Proof,Bound,State);
                false -> {State,{error,revision_precondition_failed}}
            end;
        false -> {State,{error,invalid_revision_precondition}}
    end;
append_if_owner_and_revisions(_,_,_,_,_,State) ->
    {State,{error,invalid_revision_precondition}}.

append_if_owner_and_lease(_, _, _, Event, State)
    when is_map_key(revision_preconditions_required,Event);
         is_map_key(revision_precondition_digest,Event) ->
    {State,{error,revision_precondition_required}};
append_if_owner_and_lease(Meta, Epoch, Proof, Event, State) ->
    append_if_owner_and_lease_checked(Meta, Epoch, Proof, Event, State).

append_if_owner_and_lease_checked(Meta, Epoch, Proof, Event, State) ->
    case c2c_append_context(Meta, Epoch, Proof, Event, State) of
        {ok, _Partition, Tenant, Actor, Subject} ->
            %% Already committed identical events only recover the original
            %% receipt. New sends still require the current lease.
            IdemKey = maps:get(idempotency_key, Event),
            case maps:is_key(IdemKey, maps:get(idempotency, State)) of
                true -> append_event(Meta, Event, State);
                false ->
                    case imboy_journal_lease:check(c2c_send, Proof, Meta, State) of
                        ok ->
                            SourceDevice = case maps:get(enterprise_bound_source, Meta, false) of
                                true -> <<>>;
                                false -> maps:get(device, Proof)
                            end,
                            Source = {Tenant, Epoch, Actor, Subject, {c2c, SourceDevice}},
                            append_event(Meta#{delete_source => Source}, Event, State);
                        {error, _} = Error -> {State, Error}
                    end
            end;
        {error, _} = Error -> {State, Error}
    end.

%% Session-leased type-bound append (machine v62): atomic lease fence/time
%% check + partition/event-type binding to the proof identity + idempotent
%% append. Already-committed idempotent retries only recover the original
%% receipt (same semantics as append_if_owner_and_lease); new writes always
%% require the current active session lease.
append_if_session_lease(Meta, #{actor := Actor, device := Device} = Proof, Event, State)
    when is_integer(Actor), Actor > 0, is_binary(Device), byte_size(Device) > 0 ->
    case session_leased_event_shape(Actor, Device, Event) of
        false ->
            {State, {error, invalid_session_lease_event}};
        true ->
            IdemKey = maps:get(idempotency_key, Event, undefined),
            case is_binary(IdemKey) andalso maps:is_key(IdemKey, maps:get(idempotency, State)) of
                true ->
                    append_event(Meta, Event, State);
                false ->
                    case imboy_journal_lease:check(session, Proof, Meta, State) of
                        ok -> append_event(Meta, Event, State);
                        {error, _} = Error -> {State, Error}
                    end
            end
    end;
append_if_session_lease(_Meta, _Proof, _Event, State) ->
    {State, {error, invalid_session_lease_event}}.

session_leased_event_shape(Actor, Device, Event) ->
    case maps:get(event_type, Event, undefined) of
        <<"sync.device_ack.v1">> ->
            Expected =
                <<"devack:", (integer_to_binary(Actor))/binary, ":", Device/binary>>,
            maps:get(partition_key, Event, undefined) =:= Expected andalso
                maps:get(producer_id, Event, undefined) =:= <<"device_ack_service">>;
        <<"message.c2c.action.v1">> ->
            Prefix = <<"act:", (integer_to_binary(Actor))/binary, ":">>,
            Partition = maps:get(partition_key, Event, undefined),
            is_binary(Partition) andalso byte_size(Partition) > byte_size(Prefix) andalso
                binary:part(Partition, 0, byte_size(Prefix)) =:= Prefix;
        _ ->
            false
    end.

c2c_append_context(Meta, Epoch, Proof, Event, State) ->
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
        imboy_journal_lease:valid_for_command(c2c_send, Proof, Meta) andalso
        maps:get(event_type, Event, undefined) =:= <<"message.c2c.accepted">> andalso
        maps:get(producer_id, Event, undefined) =:= integer_to_binary(Actor) andalso
        Partition =:= ExpectedPartition,
    Owners = maps:get(partition_owners, State, #{}),
    Bindings = maps:get(lease_partitions, State, #{}),
    Owner = maps:get(Partition, Owners, {undefined, unowned}),
    Binding = maps:get(Partition, Bindings, undefined),
    case {IdentityMatches, Owner, Binding =:= Tenant andalso is_binary(Tenant) andalso byte_size(Tenant) > 0} of
        {false, _, _} -> {error, lease_event_identity_mismatch};
        {true, {_, {active, Epoch}}, false} -> {error, lease_partition_binding_mismatch};
        {true, {_, {active, Epoch}}, true} ->
            case validate_event(Event, State) of
                ok -> {ok, Partition, Tenant, Actor, Subject};
                {error, _} = Error -> Error
            end;
        {true, _, _} -> {error, partition_owner_mismatch}
    end.

enable_group_encryption(Meta, Tenant, Group, Epoch, Actor, State) ->
    Key = {Group, Epoch},
    Roles = maps:get(Key, maps:get(group_moderation_roles, State, #{}), #{}),
    Modes = maps:get(encrypted_groups, State, #{}),
    case {imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
          maps:get(Actor, Roles, undefined), group_dissolution_audience(Tenant, Group, Epoch, State),
          imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Actor, Meta, State),
          maps:is_key(Key, maps:get(channel_discussion_role_scopes, State, #{}))} of
        {{ok, active, Version}, {Version, 5}, {ok, Active}, ok, false} when is_list(Active) ->
            Partition = <<"c2gctl:", (integer_to_binary(Group))/binary>>,
            case maps:find(Key, Modes) of
                {ok, {Id, Seq}} -> {State, {ok, duplicate, Id, Partition, Seq}};
                error ->
                    Event = encryption_event(Group, Epoch, Actor),
                    commit_encryption(Meta, Key, Event, Modes, State)
            end;
        _ -> {State, {error, group_encryption_denied}}
    end.

encryption_event(Group, Epoch, Actor) ->
    Partition = <<"c2gctl:", (integer_to_binary(Group))/binary>>,
    Payload = <<Group:64, Epoch:64, Actor:64>>,
    Id = <<"group-encrypt:", (binary:encode_hex(Payload))/binary>>,
    #{event_id => Id, idempotency_key => Id, partition_key => Partition,
        event_type => <<"group.encryption.enabled">>, schema_version => 1,
        producer_id => integer_to_binary(Actor), payload => Payload}.

commit_encryption(Meta, Key, Event, Modes, State) ->
    case append_valid_event(Meta, Event, State) of
        {Next, {ok, committed, Id, _, Seq} = Reply} ->
            {Next#{encrypted_groups => Modes#{Key => {Id, Seq}}}, Reply};
        {Next, {ok, committed, Id, _, Seq} = Reply, _} ->
            Updated = Next#{encrypted_groups => Modes#{Key => {Id, Seq}}},
            maybe_release_cursor(maps:get(index, Meta), Updated, Reply);
        {_, {error, _} = Error} -> {State, Error};
        _ -> {State, {error, group_encryption_conflict}}
    end.

%% Schema 3 carries only a bounded opaque envelope. No plaintext fallback.
group_body_allowed(Group, Epoch, Actor, Device, Event, State) ->
    Enabled = maps:is_key({Group, Epoch}, maps:get(encrypted_groups, State, #{})),
    case Event of
        #{schema_version := 3, payload := <<"C2GE", Group:64, Actor:64,
            S:16, _:S/binary, D:16, Device:D/binary, M:8, _:M/binary,
            Created:64, 1:8, Cipher/binary>>}
            when S > 0, S =< 256, D > 0, D =< 256, M > 0, M =< 40,
                 Created > 0, byte_size(Cipher) >= 64, byte_size(Cipher) =< 65536 -> Enabled;
        #{schema_version := 3} -> false;
        _ -> not Enabled
    end.

append_group(Meta, Group, Epoch, Version, #{actor := Actor} = Proof, Event, State)
    when is_integer(Group), Group > 0, is_integer(Actor), Actor > 0, is_map(Event) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case {maps:get(partition_key, Event, undefined), maps:get(event_type, Event, undefined),
          maps:get(producer_id, Event, undefined)} of
        {Partition, <<"message.c2g.accepted">>, Producer} ->
            Allowed = maps:get(machine_version, Meta, 0) < 61 orelse
                group_body_allowed(Group, Epoch, Actor, maps:get(device, Proof, undefined), Event, State),
            case Producer =:= integer_to_binary(Actor) of
                true when not Allowed -> {State, {error, encrypted_message_required}};
                true -> append_group_authorized(Meta, Group, Epoch, Version, Proof, Event, State);
                false -> {State, {error, group_event_identity_mismatch}}
            end;
        _ ->
            {State, {error, group_event_identity_mismatch}}
    end;
append_group(_, _, _, _, _, _, State) ->
    {State, {error, invalid_group_append}}.

group_append_sequence({State, Reply, Effects}) ->
    {State, group_append_sequence_reply(Reply, State), Effects};
group_append_sequence({State, Reply}) ->
    {State, group_append_sequence_reply(Reply, State)}.

group_append_sequence_reply({ok, Kind, Id, Partition, Position}, State)
    when Kind =:= committed; Kind =:= duplicate ->
    case maps:get(Id, maps:get(events, State), undefined) of
        #{conv_seq := Seq} -> {ok, Kind, Id, Partition, Position, Seq};
        _ -> {error, group_conversation_sequence_unavailable}
    end;
group_append_sequence_reply(Reply, _) -> Reply.

reserved_role_recipient(<<"group-role:", _/binary>>, _) -> true;
reserved_role_recipient(_, #{payload := Payload}) when is_binary(Payload) ->
    try json:decode(Payload) of
        #{<<"action">> := Action} ->
            Action =:= <<"group_member_role">> orelse Action =:= <<"group_transfer">>;
        _ ->
            false
    catch
        error:_ -> false
    end;
reserved_role_recipient(_, _) -> false.

append_recipient(Tenant, Recipient, Source,
                 #{payload := Payload, event_id := Id, partition_key := Partition} = Event,
                 #{system_time := Now} = Meta, State) when is_integer(Now), Now > 0 ->
    Expected = case maps:find(not_before_ms, Event) of
        {ok, ScheduledAt} -> imboy_journal_recipient:event_at(Tenant, Recipient, Source, Payload, ScheduledAt);
        error -> imboy_journal_recipient:event(Tenant, Recipient, Source, Payload)
    end,
    case Expected of
        {ok, Event} ->
            case maps:find(Id, maps:get(idempotency, State)) of
                {ok, {Id, {guarded_recipient_v31, Hash}, Partition, Seq}} ->
                    {State, compare_fingerprint(31, Event, {canonical_etf_v1, Hash},
                        {ok, duplicate, Id, Partition, Seq})};
                {ok, _} -> {State, {error, recipient_event_conflict}};
                error ->
                    case validate_event(Event, State) of
                        ok ->
                            Due = maps:get(not_before_ms, Event, 0),
                            append_valid_event(Meta#{recipient_event => {Tenant, Recipient, Source, Due}}, Event, State);
                        Error -> {State, Error}
                    end
            end;
        _ -> {State, {error, invalid_recipient_event}}
    end;
append_recipient(_, _, _, _, _, State) ->
    {State, {error, invalid_recipient_event}}.

cancel_scheduled_recipient(Tenant, Recipient, Id, Now, #{events := Events} = State) ->
    case maps:find(Id, Events) of
        {ok, #{s2c_delete_inbox_keys := [{Tenant, Recipient, _}],
               s2c_delete_scope := #{lane := recipient, cancelled := true}}} ->
            {State, ok};
        {ok, #{s2c_delete_inbox_keys := [{Tenant, Recipient, _}],
               s2c_delete_scope := #{hold := _}}} ->
            {State, {error, scheduled_recipient_hold_conflict}};
        {ok, #{s2c_delete_inbox_keys := [{Tenant, Recipient, _} = Key],
               s2c_delete_scope := #{lane := recipient, not_before_ms := Due} = Scope} = Entry}
            when Now < Due ->
            Inbox = maps:get(s2c_delete_replay_inbox, State, gb_trees:empty()),
            Cancelled = Entry#{s2c_delete_scope := Scope#{cancelled => true}},
            Next = State#{events := Events#{Id := Cancelled},
                          s2c_delete_replay_inbox => gb_trees:delete_any(replay_key(Entry,Key), Inbox)},
            {remove_recipient_hint(Due, Id, Next), ok};
        {ok, #{s2c_delete_inbox_keys := [{Tenant, Recipient, _}],
               s2c_delete_scope := #{lane := recipient, not_before_ms := _}}} ->
            {State, {error, scheduled_recipient_already_due}};
        _ ->
            {State, {error, scheduled_recipient_not_found}}
    end.

scheduled_recipient_mutation(Tenant, Recipient, Id, Action, Token, Now, #{events := Events} = State) ->
    case maps:find(Id, Events) of
        {ok, #{s2c_delete_inbox_keys := [{Tenant, Recipient, _}],
               s2c_delete_scope := #{lane := recipient, not_before_ms := _}} = Entry} ->
            mutate_scheduled_recipient(Action, Token, Now, Entry, State);
        _ ->
            {State, {error, scheduled_recipient_not_found}}
    end.

mutate_scheduled_recipient(hold, Token, _, #{s2c_delete_scope := #{hold := Token}}, State) ->
    {State, ok};
mutate_scheduled_recipient(hold, Token, _, #{s2c_delete_scope := #{resolution := {_, Token}}}, State) ->
    {State, {error, scheduled_recipient_hold_conflict}};
mutate_scheduled_recipient(hold, _, Now, #{s2c_delete_scope := #{not_before_ms := Due} = Scope}, State)
    when Now >= Due, not is_map_key(hold, Scope), not is_map_key(cancelled, Scope) ->
    {State, {error, scheduled_recipient_already_due}};
mutate_scheduled_recipient(hold, Token, Now, #{s2c_delete_scope := Scope} = Entry, State) ->
    #{not_before_ms := Due} = Scope,
    case Now < Due andalso is_map_key(source, Scope)
         andalso not is_map_key(hold, Scope) andalso not maps:get(cancelled, Scope, false) of
        true ->
            Held = update_scheduled_scope(Entry, Scope#{hold => Token}, State),
            Indexed = index_scheduled_hold(Entry, Token, Now, Held),
            {schedule_reclaim(maps:get(partition_key, Entry), remove_scheduled_visibility(Entry, Indexed)), ok};
        false -> {State, {error, scheduled_recipient_hold_conflict}}
    end;
mutate_scheduled_recipient(Action, Token, Now,
                           #{s2c_delete_scope := #{hold := Token} = Scope} = Entry, State0)
    when Action =:= release; Action =:= cancel ->
    State = remove_scheduled_hold(Entry, State0),
    NextScope = maps:remove(hold, Scope#{resolution => {Action, Token}}),
    case Action of
        release ->
            Deadline = max(maps:get(group_replay_until_ms, Entry), Now + ?C2G_REPLAY_WINDOW_MS),
            Released = Entry#{group_replay_until_ms := Deadline, s2c_delete_scope := NextScope},
            Next = update_scheduled_scope(Released, NextScope, State),
            {schedule_reclaim(maps:get(partition_key, Entry),
                 remember_recipient_hint(Released, remember_s2c_delete_replay(Released, Next))), ok};
        cancel ->
            {schedule_reclaim(maps:get(partition_key, Entry),
                update_scheduled_scope(Entry, NextScope#{cancelled => true}, State)), ok}
    end;
mutate_scheduled_recipient(Action, Token, _, #{s2c_delete_scope := #{resolution := {Action, Token}} = Scope}, State)
    when not is_map_key(hold, Scope) ->
    {State, ok};
mutate_scheduled_recipient(_, _, _, _, State) ->
    {State, {error, scheduled_recipient_hold_conflict}}.

index_scheduled_hold(#{event_id := Id, s2c_delete_inbox_keys := [{Tenant, Recipient, _}],
                       s2c_delete_scope := #{source := Source}}, Token, Now, State) ->
    Holds = maps:get(recipient_mutation_holds, State, gb_trees:empty()),
    State#{recipient_mutation_holds => gb_trees:insert({Tenant, Id}, {Recipient, Source, Token, Now}, Holds)}.

remove_scheduled_hold(#{event_id := Id, s2c_delete_inbox_keys := [{Tenant, _, _}]}, State) ->
    Holds = gb_trees:delete_any({Tenant, Id}, maps:get(recipient_mutation_holds, State, gb_trees:empty())),
    case gb_trees:is_empty(Holds) of
        true -> maps:remove(recipient_mutation_holds, State);
        false -> State#{recipient_mutation_holds := Holds}
    end.

-spec query_scheduled_recipient_holds(binary(), binary(), pos_integer(), map()) -> {ok, list(), binary()}.
query_scheduled_recipient_holds(Tenant, After, Limit, State)
    when is_binary(Tenant), is_binary(After), is_integer(Limit), Limit > 0, Limit =< 64 ->
    Holds = maps:get(recipient_mutation_holds, State, gb_trees:empty()),
    Iter = gb_trees:iterator_from({Tenant, <<After/binary, 0>>}, Holds),
    collect_scheduled_holds(Iter, Tenant, Limit, After, []).

collect_scheduled_holds(_, _, 0, Cursor, Acc) ->
    {ok, lists:reverse(Acc), Cursor};
collect_scheduled_holds(Iter, Tenant, Limit, Cursor, Acc) ->
    case gb_trees:next(Iter) of
        {{Tenant, Id}, Value, Rest} ->
            collect_scheduled_holds(Rest, Tenant, Limit - 1, Id, [{Id, Value} | Acc]);
        _ ->
            {ok, lists:reverse(Acc), Cursor}
    end.

update_scheduled_scope(#{event_id := Id} = Entry, Scope, #{events := Events} = State) ->
    State#{events := Events#{Id := Entry#{s2c_delete_scope := Scope}}}.

remove_scheduled_visibility(#{event_id := Id, s2c_delete_inbox_keys := [Key],
                              s2c_delete_scope := #{not_before_ms := Due}} = Entry, State) ->
    Inbox = maps:get(s2c_delete_replay_inbox, State),
    remove_recipient_hint(Due, Id, State#{s2c_delete_replay_inbox := gb_trees:delete_any(replay_key(Entry,Key), Inbox)}).

due_recipient_hints(Now, Limit, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    {Hints, Remaining} = collect_due_hints(gb_trees:iterator(Queue), Now, Limit, State, Queue, []),
    {put_recipient_hints(Remaining, State), {ok, Hints}}.

collect_due_hints(_, _, 0, _, Queue, Acc) ->
    {lists:reverse(Acc), Queue};
collect_due_hints(Iter, Now, Limit, #{events := Events} = State, Queue, Acc) ->
    case gb_trees:next(Iter) of
        {{Due, Id} = Key, {Tenant, Recipient}, Rest} when Due =< Now ->
            case maps:is_key(Id, Events) of
                true ->
                    collect_due_hints(Rest, Now, Limit - 1, State, Queue,
                                      [{Due, Id, Tenant, Recipient} | Acc]);
                false ->
                    collect_due_hints(Rest, Now, Limit - 1, State, gb_trees:delete(Key, Queue), Acc)
            end;
        _ ->
            {lists:reverse(Acc), Queue}
    end.

remember_recipient_hint(#{event_id := Id, accepted_at_ms := Due,
                          s2c_delete_scope := #{lane := c2c_mutation},
                          s2c_delete_inbox_keys := [{Tenant, Actor, _}, {Tenant, Peer, _}]}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, {c2c_mutation, Actor, Peer}}, Queue), State);
remember_recipient_hint(#{event_id := Id, recipient_wake_ms := Due, enterprise_group_wake_tenant := Tenant,
                          recipient_uids := Recipients}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, {wal_group, Recipients}}, Queue), State);
remember_recipient_hint(#{event_id := Id, recipient_wake_ms := Due, recipient_wake_lane := wal_recipient,
                          c2c_inbox_key := {Tenant, Recipient, _}}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, {wal_recipient, Recipient}}, Queue), State);
remember_recipient_hint(#{event_id := Id, recipient_wake_ms := Due, recipient_wake_lane := wal_recipient,
                          s2c_delete_inbox_keys := [{Tenant, Recipient, _}]}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, {wal_recipient, Recipient}}, Queue), State);
remember_recipient_hint(#{event_id := Id, recipient_wake_ms := Due,
                          s2c_delete_inbox_keys := [{Tenant, Recipient, _}]}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, {group_terminal, Recipient}}, Queue), State);
remember_recipient_hint(#{event_id := Id, s2c_delete_scope := #{not_before_ms := Due},
                          s2c_delete_inbox_keys := [{Tenant, Recipient, _}]}, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:insert({Due, Id}, {Tenant, Recipient}, Queue), State);
remember_recipient_hint(_, State) ->
    State.

remove_recipient_hint(Due, Id, State) ->
    Queue = maps:get(recipient_due_hints, State, gb_trees:empty()),
    put_recipient_hints(gb_trees:delete_any({Due, Id}, Queue), State).

put_recipient_hints(Queue, State) ->
    case gb_trees:is_empty(Queue) of
        true -> maps:remove(recipient_due_hints, State);
        false -> State#{recipient_due_hints => Queue}
    end.

append_s2c_device_ack(Target, Proof, Event, Meta, State) ->
    case imboy_journal_s2c_delete:receipt_event(Target, Proof) of
        {ok, Event} ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok -> append_authorized_s2c_ack(Target, Proof, Event, Meta, State);
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_s2c_device_ack}}
    end.

append_authorized_s2c_ack(Target, #{tenant := Tenant, actor := Actor}, Event, Meta, State) ->
    case maps:find(Target, maps:get(events, State)) of
        {ok, #{s2c_delete_inbox_keys := Keys, s2c_delete_scope := Scope}} ->
            case lists:any(fun({T, U, _}) -> T =:= Tenant andalso U =:= Actor end, Keys)
                 andalso s2c_replay_visible(Scope, Tenant, Actor, Meta, State) of
                true -> commit_s2c_ack(Target, Event, Meta, State);
                false -> {State, {error, s2c_delivery_denied}}
            end;
        _ -> {State, {error, s2c_delivery_denied}}
    end.

commit_s2c_ack(Target, #{event_id := Id, partition_key := Partition} = Event, Meta, State) ->
    case maps:find(Id, maps:get(idempotency, State)) of
        {ok, {Id, {guarded_s2c_ack_v30, Hash}, Partition, Seq}} ->
            {State, compare_fingerprint(30, Event, {canonical_etf_v1, Hash},
                {ok, duplicate, Id, Partition, Seq})};
        {ok, _} -> {State, {error, s2c_receipt_conflict}};
        error ->
            case validate_event(Event, State) of
                ok -> append_valid_event(Meta#{s2c_receipt => true, ack_target => Target}, Event, State);
                Error -> {State, Error}
            end
    end.

s2c_replay_visible(#{lane := c2c_mutation, source := Source, epoch := Epoch},
                   Tenant, _Actor, _Meta, State) ->
    imboy_journal_c2c_mutation:owns_source(Source, Tenant, Epoch, State);
s2c_replay_visible(#{group := Group, epoch := Epoch, source_index := SourceIndex},
                   Tenant, Actor, _Meta, State) ->
    imboy_journal_s2c_delete:recipient_status(Group, Tenant, Epoch, SourceIndex, Actor, State)
        =:= {ok, true};
s2c_replay_visible(#{hold := _}, _, _, _, _) ->
    false;
s2c_replay_visible(#{cancelled := true}, _, _, _, _) ->
    false;
s2c_replay_visible(#{not_before_ms := Due}, _, _, #{system_time := Now}, _)
  when is_integer(Now) ->
    Now >= Due;
s2c_replay_visible(#{not_before_ms := _}, _, _, _, _) ->
    false;
s2c_replay_visible(#{}, _, _, _, _) ->
    true.

s2c_replay_refs(Lane, #{tenant := Tenant, actor := Actor} = Proof, After, Limit, Meta, State)
    when is_integer(After), After >= 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Inbox = maps:get(s2c_delete_replay_inbox, State, gb_trees:empty()),
            Iterator = gb_trees:iterator_from({Tenant, Actor, After + 1}, Inbox),
            collect_s2c_refs(Lane, Iterator, Proof, After, Limit, Meta, State, []);
        Error -> Error
    end;
s2c_replay_refs(_, _, _, _, _, _) ->
    {error, invalid_s2c_replay_request}.

collect_s2c_refs(Lane, Iterator, #{tenant := Tenant, actor := Actor} = Proof, Cursor, Limit, Meta, State, Acc) ->
    case gb_trees:next(Iterator) of
        {{Tenant, Actor, _}, _, _} when Limit =:= 0 ->
            {ok, lists:reverse(Acc), Cursor, true};
        {{Tenant, Actor, Index}, Ref, Rest} ->
            Next = case matches_replay_lane(Lane, maps:get(lane, Ref, delete))
                        andalso s2c_replay_visible(Ref, Tenant, Actor, Meta, State) of
                true ->
                    Ack = imboy_journal_s2c_delete:receipt_id(maps:get(event_id, Ref), Proof),
                    Confirmed = case maps:find(Ack, maps:get(idempotency, State)) of
                        {ok, {Ack, {guarded_s2c_ack_v30, _}, _, _}} -> true;
                        _ -> false
                    end,
                    [(maps:with([event_id, partition_key, partition_seq], Ref))#{
                        acknowledged => Confirmed
                    } | Acc];
                false -> Acc
            end,
            collect_s2c_refs(Lane, Rest, Proof, Index, Limit - 1, Meta, State, Next);
        _ ->
            {ok, lists:reverse(Acc), Cursor, false}
    end.

%% The existing mixed S2C page keeps its original wire contract.
matches_replay_lane(all, c2c_mutation) -> false;
matches_replay_lane(all, _) -> true;
matches_replay_lane(Lane, Lane) -> true;
matches_replay_lane(_, _) -> false.

%% Keep the authentic Ra index for tenure proofs and WAL reads. Only
%% the ordered S2C inbox uses the persisted cursor, including on reclaim.
replay_cursor(#{s2c_delete_inbox_keys := _, raft_index := I} = M, V,
              #{s2c_cursor_offset := Offset}) when V >= 65 ->
    M#{s2c_replay_cursor => I + Offset};
replay_cursor(M, V, _) when V >= 65 -> maps:remove(s2c_replay_cursor,M);
replay_cursor(M, _, _) -> M.

replay_key(#{s2c_replay_cursor := Cursor}, {T,U,_}) -> {T,U,Cursor};
replay_key(_, Key) -> Key.

remember_s2c_delete_replay(#{s2c_delete_inbox_keys := Keys,
                            s2c_delete_scope := Scope} = Metadata, State) ->
    Inbox = maps:get(s2c_delete_replay_inbox, State, gb_trees:empty()),
    Ref = maps:merge(maps:with([event_id, partition_key, partition_seq], Metadata), Scope),
    Indexed = lists:foldl(fun(Key, Acc) -> gb_trees:insert(replay_key(Metadata,Key), Ref, Acc) end, Inbox, Keys),
    State#{s2c_delete_replay_inbox => Indexed};
remember_s2c_delete_replay(_, State) ->
    State.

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
            Confirmed = imboy_journal_c2c_receipt:confirmed(Id, Dedup),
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
remember_c2c_wire_target(#{delete_source := {Tenant, _, Sender, Recipient, {c2c, Did}},
                           machine_version := V},
        #{c2c_inbox_key := {Tenant, Recipient, _}, event_id := Target}, Event, State) ->
    case imboy_journal_c2c_receipt:wire_message_id(Event, Sender, Recipient, Did) of
        {ok, MsgId} ->
            Key = {Tenant, Recipient, MsgId},
            Targets = maps:get(c2c_wire_ack_targets, State, #{}),
            Binding = case maps:get(Key, Targets, Target) of
                Target -> Target;
                _ -> ambiguous
            end,
            Bound = State#{c2c_wire_ack_targets => Targets#{Key => Binding}},
            case Binding of
                %% An ambiguous alias is not owned by this event alone.
                ambiguous -> Bound;
                _ -> imboy_journal_retention:link_wire_target(V, Bound, Key, Target)
            end;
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
                ok -> append_valid_event(Meta#{c2c_receipt => true, ack_target => Target}, Event, State);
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
                case group_replay_range(Group, Epoch, Actor, Tenant, Meta, State) of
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
group_action_recipients(Group, Epoch, #{tenant := Tenant, actor := Actor} = Proof, Meta, State)
  when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            case imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Actor, Meta, State) of
                ok -> imboy_journal_group_auth:action_recipients(Group, Epoch, Proof, State);
                Error -> Error
            end;
        Error -> Error
    end;
group_action_recipients(_, _, _, _, _) ->
    {error, invalid_group_action}.

%% Ranges of the action log a reconnecting device may pull: exactly the
%% generations in which it is an active member, and only the bodies still
%% retained. The message lane cannot be reused here because a `c2gact:` position
%% and a `c2g:` position are different counters, so comparing one against the
%% other generation floor either denies fresh actions or admits stale ones.
group_action_replay_ranges(#{actor := Actor, tenant := Tenant} = Proof, Meta, State) ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Ranges = maps:fold(
                fun({Group, Epoch}, _Members, Acc) ->
                    case action_replay_range(Group, Epoch, Actor, Tenant, Proof, Meta, State) of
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

action_replay_range(Group, Epoch, Actor, Tenant, Proof, Meta, State) ->
    case {imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Actor, Meta, State),
          imboy_journal_group_auth:action_recipients(Group, Epoch, Proof, State)} of
        {ok, {ok, Recipients}} ->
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
            case parent_action_replay_viewer(V, Group, Epoch, Event, Proof, Meta, State) of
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

parent_action_replay_viewer(V, Group, Epoch, Event, #{tenant := Tenant, actor := Actor} = Proof, Meta, State) ->
    case imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Actor, Meta, State) of
        ok -> action_replay_viewer(V, Group, Epoch, Event, Proof, State);
        Error -> Error
    end;
parent_action_replay_viewer(_, _, _, _, _, _, _) ->
    {error, invalid_lease_proof}.

action_replay_viewer(V, Group, Epoch, #{event_id := Id} = Event, Proof, State) when V >= 40 ->
    case maps:get(Id, maps:get(events, State), undefined) of
        #{schema_version := 2} ->
            batch_read_viewer(Group, Epoch, Event, Proof, State);
        _ ->
            action_replay_viewer_legacy(Group, Epoch, Event, Proof, State)
    end;
action_replay_viewer(_, Group, Epoch, Event, Proof, State) ->
    action_replay_viewer_legacy(Group, Epoch, Event, Proof, State).

batch_read_viewer(Group, Epoch, #{payload := Payload, partition_seq := Seq} = Event,
        #{actor := Actor, tenant := Tenant}, State) ->
    try binary_to_term(Payload, [safe, used]) of
        {{Group, Epoch, Actor, #{member_version := Version} = Request}, Used}
          when Used =:= byte_size(Payload) ->
            {ok, Canonical} = imboy_journal_group_auth:action_event(Group, Epoch, Request, #{actor => Actor}),
            Canonical = maps:with(maps:keys(Canonical), Event),
            #{idempotency_key := Key, partition_key := Partition, event_id := Id} = Canonical,
            Tombstone = maps:get(Key, maps:get(idempotency, State)),
            {ok, duplicate, Id, Partition, Seq} = check_tombstone(40, Canonical, Tombstone, State),
            {ok, active, Version} = imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
            ok;
        _ -> {error, group_delivery_denied}
    catch
        error:_ -> {error, group_delivery_denied}
    end;
batch_read_viewer(_, _, _, _, _) ->
    {error, group_delivery_denied}.

action_replay_viewer_legacy(Group, Epoch, #{partition_key := Partition, partition_seq := Seq}, Proof,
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
action_replay_viewer_legacy(_, _, _, _, _) ->
    {error, invalid_group_action}.

group_replay_range(Group, Epoch, Actor, Tenant, Meta, State) ->
    case {imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Actor, Meta, State),
          group_generation_floor(Group, Epoch, Actor, Tenant, State)} of
        {ok, {ok, GenerationFloor}} ->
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

append_group_read_batch(Meta, Group, Epoch, #{read_msg_ids := Ids, member_version := Version} = Request,
        #{actor := Actor, tenant := Tenant} = Proof, #{idempotency_key := Key} = Event, State) ->
    case {imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof),
          imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
          group_generation_floor(Group, Epoch, Actor, Tenant, State),
          imboy_journal_lease:check(session, Proof, Meta, State),
          imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Actor, Meta, State)} of
        {{ok, Event}, {ok, active, Version}, {ok, Floor}, ok, ok} ->
            Targets = [<<"c2g:", (binary:encode_hex(crypto:hash(sha256, Id)))/binary>> || Id <- Ids],
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    {State, check_tombstone(maps:get(machine_version, Meta), Event, Tombstone, State)};
                error ->
                    append_authorized_read_batch(Meta, Group, Request, Targets, Actor, Floor, Event, State)
            end;
        {_, _, _, {error, _} = Error, _} -> {State, Error};
        {{ok, Event}, {ok, active, Version}, {ok, _}, ok, {error, _} = Error} -> {State, Error};
        _ -> {State, {error, group_action_denied}}
    end;
append_group_read_batch(_, _, _, _, _, _, State) ->
    {State, {error, invalid_group_action}}.

append_authorized_read_batch(Meta, Group, Request, Targets, Actor, Floor, Event, State) ->
    case lists:all(fun(Target) ->
        group_action_target(Group, Request#{target => Target}, Actor, Floor, Meta, State) =:= ok
    end, Targets) of
        true ->
            case validate_event(Event, State) of
                ok -> append_valid_event(Meta, Event, State);
                Error -> {State, Error}
            end;
        false -> {State, {error, group_action_denied}}
    end.

append_group_action(_, Group, Epoch, #{kind := edit}, _, _, #{encrypted_groups := Modes} = State)
    when is_map_key({Group, Epoch}, Modes) ->
    {State, {error, encrypted_message_required}};
append_group_action(Meta, Group, Epoch, Request, #{actor := Actor, tenant := Tenant} = Proof,
        Event, State) ->
    case {imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof),
          imboy_journal_lease:check(session, Proof, Meta, State),
          group_generation_floor(Group, Epoch, Actor, Tenant, State),
          imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Actor, Meta, State)} of
        {{ok, Event}, ok, {ok, Floor}, ok} ->
            case validate_event(Event, State) of
                ok -> authorize_group_action(Meta, Group, Request, Actor, Floor, Event, State);
                Error -> {State, Error}
            end;
        {_, {error, _} = Error, _, _} -> {State, Error};
        {{ok, Event}, ok, {ok, _}, {error, _} = Error} -> {State, Error};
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
receipt_target_authority(V, Meta, Group, Epoch,
        #{partition_key := <<"c2gact:", _/binary>>} = Target, Proof, State) when V >= 26 ->
    Lease = case V >= 42 of
        true -> imboy_journal_lease:check(session, Proof, Meta, State);
        false -> ok
    end,
    case Lease of
        ok -> group_action_receipt_target(V, Meta, Group, Epoch, Target, Proof, State);
        Error -> Error
    end;
receipt_target_authority(V, Meta, Group, Epoch, Target, Proof, State) ->
    check_group_delivery(V, Meta, Group, Epoch, Target, Proof, State).

group_action_receipt_target(V, Meta, Group, Epoch, Target, Proof, State) ->
    case parent_action_replay_viewer(V, Group, Epoch, Target, Proof, Meta, State) of
        ok -> {ok, maps:get(partition_seq, Target)};
        Error -> Error
    end.

append_checked_group_receipt(Meta, Group, Epoch, Target, Proof, Event, State) ->
    case imboy_journal_group_auth:receipt_event(Group, Epoch, Target, Proof) of
        {ok, Event} ->
            case validate_event(Event, State) of
                %% ADR-0006: an indexed device receipt also waits for its target body.
                ok -> append_valid_event(ack_target_meta(Meta, Target), Event, State);
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_group_device_ack}}
    end.

ack_target_meta(Meta, #{event_id := TargetId}) -> Meta#{ack_target => TargetId};
ack_target_meta(Meta, _) -> Meta.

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
            case verify_group_delivery_fingerprint(V, Event, Tombstone, State) of
                {ok, duplicate, _, Partition, Seq} ->
                    case query_partition_cutover(Partition, State) of
                        {ok, #{cutover_epoch := Epoch, journal_start_seq := Start,
                               conv_start_seq := Base}} when Seq >= Start ->
                            ConvSeq = group_delivery_sequence(V, Event, Base + Seq - Start, State),
                            {ok, ConvSeq, sets:from_list(Recipients, [{version, 2}])};
                        _ -> {error, group_delivery_denied}
                    end;
                _ -> {error, group_delivery_denied}
            end;
        _ -> {error, group_delivery_denied}
    end;
committed_group_delivery(_, _, _, _, _) ->
    {error, group_delivery_denied}.

%% Replay adds server-owned metadata outside the append fingerprint. Its
%% conversation sequence is read from Ra, never from the delivery request.
verify_group_delivery_fingerprint(V, Event, Tombstone, State) when V >= 42 ->
    Id = maps:get(event_id, Event, undefined),
    case maps:get(enterprise_admitted, Event, false) =:= enterprise_provenance(Id, Tombstone, State) of
        true -> verify_group_original(V, maps:without([partition_seq, conv_seq, enterprise_admitted], Event),
            Tombstone, State);
        false -> {error, group_delivery_denied}
    end;
verify_group_delivery_fingerprint(V, Event, Tombstone, State) ->
    check_tombstone(V, maps:remove(partition_seq, Event), Tombstone, State).

enterprise_provenance(Id, {Id, {enterprise_source_v51, _}, _, _}, _State) -> true;
enterprise_provenance(Id, _Tombstone, State) ->
    %% Pre-release v51 snapshots can still carry the admission on live metadata.
    Metadata = maps:get(Id, maps:get(events, State), #{}),
    maps:get(enterprise_admitted, Metadata, false).

verify_group_original(V, Original, Tombstone, State) ->
    case check_tombstone(V, Original, Tombstone, State) of
        {error, idempotency_conflict} when is_map_key(accepted_at_ms, Original) ->
            check_tombstone(V, maps:remove(accepted_at_ms, Original), Tombstone, State);
        Result -> Result
    end.

group_delivery_sequence(V, #{event_id := Id}, Fallback, State) when V >= 42 ->
    case maps:get(Id, maps:get(events, State), undefined) of
        #{conv_seq := Seq} -> Seq;
        _ -> Fallback
    end;
group_delivery_sequence(_, _, Fallback, _) -> Fallback.

group_alias_member_context(Group, #{tenant := Tenant, actor := Actor} = Proof, Meta, State) ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
            case query_partition_owner(Partition, State) of
                {ok, unowned} -> {ok, unowned};
                {ok, {active, Epoch}} ->
                    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
                    case {Scope, imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State)} of
                        {{Tenant, Epoch}, {ok, active, Version}} -> {ok, Epoch, Version};
                        _ -> {error, group_alias_scope_unavailable}
                    end;
                _ -> {error, group_alias_scope_unavailable}
            end;
        Error -> Error
    end;
group_alias_member_context(_, _, _, _) -> {error, invalid_lease_proof}.

authorized_mute_context(Group, Target, #{tenant := Tenant, actor := Actor} = Proof, Meta, State) ->
    case group_alias_member_context(Group, Proof, Meta, State) of
        {ok, Epoch, ActorVersion} ->
            case imboy_journal_group_auth:check_moderation_roles(Group, Tenant, Epoch, Actor, Target, State) of
                {ok, ActorVersion, TargetVersion} ->
                    {ok, Audience} = imboy_journal_group_auth:mute_audience(Tenant, Group, Epoch, State),
                    {ok, Epoch, ActorVersion, TargetVersion, Audience};
                Error -> Error
            end;
        Other -> Other
    end;
authorized_mute_context(_, _, _, _, _) ->
    {error, invalid_lease_proof}.

check_role_notice_member(Tenant, Group, Epoch, {User, Version}, #{system_time := Now}, State)
    when is_integer(User), User > 0, is_integer(Version), Version > 0 ->
    case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, User, State) of
        {ok, active, Version} ->
            imboy_journal_parent_auth:check_role_replay(Tenant, Group, Epoch, User, Version, Now, State);
        _ -> false
    end;
check_role_notice_member(_, _, _, _, _, _) -> false.

group_role_change_context(Group, Target, #{tenant := Tenant, actor := Actor} = Proof, Meta, State)
    when Actor =/= Target ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok -> group_role_scoped_context(Group, Tenant, Actor, Target, Meta, State);
        Error -> Error
    end;
group_role_change_context(_, _, _, _, _) ->
    {error, invalid_group_role_change}.

group_role_scoped_context(Group, Tenant, Actor, Target, Meta, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case query_partition_owner(Partition, State) of
        {ok, {active, Epoch}} ->
            Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
            Parent = maps:is_key({Group, Epoch}, maps:get(group_parent_authority, State, #{})),
            case (Scope =:= {Tenant, Epoch} orelse Parent) of
                true -> group_role_member_context(Group, Tenant, Epoch, Actor, Target, Meta, State);
                false -> {error, group_role_scope_unavailable}
            end;
        _ -> {error, group_role_scope_unavailable}
    end.

group_role_member_context(Group, Tenant, Epoch, Actor, Target, Meta, State) ->
    case {imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Actor, State),
          imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Target, State),
          imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Actor, Meta, State),
          imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Target, Meta, State)} of
        {{ok, active, AV}, {ok, active, TV}, ok, ok} ->
            {ok, Audience} = imboy_journal_group_auth:mute_audience(Tenant, Group, Epoch, State),
            {ok, Epoch, AV, TV, group_control_seq(Group, State) + 1, Audience};
        {_, _, {error, group_parent_authority_unavailable} = Error, _} -> Error;
        {_, _, _, {error, group_parent_authority_unavailable} = Error} -> Error;
        _ -> {error, group_role_change_denied}
    end.

group_role_receipt(Group, Input, #{tenant := Tenant, actor := Actor} = Proof, Meta, State) ->
    case group_role_request_key(Tenant, Group, Actor, Input) of
        {ok, Key, Shape} ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok ->
                    Receipts = maps:get(group_role_request_receipts, State, #{}),
                    case maps:find(Key, Receipts) of
                        {ok, {Shape, Id, Partition, Seq}} -> {ok, duplicate, Id, Partition, Seq};
                        {ok, _} -> {error, idempotency_conflict};
                        error -> {ok, missing}
                    end;
                Error -> Error
            end;
        Error -> Error
    end;
group_role_receipt(_, _, _, _, _) -> {error, invalid_lease_proof}.

group_role_request_key(Tenant, Group, Actor,
        #{target := Target, kind := Kind, rank := Rank, request_id := RequestId})
    when is_integer(Group), Group > 0, is_integer(Target), Target > 0, Actor =/= Target,
         is_binary(RequestId), byte_size(RequestId) > 0, byte_size(RequestId) =< 128,
         (Kind =:= set_role andalso is_integer(Rank) andalso Rank >= 1 andalso Rank =< 4) orelse
         (Kind =:= transfer andalso (Rank =:= 1 orelse Rank =:= 4)) ->
    Key = crypto:hash(sha256, term_to_binary({Tenant, Group, Actor, RequestId}, [deterministic])),
    {ok, Key, {Target, Kind, Rank}};
group_role_request_key(_, _, _, _) -> {error, invalid_group_role_change}.

append_group_role_change(#{machine_version := V} = Meta, Group, Epoch, Request, Proof, Event, Revision, Index, State)
    when V >= 47 ->
    case group_role_receipt(Group, Request, Proof, Meta, State) of
        {ok, missing} ->
            append_new_group_role_change(Meta, Group, Epoch, Request, Proof, Event, Revision, Index, State);
        Result ->
            control_result(Meta, {State, Result})
    end;
append_group_role_change(Meta, Group, Epoch, Request, Proof, Event, Revision, Index, State) ->
    append_new_group_role_change(Meta, Group, Epoch, Request, Proof, Event, Revision, Index, State).

append_new_group_role_change(#{machine_version := V} = Meta, Group, Epoch,
        #{actor := Actor, actor_version := AV, target := Target, target_version := TV} = Request,
        #{tenant := Tenant, actor := Actor} = Proof, Event, Revision, Index, State) ->
    case {group_role_change_context(Group, Target, Proof, Meta, State),
          imboy_journal_group_auth:role_change_event(Tenant, Group, Epoch, Request)} of
        {{ok, Epoch, AV, TV, NextRevision, Audience}, {ok, #{event_id := Source} = Event}} ->
            case maps:find(Source, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
                error ->
                    case NextRevision =:= Revision andalso
                         imboy_journal_group_auth:alias_index(Tenant, Event, Audience) =:= Index of
                        true -> commit_group_role_change(Meta, Tenant, Group, Epoch, Request,
                                                         Event, Revision, Audience, State);
                        false -> {State, {error, group_role_context_changed}}
                    end
            end;
        {{error, _} = Error, _} -> {State, Error};
        _ -> {State, {error, group_role_context_changed}}
    end;
append_new_group_role_change(_, _, _, _, _, _, _, _, State) ->
    {State, {error, invalid_group_role_change}}.

commit_group_role_change(#{system_time := Now, machine_version := V} = Meta, Tenant, Group, Epoch, Request,
                         Event, Revision, Audience, State) ->
    case imboy_journal_group_auth:apply_role_change(Group, Epoch, Request, State) of
        {ok, Changed} ->
            case take_group_role_quota(Now, Tenant, Group, Request, Changed) of
                {ok, Admitted} ->
                    Recorded = record_group_role_receipt(V, Tenant, Group, Request, Event, Revision, Admitted),
                    append_group_role_notices(Meta, Tenant, Event, Revision, Audience, State, Recorded);
                {error, _} = Error -> {State, Error}
            end;
        {error, _} = Error -> {State, Error}
    end.

record_group_role_receipt(V, Tenant, Group, #{actor := Actor} = Request,
        #{event_id := Id, partition_key := Partition}, Revision, State) when V >= 47 ->
    {ok, Key, Shape} = group_role_request_key(Tenant, Group, Actor, Request),
    Receipts = maps:get(group_role_request_receipts, State, #{}),
    State#{group_role_request_receipts => Receipts#{Key => {Shape, Id, Partition, Revision}}};
record_group_role_receipt(_, _, _, _, _, _, State) -> State.

take_group_role_quota(Now, Tenant, Group, #{actor := Actor, kind := Kind}, State) ->
    {Key, Window} = case Kind of
        transfer -> {{transfer, Tenant, Group}, 3600000};
        set_role -> {{set_role, Tenant, Actor}, 3000}
    end,
    Expiries = maps:get(group_role_quota, State, #{}),
    case maps:find(Key, Expiries) of
        {ok, Deadline} when Deadline > Now -> {error, group_role_rate_limited};
        _ ->
            {Live, NextSweep} = case maps:get(group_role_quota_sweep, State, 0) of
                Sweep when Sweep > Now -> {Expiries, Sweep};
                _ -> {maps:filter(fun(_, Deadline) -> Deadline > Now end, Expiries), Now + 3000}
            end,
            {ok, State#{group_role_quota => Live#{Key => Now + Window},
                        group_role_quota_sweep => NextSweep}}
    end.

append_group_role_notices(Meta, Tenant, #{event_id := Source} = Event, Revision, Audience, State, Changed) ->
    Notices = [{Uid, imboy_journal_group_auth:role_change_notice(Event, Uid, Version, Revision)}
               || {Uid, Version} <- lists:sort(Audience)],
    case append_leave_event(Meta, Event, Changed) of
        {Next, {ok, committed, _, _, Revision} = Reply} ->
            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
        {Next, {ok, committed, _, _, Revision} = Reply, _} ->
            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
        {_, {error, _} = Error} -> {State, Error}
    end.

group_control_seq(Group, State) ->
    Partition = <<"c2gctl:", (integer_to_binary(Group))/binary>>,
    maps:get(Partition, maps:get(partition_seq, State), 0).

append_group_mute(#{machine_version := V} = Meta, Tenant, Group, Epoch, Request, Event, Revision, Index, State) ->
    case imboy_journal_group_auth:mute_event(Tenant, Group, Epoch, Request) of
        {ok, #{idempotency_key := Key} = Event} ->
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
                error ->
                    commit_group_mute(Meta, Tenant, Group, Epoch, Request, Event, Revision, Index, State)
            end;
        _ -> {State, {error, invalid_group_mute}}
    end.

commit_group_mute(#{system_time := Now}, _, _, _, #{until_ms := Until}, _, _, _, State)
    when Until > 0, Until =< Now ->
    {State, {error, group_mute_deadline_elapsed}};
commit_group_mute(Meta, Tenant, Group, Epoch, Request, #{event_id := Source} = Event, Revision, Index, State) ->
    case imboy_journal_group_auth:apply_mute(Tenant, Group, Epoch, Request, State) of
        {Changed, ok} ->
            {ok, Audience} = imboy_journal_group_auth:mute_audience(Tenant, Group, Epoch, State),
            case Revision =:= group_control_seq(Group, State) + 1 andalso
                    imboy_journal_group_auth:alias_index(Tenant, Event, Audience) =:= Index of
                true ->
                    Notices = [{Uid, imboy_journal_group_auth:mute_notice(Tenant, Event, Uid, Version, Revision)}
                               || {Uid, Version} <- lists:sort(Audience)],
                    case append_leave_event(Meta, Event, Changed) of
                        {Next, {ok, committed, _, _, Revision} = Reply} ->
                            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                        {Next, {ok, committed, _, _, Revision} = Reply, _} ->
                            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                        {_, {error, _} = Error} -> {State, Error}
                    end;
                false -> {State, {error, group_mute_context_changed}}
            end;
        {State, {error, _} = Error} -> {State, Error}
    end.

append_group_alias(#{machine_version := V} = Meta, Group, Epoch, Version,
        #{actor := Actor, tenant := Tenant} = Proof, Request, Event, Revision, Index, State) ->
    case {
        imboy_journal_group_auth:alias_event(Tenant, Group, Epoch, Actor, Version, Request),
        imboy_journal_group_auth:alias_audience(Group, Epoch, Version, Proof, Meta, State)
    } of
        {{ok, #{idempotency_key := Key} = Event}, {ok, Audience}} ->
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
                error ->
                    commit_group_alias(Meta, Tenant, Group, Event, Revision, Index, Audience, State)
            end;
        {{ok, Event}, {error, _} = Denied} -> {State, Denied};
        _ -> {State, {error, invalid_group_alias}}
    end;
append_group_alias(_, _, _, _, _, _, _, _, _, State) ->
    {State, {error, invalid_group_alias}}.

commit_group_alias(Meta, Tenant, Group, #{event_id := Source} = Event, Revision, Index, Audience, State) ->
    ExpectedRevision = group_control_seq(Group, State) + 1,
    case Revision =:= ExpectedRevision andalso imboy_journal_group_auth:alias_index(Tenant, Event, Audience) =:= Index of
        true ->
            Notices = [{Uid, imboy_journal_group_auth:alias_notice(Tenant, Event, Uid, V, Revision)}
                       || {Uid, V} <- lists:sort(Audience)],
            case append_leave_event(Meta, Event, State) of
                {Next, {ok, committed, _, _, Revision} = Reply} ->
                    finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                {Next, {ok, committed, _, _, Revision} = Reply, _} ->
                    finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                {_, {error, _} = Error} -> {State, Error}
            end;
        false -> {State, {error, group_alias_context_changed}}
    end.

admit_channel_group_member(#{machine_version := V} = Meta, Tenant, Group, Epoch, Actor,
        Capacity, Revision, Token, State) ->
    case imboy_journal_group_auth:admission_event(Tenant, Group, Epoch, Actor, Token) of
        {ok, #{idempotency_key := Key} = Event} ->
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
                error ->
                    case imboy_journal_parent_auth:held(Tenant, Group, Epoch, Revision, Token, State) of
                        true -> commit_channel_admission(Meta, Tenant, Group, Epoch, Actor, Capacity, Event, State);
                        false -> {State, {error, group_parent_authority_unavailable}}
                    end
            end;
        {error, _} = Error -> {State, Error}
    end.

commit_channel_admission(#{machine_version := V} = Meta, Tenant, Group, Epoch, Actor, Capacity, Event, State) ->
    case imboy_journal_group_auth:admit(Group, Tenant, Epoch, Actor, Capacity, State) of
        {Changed, ok} ->
            Member = #{version => 1, status => active},
            {Next, ok} = record_group_generation(V, Group, Epoch, Actor, Member, State, {Changed, ok}),
            WithRank = case V >= 46 of
                true -> imboy_journal_group_auth:rejoin_moderation_role(Group, Epoch, {Actor, 1}, Next);
                false -> Next
            end,
            case append_leave_event(Meta, Event, WithRank) of
                {_, {error, _} = Error} -> {State, Error};
                Appended -> Appended
            end;
        {_, {error, _} = Error} -> {State, Error}
    end.

rejoin_group(#{machine_version := V} = Meta, Tenant, Group, Epoch, Actor, Version, Position, MaxMembers, Authority,
             #{idempotency_key := Key} = Event, State) ->
    case maps:find(Key, maps:get(idempotency, State)) of
        {ok, Tombstone} ->
            control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
        error ->
            case group_position(Group, State) of
                Position ->
                    case current_workspace_qr_marker(Group,Epoch,State) of
                        undefined->commit_group_rejoin(Meta,Tenant,Group,Epoch,Actor,Version,MaxMembers,Authority,Event,State);
                        _->{State,{error,invalid_group_invitation}}
                    end;
                _ -> {State, {error, group_rejoin_position_changed}}
            end
    end.

publish_ordinary_parent(T,G,E,Rev,Token,Grants,Meta,S)->
    case imboy_journal_parent_auth:publish(T,G,E,Rev,Token,Grants,Meta,S) of
        {Next,ok}->
            Markers=maps:get(workspace_qr_parent_markers,Next,#{}),
            case maps:is_key({G,E},Markers) of
                true->{Next#{workspace_qr_parent_markers:=maps:remove({G,E},Markers)},ok};
                false->{Next,ok}
            end;
        Error->Error
    end.

%% The token commits to issuer/request/target/tenure and previous revision.
%% Recovery can publish the exact recorded snapshot without reconstructing
%% the request. Independently require precisely one revoked predecessor grant;
%% all other entries remain actual active member grants.
publish_workspace_rejoin_parent(T,G,E,Rev,<<"workspace-refresh:qr-rejoin:",Digest:64/binary>>=Token,Grants,
    #{system_time:=Now}=Meta,S) when is_map(Grants),map_size(Grants)=<5000 ->
    Key={G,E},Markers=maps:get(workspace_qr_parent_markers,S,#{}),
    Parent=maps:get(Key,maps:get(group_parent_authority,S,#{}),undefined),
    case {maps:is_key(G,maps:get(personal_group_scopes,S,#{})),
          maps:is_key(Key,maps:get(channel_discussion_role_scopes,S,#{})),Parent,maps:get(Key,Markers,undefined)} of
        {false,false,{T,Rev,{active,Token,_,_}},{Rev,Token,_,_}}->
            imboy_journal_parent_auth:publish(T,G,E,Rev,Token,Grants,Meta,S);
        {false,false,{T,Previous,{active,_,_,_}},_} when Rev=:=Previous+1->
            Checks=[case {imboy_journal_group_auth:member_status(G,T,E,U,S),Grant} of
                {{ok,active,V},{V,D}} when is_integer(D),Now<D->active;
                {{ok,active,V},{V,D,read_only}} when is_integer(D),Now<D->active;
                {{ok,revoked,V},{Prev,D}} when is_integer(Prev),Prev+1=:=V,is_integer(D),Now<D->{predecessor,U,V};
                _->invalid
            end||{U,Grant}<-maps:to_list(Grants)],
            case {re:run(Digest,<<"^[0-9a-f]{64}$">>,[{capture,none}]),[X||X<-Checks,X=/=active]} of
                {match,[{predecessor,U,V}]}->
                    case imboy_journal_parent_auth:publish(T,G,E,Rev,Token,Grants,Meta,S) of
                        {Next,ok}->{Next#{workspace_qr_parent_markers=>Markers#{Key=>{Rev,Token,U,V}}},ok};
                        Error->Error
                    end;
                _->{S,{error,invalid_group_parent_grants}}
            end;
        _->{S,{error,group_parent_authority_unavailable}}
    end;
publish_workspace_rejoin_parent(_,_,_,_,_,_,_,S)->{S,{error,invalid_group_parent_grants}}.

current_workspace_qr_marker(G,E,S)->
    case {maps:get({G,E},maps:get(workspace_qr_parent_markers,S,#{}),undefined),
          maps:get({G,E},maps:get(group_parent_authority,S,#{}),undefined)} of
        {{Rev,Token,U,V},{_,Rev,{active,Token,_,_}}}->{Rev,Token,U,V};
        _->undefined
    end.

%% The distinct workspace command verifies the invitation binding and current
%% parent authority. Its durable receipt stores the issuer/version/request hash
%% privately; the canonical control event and notice remain schema 1.
workspace_rejoin(Meta,T,G,E,U,V,Position,Capacity,Authority,Event,S) ->
    case workspace_rejoin_authority(T,G,E,U,V,Authority) of
        {ok,{I,IV,_H}=Binding,Mode} ->
            case workspace_rejoin_scope(T,G,E,I,IV,Meta,S) of
                {ok,Rev,Token} ->
                    case imboy_journal_group_auth:member_status(G,T,E,U,S) of
                        {ok,revoked,V} when Mode=:={initial,Rev,Token} ->
                            Roles=maps:get({G,E},maps:get(group_moderation_roles,S,#{}),#{}),
                            case {maps:get(U,Roles,undefined),group_position(G,S),
                                  maps:is_key(maps:get(idempotency_key,Event),maps:get(idempotency,S)),
                                  current_workspace_qr_marker(G,E,S)} of
                                {{Previous,1},Position,false,{Rev,Token,U,V}} when Previous=:=V-1 ->
                                    commit_group_rejoin(Meta#{workspace_rejoin_receipt=>Binding},T,G,E,U,V,
                                        Capacity,{inviter,I,IV},Event,S);
                                {{Previous,1},_,false,{Rev,Token,U,V}} when Previous=:=V-1 ->
                                    {S,{error,group_rejoin_position_changed}};
                                _->{S,{error,group_rejoin_intent_changed}}
                            end;
                        {ok,active,Next} when Next=:=V+1 ->
                            case imboy_journal_parent_auth:check_write(T,G,E,U,Meta,S) of
                                ok->workspace_rejoin_receipt(Meta,Binding,Event,S);
                                Error->{S,Error}
                            end;
                        _->{S,{error,group_member_version_mismatch}}
                    end;
                Error->{S,Error}
            end;
        Error->{S,Error}
    end.

workspace_rejoin_authority(T,G,E,U,V,{workspace_inviter,I,IV,H,Rev,Token})
  when is_integer(Rev),Rev>1 ->
    case imboy_journal_group_auth:workspace_rejoin_token(T,G,E,U,V,I,IV,H,Rev-1) of
        {ok,Token}->{ok,{I,IV,H},{initial,Rev,Token}};
        _->{error,invalid_group_invitation}
    end;
workspace_rejoin_authority(T,G,E,U,V,{workspace_inviter_replay,I,IV,H}) ->
    case imboy_journal_group_auth:workspace_rejoin_token(T,G,E,U,V,I,IV,H,1) of
        {ok,_}->{ok,{I,IV,H},replay};
        Error->Error
    end;
workspace_rejoin_authority(_,_,_,_,_,_)->{error,invalid_group_invitation}.

workspace_rejoin_scope(T,G,E,I,IV,Meta,S) ->
    Key={G,E},
    Parent=maps:get(Key,maps:get(group_parent_authority,S,#{}),undefined),
    Personal=maps:is_key(G,maps:get(personal_group_scopes,S,#{})),
    Channel=maps:is_key(Key,maps:get(channel_discussion_role_scopes,S,#{})),
    Pending=maps:get(Key,maps:get(enterprise_group_member_receipts,S,#{}),undefined),
    case {Personal,Channel,Parent,Pending} of
        {false,false,{T,Rev,{active,Token,_,Grants}},Settled}
          when is_map(Grants),(Settled=:=undefined orelse
            (is_map(Settled) andalso map_get(settled,Settled)=:=true))->
            case {imboy_journal_group_auth:member_status(G,T,E,I,S),
                  imboy_journal_parent_auth:check_write(T,G,E,I,Meta,S)} of
                {{ok,active,IV},ok}->{ok,Rev,Token};
                _->{error,invalid_group_invitation}
            end;
        _->{error,group_parent_authority_unavailable}
    end.

workspace_rejoin_receipt(#{machine_version:=V}=Meta,Binding,#{idempotency_key:=Key}=Event,S)->
    case maps:get(Key,maps:get(idempotency,S),undefined) of
        {Id,{workspace_rejoin_v68,Fingerprint,Binding},Partition,Seq}->
            control_result(Meta,{S,check_tombstone(V,Event,{Id,Fingerprint,Partition,Seq},S)});
        _->{S,{error,group_rejoin_receipt_unavailable}}
    end.

group_replay_result(V, Meta, Group, Epoch, Event, Proof, State) ->
    case check_group_delivery(V, Meta, Group, Epoch, Event, Proof, State) of
        {ok, ConvSeq} -> group_replay_status(V, Group, Epoch, Event, Proof, ConvSeq, State);
        Error -> Error
    end.

group_position(Group, State) ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    maps:get(Partition, maps:get(partition_seq, State), 0).

commit_group_rejoin(#{machine_version := V} = Meta, Tenant, Group, Epoch, Actor, Version, MaxMembers, Authority, Event, State) ->
    Result = case V >= 41 of
        true ->
            case imboy_journal_parent_auth:rejoin_allowed(
                Tenant, Group, Epoch, Actor, Version, maps:get(system_time, Meta), State) of
                ok -> imboy_journal_group_auth:rejoin(Group, Tenant, Epoch, Actor, Version, MaxMembers, Authority, State);
                ParentError -> {State, ParentError}
            end;
        false -> imboy_journal_group_auth:rejoin(Group, Tenant, Epoch, Actor, Version, MaxMembers, Authority, State)
    end,
    case Result of
        {Changed, ok} ->
            Member = #{version => Version + 1, status => active},
            Generation = record_group_generation(V, Group, Epoch, Actor, Member, State, {Changed, ok}),
            {Next, ok} = imboy_journal_s2c_delete:member_transition(
                Meta, Group, Tenant, Epoch, Actor, Member, State, Generation
            ),
            WithRole = case V >= 41 of
                true ->
                    UpdatedRoles = imboy_journal_group_auth:rejoin_moderation_role(Group, Epoch, {Actor, Version + 1}, Next),
                    imboy_journal_parent_auth:rebind_rejoined_grant(Group, Epoch, Actor, Version + 1, UpdatedRoles);
                false -> Next
            end,
            Notice = imboy_journal_group_auth:rejoin_notice(Tenant, Group, Epoch, Actor, Event),
            Source = maps:get(event_id, Event),
            case append_leave_event(Meta, Event, WithRole) of
                {Appended, {ok, committed, _, _, _} = Reply} ->
                    finish_group_notice_batch(Meta, Tenant, Source, [{Actor, Notice}], State, Appended, Reply);
                {Appended, {ok, committed, _, _, _} = Reply, _} ->
                    finish_group_notice_batch(Meta, Tenant, Source, [{Actor, Notice}], State, Appended, Reply);
                {_, {error, _} = Error} -> {State, Error};
                _ -> {State, {error, group_rejoin_event_conflict}}
            end;
        Error -> Error
    end.

revoke_group_parent_member(#{machine_version := V} = Meta, Tenant, Group, Epoch,
        Uid, Version, Revision, Token, Event, State) ->
    case {imboy_journal_parent_auth:held(Tenant, Group, Epoch, Revision, Token, State),
          imboy_journal_parent_auth:revocation_event(Group, Epoch, Uid, Version)} of
        {true, {ok, #{idempotency_key := Key} = Event}} ->
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(V, Event, Tombstone, State)});
                error ->
                    case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Uid, State) of
                        {ok, active, Version} -> commit_parent_revocation(Meta, Tenant, Group, Epoch, Uid, Version, Event, State);
                        _ -> {State, {error, group_member_version_mismatch}}
                    end
            end;
        _ -> {State, {error, group_parent_revocation_unauthorized}}
    end.

commit_parent_revocation(Meta, Tenant, Group, Epoch, Uid, Version, Event, State) ->
    Member = #{version => Version + 1, status => revoked, muted_until_ms => 0},
    {_, Result} = Update = imboy_journal_group_auth:set_member(Group, Tenant, Epoch, Uid, Member, State),
    case Result of
        ok ->
            {Changed, ok} = imboy_journal_s2c_delete:member_transition(Meta, Group, Tenant, Epoch, Uid, Member, State, Update),
            case append_leave_event(Meta, Event, Changed) of
                {_, {error, _} = Error} -> {State, Error};
                Success -> Success
            end;
        {error, _} = Error -> {State, Error}
    end.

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

group_leave_audience(Meta, Group, Epoch, Version, #{actor := Actor} = Proof, State) ->
    case imboy_journal_group_auth:leave(Group, Epoch, Version, Proof, Meta, State) of
        {Changed, {ok, revoked, _}} ->
            {ok, lists:usort([Actor | imboy_journal_group_auth:active_recipients(Group, Epoch, Changed)])};
        {State, {ok, already_revoked, _}} -> {ok, []};
        {State, {error, _} = Error} -> Error
    end;
group_leave_audience(_, _, _, _, _, _) -> {error, invalid_group_leave}.

removal_transition(G,E,R,P,#{workspace_human_removal:=true}=Meta,S) ->
    imboy_journal_group_removal:workspace_transition(G,E,R,P,Meta,S);
removal_transition(G,E,R,P,Meta,S) ->
    imboy_journal_group_removal:transition(G,E,R,P,Meta,S).

batch_audience([],G,E,_,_,S) ->
    {ok,imboy_journal_group_auth:active_recipients(G,E,S)};
batch_audience([R|Rest],G,E,P,Meta,S) ->
    case removal_transition(G,E,R,P,Meta,S) of
        {_,{ok,_,_}} -> batch_audience(Rest,G,E,P,Meta,S);
        {_,Error} -> Error
    end.

%% Publish only the final state and cursor. A later failure discards every
%% preceding control, notice, receipt and membership change in this command.
apply_removals([{#{target_version := TV} = R,Event,Index}|Rest],G,E,P,Meta,S,Kind) ->
    %% All notices for a target share one slot. Another removal in this
    %% Ra entry needs a distinct cursor for recipients who see both.
    Start = case Kind of
        revoked -> S#{s2c_cursor_offset => maps:get(s2c_cursor_offset,S,0) + 1};
        already_revoked -> S
    end,
    Result = ?MODULE:apply(Meta,{remove_group_with_notices,G,E,R,P,Event,Index},Start),
    case element(2,Result) of
        {ok,Status,Next} when Next =:= TV + 1 ->
            Outcome = case Status of revoked -> revoked; already_revoked -> Kind end,
            Updated = case Status of revoked -> element(1,Result); already_revoked -> S end,
            case Rest of
                [] -> {Updated,{ok,Outcome,Next}};
                _ -> apply_removals(Rest,G,E,P,Meta,Updated,Outcome)
            end;
        {error,_} = Error -> Error
    end.

remove_group_with_notices(Meta, G, E, R, P, Event, Index, State) ->
    case removal_transition(G, E, R, P, Meta, State) of
        {Changed, {ok, revoked, _} = Reply} ->
            commit_leave_batch(Meta, G, E, maps:get(tenant, P), maps:get(target, R),
                               Event, Index, State, Changed, Reply);
        {State, {ok, retry, Version}} ->
            verify_leave_batch_retry(Meta, Event, Event, State, {ok, already_revoked, Version});
        Error -> Error
    end.

leave_group_with_notices(Meta, Group, Epoch, Version, Proof, Event, Index, State) ->
    case imboy_journal_group_auth:leave_event(Group, Epoch, Version, Proof) of
        {ok, OldEvent} when Event =:= OldEvent#{schema_version := 2} ->
            case imboy_journal_group_auth:leave(Group, Epoch, Version, Proof, Meta, State) of
                {Changed, {ok, revoked, _} = Reply} ->
                    commit_leave_batch(Meta, Group, Epoch, maps:get(tenant, Proof), maps:get(actor, Proof),
                                       Event, Index, State, Changed, Reply);
                {State, {ok, already_revoked, _} = Reply} ->
                    verify_leave_batch_retry(Meta, Event, OldEvent, State, Reply);
                Error -> Error
            end;
        _ -> {State, {error, invalid_group_leave_event}}
    end.

commit_leave_batch(Meta, Group, Epoch, Tenant, Actor,
                   #{event_id := Source} = Event, Index, State, Changed, Reply) ->
    Audience = lists:usort([Actor | imboy_journal_group_auth:active_recipients(Group, Epoch, Changed)]),
    Notices = imboy_journal_group_auth:leave_notices(Tenant, Event, Audience),
    case imboy_journal_group_auth:group_notice_index(Notices) =:= Index of
        true ->
            case append_leave_event(Meta, Event, Changed) of
                {Next, {ok, committed, _, _, _}} ->
                    finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                {Next, {ok, committed, _, _, _}, _} ->
                    finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Next, Reply);
                {_, {error, _} = Error} -> {State, Error};
                _ -> {State, {error, group_leave_event_conflict}}
            end;
        false -> {State, {error, group_leave_audience_changed}}
    end.

verify_leave_batch_retry(#{machine_version := V} = Meta, #{idempotency_key := Key} = Event, OldEvent, State, Reply) ->
    case maps:find(Key, maps:get(idempotency, State)) of
        {ok, Tombstone} ->
            case {check_tombstone(V, Event, Tombstone, State), check_tombstone(V, OldEvent, Tombstone, State)} of
                {{ok, duplicate, _, _, _}, _} -> control_result(Meta, {State, Reply});
                {_, {ok, duplicate, _, _, _}} -> control_result(Meta, {State, Reply});
                _ -> {State, {error, group_leave_receipt_unavailable}}
            end;
        error -> {State, {error, group_leave_receipt_unavailable}}
    end.

dissolve_group(Meta, Tenant, Group, Epoch, Actor, Event, State) ->
    case imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor) of
        {ok, Event} ->
            Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
            Cutovers = maps:get(partition_cutovers, State, #{}),
            case maps:get(Partition, Cutovers, undefined) of
                #{tenant := Tenant, cutover_epoch := Epoch} ->
                    retire_group_and_append(Meta, Partition, Epoch, Event, State);
                _ ->
                    {State, {error, group_owner_mismatch}}
            end;
        _ ->
            {State, {error, invalid_group_dissolution}}
    end.

group_dissolution_audience(Tenant, Group, Epoch, State)
    when is_integer(Group), Group > 0, is_integer(Epoch), Epoch > 0 ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    case maps:get(Partition, maps:get(partition_cutovers, State, #{}), undefined) of
        #{tenant := Tenant, cutover_epoch := Epoch} ->
            case query_partition_owner(Partition, State) of
                {ok, {active, Epoch}} ->
                    {ok, imboy_journal_group_auth:active_recipients(Group, Epoch, State)};
                {ok, {retired, Epoch}} -> {ok, retired};
                _ -> {error, group_owner_mismatch}
            end;
        _ -> {error, group_owner_mismatch}
    end;
group_dissolution_audience(_, _, _, _) -> {error, group_owner_mismatch}.

dissolve_group_with_notices(Meta, Tenant, Group, Epoch, Actor, Event, NoticeIndex, State) ->
    case imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor) of
        {ok, #{event_id := Source} = OldEvent} when Event =:= OldEvent#{schema_version := 2} ->
            Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
            case group_dissolution_audience(Tenant, Group, Epoch, State) of
                {ok, Audience} when is_list(Audience) ->
                    Notices = imboy_journal_group_auth:dissolve_notices(Tenant, Group, Epoch, Actor, Source, Audience),
                    case imboy_journal_group_auth:group_notice_index(Notices) =:= NoticeIndex of
                        true -> commit_dissolution_batch(Meta, Tenant, Partition, Epoch, Event, Notices, State);
                        false -> {State, {error, group_dissolution_audience_changed}}
                    end;
                {ok, retired} ->
                    case retire_group_and_append(Meta, Partition, Epoch, Event, State) of
                        {_, {ok, duplicate, _, _, _}} = Result -> Result;
                        {_, {ok, duplicate, _, _, _}, _} = Result -> Result;
                        _ -> retire_group_and_append(Meta, Partition, Epoch, OldEvent, State)
                    end;
                Error -> {State, Error}
            end;
        _ -> {State, {error, invalid_group_dissolution}}
    end.

commit_dissolution_batch(Meta, Tenant, Partition, Epoch, #{event_id := Source} = Event, Notices, State) ->
    case retire_group_and_append(Meta, Partition, Epoch, Event, State) of
        {Changed, {ok, committed, _, _, _} = Reply} ->
            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Changed, Reply);
        {Changed, {ok, committed, _, _, _} = Reply, _} ->
            finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Changed, Reply);
        Result -> Result
    end.

finish_group_notice_batch(Meta, Tenant, Source, Notices, State, Changed, Reply) ->
    Outcome = lists:foldl(fun
        ({Recipient, Notice}, {ok, Acc}) ->
            case append_recipient(Tenant, Recipient, Source, Notice, Meta#{terminal_notice => true}, Acc) of
                {Next, {ok, committed, _, _, _}} -> {ok, Next};
                {Next, {ok, committed, _, _, _}, _} -> {ok, Next};
                {_, {error, _} = Error} -> Error;
                _ -> {error, group_control_notice_conflict}
            end;
        (_, {error, _} = Error) -> Error
    end, {ok, Changed}, Notices),
    case Outcome of
        {ok, Next} -> maybe_release_cursor(maps:get(index, Meta), Next, Reply);
        {error, _} = Error -> {State, Error}
    end.

retire_group_and_append(Meta, Partition, Epoch, Event, State) ->
    Active = {active, Epoch},
    Retired = {retired, Epoch},
    case query_partition_owner(Partition, State) of
        {ok, Active} ->
            {Changed, {ok, Retired}} = transition_owner(Partition, Active, Retired, State),
            case append_leave_event(Meta, Event, Changed) of
                {_, {ok, committed, _, _, _}} = Result -> Result;
                {_, {ok, committed, _, _, _}, _} = Result -> Result;
                {_, {error, _} = Error} -> {State, Error};
                _ -> {State, {error, group_dissolution_conflict}}
            end;
        {ok, Retired} ->
            Key = maps:get(idempotency_key, Event),
            case maps:find(Key, maps:get(idempotency, State)) of
                {ok, Tombstone} ->
                    control_result(Meta, {State, check_tombstone(
                        maps:get(machine_version, Meta), Event, Tombstone, State
                    )});
                error -> {State, {error, group_dissolution_receipt_unavailable}}
            end;
        _ ->
            {State, {error, group_owner_mismatch}}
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
    case imboy_journal_lease:valid_for_command(c2c_send, Proof, Meta) of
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
    IdentityMatches = imboy_journal_lease:valid_for_command(c2c_send, Proof, Meta) andalso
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
                        {ok, [#{event_type := Type} = Event]}
                            when Type =:= <<"message.c2c.mutation.v1">>; Type =:= <<"event.fenced.v1">>;
                                 Type =:= <<"sync.cs_device_ack.v1">> ->
                            {ok, add_projection_metadata(Event, maps:with([accepted_at_ms, cs_ack_facts], Metadata))};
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
    case ((V >= 64 andalso maps:get(event_type, Event, undefined) =:= <<"group.member.removed">>) orelse
          (V >= 61 andalso reserved_group_encryption(Event)) orelse
          (V >= 46 andalso reserved_group_role_change(Event)) orelse reserved_leave_event(Event) orelse (V >= 38 andalso reserved_group_rejoin(Event)) orelse
          (V >= 39 andalso reserved_group_alias(Event)) orelse (V >= 18 andalso reserved_group_receipt(Event)) orelse
          (V >= 24 andalso reserved_group_action(Event)) orelse
          (V >= 27 andalso reserved_s2c_event(Event)) orelse
          (V >= 29 andalso imboy_journal_c2c_receipt:reserved(Event)) orelse
          (V >= 30 andalso imboy_journal_s2c_delete:reserved_receipt(Event)) orelse
          (V >= 31 andalso imboy_journal_recipient:reserved(Event)) orelse
          (V >= 33 andalso reserved_group_dissolution(Event)) orelse
          (V >= 34 andalso imboy_journal_c2c_mutation:reserved(Event)) orelse
          (V >= 44 andalso imboy_journal_fenced_append:reserved(Event)) orelse
          (V >= 58 andalso imboy_journal_cs_device_ack:reserved(Event))) of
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

reserved_group_encryption(#{event_id := <<"group-encrypt:", _/binary>>}) -> true;
reserved_group_encryption(#{idempotency_key := <<"group-encrypt:", _/binary>>}) -> true;
reserved_group_encryption(#{event_type := <<"group.encryption.enabled">>}) -> true;
reserved_group_encryption(_) -> false.

reserved_group_role_change(#{event_id := <<"group-role:", _/binary>>}) -> true;
reserved_group_role_change(#{idempotency_key := <<"group-role:", _/binary>>}) -> true;
reserved_group_role_change(#{event_type := <<"group.member.role.changed">>}) -> true;
reserved_group_role_change(_) -> false.

reserved_group_dissolution(#{event_id := <<"group-dissolve:", _/binary>>}) -> true;
reserved_group_dissolution(#{idempotency_key := <<"group-dissolve:", _/binary>>}) -> true;
reserved_group_dissolution(#{event_type := <<"group.dissolved">>}) -> true;
reserved_group_dissolution(_) -> false.

reserved_leave_event(#{event_id := <<"group-leave:", _/binary>>}) -> true;
reserved_leave_event(#{idempotency_key := <<"group-leave:", _/binary>>}) -> true;
reserved_leave_event(#{partition_key := <<"c2gctl:", _/binary>>}) -> true;
reserved_leave_event(#{event_type := <<"group.member.left">>}) -> true;
reserved_leave_event(#{event_type := <<"group.member.parent.revoked">>}) -> true;
reserved_leave_event(_) -> false.

reserved_group_alias(#{event_id := <<"group-alias:", _/binary>>}) -> true;
reserved_group_alias(#{idempotency_key := <<"group-alias:", _/binary>>}) -> true;
reserved_group_alias(#{event_type := <<"group.member.alias.changed">>}) -> true;
reserved_group_alias(_) -> false.

reserved_group_rejoin(#{event_id := <<"group-rejoin:", _/binary>>}) -> true;
reserved_group_rejoin(#{idempotency_key := <<"group-rejoin:", _/binary>>}) -> true;
reserved_group_rejoin(#{event_type := <<"group.member.rejoined">>}) -> true;
reserved_group_rejoin(_) -> false.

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
        {ok, {_, {fenced_receipt_v52, _, #{request_sha256 := Previous}}, _, _}}
            when is_map_key(fenced_receipt, Meta),
                 Previous =/= map_get(request_sha256, map_get(fenced_receipt, Meta)) ->
            {State, {error, idempotency_conflict}};
        {ok, Tombstone} ->
            {State, check_tombstone(Version, Event, Tombstone, State)};
        error ->
            case maps:is_key(EventId, maps:get(event_ids, State)) of
                true -> {State, {error, event_id_conflict}};
                false ->
                    %% ADR-0006 1.7: without a tombstone, only a request still inside its
                    %% class horizon may be a new request; a later retry is expired.
                    case imboy_journal_retention:admit(Meta, Event,
                                                       imboy_journal_retention:class(Meta, Event), State) of
                        {ok, Admitted} -> append_new_event(Meta, Event, Version, Admitted);
                        {{error, _} = Error, Counted} -> {Counted, Error}
                    end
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

compare_fingerprint(V, Event, {fenced_receipt_v52, Fingerprint, _}, Match) ->
    compare_fingerprint(V, Event, Fingerprint, Match);
compare_fingerprint(V, Event, {enterprise_source_v51, Fingerprint}, Match) ->
    compare_fingerprint(V, Event, Fingerprint, Match);
compare_fingerprint(V, Event, {guarded_fenced_append_v44, Hash, _}, Match) ->
    compare_fingerprint(V, Event, {canonical_etf_v1, Hash}, Match);
compare_fingerprint(V, Event, {guarded_c2c_mutation_v34, Hash, _}, Match) ->
    compare_fingerprint(V, Event, {canonical_etf_v1, Hash}, Match);
compare_fingerprint(_V, Event, {canonical_etf_v1, Hash}, Match) ->
    case canonical_hash(Event) =:= Hash of
        true -> Match;
        false -> {error, idempotency_conflict}
    end;
%% The typed receipt is intentionally not a legacy fingerprint. In particular,
%% public append must not fall through to historical read-and-compare replay.
compare_fingerprint(_,_,{workspace_rejoin_v68,_,_},_)->{error,authorization_required};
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
    group_reclaim_tick(Now, State) ++ rtc_reclaim_tick(Now, State) ++ expiring_grant_tick(Now, State) ++
        idem_reclaim_tick(Now, State).

idem_reclaim_tick(Now, State) ->
    case imboy_journal_retention:due(Now, State) of
        true -> [{append, {reclaim_expired_idempotency, imboy_journal_retention:limit(State)}, noreply}];
        false -> []
    end.

expiring_grant_tick(Now, State) ->
    case imboy_journal_expiring_grant:due(Now, State) of
        true -> [{append, reclaim_expired_grants, noreply}];
        false -> []
    end.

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

append_within_global_capacity(#{index := RaftIndex} = Meta, Event, Version, State0) ->
    %% ADR-0006 1.6: at the critical watermark one bounded reclaim step runs before
    %% the capacity gate, so expired entries free capacity instead of waiting for a tick.
    State = case Version >= 60 andalso imboy_journal_retention:critical(State0) of
                true -> element(1, imboy_journal_retention:reclaim(Meta, 256, State0));
                false -> State0
            end,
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
    Class = imboy_journal_retention:class(Meta#{machine_version => Version}, Event),
    NewPartition = not maps:is_key(Partition, PartitionSeqs),
    PartitionFull = NewPartition andalso
        map_size(PartitionSeqs) >= maps:get(max_partitions, State, 100000),
    case {PendingCount >= MaxEvents,
          PendingBytes + PayloadBytes =< MaxPendingBytes,
          imboy_journal_retention:capacity(Meta, State, Class), PartitionFull} of
        {true, _, _, _} ->
            {State, {error, {capacity_exceeded, event_count}}};
        {false, false, _, _} ->
            {State, {error, {capacity_exceeded, payload_bytes}}};
        {false, true, {rejected, _}, _} ->
            Rejected = case Version >= 60 of
                           true -> imboy_journal_retention:bump_rejected(Class, State);
                           false -> State
                       end,
            {Rejected, {error, dedup_capacity_exceeded}};
        {false, true, {error, _} = ClockError, _} ->
            {State, ClockError};
        {false, true, allowed, true} ->
            {State, {error, partition_capacity_exceeded}};
        {false, true, allowed, false} ->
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
            Stored0 = group_replay_metadata(Version, Meta, ReplayMetadata),
            Stored = replay_cursor(Stored0, Version, State),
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
                true -> record_group_action_target(Stored, prior_group_accepted_at(Stored),
                    remember_recipient_hint(Stored, remember_s2c_delete_replay(Stored, Indexed)));
                false -> Indexed
            end,
            %% ADR-0006: the fresh tombstone joins the retention index and keeps the
            %% links that its later retirement has to release with it.
            Tracked = case Version >= 60 of
                          true ->
                              imboy_journal_retention:tracked(Meta#{machine_version => Version}, Event,
                                                                  Class, {EventId, IdemKey, Partition, Seq},
                                                                  State2);
                          false -> State2
                      end,
            maybe_release_cursor(
                RaftIndex, Tracked, {ok, committed, EventId, Partition, Seq}
            )
    end.

stored_fingerprint(#{machine_version := V, enterprise_channel_admitted := true, system_time := Time}, Hash, _)
    when V >= 51 ->
    {enterprise_source_v51, {guarded_fenced_append_v44, Hash, Time}};
stored_fingerprint(#{machine_version := V, enterprise_group_admitted := true}, _Hash, Fingerprint)
    when V >= 51 ->
    {enterprise_source_v51, Fingerprint};
stored_fingerprint(#{machine_version := V, cs_widget_receipt := {Producer, Session, Receipt}, system_time := Time},
                   Hash, _) when V >= 57 ->
    {cs_widget_receipt_v57, {guarded_fenced_append_v44, Hash, Time}, Producer, Session, Receipt};
stored_fingerprint(#{machine_version := V, cs_receipt := {Producer, Receipt}, cs_receipt_session := Session,
                     system_time := Time}, Hash, _) when V >= 58 ->
    {cs_seat_receipt_v58, {guarded_fenced_append_v44, Hash, Time}, Producer, Session, Receipt};
stored_fingerprint(#{cs_device_ack := {Message, Identity}, system_time := Accepted}, Hash, _) ->
    {guarded_cs_device_ack_v58, Hash, Accepted, Message, Identity};
stored_fingerprint(#{machine_version := V, cs_receipt := {Producer, Receipt}, system_time := Time}, Hash, _)
    when V >= 53 ->
    {cs_receipt_v53, {guarded_fenced_append_v44, Hash, Time}, Producer, Receipt};
stored_fingerprint(#{machine_version := V, fenced_receipt := Receipt, system_time := Time}, Hash, _)
    when V >= 52 ->
    {fenced_receipt_v52, {guarded_fenced_append_v44, Hash, Time}, Receipt};
stored_fingerprint(#{fenced_event := _, system_time := Time}, Hash, _) ->
    {guarded_fenced_append_v44, Hash, Time};
stored_fingerprint(#{c2c_mutation := _, system_time := Time}, Hash, _) ->
    {guarded_c2c_mutation_v34, Hash, Time};
stored_fingerprint(#{s2c_action := true}, Hash, _) -> {guarded_delete_v27, Hash};
stored_fingerprint(#{c2c_receipt := true}, Hash, _) -> {guarded_c2c_ack_v29, Hash};
stored_fingerprint(#{s2c_receipt := true}, Hash, _) -> {guarded_s2c_ack_v30, Hash};
stored_fingerprint(#{recipient_event := _}, Hash, _) -> {guarded_recipient_v31, Hash};
stored_fingerprint(#{machine_version:=68,workspace_rejoin_receipt:=Binding},_,Fingerprint)->
    {workspace_rejoin_v68,Fingerprint,Binding};
stored_fingerprint(_, _, Fingerprint) -> Fingerprint.

%% Only the guarded C2C append can create a recipient index entry.
group_replay_metadata(V, #{system_time := Now, cs_device_ack := Facts}, Metadata) when V >= 58 ->
    Metadata#{accepted_at_ms => Now, cs_ack_facts => Facts};
group_replay_metadata(V, #{system_time := Now, fenced_event := _} = Meta, Metadata) when V >= 44 ->
    Accepted = Metadata#{accepted_at_ms => Now},
    case maps:get(enterprise_channel_admitted, Meta, false) of
        true -> Accepted#{enterprise_admitted => true};
        false -> Accepted
    end;
group_replay_metadata(V, #{system_time := Now, index := Index,
                          delete_source := {Tenant, _, _, Recipient, {c2c, _}}} = Meta,
        #{event_type := <<"message.c2c.accepted">>, partition_key := <<"c2c:", _/binary>>} = Metadata)
  when V >= 29, is_integer(Now), Now > 0 ->
    Replay = Metadata#{c2c_replay_until_ms => Now + ?C2C_REPLAY_WINDOW_MS,
                       c2c_inbox_key => {Tenant, Recipient, Index}},
    case maps:get(enterprise_recipient_wake, Meta, false) of
        true -> Replay#{recipient_wake_ms => Now, recipient_wake_lane => wal_recipient};
        false -> Replay
    end;
%% Retention starts at ordered Ra admission, independent of client timestamps.
group_replay_metadata(V, #{system_time := Now},
        #{event_type := <<"message.c2c.accepted">>, partition_key := <<"c2c:", _/binary>>} = Metadata)
  when V >= 29, is_integer(Now), Now > 0 ->
    Metadata#{c2c_replay_until_ms => Now + ?C2C_REPLAY_WINDOW_MS};
group_replay_metadata(V, #{system_time := Now} = Meta, #{event_type := <<"message.c2g.accepted">>} = Metadata)
  when V >= 21, is_integer(Now) ->
    Replay = Metadata#{group_replay_until_ms => Now + ?C2G_REPLAY_WINDOW_MS},
    case Meta of
        #{enterprise_group_admitted := true, delete_source := {Tenant, _, _, _, c2g}} ->
            Replay#{enterprise_admitted => true, recipient_wake_ms => Now, enterprise_group_wake_tenant => Tenant};
        _ -> Replay
    end;
%% PG30-C2G-ACTION-REPLAY: a committed action is only useful to a device that was
%% offline when it landed. Without this stamp the action lane falls through the
%% reclaim fallback in `group_reclaim_limit/4` and loses its bodies the moment the
%% projector acknowledges them, so the offline action page is permanently empty.
group_replay_metadata(V, #{system_time := Now}, #{event_type := <<"message.c2g.action.v1">>} = Metadata)
  when V >= 26, is_integer(Now) ->
    Metadata#{group_replay_until_ms => Now + ?C2G_REPLAY_WINDOW_MS};
group_replay_metadata(V, #{system_time := Now, index := Index, s2c_action := true,
                           s2c_replay_body := Body},
        #{event_type := <<"message.s2c.delete.v1">>} = Metadata)
  when V >= 30, is_integer(Now), Now > 0 ->
    #{tenant := Tenant, recipients := Recipients, action := Action} = Body,
    Scope = case Action of
        <<"C2C_DEL_EVERYONE">> -> #{};
        _ -> #{group => maps:get(scope, Body), epoch => maps:get(source_epoch, Body),
               source_index => maps:get(source_index, Body)}
    end,
    Metadata#{group_replay_until_ms => Now + ?C2G_REPLAY_WINDOW_MS,
              s2c_delete_inbox_keys => [{Tenant, Uid, Index} || Uid <- Recipients],
              s2c_delete_scope => Scope};
group_replay_metadata(V, #{system_time := Now, index := Index,
                           c2c_mutation := {Epoch, #{tenant := Tenant, actor := Actor, subject := Peer}}},
        #{event_type := <<"message.c2c.mutation.v1">>} = Metadata)
  when V >= 34, is_integer(Now), Now > 0 ->
    Source = imboy_journal_c2c_mutation:source_partition(Actor, Peer),
    Metadata#{accepted_at_ms => Now, group_replay_until_ms => Now + ?C2C_REPLAY_WINDOW_MS,
              s2c_delete_inbox_keys => [{Tenant, Actor, Index}, {Tenant, Peer, Index}],
              s2c_delete_scope => #{lane => c2c_mutation, source => Source, epoch => Epoch}};
group_replay_metadata(V, #{system_time := Now, index := Index, recipient_event := {Tenant, Recipient, Source, Due}} = Meta,
        #{event_type := <<"delivery.recipient.v1">>} = Metadata)
  when V >= 31, is_integer(Now), Now > 0 ->
    Scope = case Due of
        0 -> #{lane => recipient};
        _ -> #{lane => recipient, not_before_ms => Due, source => Source}
    end,
    Wake = case {V, Due, Meta} of
        {Version, 0, _} when Version >= 37 ->
            Metadata#{recipient_wake_ms => Now, recipient_wake_lane => wal_recipient};
        {_, _, #{terminal_notice := true}} -> Metadata#{recipient_wake_ms => Now};
        _ -> Metadata
    end,
    Wake#{group_replay_until_ms => max(Now, Due) + ?C2G_REPLAY_WINDOW_MS,
              s2c_delete_inbox_keys => [{Tenant, Recipient, Index}],
              s2c_delete_scope => Scope};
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
                            Effect = partition_page_effect(Entries, Events, ReplyTo, Ref, fun(Rows) -> {ok, Rows} end),
                            {State, {ok, read_accepted}, [Effect]}
                    end
            end
    end;
read_partition_page(_Meta, _Partition, _FromSeq, _Limit, _ReplyTo, _Ref, State) ->
    {State, {error, invalid_page_request}}.

cs_conversation_replay(Meta, #{scope := Scope, after_seq := After, limit := Limit} = Request,
                       #{tenant := Tenant} = Proof, ReplyTo, Ref, State)
    when is_binary(Tenant), is_integer(After), After >= 0, After =< 16#7fffffffffffffff,
         is_integer(Limit), Limit > 0, Limit =< 64, is_pid(ReplyTo), is_reference(Ref) ->
    case imboy_journal_fenced_append:authorize_cs_replay(Request, Proof, Meta, State) of
        ok ->
            Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
            Head = query_partition_head(Partition, State),
            Upper = case maps:get(through_seq, Request, latest) of latest -> Head; V -> V end,
            cs_replay_page(Partition, Head, After, Upper, Limit, ReplyTo, Ref, State);
        Error -> {State, Error}
    end;
cs_conversation_replay(_, _, _, _, _, State) ->
    {State, {error, invalid_page_request}}.

cs_widget_replay(Meta, #{scope := Scope, session_id := Session, after_seq := After, limit := Limit} = Request,
                 #{tenant := Tenant} = Proof, ReplyTo, Ref, State)
    when is_integer(After), After >= 0, After =< 16#7fffffffffffffff,
         is_integer(Limit), Limit > 0, Limit =< 64, is_pid(ReplyTo), is_reference(Ref) ->
    case imboy_journal_cs_widget:authorize(read, Request, Proof, Meta, State) of
        {ok, Contact} ->
            Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
            Head = query_partition_head(Partition, State),
            Upper = case maps:get(through_seq, Request, latest) of latest -> Head; V -> V end,
            Validate = fun(Rows) -> imboy_journal_cs_widget:validate_replay(Rows, Session, Contact) end,
            cs_replay_page(Partition, Head, After, Upper, Limit, ReplyTo, Ref, Validate, State);
        Error -> {State, Error}
    end;
cs_widget_replay(_, _, _, _, _, State) ->
    {State, {error, invalid_page_request}}.

cs_replay_page(Partition, Head, After, Upper, Limit, ReplyTo, Ref, State) ->
    cs_replay_page(Partition, Head, After, Upper, Limit, ReplyTo, Ref, fun(_) -> ok end, State).

cs_replay_page(Partition, Head, After, Upper, Limit, ReplyTo, Ref, Validate, State)
    when is_integer(Upper), Upper >= After, Upper =< Head ->
    Reclaimed = maps:get(Partition, maps:get(reclaimed_through, State), 0),
    case {Limit =< maps:get(max_read_page_size, State), After < Upper andalso After < Reclaimed} of
        {false, _} -> {State, {error, page_size_exceeded}};
        {true, true} -> {State, {error, {sequence_reclaimed, Reclaimed}}};
        {true, false} ->
            Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
            Events = maps:get(events, State),
            case page_entries(After + 1, Limit, Upper, Index, Events, []) of
                {ok, []} -> {State, cs_replay_result(Head, Upper, After, [])};
                {ok, Entries} ->
                    case cs_replay_admitted(Entries, Partition, maps:get(idempotency, State)) of
                        ok ->
                            {LastSeq, _, _} = lists:last(Entries),
                            Wrap = fun(Rows) ->
                                case Validate(Rows) of
                                    ok -> cs_replay_result(Head, Upper, LastSeq, Rows);
                                    Error -> Error
                                end
                            end,
                            Effect = partition_page_effect(Entries, Events, ReplyTo, Ref, Wrap),
                            {State, {ok, read_accepted}, [Effect]};
                        Error -> {State, Error}
                    end;
                Error -> {State, Error}
            end
    end;
cs_replay_page(_, _, _, _, _, _, _, _, State) ->
    {State, {error, invalid_page_cursor}}.

cs_replay_admitted([], _, _) -> ok;
cs_replay_admitted([{Seq, Id, _} | Rest], Partition, Idempotency) ->
    case maps:get(Id, Idempotency, missing) of
        {Id, {cs_receipt_v53, _, _, _}, Partition, Seq} -> cs_replay_admitted(Rest, Partition, Idempotency);
        {Id, {cs_seat_receipt_v58, _, _, _, _}, Partition, Seq} -> cs_replay_admitted(Rest, Partition, Idempotency);
        {Id, {cs_widget_receipt_v57, _, _, _, _}, Partition, Seq} -> cs_replay_admitted(Rest, Partition, Idempotency);
        _ -> {error, {untrusted_cs_replay_event, Seq}}
    end.

cs_replay_result(Head, Upper, After, Rows) ->
    {ok, #{head => Head, through_seq => Upper, next_after => After, has_more => After < Upper, events => Rows}}.

partition_page_effect(Entries, Events, ReplyTo, Ref, Wrap) ->
    RaIndexes = [Index || {_, _, Index} <- Entries],
    UniqueIndexes = lists:uniq(RaIndexes),
    Positions = [{Seq, Id} || {Seq, Id, _} <- Entries],
    %% Bodies come from the Ra log. Accepted time and ordering are machine metadata.
    ProjectionMetadata = maps:from_list([
        {Id, maps:with([conv_seq, accepted_at_ms, cs_ack_facts], maps:get(Id, Events))} || {_, Id} <- Positions
    ]),
    {log, UniqueIndexes, fun(Commands) ->
        Result = case decode_partition_page(Commands, UniqueIndexes, RaIndexes, Positions) of
            {ok, PayloadEvents} ->
                Wrap([add_projection_metadata(Event, maps:get(Id, ProjectionMetadata))
                    || #{event_id := Id} = Event <- PayloadEvents]);
            {error, _} = Error -> Error
        end,
        [{send_msg, ReplyTo, {imboy_journal_wal_reply, Ref, Result}}]
    end}.

add_projection_metadata(#{event_type := <<"sync.cs_device_ack.v1">>} = Event,
                        #{cs_ack_facts := Facts} = Metadata) ->
    maps:merge(imboy_journal_cs_device_ack:enrich(Event, Facts), maps:remove(cs_ack_facts, Metadata));
add_projection_metadata(Event, Metadata) ->
    maps:merge(Event, Metadata).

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

decode_partition_page(Commands, UniqueIndexes, RaIndexes, Positions)
    when length(Commands) =:= length(UniqueIndexes) ->
    ByIndex = maps:from_list(lists:zip(UniqueIndexes, Commands)),
    decode_append_commands([maps:get(Index, ByIndex) || Index <- RaIndexes], Positions);
decode_partition_page(_, _, _, _) ->
    {error, wal_log_entry_count_mismatch}.

decode_append_commands(Commands, EventPositions) when length(Commands) =:= length(EventPositions) ->
    decode_append_commands(Commands, EventPositions, []);
decode_append_commands(_Commands, _EventPositions) ->
    {error, wal_log_entry_count_mismatch}.

decode_append_commands([], [], Acc) ->
    {ok, lists:reverse(Acc)};
decode_append_commands(
    [{append_if_session_lease, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_rtc_signal, ExpectedSeq, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(ExpectedSeq), ExpectedSeq >= 0, Seq =:= ExpectedSeq + 1 ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_if_sequence, ExpectedSeq, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(ExpectedSeq), ExpectedSeq >= 0, Seq =:= ExpectedSeq + 1 ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_if_owner, Epoch, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_if_owner_and_revisions, Epoch, Proof, Expected, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc)
    when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH, is_map(Proof) ->
    Bound=Event#{revision_precondition_digest=>imboy_journal_revision_fence:expected_digest(Expected)},
    decode_append_commands(Commands, Positions, [unmarked_read_event(Bound, Seq) | Acc]);
decode_append_commands(
    [{append_if_owner_and_lease, Epoch, Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH, is_map(Proof) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{Command, Epoch, Lease, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc
) when (Command =:= append_enterprise_c2c orelse Command =:= append_enterprise_c2c_bound),
    is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH, is_map(Lease) ->
    ReadEvent = case Command of
        append_enterprise_c2c_bound -> Event#{enterprise_admitted => true};
        _ -> maps:remove(enterprise_admitted, Event)
    end,
    decode_append_commands(Commands, Positions, [ReadEvent#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_enterprise_channel, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq, enterprise_admitted => true} | Acc]);
decode_append_commands(
    [{Command, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc
) when Command =:= append_fenced_event; Command =:= append_fenced_event_with_receipt;
       Command =:= append_cs_conversation_event; Command =:= append_cs_conversation_event_v54;
       Command =:= append_cs_conversation_event_v56 ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_cs_device_ack, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_cs_widget_event, #{scope := Scope, request_id := RequestId, payload := Payload},
      #{tenant := _} = Proof} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Payload of
        <<"imboy-cs-accepted:", 3, _:320, Contact:64, _/binary>> ->
            Request = #{scope => Scope, request_id => RequestId, payload => Payload},
            case imboy_journal_cs_widget:event(Request, Proof, Contact) of
                {ok, #{event_id := EventId} = Event} ->
                    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
                _ -> {error, wal_log_entry_identity_mismatch}
            end;
        _ -> {error, wal_log_entry_identity_mismatch}
    end;
decode_append_commands(
    [{append_c2c_mutation, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_recipient, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_s2c_delete,_,_,_,_,_,#{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{enable_group_encryption, _, Group, Epoch, Actor} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    #{event_id := EventId} = Event = encryption_event(Group, Epoch, Actor),
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq} | Acc]);
decode_append_commands(
    [{append_enterprise_group, _, _, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq, enterprise_admitted => true} | Acc]);
decode_append_commands(
    [{mutate_enterprise_system_group_members,_,_,Events,_,_}|Commands],
    [{Seq,EventId}|Positions],Acc) when is_list(Events) ->
    case lists:keyfind(Seq,1,Events) of
        {Seq,#{event_id:=EventId}=Event}->
            decode_append_commands(Commands,Positions,[unmarked_read_event(Event,Seq)|Acc]);
        _->{error,wal_log_entry_identity_mismatch}
    end;
decode_append_commands(
    [{append_enterprise_system_group, _, _, _, _, #{event_id := EventId} = Event, _, _} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [Event#{partition_seq => Seq, enterprise_admitted => true} | Acc]);
decode_append_commands(
    [{append_group_with_reader_epoch, _, _, _, _, #{event_id := EventId} = Event, _, _} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{Command, _Group, _Epoch, _Version, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) when Command =:= append_group; Command =:= append_group_with_sequence ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{dissolve_group_with_notices, Tenant, Group, Epoch, Actor, #{event_id := Source} = Control, Index} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Source =:= EventId of
        true ->
            decode_append_commands(Commands, Positions, [Control#{partition_seq => Seq} | Acc]);
        false ->
            case maps:find(EventId, Index) of
                {ok, Recipient} ->
                    Notice = imboy_journal_group_auth:dissolve_notice(Tenant, Group, Epoch, Actor, Source, Recipient),
                    #{event_id := EventId} = Notice,
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                error -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands(
    [{dissolve_group, _, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{revoke_group_parent_member, _, _, _, _, _, _, _, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{authorized_group_mute, _, {append_group_mute, _, _, _, _, _, _, _} = Command} | Commands],
    Positions, Acc) ->
    decode_append_commands([Command | Commands], Positions, Acc);
decode_append_commands(
    [{append_group_role_change, _, _, _, _, #{event_id := Source} = Event, Revision, Index} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Source =:= EventId of
        true -> decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
        false ->
            case maps:find(EventId, Index) of
                {ok, {Uid, Version}} ->
                    #{event_id := EventId} = Notice =
                        imboy_journal_group_auth:role_change_notice(Event, Uid, Version, Revision),
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                error -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands(
    [{append_group_mute, Tenant, _, _, _, #{event_id := Source} = Event, Revision, Index} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Source =:= EventId of
        true -> decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
        false ->
            case maps:find(EventId, Index) of
                {ok, {Uid, Version}} ->
                    #{event_id := EventId} = Notice =
                        imboy_journal_group_auth:mute_notice(Tenant, Event, Uid, Version, Revision),
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                error -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands(
    [{append_group_alias, _, _, _, #{tenant := Tenant}, _, #{event_id := Source} = Event,
      Revision, Index} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Source =:= EventId of
        true -> decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
        false ->
            case maps:find(EventId, Index) of
                {ok, {Uid, Version}} ->
                    #{event_id := EventId} = Notice =
                        imboy_journal_group_auth:alias_notice(Tenant, Event, Uid, Version, Revision),
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                error -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands(
    [{admit_channel_group_member, Tenant, Group, Epoch, Actor, _, _, Token} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case imboy_journal_group_auth:admission_event(Tenant, Group, Epoch, Actor, Token) of
        {ok, #{event_id := EventId} = Event} ->
            decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
        _ -> {error, wal_log_entry_identity_mismatch}
    end;
decode_append_commands([{rejoin_workspace_group,T,G,E,U,V,P,C,A,Event}|Commands],Positions,Acc)->
    decode_append_commands([{rejoin_group,T,G,E,U,V,P,C,A,Event}|Commands],Positions,Acc);
decode_append_commands(
    [{rejoin_group, Tenant, Group, Epoch, Actor, _, _, _, _, #{event_id := Source} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    case Source =:= EventId of
        true -> decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
        false ->
            case imboy_journal_group_auth:rejoin_notice(Tenant, Group, Epoch, Actor, Event) of
                #{event_id := EventId} = Notice ->
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                _ -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands([{remove_workspace_group_batch,G,E,Items,P}|Commands],Positions,Acc) ->
    decode_append_commands([{remove_group_batch,G,E,Items,P}|Commands],Positions,Acc);
decode_append_commands([{remove_group_batch,G,E,Items,P}|Commands],
        [{_,EventId}|_] = Positions, Acc) ->
    case lists:search(fun({_,#{event_id := Id},Index}) ->
        Id =:= EventId orelse maps:is_key(EventId,Index)
    end,Items) of
        {value,{R,Control,Index}} ->
            One = {remove_group_with_notices,G,E,R,P,Control,Index},
            decode_append_commands([One|Commands],Positions,Acc);
        false -> {error,wal_log_entry_identity_mismatch}
    end;
decode_append_commands(
    [{Op, _, _, _, #{tenant := Tenant}, #{event_id := Source} = Control, Index} | Commands],
    [{Seq, EventId} | Positions], Acc)
    when Op =:= leave_group_with_notices; Op =:= remove_group_with_notices;
         Op =:= remove_workspace_group_with_notices ->
    case Source =:= EventId of
        true -> decode_append_commands(Commands, Positions, [Control#{partition_seq => Seq} | Acc]);
        false ->
            case maps:find(EventId, Index) of
                {ok, Recipient} ->
                    Notice = imboy_journal_group_auth:leave_notice(Tenant, Control, Recipient),
                    #{event_id := EventId} = Notice,
                    decode_append_commands(Commands, Positions, [Notice#{partition_seq => Seq} | Acc]);
                error -> {error, wal_log_entry_identity_mismatch}
            end
    end;
decode_append_commands(
    [{leave_group_and_append, _Group, _Epoch, _Version, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_c2c_message_ack, _MsgId, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{Tag, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions], Acc) when Tag =:= append_c2c_device_ack; Tag =:= append_s2c_device_ack ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_group_device_ack, _Group, _Epoch, _Target, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(
    [{append_group_action, _Group, _Epoch, _Request, _Proof, #{event_id := EventId} = Event} | Commands],
    [{Seq, EventId} | Positions],
    Acc
) ->
    decode_append_commands(Commands, Positions, [unmarked_read_event(Event, Seq) | Acc]);
decode_append_commands(_Commands, _Positions, _Acc) ->
    {error, wal_log_entry_identity_mismatch}.

unmarked_read_event(Event, Seq) ->
    maps:remove(enterprise_admitted, Event#{partition_seq => Seq}).

%% Internal deterministic state transform only. Evidence must be supplied by
%% a trusted verifier independent of the command. No v62 Ra command or
%% transport request can provide it. Reuse the full reclamation path exactly
%% once so cursor snapshots include the same owner floor as the checkpoint.
-spec apply_verified_checkpoint(map(), {imboy_journal_checkpoint_owner:key(),
    imboy_journal_checkpoint_owner:identity(), non_neg_integer()},
    imboy_journal_checkpoint_owner:evidence() | unavailable, map()) ->
    {map(), term()} | {map(), term(), list()}.
apply_verified_checkpoint(Meta, {{Consumer, Partition}, _, Seq} = Request, Evidence, State) ->
    case imboy_journal_checkpoint_owner:authorize(Meta, Request, Evidence, State) of
        {ok, Authorized} ->
            case query_checkpoint(Consumer, Partition, Authorized) of
                Seq -> {Authorized, {ok, checkpointed, Seq}, []};
                _ -> checkpoint(Meta, Consumer, Partition, Seq, Authorized)
            end;
        {error, _} = Rejected -> {State, Rejected}
    end;
apply_verified_checkpoint(_, _, _, State) ->
    {State, {error, owner_proof_required}}.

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
schedule_checkpoint_reclaim(#{machine_version := V}, <<"s2cdel:", _/binary>> = Partition, State)
    when V >= 30 ->
    schedule_reclaim(Partition, State);
schedule_checkpoint_reclaim(#{machine_version := V}, <<"c2cmut:", _/binary>> = Partition, State)
    when V >= 34 ->
    schedule_reclaim(Partition, State);
schedule_checkpoint_reclaim(#{machine_version := V}, <<"s2cnotice:", _/binary>> = Partition, State)
    when V >= 31 ->
    schedule_reclaim(Partition, State);
schedule_checkpoint_reclaim(#{machine_version := V}, <<"fenced:", _/binary>> = Partition, State)
    when V >= 45 ->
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
                true ->
                    Entry = maps:get(Id, maps:get(events, State)),
                    case Entry of
                        #{s2c_delete_scope := #{hold := _}} -> none;
                        _ -> {ok, replay_deadline(replay_deadline_key(Partition), Entry)}
                    end;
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
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"s2cdel:", _/binary>> = Partition,
        SafeThrough, State) when V >= 30, is_integer(Now), Now > 0 ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"s2cdel:", _/binary>>, _, _) when V >= 30 ->
    0;
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"s2cnotice:", _/binary>> = Partition,
        SafeThrough, State) when V >= 31, is_integer(Now), Now > 0 ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"s2cnotice:", _/binary>>, _, _) when V >= 31 ->
    0;
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"c2cmut:", _/binary>> = Partition,
        SafeThrough, State) when V >= 34, is_integer(Now), Now > 0 ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"c2cmut:", _/binary>>, _, _) when V >= 34 ->
    0;
group_reclaim_limit(#{machine_version := V, system_time := Now}, <<"fenced:", _/binary>> = Partition,
        SafeThrough, State) when V >= 45, is_integer(Now), Now > 0 ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    replay_reclaim_prefix(gb_trees:iterator(Index), maps:get(events, State),
        replay_deadline_key(Partition), Now, SafeThrough);
group_reclaim_limit(#{machine_version := V}, <<"fenced:", _/binary>>, _, _) when V >= 45 ->
    0;
group_reclaim_limit(_, _, SafeThrough, _) ->
    SafeThrough.

replay_reclaim_prefix(Iterator, Events, DeadlineKey, Now, SafeThrough) ->
    case gb_trees:next(Iterator) of
        {Seq, {Id, _}, Rest} when Seq =< SafeThrough ->
            Entry = maps:get(Id, Events),
            Scope = maps:get(s2c_delete_scope, Entry, #{}),
            case is_map_key(hold, Scope) orelse replay_deadline(DeadlineKey, Entry) > Now of
                true -> Seq - 1;
                false -> replay_reclaim_prefix(Rest, Events, DeadlineKey, Now, SafeThrough)
            end;
        _ ->
            SafeThrough
    end.

%% Version 44 already persisted acceptance time for fenced events. Computing
%% the deadline from it preserves the still-retained suffix on upgrade.
replay_deadline(fenced, #{accepted_at_ms := Accepted}) when is_integer(Accepted), Accepted > 0 ->
    Accepted + ?FENCED_REPLAY_WINDOW_MS;
replay_deadline(Key, Entry) ->
    maps:get(Key, Entry, 0).

replay_deadline_key(<<"fenced:", _/binary>>) ->
    fenced;
replay_deadline_key(<<"c2c:", _/binary>>) ->
    c2c_replay_until_ms;
replay_deadline_key(_) ->
    group_replay_until_ms.

reclaim_through(_Partition, 0, State) ->
    {State, false};
reclaim_through(Partition, ThroughSeq, State) ->
    Index = maps:get(Partition, maps:get(partition_index, State), gb_trees:empty()),
    Events0 = maps:get(events, State),
    C2C = maps:get(c2c_replay_inbox, State, gb_trees:empty()),
    S2C = maps:get(s2c_delete_replay_inbox, State, gb_trees:empty()),
    Hints = maps:get(recipient_due_hints, State, gb_trees:empty()),
    {Index1, Events1, {C2C1, S2C1, Hints1}, CountRemoved, BytesRemoved, Released, DeleteRefs} =
        reclaim_index_through(ThroughSeq, Index, Events0, {C2C, S2C, Hints}, 0, 0, #{},
                              maps:get(idem_delete_refs, State, #{})),
    Next = update_replay_inbox(s2c_delete_replay_inbox, S2C, S2C1,
        update_replay_inbox(c2c_replay_inbox, C2C, C2C1, put_recipient_hints(Hints1, State))),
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
    {imboy_journal_retention:release_witnesses(Released, DeleteRefs, Next#{
        events => Events1,
        partition_index => PartitionIndex1,
        reclaimed_through => Reclaimed1,
        pending_count => maps:get(pending_count, State) - CountRemoved,
        pending_payload_bytes => maps:get(pending_payload_bytes, State) - BytesRemoved
    }), CountRemoved > 0}.

reclaim_index_through(ThroughSeq, Index, Events, Inbox, Count, Bytes, Released, DeleteRefs) ->
    case gb_trees:is_empty(Index) of
        true ->
            {Index, Events, Inbox, Count, Bytes, Released, DeleteRefs};
        false ->
            {SmallestSeq, _} = gb_trees:smallest(Index),
            case SmallestSeq =< ThroughSeq of
                false ->
                    {Index, Events, Inbox, Count, Bytes, Released, DeleteRefs};
                true ->
                    {_Seq, {EventId, _RaIndex}, Index1} = gb_trees:take_smallest(Index),
                    case maps:take(EventId, Events) of
                        {Metadata, Events1} ->
                            %% ADR-0006: the body of a delete event was the last thing
                            %% keeping its source witness referenced.
                            {Released1, DeleteRefs1} = case maps:take(EventId, DeleteRefs) of
                                error -> {Released, DeleteRefs};
                                {WitnessKey, Rest} ->
                                    {maps:update_with(WitnessKey, fun(N) -> N + 1 end, 1, Released), Rest}
                            end,
                            reclaim_index_through(
                                ThroughSeq,
                                Index1,
                                Events1,
                                remove_replay_refs(Metadata, Inbox),
                                Count + 1,
                                Bytes + maps:get(payload_bytes, Metadata),
                                Released1,
                                DeleteRefs1
                            );
                        error ->
                            reclaim_index_through(ThroughSeq, Index1, Events, Inbox, Count, Bytes,
                                                  Released, DeleteRefs)
                    end
            end
    end.

update_replay_inbox(_, Inbox, Inbox, State) -> State;
update_replay_inbox(Key, _, Inbox, State) -> State#{Key => Inbox}.

remove_replay_refs(Metadata, {C2C, S2C, Hints}) ->
    Keys = maps:get(s2c_delete_inbox_keys, Metadata, []),
    {remove_c2c_replay(Metadata, C2C), lists:foldl(fun(K,A) -> gb_trees:delete_any(replay_key(Metadata,K),A) end, S2C, Keys),
     remove_reclaimed_hint(Metadata, Hints)}.

remove_reclaimed_hint(#{event_id := Id, accepted_at_ms := Due,
                        s2c_delete_scope := #{lane := c2c_mutation}}, Hints) ->
    gb_trees:delete_any({Due, Id}, Hints);
remove_reclaimed_hint(#{event_id := Id, recipient_wake_ms := Due}, Hints) ->
    gb_trees:delete_any({Due, Id}, Hints);
remove_reclaimed_hint(#{event_id := Id, s2c_delete_scope := #{not_before_ms := Due}}, Hints) ->
    gb_trees:delete_any({Due, Id}, Hints);
remove_reclaimed_hint(_, Hints) ->
    Hints.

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

-spec query_partition_head(binary(), map()) -> non_neg_integer().
query_partition_head(Partition, State) ->
    maps:get(Partition, maps:get(partition_seq, State), 0).

-spec query_partition_progress(binary(), binary(), map()) ->
    #{head := non_neg_integer(), checkpoint := non_neg_integer()} | {error, unknown_consumer}.
query_partition_progress(Consumer, Partition, State) ->
    case lists:member(Consumer, maps:get(required_consumers, State)) of
        true -> #{head => query_partition_head(Partition, State),
                  checkpoint => query_checkpoint(Consumer, Partition, State)};
        false -> {error, unknown_consumer}
    end.

-spec query_partitions(map()) -> [{binary(), non_neg_integer()}].
query_partitions(State) ->
    lists:sort(maps:to_list(maps:get(partition_seq, State))).

-spec overview(map()) -> map().
overview(State) ->
    maps:merge(#{
        pending_count => maps:get(pending_count, State),
        pending_payload_bytes => maps:get(pending_payload_bytes, State),
        max_pending_payload_bytes => maps:get(max_pending_payload_bytes, State),
        retained_events => map_size(maps:get(events, State)),
        partitions => map_size(maps:get(partition_seq, State)),
        required_consumers => maps:get(required_consumers, State)
    }, imboy_journal_retention:overview(State)).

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
