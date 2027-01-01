-module(imboy_journal_retention).
-moduledoc """
Capacity-safe retirement of idempotency tombstones and delete witnesses (ADR-0006).

Every decision is a pure function of the replicated machine state, the replicated
retention policy and the command's replicated `system_time`. `tick/2` only proposes;
tombstones and witnesses are removed exclusively when the replicated
`{reclaim_expired_idempotency, Limit}` command applies.
""".

-export([
    default_policy/0,
    policy/1,
    enabled/1,
    max_reclaim_limit/0,
    class/2,
    horizon/2,
    request_time/1,
    request_time_field/1,
    admit/4,
    capacity/3,
    critical/1,
    bump_rejected/2,
    tracked/5,
    track_reservations/3,
    track_witness/5,
    link_wire_target/4,
    release_witnesses/3,
    limit/1,
    due/2,
    reclaim/3,
    set_policy/3,
    overview/1
]).
-export_type([class/0]).

-type class() :: ack | message | action | mutation | notice | delete | fenced | cs |
                 enterprise | legacy | rtc.

-define(MINUTE_MS, 60000).
-define(HOUR_MS, 3600000).
-define(DAY_MS, 86400000).
-define(MAX_TIME, 16#7fffffffffffffff).
-define(MAX_HORIZON_MS, 366 * ?DAY_MS).
-define(MAX_MARGIN_MS, 30 * ?DAY_MS).
-define(CLASSES, [ack, message, action, mutation, notice, delete, fenced, cs, enterprise, legacy]).
-define(RESERVABLE_CLASSES, [ack, message, action, mutation, notice, delete, fenced, cs, enterprise]).
-define(POLICY_KEYS, [enabled, horizons_ms, margin_ms, future_skew_ms, clock_tolerance_ms, untimed,
                      reserve_entries, reserve_classes, witness_retention_ms, recheck_interval_ms]).
%% Changing any of these invalidates the schedule of every indexed entry.
-define(SCHEDULING_KEYS, [horizons_ms, margin_ms, witness_retention_ms]).
%% A legacy table is indexed one bucket per command, at most ?BACKFILL_BUCKETS
%% buckets in a pass, so each command adds about ?BACKFILL_ENTRIES_PER_BUCKET
%% entries at the full default table size. A bucket function must give the same
%% answer on every member. The machine already derives replicated partition keys
%% from erlang:phash2/2 (C2C and S2C receipts, RTC shards), so it is the
%% established choice here too.
-define(BACKFILL_BUCKETS, 64).
-define(BACKFILL_ENTRIES_PER_BUCKET, 15625).
-define(RECLAIM_LIMIT, 256).
-define(PRESSURE_LIMIT, 1024).
-define(MAX_RECLAIM_LIMIT, 4096).
-define(NOTICE_UTILISATION, 70).
-define(PRESSURE_UTILISATION, 85).
-define(CRITICAL_UTILISATION, 95).
-define(RECHECK_INTERVAL_MS, ?MINUTE_MS).
-define(NOTICE_GRACE_MS, ?HOUR_MS).
-define(OVERVIEW_SCAN_CAP, 65536).
%% Mirrors imboy_journal_lease:?MAX_SCOPES. Lease retirement is a separate slice (ADR-0006, section 4).
-define(LEASE_SCOPE_CAPACITY, 1000000).
-define(LEASE_WARN_UTILISATION, 85).
-define(FENCE_WARN_UTILISATION, 80).
-define(STORE_CRITICAL_UTILISATION, 95).

-spec default_policy() -> map().
default_policy() ->
    #{
        enabled => false,
        horizons_ms => #{
            ack => 6 * ?HOUR_MS,
            action => ?DAY_MS,
            cs => 7 * ?DAY_MS,
            delete => ?DAY_MS,
            enterprise => ?DAY_MS,
            fenced => 7 * ?DAY_MS,
            legacy => 30 * ?DAY_MS,
            message => ?DAY_MS,
            mutation => ?DAY_MS,
            notice => ?DAY_MS
        },
        margin_ms => ?HOUR_MS,
        future_skew_ms => 5 * ?MINUTE_MS,
        clock_tolerance_ms => 5 * ?MINUTE_MS,
        untimed => allow,
        reserve_entries => 0,
        reserve_classes => [],
        witness_retention_ms => undefined,
        recheck_interval_ms => ?MINUTE_MS
    }.

-spec policy(map()) -> map().
policy(State) ->
    maps:get(retention_policy, State, default_policy()).

-spec enabled(map()) -> boolean().
enabled(State) ->
    maps:get(enabled, policy(State), false).

-spec max_reclaim_limit() -> pos_integer().
max_reclaim_limit() ->
    ?MAX_RECLAIM_LIMIT.

%% The class follows the same Meta flags that select the stored fingerprint shape,
%% so a fresh tombstone never has to be decoded to learn its horizon.
-spec class(map(), map()) -> class().
class(_, #{event_type := <<"rtc.signal.accepted">>}) -> rtc;
class(#{s2c_action := true}, _) -> delete;
class(#{cs_device_ack := _}, _) -> ack;
class(#{cs_widget_receipt := _}, _) -> cs;
class(#{cs_receipt := _}, _) -> cs;
class(#{fenced_receipt := _}, _) -> fenced;
class(#{fenced_event := _, enterprise_channel_admitted := true}, _) -> enterprise;
class(#{fenced_event := _}, _) -> fenced;
class(#{enterprise_group_admitted := true}, _) -> enterprise;
class(#{c2c_mutation := _}, _) -> mutation;
class(#{c2c_receipt := true}, _) -> ack;
class(#{s2c_receipt := true}, _) -> ack;
class(#{recipient_event := _}, _) -> notice;
class(_, #{event_type := <<"message.c2g.action.v1">>}) -> action;
class(_, #{event_type := <<"sync.c2g_device_ack.v1">>}) -> ack;
class(_, _) -> message.

-spec horizon(class(), map()) -> pos_integer().
horizon(Class, Policy) ->
    maps:get(Class, maps:get(horizons_ms, Policy)).

-spec request_time(map()) -> integer() | undefined.
request_time(#{request_time_ms := Requested}) when is_integer(Requested), Requested >= 0, Requested =< ?MAX_TIME ->
    Requested;
request_time(_) ->
    undefined.

%% Library-built events are stamped from the Backend-supplied request or event.
-spec request_time_field(map()) -> map().
request_time_field(Source) ->
    case request_time(Source) of
        undefined -> #{};
        Requested -> #{request_time_ms => Requested}
    end.

%% ADR-0006 1.7. The tombstone lookup already answered every retry that still has
%% one, so only a request without a tombstone reaches this check.
-spec admit(map(), map(), class(), map()) -> {ok, map()} | {{error, atom()}, map()}.
admit(Meta, Event, Class, State) ->
    Policy = policy(State),
    case maps:get(enabled, Policy, false) andalso Class =/= ack andalso Class =/= rtc of
        false ->
            {ok, State};
        true ->
            case request_time(Event) of
                undefined ->
                    case maps:get(untimed, Policy, allow) of
                        allow -> {ok, bump(untimed_appends, State)};
                        reject -> {{error, request_time_required}, bump(request_time_required, State)}
                    end;
                Requested ->
                    %% Admission uses monotonic replicated time, so a retry of a retired
                    %% tombstone stays rejected even when the leader's clock stepped back.
                    T = max(system_time(Meta), maps:get(idem_reclaim_floor, State, 0)),
                    Future = maps:get(margin_ms, Policy) - maps:get(future_skew_ms, Policy),
                    Horizon = horizon(Class, Policy),
                    if
                        Requested > T + Future ->
                            {{error, request_time_in_future}, bump(request_time_in_future, State)};
                        T - Requested > Horizon ->
                            {{error, request_expired}, bump(request_expired, State)};
                        true ->
                            {ok, State}
                    end
            end
    end.

-spec capacity(map(), map(), class()) ->
    allowed | {rejected, class()} | {error, admission_clock_unavailable}.
capacity(Meta, State, Class) ->
    Max = maps:get(max_dedup_entries, State, 1000000),
    Entries = map_size(maps:get(idempotency, State)),
    Policy = policy(State),
    Active = maps:get(enabled, Policy, false),
    Full = Entries >= Max,
    %% Only classes named in the policy may spend the reserved headroom.
    Reserved = Active andalso Entries >= Max - maps:get(reserve_entries, Policy) andalso
        not lists:member(Class, maps:get(reserve_classes, Policy)),
    case {Full, Reserved, Active andalso not valid_time(system_time(Meta))} of
        {true, _, _} -> {rejected, Class};
        {false, true, _} -> {rejected, Class};
        {false, false, true} -> {error, admission_clock_unavailable};
        {false, false, false} -> allowed
    end.

-spec critical(map()) -> boolean().
critical(State) ->
    enabled(State) andalso utilisation(State) >= ?CRITICAL_UTILISATION.

-spec bump_rejected(class(), map()) -> map().
bump_rejected(Class, State) ->
    Counters = maps:get(capacity_counters, State, #{}),
    ByClass = maps:update_with(Class, fun(N) -> N + 1 end, 1,
                               maps:get(dedup_rejected_by_class, Counters, #{})),
    State#{capacity_counters => Counters#{dedup_rejected => maps:get(dedup_rejected, Counters, 0) + 1,
                                          dedup_rejected_by_class => ByClass}}.

%% Called once per committed event, after the body and its indexes are in place.
-spec tracked(map(), map(), class(), {binary(), term(), binary(), non_neg_integer()}, map()) -> map().
tracked(Meta, Event, Class, {EventId, IdemKey, _, _}, State) ->
    Policy = policy(State),
    Active = maps:get(enabled, Policy, false),
    State1 = case Active andalso Class =/= rtc of
                 true ->
                     At = retire_at(Class, system_time(Meta), Event, Policy),
                     index(State, At, idem, IdemKey);
                 false ->
                     State
             end,
    State2 = case Active of
                 true -> link_ack_target(Meta, EventId, State1);
                 false -> State1
             end,
    reference_witness(Meta, EventId, State2).

-spec track_reservations(integer(), [binary()], map()) -> map().
track_reservations(Now, Ids, State) when is_list(Ids), Ids =/= [] ->
    case enabled(State) of
        false ->
            State;
        true ->
            Policy = policy(State),
            At = Now + horizon(legacy, Policy) + maps:get(margin_ms, Policy),
            lists:foldl(fun(Id, Acc) -> index(Acc, At, idem, Id) end, State, Ids)
    end;
track_reservations(_Now, _Ids, State) ->
    State.

-spec track_witness(non_neg_integer(), map(), term(), term(), map()) -> map().
track_witness(V, #{system_time := Now}, Key, Witness, State)
  when V >= 60, is_integer(Now), Now > 0, Now =< ?MAX_TIME ->
    case enabled(State) of
        false ->
            State;
        true ->
            Policy = policy(State),
            At = witness_time(Witness, Now) + maps:get(witness_retention_ms, Policy) +
                maps:get(margin_ms, Policy),
            index(State, At, witness, Key)
    end;
track_witness(_V, _Meta, _Key, _Witness, State) ->
    State.

-spec link_wire_target(non_neg_integer(), map(), term(), binary()) -> map().
link_wire_target(V, State, WireKey, Target) when V >= 60 ->
    case enabled(State) of
        false ->
            State;
        true ->
            Links = maps:update_with(Target, fun(L) -> L#{wire => WireKey} end, #{wire => WireKey},
                                     maps:get(idem_links, State, #{})),
            put_links(Links, State)
    end;
link_wire_target(_V, State, _WireKey, _Target) ->
    State.

%% Reclaiming a delete event body releases its hold on the source witness.
-spec release_witnesses(map(), map(), map()) -> map().
release_witnesses(Released, DeleteRefs, State) when map_size(Released) =:= 0 ->
    case maps:get(idem_delete_refs, State, undefined) of
        undefined -> State;
        _ -> put_delete_refs(DeleteRefs, State)
    end;
release_witnesses(Released, DeleteRefs, State) ->
    Refs = maps:fold(
        fun(Key, ReleasedCount, Acc) ->
            case maps:get(Key, Acc, 0) - ReleasedCount of
                Remaining when Remaining > 0 -> Acc#{Key => Remaining};
                _ -> maps:remove(Key, Acc)
            end
        end,
        maps:get(witness_refs, State, #{}),
        Released
    ),
    put_delete_refs(DeleteRefs, State#{witness_refs => Refs}).

-spec limit(map()) -> pos_integer().
limit(State) ->
    case utilisation(State) >= ?PRESSURE_UTILISATION of
        true -> ?PRESSURE_LIMIT;
        false -> ?RECLAIM_LIMIT
    end.

%% The leader tick only decides whether to propose; `Now` is its local clock.
-spec due(integer(), map()) -> boolean().
due(Now, State) ->
    case enabled(State) of
        false ->
            false;
        true ->
            case maps:get(idem_backfill, State, undefined) of
                #{left := Left} when Left > 0 ->
                    true;
                _ ->
                    Index = maps:get(idem_expiry, State, gb_sets:empty()),
                    not gb_sets:is_empty(Index) andalso
                        element(1, gb_sets:smallest(Index)) =<
                            max(Now, maps:get(idem_reclaim_floor, State, 0))
            end
    end.

-spec reclaim(map(), pos_integer(), map()) -> {map(), non_neg_integer()}.
reclaim(Meta, Limit, State) ->
    case enabled(State) of
        false ->
            {State, 0};
        true ->
            Policy = policy(State),
            Now = system_time(Meta),
            Floor = maps:get(idem_reclaim_floor, State, 0),
            case valid_time(Now) andalso Now >= Floor - maps:get(clock_tolerance_ms, Policy) of
                false ->
                    %% The leader's clock is behind replicated time. Nothing is deleted.
                    {bump(clock_regression, State), 0};
                true ->
                    T = max(Now, Floor),
                    case maps:get(idem_backfill, State, undefined) of
                        undefined -> drain(T, Limit, State, 0);
                        Pending -> {backfill(Pending, T, State), 0}
                    end
            end
    end.

-spec set_policy(term(), integer(), map()) -> {ok, map(), boolean()} | {error, atom()}.
set_policy(Input, Now, State) when is_integer(Now), Now > 0, Now =< ?MAX_TIME ->
    case validate_policy(Input, maps:get(max_dedup_entries, State, 1000000)) of
        {ok, Policy} ->
            Previous = policy(State),
            WasEnabled = maps:get(enabled, Previous, false),
            Reschedule = maps:with(?SCHEDULING_KEYS, Previous) =/= maps:with(?SCHEDULING_KEYS, Policy),
            case {maps:get(enabled, Policy), WasEnabled andalso not Reschedule} of
                {true, true} ->
                    {ok, State#{retention_policy => Policy}, false};
                {true, false} ->
                    %% Every tombstone present now was accepted before this command, so the
                    %% command's replicated time is a safe schedule origin for all of them.
                    Epoch = max(Now, maps:get(idem_reclaim_floor, State, 0)),
                    Base = State#{
                        retention_policy => Policy,
                        idem_expiry => gb_sets:empty(),
                        idem_links => #{},
                        idem_epoch_time => Epoch
                    },
                    %% An empty store has nothing to index: every later tombstone is
                    %% indexed when it is accepted, so reclamation can start at once.
                    Legacy = map_size(maps:get(idempotency, State)) +
                        map_size(maps:get(delete_source_witnesses, State, #{})) +
                        map_size(maps:get(c2c_wire_ack_targets, State, #{})),
                    Restarted = case backfill_buckets(Legacy) of
                                    0 -> maps:remove(idem_backfill, Base);
                                    Buckets -> Base#{idem_backfill => #{next => 0, left => Buckets,
                                                                         buckets => Buckets}}
                                end,
                    {ok, Restarted, true};
                {false, _} ->
                    Stopped = maps:remove(idem_backfill,
                                          maps:remove(idem_links, maps:remove(idem_expiry, State))),
                    {ok, Stopped#{retention_policy => Policy}, false}
            end;
        {error, _} = Error ->
            Error
    end;
set_policy(_Input, _Now, _State) ->
    {error, admission_clock_unavailable}.

-spec overview(map()) -> map().
overview(State) ->
    Max = maps:get(max_dedup_entries, State, 1000000),
    Entries = map_size(maps:get(idempotency, State)),
    Index = maps:get(idem_expiry, State, gb_sets:empty()),
    {Reclaimable, Capped} = count_due(gb_sets:iterator(Index), maps:get(idem_reclaim_floor, State, 0), 0),
    #{
        idempotency_entries => Entries,
        max_dedup_entries => Max,
        idempotency_utilisation => Entries / Max,
        idempotency_watermark => watermark(Entries * 100 div Max),
        reclaimable_idempotency => Reclaimable,
        reclaimable_count_capped => Capped,
        idempotency_index_entries => gb_sets:size(Index),
        retention_enabled => enabled(State),
        retention_backfill_buckets_left => maps:get(left, maps:get(idem_backfill, State, #{}), 0),
        capacity_counters => maps:get(capacity_counters, State, #{}),
        delete_source_witnesses => map_size(maps:get(delete_source_witnesses, State, #{})),
        lease_fence_scopes => map_size(maps:get(lease_fences, State, #{})),
        lease_fence_capacity => ?LEASE_SCOPE_CAPACITY,
        lease_fence_watermark => store_watermark(map_size(maps:get(lease_fences, State, #{})),
                                                 ?LEASE_SCOPE_CAPACITY, ?LEASE_WARN_UTILISATION),
        revision_fence_keys => map_size(maps:get(revision_fences, State, #{})),
        revision_fence_capacity => imboy_journal_revision_fence:capacity(),
        revision_fence_watermark => store_watermark(map_size(maps:get(revision_fences, State, #{})),
                                                    imboy_journal_revision_fence:capacity(),
                                                    ?FENCE_WARN_UTILISATION)
    }.

%%--------------------------------------------------------------------
%% Policy validation
%%--------------------------------------------------------------------

-spec validate_policy(term(), pos_integer()) -> {ok, map()} | {error, invalid_retention_policy}.
validate_policy(Input, MaxDedupEntries) when is_map(Input) ->
    Policy = maps:merge(default_policy(), Input),
    Margin = maps:get(margin_ms, Policy),
    case maps:size(Policy) =:= length(?POLICY_KEYS) andalso
         is_boolean(maps:get(enabled, Policy)) andalso
         valid_horizons(maps:get(horizons_ms, Policy)) andalso
         in_range(Margin, 1, ?MAX_MARGIN_MS) andalso
         in_range(maps:get(future_skew_ms, Policy), 0, Margin - 1) andalso
         in_range(maps:get(clock_tolerance_ms, Policy), 0, ?MAX_MARGIN_MS) andalso
    lists:member(maps:get(untimed, Policy), [allow, reject]) andalso
    in_range(maps:get(recheck_interval_ms, Policy), 1000, ?DAY_MS) andalso
    in_range(maps:get(reserve_entries, Policy), 0, MaxDedupEntries - 1) andalso
         valid_classes(maps:get(reserve_classes, Policy)) andalso
         valid_witness_retention(Policy) of
        true ->
            {ok, Policy#{reserve_classes => lists:usort(maps:get(reserve_classes, Policy))}};
        false ->
            {error, invalid_retention_policy}
    end;
validate_policy(_Input, _MaxDedupEntries) ->
    {error, invalid_retention_policy}.

valid_horizons(Horizons) when is_map(Horizons) ->
    lists:sort(maps:keys(Horizons)) =:= lists:sort(?CLASSES) andalso
        lists:all(fun(Class) -> in_range(maps:get(Class, Horizons), 1, ?MAX_HORIZON_MS) end, ?CLASSES);
valid_horizons(_) ->
    false.

valid_classes(Classes) when is_list(Classes) ->
    lists:all(fun(Class) -> lists:member(Class, ?RESERVABLE_CLASSES) end, Classes);
valid_classes(_) ->
    false.

%% Enabling reclamation without a witness window would let delete witnesses grow
%% without bound, and a window shorter than the edit window would break edits.
valid_witness_retention(#{enabled := true} = Policy) ->
    Retention = maps:get(witness_retention_ms, Policy),
    in_range(Retention, horizon(mutation, Policy) + maps:get(margin_ms, Policy), ?MAX_HORIZON_MS);
valid_witness_retention(#{enabled := false}) ->
    true.

in_range(Value, Min, Max) ->
    is_integer(Value) andalso Value >= Min andalso Value =< Max.

%%--------------------------------------------------------------------
%% Indexing
%%--------------------------------------------------------------------

retire_at(notice, Now, Event, Policy) ->
    Due = maps:get(not_before_ms, Event, 0),
    max(Now, Due) + ?NOTICE_GRACE_MS + horizon(notice, Policy) + maps:get(margin_ms, Policy);
retire_at(Class, Now, _Event, Policy) ->
    Now + horizon(Class, Policy) + maps:get(margin_ms, Policy).

index(State, At, Kind, Key) ->
    State#{idem_expiry => gb_sets:add_element({At, Kind, Key}, maps:get(idem_expiry, State, gb_sets:empty()))}.

link_ack_target(#{ack_target := Target}, EventId, State) ->
    Links = maps:update_with(EventId, fun(L) -> L#{ack_target => Target} end, #{ack_target => Target},
                             maps:get(idem_links, State, #{})),
    put_links(Links, State);
link_ack_target(_Meta, _EventId, State) ->
    State.

%% A delete event keeps its source witness alive until the delete body is reclaimed.
reference_witness(#{s2c_replay_body := #{tenant := Tenant, source_epoch := Epoch,
                                         source_partition := Source, target := Target}},
                  EventId, State) ->
    Key = {Tenant, Epoch, Source, Target},
    Refs = maps:update_with(Key, fun(N) -> N + 1 end, 1, maps:get(witness_refs, State, #{})),
    DeleteRefs = maps:put(EventId, Key, maps:get(idem_delete_refs, State, #{})),
    State#{witness_refs => Refs, idem_delete_refs => DeleteRefs};
reference_witness(_Meta, _EventId, State) ->
    State.

put_links(Links, State) when Links =:= #{} ->
    maps:remove(idem_links, State);
put_links(Links, State) ->
    State#{idem_links => Links}.

put_delete_refs(DeleteRefs, State) when DeleteRefs =:= #{} ->
    maps:remove(idem_delete_refs, State);
put_delete_refs(DeleteRefs, State) ->
    State#{idem_delete_refs => DeleteRefs}.

%%--------------------------------------------------------------------
%% Reclamation
%%--------------------------------------------------------------------

drain(T, 0, State, Retired) ->
    finish(T, State, Retired);
drain(T, Limit, State, Retired) ->
    Index = maps:get(idem_expiry, State, gb_sets:empty()),
    case gb_sets:is_empty(Index) of
        true ->
            finish(T, State, Retired);
        false ->
            {{At, Kind, Key}, Rest} = gb_sets:take_smallest(Index),
            case At > T of
                true ->
                    finish(T, State, Retired);
                false ->
                    {Outcome, State1} = retire(Kind, Key, State#{idem_expiry => Rest}),
                    State2 = case Outcome of
                                 requeue ->
                                     %% The body is still retained: look again later instead
                                     %% of blocking the queue head.
                                     Recheck = maps:get(recheck_interval_ms, policy(State),
                                                        ?RECHECK_INTERVAL_MS),
                                     index(State1, max(At, T + Recheck), Kind, Key);
                                 _ ->
                                     State1
                             end,
                    drain(T, Limit - 1, State2, retired(Outcome, Retired))
            end
    end.

retired(retired, Retired) -> Retired + 1;
retired(_, Retired) -> Retired.

%% The floor only moves forward, and only after a command that retired something.
finish(_T, State, 0) ->
    {State, 0};
finish(T, State, Retired) ->
    {State#{idem_reclaim_floor => max(T, maps:get(idem_reclaim_floor, State, 0))}, Retired}.

retire(idem, Key, State) ->
    retire_tombstone(Key, State);
retire(witness, Key, State) ->
    retire_witness(Key, State).

%% A tombstone leaves only once its body is gone for every required consumer.
retire_tombstone(Key, State) ->
    case maps:find(Key, maps:get(idempotency, State)) of
        error ->
            {dropped, State};
        {ok, Tombstone} ->
            case tombstone_retirable(Tombstone, State) of
                false ->
                    {requeue, bump(reclaim_skipped_body_live, State)};
                true ->
                    {EventId, _, _, _} = Tombstone,
                    Joint = State#{
                        idempotency => maps:remove(Key, maps:get(idempotency, State)),
                        event_ids => maps:remove(EventId, maps:get(event_ids, State))
                    },
                    %% One command removes the tombstone, its event id and its related indexes.
                    {retired, bump(idempotency_reclaimed, release_links(EventId, Joint))}
            end
    end.

tombstone_retirable({_EventId, _, _Partition, 0}, _State) ->
    %% A cutover reservation has no event to reclaim.
    true;
tombstone_retirable({EventId, _, Partition, Seq}, State) ->
    Seq =< maps:get(Partition, maps:get(reclaimed_through, State, #{}), 0) andalso
        ack_target_reclaimed(EventId, State).

%% While the target body is still replayable a retried device receipt could be
%% executed again, so an indexed receipt also waits for its target to be reclaimed.
ack_target_reclaimed(EventId, State) ->
    case maps:find(EventId, maps:get(idem_links, State, #{})) of
        {ok, #{ack_target := Target}} -> not maps:is_key(Target, maps:get(events, State));
        _ -> true
    end.

release_links(EventId, State) ->
    Released = case maps:take(EventId, maps:get(idem_links, State, #{})) of
                  error ->
                      State;
                  {#{wire := WireKey}, Links} ->
                      %% An ambiguous alias outlives the event that first bound it.
                      WireTargets = maps:get(c2c_wire_ack_targets, State, #{}),
                      case maps:get(WireKey, WireTargets, undefined) of
                          EventId ->
                              put_links(Links, State#{c2c_wire_ack_targets => maps:remove(WireKey, WireTargets)});
                          _ ->
                              put_links(Links, State)
                      end;
                  {_, Links} ->
                      put_links(Links, State)
              end,
    %% The group-action facts of a message were bounded only by its dedup entry.
    case maps:take(EventId, maps:get(group_action_targets, Released, #{})) of
        error -> Released;
        {_, GroupTargets} -> put_group_action_targets(GroupTargets, Released)
    end.

put_group_action_targets(Targets, State) when Targets =:= #{} ->
    maps:remove(group_action_targets, State);
put_group_action_targets(Targets, State) ->
    State#{group_action_targets => Targets}.

retire_witness(Key, State) ->
    Witnesses = maps:get(delete_source_witnesses, State, #{}),
    case maps:take(Key, Witnesses) of
        error ->
            {dropped, State};
        {ambiguous, Remaining} ->
            %% Ambiguity never authorises a delete, so it only waits for its own time.
            {retired, bump(delete_witnesses_reclaimed, State#{delete_source_witnesses => Remaining})};
        {Witness, Remaining} ->
            case maps:get(Key, maps:get(witness_refs, State, #{}), 0) of
                N when N > 0 ->
                    {requeue, bump(reclaim_skipped_witness_referenced, State)};
                0 ->
                    {_, _, SourcePartition, _} = Key,
                    Reclaimed = maps:get(SourcePartition, maps:get(reclaimed_through, State, #{}), 0),
                    case witness_seq(Witness) =< Reclaimed of
                        false ->
                            {requeue, bump(reclaim_skipped_body_live, State)};
                        true ->
                            Retired = State#{delete_source_witnesses => Remaining},
                            {retired, bump(delete_witnesses_reclaimed, Retired)}
                    end
            end
    end.

witness_seq({_, Seq, _}) -> Seq;
witness_seq({_, Seq, _, _}) -> Seq.

witness_time(ambiguous, Default) -> Default;
witness_time({_, _, _, AcceptedAt}, _Default) when is_integer(AcceptedAt), AcceptedAt > 0, AcceptedAt =< ?MAX_TIME ->
    AcceptedAt;
witness_time({_, _, _}, Default) -> Default;
witness_time(_, Default) -> Default.

%%--------------------------------------------------------------------
%% Backfill: one canonical bucket per command
%%--------------------------------------------------------------------

%% Tombstones that predate the policy have no index entry yet. One command scans
%% one bucket of ?BACKFILL_BUCKETS at most, so a full table costs many short
%% commands instead of one long one. Every member derives the same buckets, and
%% no entry is retired until the whole pass has finished.
backfill(#{next := Bucket} = Pending, T, State) ->
    Policy = policy(State),
    Of = maps:get(buckets, Pending, ?BACKFILL_BUCKETS),
    Epoch = maps:get(idem_epoch_time, State, T),
    WithTombstones = maps:fold(
        fun(Key, Tombstone, Acc) -> index_legacy_tombstone(Key, Tombstone, Bucket, Of, Epoch, Policy, Acc) end,
        maps:get(idem_expiry, State, gb_sets:empty()),
        maps:get(idempotency, State)
    ),
    WithWitnesses = maps:fold(
        fun(Key, Witness, Acc) -> index_legacy_witness(Key, Witness, Bucket, Of, Epoch, Policy, Acc) end,
        WithTombstones,
        maps:get(delete_source_witnesses, State, #{})
    ),
    Links = maps:fold(
        fun(WireKey, Target, Acc) -> link_legacy_target(WireKey, Target, Bucket, Of, Acc) end,
        maps:get(idem_links, State, #{}),
        maps:get(c2c_wire_ack_targets, State, #{})
    ),
    Tracked = put_links(Links, State#{idem_expiry => WithWitnesses}),
    case maps:get(left, Pending) of
        1 -> maps:remove(idem_backfill, Tracked);
        Left -> Tracked#{idem_backfill => Pending#{next => Bucket + 1, left => Left - 1}}
    end.

%% The number of buckets is a function of the replicated table sizes, so every
%% member derives the same pass from the command that enabled the policy.
-spec backfill_buckets(non_neg_integer()) -> non_neg_integer().
backfill_buckets(0) ->
    0;
backfill_buckets(Legacy) ->
    Full = (Legacy + ?BACKFILL_ENTRIES_PER_BUCKET - 1) div ?BACKFILL_ENTRIES_PER_BUCKET,
    max(1, min(?BACKFILL_BUCKETS, Full)).

in_bucket(Key, Bucket, Of) ->
    erlang:phash2(Key, Of) =:= Bucket.

index_legacy_tombstone(Key, Tombstone, Bucket, Of, Epoch, Policy, Index) ->
    case in_bucket(Key, Bucket, Of) of
        false ->
            Index;
        true ->
            index_add(Index, legacy_retire_at(Tombstone, Epoch, Policy), idem, Key)
    end.

%% Every unindexed tombstone was accepted before the epoch began. A shape that
%% carries its own admission time keeps its exact schedule; the others start at the epoch.
legacy_retire_at(Tombstone, Epoch, Policy) ->
    Base = case tombstone_time(Tombstone) of
               undefined -> Epoch;
               Time -> Time
           end,
    Base + horizon(tombstone_class(Tombstone), Policy) + maps:get(margin_ms, Policy).

index_legacy_witness(Key, Witness, Bucket, Of, Epoch, Policy, Index) ->
    case in_bucket(Key, Bucket, Of) of
        false ->
            Index;
        true ->
            At = witness_time(Witness, Epoch) + maps:get(witness_retention_ms, Policy) +
                maps:get(margin_ms, Policy),
            index_add(Index, At, witness, Key)
    end.

link_legacy_target(_WireKey, ambiguous, _Bucket, _Of, Acc) ->
    Acc;
link_legacy_target(WireKey, Target, Bucket, Of, Acc) ->
    case in_bucket(WireKey, Bucket, Of) of
        false -> Acc;
        true -> maps:update_with(Target, fun(L) -> L#{wire => WireKey} end, #{wire => WireKey}, Acc)
    end.

index_add(Index, At, Kind, Key) ->
    case gb_sets:is_element({At, Kind, Key}, Index) of
        true -> Index;
        false -> gb_sets:add_element({At, Kind, Key}, Index)
    end.

%% Mirrors stored_fingerprint/3 in the machine.
tombstone_class({_, {enterprise_source_v51, _}, _, _}) -> enterprise;
tombstone_class({_, {cs_widget_receipt_v57, _, _, _, _}, _, _}) -> cs;
tombstone_class({_, {cs_seat_receipt_v58, _, _, _, _}, _, _}) -> cs;
tombstone_class({_, {guarded_cs_device_ack_v58, _, _, _, _}, _, _}) -> ack;
tombstone_class({_, {cs_receipt_v53, _, _, _}, _, _}) -> cs;
tombstone_class({_, {fenced_receipt_v52, _, _}, _, _}) -> fenced;
tombstone_class({_, {guarded_fenced_append_v44, _, _}, _, _}) -> fenced;
tombstone_class({_, {guarded_c2c_mutation_v34, _, _}, _, _}) -> mutation;
tombstone_class({_, {guarded_delete_v27, _}, _, _}) -> delete;
tombstone_class({_, {guarded_c2c_ack_v29, _}, _, _}) -> ack;
tombstone_class({_, {guarded_s2c_ack_v30, _}, _, _}) -> ack;
tombstone_class({_, {guarded_recipient_v31, _}, _, _}) -> notice;
tombstone_class({_, {cs_legacy_v54, _}, _, _}) -> legacy;
tombstone_class({_, {workspace_rejoin_v68, {canonical_etf_v1, _}, _}, _, _}) -> message;
tombstone_class({_, {canonical_etf_v1, _}, _, _}) -> message;
tombstone_class(_) -> legacy.

tombstone_time({_, {enterprise_source_v51, {guarded_fenced_append_v44, _, Time}}, _, _}) -> time(Time);
tombstone_time({_, {cs_widget_receipt_v57, {guarded_fenced_append_v44, _, Time}, _, _, _}, _, _}) ->
    time(Time);
tombstone_time({_, {cs_seat_receipt_v58, {guarded_fenced_append_v44, _, Time}, _, _, _}, _, _}) ->
    time(Time);
tombstone_time({_, {guarded_cs_device_ack_v58, _, Time, _, _}, _, _}) -> time(Time);
tombstone_time({_, {cs_receipt_v53, {guarded_fenced_append_v44, _, Time}, _, _}, _, _}) -> time(Time);
tombstone_time({_, {fenced_receipt_v52, {guarded_fenced_append_v44, _, Time}, _}, _, _}) -> time(Time);
tombstone_time({_, {guarded_fenced_append_v44, _, Time}, _, _}) -> time(Time);
tombstone_time({_, {guarded_c2c_mutation_v34, _, Time}, _, _}) -> time(Time);
tombstone_time(_) -> undefined.

time(Time) when is_integer(Time), Time > 0, Time =< ?MAX_TIME -> Time;
time(_) -> undefined.

%%--------------------------------------------------------------------
%% Monitoring helpers
%%--------------------------------------------------------------------

count_due(_Iterator, _Floor, Count) when Count >= ?OVERVIEW_SCAN_CAP ->
    {Count, true};
count_due(Iterator, Floor, Count) ->
    case gb_sets:next(Iterator) of
        {{At, _, _}, Next} when is_integer(At), At =< Floor -> count_due(Next, Floor, Count + 1);
        _ -> {Count, false}
    end.

watermark(Percent) ->
    if
        Percent >= 100 -> full;
        Percent >= ?CRITICAL_UTILISATION -> critical;
        Percent >= ?PRESSURE_UTILISATION -> warning;
        Percent >= ?NOTICE_UTILISATION -> notice;
        true -> ok
    end.

store_watermark(Used, Capacity, WarnAt) ->
    Percent = Used * 100 div Capacity,
    if
        Percent >= 100 -> full;
        Percent >= ?STORE_CRITICAL_UTILISATION -> critical;
        Percent >= WarnAt -> warning;
        true -> ok
    end.

system_time(Meta) ->
    maps:get(system_time, Meta, 0).

valid_time(Now) ->
    is_integer(Now) andalso Now > 0 andalso Now =< ?MAX_TIME.

bump(Key, State) ->
    State#{capacity_counters => maps:update_with(Key, fun(N) -> N + 1 end, 1,
                                                  maps:get(capacity_counters, State, #{}))}.

utilisation(State) ->
    map_size(maps:get(idempotency, State)) * 100 div maps:get(max_dedup_entries, State, 1000000).
