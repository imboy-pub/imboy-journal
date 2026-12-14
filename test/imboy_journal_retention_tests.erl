-module(imboy_journal_retention_tests).
-include_lib("eunit/include/eunit.hrl").

%% ADR-0006 acceptance cases that need no cluster. Every case drives
%% imboy_journal_wal_machine:apply/3 directly with explicit replicated times, so the
%% horizon, the margin and leader clock steps are exact instead of slept for.
%% Cluster-level cases (real Ra, leader change, snapshot, VM halt) live in
%% imboy_journal_retention_cluster_tests.

-define(WAL_MACHINE, imboy_journal_wal_machine).
-define(RETENTION, imboy_journal_retention).
-define(META(Index, Time), (meta(Index, Time))).
-define(HOUR, 3600000).
-define(T0, 1700000000000).
-define(HORIZON, 60000).
-define(MARGIN, 5000).
%% HORIZON + MARGIN for every class in this module except cs, fenced and legacy.
-define(DUE(At), (At + ?HORIZON + ?MARGIN)).

%%--------------------------------------------------------------------
%% Policy
%%--------------------------------------------------------------------

policy_is_validated_and_enabled_only_with_a_witness_window_test() ->
    S0 = init(#{max_dedup_entries => 100}),
    T = ?T0,
    %% Enabling without a witness window would let delete witnesses grow without bound.
    {S1, {error, invalid_retention_policy}} =
        run(?META(1, T), {set_retention_policy, #{enabled => true}}, S0),
    %% A window shorter than the edit window plus margin would break edits.
    Short = policy(#{witness_retention_ms => ?HORIZON + ?MARGIN - 1}),
    {S2, {error, invalid_retention_policy}} = run(?META(2, T), {set_retention_policy, Short}, S1),
    %% The future tolerance is the margin minus the skew, so the skew has to be smaller.
    Skewed = policy(#{future_skew_ms => ?MARGIN}),
    {S3, {error, invalid_retention_policy}} = run(?META(3, T), {set_retention_policy, Skewed}, S2),
    Bad = [
        #{unknown_key => 1},
        #{reserve_entries => 100},
        #{reserve_classes => [rtc]},
        #{untimed => sometimes},
        #{horizons_ms => horizons(#{message => 0})},
        #{margin_ms => 0},
        #{witness_retention_ms => 367 * 24 * ?HOUR},
        #{recheck_interval_ms => 999},
        #{recheck_interval_ms => 86400001}
    ],
    S4 = lists:foldl(
        fun(Overrides, Acc) ->
            {Next, {error, invalid_retention_policy}} =
                run(?META(4, T), {set_retention_policy, policy(Overrides)}, Acc),
            Next
        end,
        S3,
        Bad
    ),
    ?assertEqual(S0, S4),
    %% A partial policy is completed from the defaults. An empty table needs no
    %% backfill pass: every later tombstone is indexed when it is accepted.
    {S5, ok} = run(?META(5, T), {set_retention_policy, policy(#{})}, S4),
    ?assertNot(maps:is_key(idem_backfill, S5)),
    ?assertEqual(T, maps:get(idem_epoch_time, S5)),
    ?assertEqual(true, maps:get(retention_enabled, ?WAL_MACHINE:overview(S5))),
    %% Re-applying the same scheduling changes nothing; a horizon change restarts it.
    {S6, ok} = run(?META(6, T + 1), {set_retention_policy, policy(#{untimed => reject})}, S5),
    ?assertNot(maps:is_key(idem_backfill, S6)),
    ?assertEqual(reject, maps:get(untimed, maps:get(retention_policy, S6))),
    S7 = finish_backfill(S6, T + 2, 7),
    ?assertEqual(S6, S7),
    Changed = policy(#{horizons_ms => horizons(#{message => 2 * ?HORIZON})}),
    {S8, ok} = run(?META(80, T + 3), {set_retention_policy, Changed}, S7),
    ?assertNot(maps:is_key(idem_backfill, S8)),
    %% The command needs replicated time.
    NoClock = maps:remove(system_time, ?META(81, T)),
    ?assertEqual({S8, {error, admission_clock_unavailable}},
                 ?WAL_MACHINE:apply(NoClock, {set_retention_policy, policy(#{})}, S8)).

disabling_the_policy_restores_v58_behaviour_test() ->
    S0 = enabled(#{max_dedup_entries => 4}),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(20, T), {append, timed(1, T)}, S0),
    S2 = checkpoint(S1, <<"partition-1">>, 1, T + 10, 21),
    {S3, ok} = run(?META(22, T + 20), {set_retention_policy, #{enabled => false}}, S2),
    ?assertNot(maps:is_key(idem_expiry, S3)),
    ?assertNot(maps:is_key(idem_links, S3)),
    {S4, {ok, 0}} = run(?META(23, ?DUE(T)), reclaim(256), S3),
    ?assertEqual(S3, S4),
    ?assert(maps:is_key(Id, maps:get(idempotency, S4))),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T) + ?HOUR, S4)).

%%--------------------------------------------------------------------
%% Legacy backfill
%%--------------------------------------------------------------------

enabling_backfills_legacy_tombstones_and_recovers_capacity_test() ->
    S0 = init(#{max_dedup_entries => 4}),
    %% Four events accepted while the policy was off: this is the v58 wall.
    S4 = fill(S0, 1, 4, ?T0, fun event/1),
    {S5, {error, dedup_capacity_exceeded}} = run(?META(5, ?T0 + 4), {append, event(5)}, S4),
    S6 = checkpoint(S5, <<"partition-1">>, 4, ?T0 + 10, 6),
    T1 = ?T0 + ?HOUR,
    {S7, ok} = run(?META(7, T1), {set_retention_policy, policy(#{})}, S6),
    %% A small table is a single bucket: one command indexes all of it, and
    %% nothing retires until the pass is done.
    ?assertEqual(#{next => 0, left => 1, buckets => 1}, maps:get(idem_backfill, S7)),
    {S8, {ok, 0}} = run(?META(8, T1 + 1), reclaim(256), S7),
    ?assertNot(maps:is_key(idem_backfill, S8)),
    ?assertEqual(4, entries(S8)),
    S9 = S8,
    ?assertNot(maps:is_key(idem_backfill, S9)),
    ?assertEqual(0, maps:get(retention_backfill_buckets_left, ?WAL_MACHINE:overview(S9))),
    %% Legacy entries have no usable admission time, so they are scheduled from the
    %% command that enabled the policy: never earlier than their true horizon.
    ?assertEqual(
        [{?DUE(T1), idem, Id} || Id <- [<<"event-1">>, <<"event-2">>, <<"event-3">>, <<"event-4">>]],
        gb_sets:to_list(maps:get(idem_expiry, S9))
    ),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T1) - 1, S9)),
    %% A full table proposes the pressure batch.
    ?assertMatch([{append, {reclaim_expired_idempotency, 1024}, noreply}],
                 ?WAL_MACHINE:tick(?DUE(T1), S9)),
    {S10, {ok, 4}, [{release_cursor, 10, S10}]} = apply_raw(?META(10, ?DUE(T1)), reclaim(256), S9),
    ?assertEqual(#{}, maps:get(idempotency, S10)),
    ?assertEqual(#{}, maps:get(event_ids, S10)),
    ?assertEqual(gb_sets:empty(), maps:get(idem_expiry, S10)),
    ?assertEqual(4, counter(idempotency_reclaimed, S10)),
    ?assertEqual(?DUE(T1), maps:get(idem_reclaim_floor, S10)),
    %% The wall is gone: the fifth event commits.
    {S11, {ok, committed, <<"event-5">>, <<"partition-1">>, 5}} =
        run(?META(11, ?DUE(T1) + 1000), {append, event(5)}, S10),
    ?assertEqual(1, entries(S11)).

backfill_pass_is_sized_from_the_table_test() ->
    Epoch = ?T0,
    Tombstone = {<<>>, {canonical_etf_v1, <<>>}, <<"p">>, 1},
    %% Just over one bucket: two commands, each indexing one deterministic slice.
    Large = maps:from_list([{<<N:64>>, Tombstone} || N <- lists:seq(1, 15626)]),
    S1 = run_policy(Epoch, 1, Large),
    ?assertEqual(#{next => 0, left => 2, buckets => 2}, maps:get(idem_backfill, S1)),
    {S2, {ok, 0}} = run(?META(2, Epoch + 1), reclaim(256), S1),
    ?assertEqual(#{next => 1, left => 1, buckets => 2}, maps:get(idem_backfill, S2)),
    Indexed = gb_sets:size(maps:get(idem_expiry, S2)),
    ?assert(Indexed > 0 andalso Indexed < 15626),
    {S3, {ok, 0}} = run(?META(3, Epoch + 2), reclaim(256), S2),
    ?assertNot(maps:is_key(idem_backfill, S3)),
    ?assertEqual(15626, gb_sets:size(maps:get(idem_expiry, S3))),
    ?assertEqual([{?DUE(Epoch), idem, <<1:64>>}],
                 [Entry || {_, _, <<1:64>>} = Entry <- gb_sets:to_list(maps:get(idem_expiry, S3))]),
    %% The default full table still takes at most 64 commands.
    Full = maps:from_list([{<<N:64>>, Tombstone} || N <- lists:seq(1, 1000000)]),
    S5 = run_policy(Epoch, 4, Full),
    ?assertEqual(#{next => 0, left => 64, buckets => 64}, maps:get(idem_backfill, S5)).

run_policy(Epoch, Index, Idempotency) ->
    S0 = (init(#{}))#{idempotency => Idempotency},
    {S1, ok} = run(?META(Index, Epoch), {set_retention_policy, policy(#{})}, S0),
    S1.

one_command_examines_at_most_limit_entries_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    S3 = fill(S0, 11, 3, T, fun event/1),
    S4 = checkpoint(S3, <<"partition-1">>, 3, T + 10, 20),
    {S5, {ok, 1}} = run(?META(21, ?DUE(T)), reclaim(1), S4),
    ?assertEqual(2, entries(S5)),
    {S6, {ok, 2}} = run(?META(22, ?DUE(T)), reclaim(256), S5),
    ?assertEqual(#{}, maps:get(idempotency, S6)),
    %% A stale index entry for a tombstone that is already gone is dropped, not an
    %% error. The floor keeps the effective time at the last retirement, so the live
    %% entry has to be scheduled after it to stay untouched here.
    Stale = S6#{
        idempotency => #{<<"x">> => {<<"x">>, {canonical_etf_v1, <<>>}, <<"partition-1">>, 1}},
        idem_expiry => gb_sets:from_list([{1, idem, <<"gone">>}, {?DUE(T) + ?HOUR, idem, <<"x">>}])
    },
    {S7, {ok, 0}} = run(?META(23, ?DUE(T) - 1), reclaim(256), Stale),
    ?assertEqual([{?DUE(T) + ?HOUR, idem, <<"x">>}], gb_sets:to_list(maps:get(idem_expiry, S7))),
    ?assertEqual(3, counter(idempotency_reclaimed, S7)),
    ?assertEqual(#{<<"x">> => {<<"x">>, {canonical_etf_v1, <<>>}, <<"partition-1">>, 1}},
                 maps:get(idempotency, S7)).

tombstone_shapes_keep_their_own_admission_time_test() ->
    T0 = ?T0,
    Epoch = T0 + ?HOUR,
    H = <<0:256>>,
    Double = 2 * ?HORIZON + ?MARGIN,
    %% {fingerprint shape, expected retire-at}
    Shapes = [
        {{enterprise_source_v51, {guarded_fenced_append_v44, H, T0}}, ?DUE(T0)},
        {{cs_receipt_v53, {guarded_fenced_append_v44, H, T0}, <<"p">>, <<"r">>}, T0 + Double},
        {{fenced_receipt_v52, {guarded_fenced_append_v44, H, T0}, <<"r">>}, T0 + Double},
        {{guarded_cs_device_ack_v58, H, T0, <<"m">>, <<"i">>}, ?DUE(T0)},
        {{guarded_fenced_append_v44, H, T0}, T0 + Double},
        {{guarded_c2c_mutation_v34, H, T0}, ?DUE(T0)},
        %% Time-less shapes start at the epoch: they were accepted before it.
        {{guarded_delete_v27, H}, ?DUE(Epoch)},
        {{guarded_c2c_ack_v29, H}, ?DUE(Epoch)},
        {{guarded_s2c_ack_v30, H}, ?DUE(Epoch)},
        {{guarded_recipient_v31, H}, ?DUE(Epoch)},
        {{cs_legacy_v54, <<"cutover">>}, Epoch + Double},
        {{canonical_etf_v1, H}, ?DUE(Epoch)},
        {<<256:256>>, Epoch + Double}
    ],
    Ids = [iolist_to_binary(["id-", integer_to_binary(N)]) || N <- lists:seq(1, length(Shapes))],
    Tombs = maps:from_list([{Id, {Id, Shape, <<"p">>, 1}}
                            || {Id, {Shape, _}} <- lists:zip(Ids, Shapes)]),
    S0 = (init(#{}))#{idempotency => Tombs},
    {S1, ok} = run(?META(1, Epoch), {set_retention_policy, policy(#{})}, S0),
    S2 = finish_backfill(S1, Epoch + 1, 2),
    ?assertEqual(
        lists:sort([{At, idem, Id} || {Id, {_, At}} <- lists:zip(Ids, Shapes)]),
        gb_sets:to_list(maps:get(idem_expiry, S2))
    ).

%%--------------------------------------------------------------------
%% Fresh tombstones
%%--------------------------------------------------------------------

fresh_tombstone_waits_for_checkpoint_and_horizon_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, timed(1, T)}, S0),
    %% Indexed at admission with the replicated acceptance time.
    ?assertEqual([{?DUE(T), idem, Id}], gb_sets:to_list(maps:get(idem_expiry, S1))),
    S2 = checkpoint(S1, <<"partition-1">>, 1, T + 2000, 11),
    %% Body reclaimed, but the horizon has not passed: the tombstone stays.
    {S3, {ok, 0}} = run(?META(12, ?DUE(T) - 1), reclaim(256), S2),
    ?assertEqual(1, entries(S3)),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T) - 1, S3)),
    {S4, {ok, 1}, [{release_cursor, 13, S4}]} = apply_raw(?META(13, ?DUE(T)), reclaim(256), S3),
    ?assertEqual(#{}, maps:get(idempotency, S4)),
    ?assertEqual(#{}, maps:get(event_ids, S4)),
    ?assertEqual(gb_sets:empty(), maps:get(idem_expiry, S4)),
    ?assertEqual(?DUE(T), maps:get(idem_reclaim_floor, S4)),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T) + ?HOUR, S4)).

lagging_consumer_keeps_tombstone_until_it_catches_up_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, timed(1, T - 500)}, S0),
    %% The consumer never checkpointed: an expired tombstone is re-queued, never retired.
    {S2, {ok, 0}} = run(?META(11, ?DUE(T)), reclaim(256), S1),
    ?assert(maps:is_key(Id, maps:get(idempotency, S2))),
    ?assertEqual(1, counter(reclaim_skipped_body_live, S2)),
    ?assertEqual([{?DUE(T) + ?HORIZON, idem, Id}], gb_sets:to_list(maps:get(idem_expiry, S2))),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T) + ?HORIZON - 1, S2)),
    ?assertMatch([{append, {reclaim_expired_idempotency, _}, noreply}],
                 ?WAL_MACHINE:tick(?DUE(T) + ?HORIZON, S2)),
    {S3, {ok, 0}} = run(?META(12, ?DUE(T) + ?HORIZON), reclaim(256), S2),
    ?assertEqual(2, counter(reclaim_skipped_body_live, S3)),
    %% Inside the window the retry is still answered exactly, by the tombstone.
    {_, {ok, duplicate, Id, <<"partition-1">>, 1}} =
        run(?META(13, ?DUE(T) + ?HORIZON + 1), {append, timed(1, T - 500)}, S3),
    S4 = checkpoint(S3, <<"partition-1">>, 1, ?DUE(T) + ?HORIZON + 2, 14),
    ?assertEqual(0, maps:get(pending_count, S4)),
    {S5, {ok, 0}} = run(?META(15, ?DUE(T) + ?HORIZON + 3), reclaim(256), S4),
    ?assert(maps:is_key(Id, maps:get(idempotency, S5))),
    {S6, {ok, 1}} = run(?META(16, ?DUE(T) + 2 * ?HORIZON), reclaim(256), S5),
    ?assertEqual(#{}, maps:get(idempotency, S6)).

recheck_interval_is_a_policy_item_test() ->
    S0 = enabled(#{max_dedup_entries => 10}, #{recheck_interval_ms => 5000}),
    ?assertEqual(5000, maps:get(recheck_interval_ms, maps:get(retention_policy, S0))),
    ?assertEqual(60000, maps:get(recheck_interval_ms, ?RETENTION:default_policy())),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, timed(1, T - 500)}, S0),
    %% Due but live: re-queued for the configured interval instead of the default minute.
    {S2, {ok, 0}} = run(?META(11, ?DUE(T)), reclaim(256), S1),
    ?assertEqual([{?DUE(T) + 5000, idem, Id}], gb_sets:to_list(maps:get(idem_expiry, S2))),
    ?assertEqual([], ?WAL_MACHINE:tick(?DUE(T) + 4999, S2)),
    ?assertMatch([{append, {reclaim_expired_idempotency, _}, noreply}],
                 ?WAL_MACHINE:tick(?DUE(T) + 5000, S2)),
    %% Changing it does not reschedule the index: only the scheduling items do.
    Shorter = policy(#{recheck_interval_ms => 1000}),
    {S3, ok} = run(?META(12, ?DUE(T) + 1), {set_retention_policy, Shorter}, S2),
    ?assertEqual(gb_sets:to_list(maps:get(idem_expiry, S2)),
                 gb_sets:to_list(maps:get(idem_expiry, S3))),
    ?assertEqual(1000, maps:get(recheck_interval_ms, maps:get(retention_policy, S3))).

joint_reclamation_removes_related_indexes_in_the_same_command_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, timed(1, T)}, S0),
    Wire = {<<"t">>, 42, <<"msg-1">>},
    Linked = S1#{
        c2c_wire_ack_targets => #{Wire => Id},
        group_action_targets => #{Id => {<<"c2g:1">>, 1, <<"7">>, T, active}},
        idem_links => (maps:get(idem_links, S1, #{}))#{Id => #{wire => Wire}}
    },
    S2 = checkpoint(Linked, <<"partition-1">>, 1, T + 10, 11),
    {S3, {ok, 1}} = run(?META(12, ?DUE(T)), reclaim(256), S2),
    ?assertEqual(#{}, maps:get(c2c_wire_ack_targets, S3, #{})),
    ?assertEqual(#{}, maps:get(group_action_targets, S3, #{})),
    ?assertEqual(#{}, maps:get(idem_links, S3, #{})),
    ?assertEqual(#{}, maps:get(event_ids, S3)).

ambiguous_wire_alias_outlives_its_events_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, timed(1, T)}, S0),
    Wire = {<<"t">>, 42, <<"msg-1">>},
    Ambiguous = S1#{
        c2c_wire_ack_targets => #{Wire => ambiguous},
        idem_links => (maps:get(idem_links, S1, #{}))#{Id => #{wire => Wire}}
    },
    S2 = checkpoint(Ambiguous, <<"partition-1">>, 1, T + 10, 11),
    {S3, {ok, 1}} = run(?META(12, ?DUE(T)), reclaim(256), S2),
    ?assertEqual(#{Wire => ambiguous}, maps:get(c2c_wire_ack_targets, S3)).

scheduled_notice_is_scheduled_from_its_due_time_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    Due = ?T0 + ?HOUR,
    {ok, Event} = imboy_journal_recipient:event_at(<<"t">>, 42, <<"source-1">>, <<"payload">>, Due),
    {S1, {ok, committed, Id, _, 1}} =
        run(?META(11, ?T0), {append_recipient, <<"t">>, 42, <<"source-1">>, Event}, S0),
    %% Retention only starts once the scheduled delivery is due.
    ?assertEqual([{Due + ?HOUR + ?HORIZON + ?MARGIN, idem, Id}],
                 gb_sets:to_list(maps:get(idem_expiry, S1))).

%%--------------------------------------------------------------------
%% Request time protocol
%%--------------------------------------------------------------------

historical_request_is_never_executed_twice_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    Retry = timed(1, T - 500),
    {S1, {ok, committed, Id, _, 1}} = run(?META(10, T), {append, Retry}, S0),
    S2 = checkpoint(S1, <<"partition-1">>, 1, T + 10, 11),
    %% Inside the window an exact retry is answered with the original position.
    {_, {ok, duplicate, Id, <<"partition-1">>, 1}} = run(?META(12, T + ?HORIZON), {append, Retry}, S2),
    {S3, {ok, 1}} = run(?META(13, ?DUE(T)), reclaim(256), S2),
    ?assertNot(maps:is_key(Id, maps:get(idempotency, S3))),
    %% After retirement the same retry is expired. It is never a new event ...
    {S4, {error, request_expired}} = run(?META(14, ?DUE(T) + 1), {append, Retry}, S3),
    ?assertEqual(1, maps:get(<<"partition-1">>, maps:get(partition_seq, S4))),
    ?assertEqual(1, counter(request_expired, S4)),
    %% ... not even on a leader whose clock stepped back behind the retirement ...
    {_, {error, request_expired}} = run(?META(15, T + ?HORIZON), {append, Retry}, S4),
    %% ... and a retry that changed its request time has no tombstone any more, so
    %% only the horizon protects it.
    {_, {error, request_expired}} = run(?META(16, ?DUE(T) + 1), {append, timed(1, T)}, S4),
    %% Without a request time nothing is left to tell the retry from a new request.
    %% This is the documented residual risk of `untimed => allow`.
    {S5, {ok, committed, <<"event-1">>, <<"partition-1">>, 2}} =
        run(?META(17, ?DUE(T) + 1), {append, event(1)}, S4),
    ?assertEqual(1, counter(untimed_appends, S5)).

expired_and_future_requests_are_refused_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    %% Never admitted and older than the class horizon.
    {S1, {error, request_expired}} = run(?META(11, T), {append, timed(1, T - ?HORIZON - 1)}, S0),
    {S2, {ok, committed, _, _, 1}} = run(?META(12, T), {append, timed(2, T - ?HORIZON)}, S1),
    %% More than margin minus skew ahead of replicated time.
    Future = ?MARGIN - 1000,
    {S3, {error, request_time_in_future}} = run(?META(13, T), {append, timed(3, T + Future + 1)}, S2),
    {S4, {ok, committed, _, _, 2}} = run(?META(14, T), {append, timed(4, T + Future)}, S3),
    %% A different payload under a known identity is a conflict, not a new event.
    {_, {error, idempotency_conflict}} =
        run(?META(15, T), {append, (timed(2, T - ?HORIZON))#{payload := <<"other">>}}, S4),
    ?assertEqual(#{request_expired => 1, request_time_in_future => 1}, counters(S4)).

untimed_reject_policy_spares_device_receipts_test() ->
    S0 = enabled(#{max_dedup_entries => 10}, #{untimed => reject}),
    T = ?T0 + 1000,
    {S1, {error, request_time_required}} = run(?META(11, T), {append, event(1)}, S0),
    ?assertEqual(#{request_time_required => 1}, counters(S1)),
    {S2, {ok, committed, _, _, 1}} = run(?META(12, T), {append, timed(1, T)}, S1),
    %% Device receipts are built inside the library and cannot carry a request time.
    %% Their target body has to be live, so a late retry can never execute again.
    ?assertEqual(ack, ?RETENTION:class(#{c2c_receipt => true}, event(9))),
    ?assertEqual(ack, ?RETENTION:class(#{s2c_receipt => true}, event(9))),
    ?assertEqual(ack, ?RETENTION:class(#{cs_device_ack => {}}, event(9))),
    ?assertEqual(ack, ?RETENTION:class(#{}, (event(9))#{event_type => <<"sync.c2g_device_ack.v1">>})),
    ?assertEqual({ok, S2}, ?RETENTION:admit(?META(13, T), #{}, ack, S2)),
    ?assertEqual(#{request_time_required => 1}, counters(S2)).

class_follows_the_flags_that_select_the_fingerprint_shape_test() ->
    E = event(1),
    ?assertEqual(delete, ?RETENTION:class(#{s2c_action => true}, E)),
    ?assertEqual(cs, ?RETENTION:class(#{cs_receipt => {1, 2}, cs_receipt_session => <<"s">>}, E)),
    ?assertEqual(cs, ?RETENTION:class(#{cs_widget_receipt => {1, 2, 3}}, E)),
    ?assertEqual(fenced, ?RETENTION:class(#{fenced_receipt => #{}}, E)),
    ?assertEqual(enterprise,
                 ?RETENTION:class(#{fenced_event => true, enterprise_channel_admitted => true}, E)),
    ?assertEqual(enterprise, ?RETENTION:class(#{enterprise_group_admitted => true}, E)),
    ?assertEqual(fenced, ?RETENTION:class(#{fenced_event => true}, E)),
    ?assertEqual(mutation, ?RETENTION:class(#{c2c_mutation => {1, #{}}}, E)),
    ?assertEqual(notice, ?RETENTION:class(#{recipient_event => {1, 2, 3, 0}}, E)),
    ?assertEqual(action, ?RETENTION:class(#{}, (E)#{event_type => <<"message.c2g.action.v1">>})),
    ?assertEqual(rtc, ?RETENTION:class(#{}, (E)#{event_type => <<"rtc.signal.accepted">>})),
    ?assertEqual(message, ?RETENTION:class(#{}, E)),
    %% A request-time stamp travels from a Backend request into library-built events.
    Proof = #{tenant => <<"t">>, actor => 1},
    {ok, Fenced} = imboy_journal_fenced_append:event(
        #{scope => <<"s">>, request_id => <<"r">>, payload => <<"p">>, request_time_ms => 7}, Proof),
    ?assertEqual(7, maps:get(request_time_ms, Fenced)),
    {ok, Unstamped} = imboy_journal_fenced_append:event(
        #{scope => <<"s">>, request_id => <<"r">>, payload => <<"p">>}, Proof),
    ?assertNot(maps:is_key(request_time_ms, Unstamped)),
    Mutation = #{kind => revoke, target => <<"m">>, request_id => <<"r">>, content => <<>>,
                 request_time_ms => 9},
    MutationProof = #{tenant => <<"t">>, actor => 1, subject => 2, device => <<"d">>},
    {ok, MutationEvent} = imboy_journal_c2c_mutation:event(1, Mutation, MutationProof),
    ?assertEqual(9, maps:get(request_time_ms, MutationEvent)),
    ?assertEqual(#{}, ?RETENTION:request_time_field(#{request_time_ms => <<"not an integer">>})).

%%--------------------------------------------------------------------
%% Watermarks, batches, reservation
%%--------------------------------------------------------------------

watermarks_and_batch_sizes_test() ->
    S0 = enabled(#{max_dedup_entries => 20}),
    Levels = [{0, ok, 256}, {13, ok, 256}, {14, notice, 256}, {16, notice, 256}, {17, warning, 1024},
              {19, critical, 1024}, {20, full, 1024}],
    lists:foldl(
        fun({N, Mark, Batch}, Acc) ->
            State = fill(Acc, 100 + N, N - entries(Acc), ?T0 + N, fun event/1),
            ?assertEqual(N, entries(State)),
            ?assertEqual(Mark, maps:get(idempotency_watermark, ?WAL_MACHINE:overview(State))),
            ?assertEqual(Batch, ?RETENTION:limit(State)),
            ?assertMatch([{append, {reclaim_expired_idempotency, Batch}, noreply}],
                         ?WAL_MACHINE:tick(?T0, State#{idem_backfill => #{next => 0, left => 1}})),
            State
        end,
        S0,
        Levels
    ),
    ?assertEqual(#{untimed_appends => 20},
                 counters(fill(S0, 100, 20, ?T0, fun event/1))).

critical_watermark_reclaims_inline_before_the_capacity_gate_test() ->
    S0 = enabled(#{max_dedup_entries => 20}),
    T = ?T0 + 1000,
    %% Nineteen entries, all long expired and reclaimed.
    S1 = fill(S0, 11, 19, T, fun(N) -> timed(N, T) end),
    S2 = checkpoint(S1, <<"partition-1">>, 19, T + 10, 40),
    ?assertEqual(critical, maps:get(idempotency_watermark, ?WAL_MACHINE:overview(S2))),
    Due = ?WAL_MACHINE:overview(S2#{idem_reclaim_floor => ?DUE(T)}),
    ?assertEqual(19, maps:get(reclaimable_idempotency, Due)),
    ?assertEqual(false, maps:get(reclaimable_count_capped, Due)),
    %% No tick ran. The append itself frees the expired entries and then commits.
    {S3, {ok, committed, <<"event-20">>, _, _}} = run(?META(41, ?DUE(T)), {append, event(20)}, S2),
    ?assertEqual(1, entries(S3)),
    ?assertEqual(19, counter(idempotency_reclaimed, S3)),
    ?assertEqual(?DUE(T), maps:get(idem_reclaim_floor, S3)),
    %% Eighteen fresh entries next to the one just committed: nothing is due, so the
    %% inline step frees nothing and no unexpired entry is evicted to make room.
    S4 = fill(S3, 50, 18, ?DUE(T) + 1, fun(N) -> event(N + 100) end),
    ?assertEqual(19, entries(S4)),
    ?assertEqual(critical, maps:get(idempotency_watermark, ?WAL_MACHINE:overview(S4))),
    {S5, {ok, committed, <<"event-39">>, _, _}} = run(?META(80, ?DUE(T) + 2), {append, event(39)}, S4),
    ?assertEqual(20, entries(S5)),
    ?assertEqual(19, counter(idempotency_reclaimed, S5)),
    {S6, {error, dedup_capacity_exceeded}} = run(?META(81, ?DUE(T) + 2), {append, event(40)}, S5),
    ?assertEqual(20, entries(S6)),
    ?assertEqual(#{idempotency_reclaimed => 19, untimed_appends => 21, dedup_rejected => 1,
                  dedup_rejected_by_class => #{message => 1}}, counters(S6)),
    %% An accepted event is still answered from its tombstone at 100%.
    {_, {ok, duplicate, <<"event-102">>, <<"partition-1">>, 21}} =
        run(?META(82, ?DUE(T) + 2), {append, event(102)}, S6).

%% A request the wall refused was never stored. Retried inside its horizon once
%% capacity is back it commits exactly once; a further retry is a duplicate; after
%% the horizon it is refused as expired like any other old request.
refused_request_commits_once_when_capacity_returns_test() ->
    S0 = enabled(#{max_dedup_entries => 2}),
    T = ?T0 + 1000,
    S2 = fill(S0, 11, 2, T, fun(N) -> timed(N, T) end),
    %% Refused more than a margin after the table filled, so that the two stored
    %% entries retire while this request is still inside its own horizon.
    Refused = timed(3, T + 10000),
    {S3, {error, dedup_capacity_exceeded}} = run(?META(13, T + 10000), {append, Refused}, S2),
    ?assertEqual(2, entries(S3)),
    ?assertNot(maps:is_key(<<"event-3">>, maps:get(event_ids, S3, #{}))),
    ?assertEqual(#{dedup_rejected => 1, dedup_rejected_by_class => #{message => 1}}, counters(S3)),
    %% Still full: the retry is refused again and still leaves nothing behind.
    {S3b, {error, dedup_capacity_exceeded}} =
        run(?META(14, T + 10001), {append, Refused}, S3),
    ?assertEqual(2, entries(S3b)),
    ?assertEqual(2, maps:get(dedup_rejected, counters(S3b))),
    S4 = checkpoint(S3b, <<"partition-1">>, 2, T + 10, 15),
    {S5, {ok, 2}} = run(?META(16, ?DUE(T)), reclaim(256), S4),
    ?assertEqual(0, entries(S5)),
    {S6, {ok, committed, <<"event-3">>, <<"partition-1">>, 3}} =
        run(?META(17, ?DUE(T)), {append, Refused}, S5),
    ?assertEqual(1, entries(S6)),
    ?assertEqual(2, counter(idempotency_reclaimed, S6)),
    ?assertEqual(0, counter(request_expired, S6)),
    {S7, {ok, duplicate, <<"event-3">>, <<"partition-1">>, 3}} =
        run(?META(18, ?DUE(T)), {append, Refused}, S6),
    ?assertEqual(1, entries(S7)),
    %% Once its tombstone is retired the same retry is an old request.
    S8 = checkpoint(S7, <<"partition-1">>, 3, ?DUE(T) + 10, 19),
    T9 = ?DUE(T) + ?HORIZON + ?MARGIN,
    {S9, {ok, 1}} = run(?META(20, T9), reclaim(256), S8),
    ?assertEqual(0, entries(S9)),
    {S10, {error, request_expired}} = run(?META(21, T9), {append, Refused}, S9),
    ?assertEqual(0, entries(S10)),
    ?assertEqual(1, counter(request_expired, S10)),
    ?assertEqual(3, counter(idempotency_reclaimed, S10)).

reserved_headroom_stays_open_for_chat_only_test() ->
    Policy = #{reserve_entries => 2, reserve_classes => [message]},
    S0 = enabled(#{max_dedup_entries => 10}, Policy),
    T = ?T0 + 1000,
    S8 = fill(S0, 11, 8, T, fun(N) -> timed(N, T) end),
    %% 8 of 10: the reserve is closed to every class but the listed ones.
    {ok, Notice} = imboy_journal_recipient:event(<<"t">>, 42, <<"source-1">>, <<"payload">>),
    {S9, {error, dedup_capacity_exceeded}} =
        run(?META(30, T), {append_recipient, <<"t">>, 42, <<"source-1">>, Notice}, S8),
    ?assertEqual(#{notice => 1}, maps:get(dedup_rejected_by_class, counters(S9))),
    {S10, {ok, committed, _, _, 9}} = run(?META(31, T), {append, timed(9, T)}, S9),
    {S11, {ok, committed, _, _, 10}} = run(?META(32, T), {append, timed(10, T)}, S10),
    {S12, {error, dedup_capacity_exceeded}} = run(?META(33, T), {append, timed(11, T)}, S11),
    ?assertEqual(2, maps:get(dedup_rejected, counters(S12))),
    {_, {ok, duplicate, <<"event-9">>, <<"partition-1">>, 9}} = run(?META(34, T), {append, timed(9, T)}, S12).

%%--------------------------------------------------------------------
%% Leader clock steps
%%--------------------------------------------------------------------

leader_clock_regression_deletes_nothing_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0 + 1000,
    S4 = fill(S0, 11, 4, T, fun event/1),
    S5 = checkpoint(S4, <<"partition-1">>, 4, T + 10, 20),
    Due = ?DUE(T),
    {S6, {ok, 2}} = run(?META(21, Due), reclaim(2), S5),
    ?assertEqual(Due, maps:get(idem_reclaim_floor, S6)),
    %% More than the tolerance behind replicated time: skip and count.
    {S7, {ok, 0}} = run(?META(22, Due - 10001), reclaim(256), S6),
    ?assertEqual(2, entries(S7)),
    ?assertEqual(1, counter(clock_regression, S7)),
    ?assertEqual(Due, maps:get(idem_reclaim_floor, S7)),
    %% Within the tolerance the monotonic time decides and the floor never goes back.
    {S8, {ok, 2}} = run(?META(23, Due - 10000), reclaim(256), S7),
    ?assertEqual(0, entries(S8)),
    ?assertEqual(Due, maps:get(idem_reclaim_floor, S8)),
    ?assertEqual(1, counter(clock_regression, S8)),
    ?assertEqual([], ?WAL_MACHINE:tick(Due + ?HOUR, S8)).

%%--------------------------------------------------------------------
%% Delete witnesses
%%--------------------------------------------------------------------

witness_waits_for_its_source_body_and_for_live_delete_events_test() ->
    S0 = enabled(#{max_dedup_entries => 10}),
    T = ?T0,
    Source = <<"c2c:1:2">>,
    Key = {<<"t">>, 1, Source, <<"m1">>},
    S1 = S0#{
        delete_source_witnesses => #{Key => {1, 3, 5, T}},
        idem_expiry => gb_sets:singleton({T + ?HORIZON + ?MARGIN, witness, Key})
    },
    Reclaim = fun(State, Index, Time) -> run(?META(Index, Time), reclaim(256), State) end,
    %% Source body still retained by the projector.
    {S2, {ok, 0}} = Reclaim(S1#{reclaimed_through => #{Source => 2}}, 11, T + ?HORIZON + ?MARGIN),
    ?assertEqual(1, counter(reclaim_skipped_body_live, S2)),
    %% Source body reclaimed, but a live delete event still references the witness.
    Referenced = (S2#{reclaimed_through => #{Source => 3}})#{
        witness_refs => #{Key => 1},
        idem_delete_refs => #{<<"s2cdel:1">> => Key}
    },
    {S3, {ok, 0}} = Reclaim(Referenced, 12, T + 2 * ?HORIZON + ?MARGIN),
    ?assertEqual(1, counter(reclaim_skipped_witness_referenced, S3)),
    ?assert(maps:is_key(Key, maps:get(delete_source_witnesses, S3))),
    %% The delete body is reclaimed: the reference is released and the witness may go.
    S4 = ?RETENTION:release_witnesses(#{Key => 1}, #{}, S3),
    ?assertEqual(#{}, maps:get(witness_refs, S4)),
    ?assertNot(maps:is_key(idem_delete_refs, S4)),
    {S5, {ok, 1}} = Reclaim(S4, 13, T + 3 * ?HORIZON + ?MARGIN),
    ?assertEqual(#{}, maps:get(delete_source_witnesses, S5)),
    ?assertEqual(1, counter(delete_witnesses_reclaimed, S5)),
    %% Re-releasing the same reference changes nothing.
    ?assertEqual(S5, ?RETENTION:release_witnesses(#{Key => 1}, #{}, S5)).

%% The C2C lane through the commands the public API sends, with no state built
%% by hand. A message creates its tombstone, its source witness and its wire
%% alias; a delete takes a reference on the witness. Each record retires only
%% once its own conditions hold, and afterwards nothing can revive the message
%% or authorise another delete for it.
c2c_message_witness_and_delete_retire_in_order_test() ->
    Tenant = <<"t">>, P = <<"c2c:11:12">>,
    S0 = enabled(#{}),
    T0 = ?T0 + 1000,
    {S1, {ok, _}} = run(?META(1, T0), {activate_partition_cutover, P, Tenant, 1, 1, 1, 0}, S0),
    Sender = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"s">>, subject => 12},
    {S2, {ok, Versions}} = run(?META(2, T0), {ensure_lease_versions, c2c_send, Sender}, S1),
    At = fun(Time) -> Sender#{aud => c2c_send, issued_at_ms => Time, expires_at_ms => Time + 1000,
                              versions => Versions} end,
    %% A canonical envelope: the witness is only made for the derived event id.
    Message = fun(Target) ->
                     Id = <<"c2c:11:1:d:", (integer_to_binary(byte_size(Target)))/binary, ":",
                            Target/binary>>,
                     #{event_id => Id, idempotency_key => Id, partition_key => P, schema_version => 1,
                       event_type => <<"message.c2c.accepted">>, producer_id => <<"11">>,
                       request_time_ms => T0,
                       payload => iolist_to_binary(json:encode(#{<<"msg_id">> => Target, <<"from_id">> => 11,
                                                                  <<"to_id">> => 12,
                                                                  <<"sender_did">> => <<"d">>}))}
              end,
    M1 = Message(<<"m1">>), M2 = Message(<<"m2">>),
    I1 = maps:get(event_id, M1), I2 = maps:get(event_id, M2),
    K1 = {Tenant, 1, P, <<"m1">>}, K2 = {Tenant, 1, P, <<"m2">>},
    Send = fun(Meta, Msg, Proof, State) ->
                  run(Meta, {append_if_owner_and_lease, 1, Proof, Msg}, State)
          end,
    {S3, {ok, committed, I1, P, 1}} = Send(?META(3, T0), M1, At(T0), S2),
    {S4, {ok, committed, I2, P, 2}} = Send(?META(4, T0 + 5), M2, At(T0 + 5), S3),
    S5 = checkpoint(S4, P, 2, T0 + 10, 5),
    ?assertEqual([K1, K2], lists:sort(maps:keys(maps:get(delete_source_witnesses, S5)))),
    Links = maps:get(idem_links, S5),
    ?assertEqual(#{wire => {Tenant, 12, <<"m1">>}}, maps:with([wire], maps:get(I1, Links))),
    ?assertEqual(#{wire => {Tenant, 12, <<"m2">>}}, maps:with([wire], maps:get(I2, Links))),
    %% Inside the window an exact retry gets the original receipt.
    {_, {ok, duplicate, I1, P, 1}} = Send(?META(6, T0 + 100), M1, At(T0 + 100), S5),
    %% A delete for m2 once its witness window has passed: the witness is still
    %% there because the source body is, so the delete is accepted and holds it.
    Td = T0 + 2 * (?HORIZON + ?MARGIN),
    Delete = fun(Proof) -> {prepare_s2c_delete, <<"C2C_DEL_EVERYONE">>, 12, <<"m2">>, 1, Proof} end,
    {S6, {ok, Prepared}} = run(?META(7, Td), Delete(At(Td)), S5),
    Append = erlang:append_element(setelement(1, Delete(At(Td)), append_s2c_delete), Prepared),
    {S7, {ok, committed, DelId, DP, 1}} = run(?META(8, Td), Append, S6),
    ?assertEqual(#{DelId => K2}, maps:get(idem_delete_refs, S7)),
    ?assertEqual(#{K2 => 1}, maps:get(witness_refs, S7)),
    S8 = checkpoint(S7, DP, 1, Td + 10, 9),
    %% Everything but the delete tombstone is due, but every body is still inside
    %% its replay window: nothing retires.
    {S9, {ok, 0}} = run(?META(10, Td + 20), reclaim(256), S8),
    ?assertEqual(3, entries(S9)),
    ?assertEqual([K1, K2], lists:sort(maps:keys(maps:get(delete_source_witnesses, S9)))),
    ?assertEqual(0, counter(idempotency_reclaimed, S9)),
    %% The replay window of the source partition passes: both message bodies go.
    Tb = T0 + 10 + ?HOUR + 100,
    {S10, ok, _} = apply_raw(?META(11, Tb), {reclaim_expired_c2c, P}, S9),
    %% m1 retires with its witness and wire alias. m2's tombstone retires too, but
    %% its witness is held by the live delete.
    {S11, {ok, 3}} = run(?META(12, Tb + 1), reclaim(256), S10),
    ?assertEqual([DelId], maps:keys(maps:get(idempotency, S11))),
    ?assertEqual([DelId], maps:keys(maps:get(event_ids, S11))),
    ?assertEqual([K2], lists:sort(maps:keys(maps:get(delete_source_witnesses, S11)))),
    ?assertEqual(#{K2 => 1}, maps:get(witness_refs, S11)),
    ?assertEqual(#{}, maps:get(c2c_wire_ack_targets, S11, #{})),
    ?assertEqual(2, counter(idempotency_reclaimed, S11)),
    ?assertEqual(1, counter(delete_witnesses_reclaimed, S11)),
    ?assert(counter(reclaim_skipped_witness_referenced, S11) >= 1),
    %% m1 can no longer be deleted, and its retry is an old request.
    {_, {error, delete_source_witness_unavailable}} =
        run(?META(13, Tb + 2),
            {prepare_s2c_delete, <<"C2C_DEL_EVERYONE">>, 12, <<"m1">>, 1, At(Tb + 2)}, S11),
    {S12, {error, request_expired}} = Send(?META(14, Tb + 2), M1, At(Tb + 2), S11),
    ?assertEqual(2, maps:get(P, maps:get(partition_seq, S12))),
    %% The delete's replay window passes: its body goes, the reference is released,
    %% and the last witness retires together with the delete's own tombstone.
    Tend = Td + 10 + ?HOUR + 100,
    {S13, ok, _} = apply_raw(?META(15, Tend), {reclaim_expired_group, DP}, S12),
    {S14, {ok, 2}} = run(?META(16, Tend + 1), reclaim(256), S13),
    ?assertEqual(#{}, maps:get(idempotency, S14)),
    ?assertEqual(#{}, maps:get(event_ids, S14)),
    ?assertEqual(#{}, maps:get(delete_source_witnesses, S14)),
    ?assertEqual(#{}, maps:get(c2c_wire_ack_targets, S14, #{})),
    ?assertEqual(#{}, maps:get(idem_links, S14, #{})),
    ?assertNot(maps:is_key(idem_delete_refs, S14)),
    ?assertEqual(#{}, maps:get(witness_refs, S14, #{})),
    ?assertEqual(gb_sets:empty(), maps:get(idem_expiry, S14)),
    ?assertEqual(3, counter(idempotency_reclaimed, S14)),
    ?assertEqual(2, counter(delete_witnesses_reclaimed, S14)),
    %% No witness is left to authorise a delete for either message.
    {_, {error, delete_source_witness_unavailable}} = run(?META(17, Tend + 2), Delete(At(Tend + 2)), S14),
    {_, {error, delete_source_witness_unavailable}} =
        run(?META(18, Tend + 2),
            {prepare_s2c_delete, <<"C2C_DEL_EVERYONE">>, 12, <<"m1">>, 1, At(Tend + 2)}, S14).

%% The C2G lane the same way, through the commands the public API sends: the
%% group message keeps its action target and its source witness, a delete holds
%% the witness, and everything retires in order.
c2g_message_witness_and_delete_retire_in_order_test() ->
    Tenant = <<"t">>, G = 31, E = 1, Id = <<"src">>, U = 11, B = 12,
    GPart = <<"c2g:31">>,
    EvId = <<"c2g:", (binary:encode_hex(crypto:hash(sha256, Id)))/binary>>,
    S0 = enabled(#{}),
    T0 = ?T0 + 1000,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {S1, {ok, _}} = run(?META(1, T0), {activate_group_baseline, G, Tenant, E, 0, #{U => Member, B => Member}}, S0),
    Who = #{tenant => Tenant, actor => U, device => <<"d">>, session => <<"s">>},
    {S2, {ok, Versions}} = run(?META(2, T0), {ensure_lease_versions, session, Who}, S1),
    At = fun(Time) -> Who#{aud => session, issued_at_ms => Time, expires_at_ms => Time + 1000,
                           versions => Versions} end,
    Source = #{event_type => <<"message.c2g.accepted">>, schema_version => 1, partition_key => GPart,
               event_id => EvId, idempotency_key => EvId, producer_id => <<"11">>,
               recipient_uids => [U, B], request_time_ms => T0,
               payload => iolist_to_binary(json:encode(#{<<"msg_id">> => Id, <<"from_id">> => U,
                                                          <<"group_id">> => G, <<"text">> => <<"x">>}))},
    Send = fun(Meta, Proof, State) -> run(Meta, {append_group, G, E, 1, Proof, Source}, State) end,
    {S3, {ok, committed, EvId, GPart, 1}} = Send(?META(3, T0), At(T0), S2),
    S4 = checkpoint(S3, GPart, 1, T0 + 10, 4),
    Key = {Tenant, E, GPart, Id},
    ?assertEqual([Key], maps:keys(maps:get(delete_source_witnesses, S4))),
    ?assertEqual([EvId], maps:keys(maps:get(group_action_targets, S4))),
    {_, {ok, duplicate, EvId, GPart, 1}} = Send(?META(5, T0 + 100), At(T0 + 100), S4),
    Td = T0 + 2 * (?HORIZON + ?MARGIN),
    Delete = fun(Proof) -> {prepare_s2c_delete, <<"C2G_DEL_EVERYONE">>, G, Id, E, Proof} end,
    {S5, {ok, Prepared}} = run(?META(6, Td), Delete(At(Td)), S4),
    Append = erlang:append_element(setelement(1, Delete(At(Td)), append_s2c_delete), Prepared),
    {S6, {ok, committed, DelId, DP, 1}} = run(?META(7, Td), Append, S5),
    ?assertEqual(#{DelId => Key}, maps:get(idem_delete_refs, S6)),
    S7 = checkpoint(S6, DP, 1, Td + 10, 8),
    {S8, {ok, 0}} = run(?META(9, Td + 20), reclaim(256), S7),
    %% The source's replay window passes: its tombstone goes and takes the action
    %% target with it. The witness waits for the live delete.
    Tb = T0 + 10 + ?HOUR + 100,
    {S9, ok, _} = apply_raw(?META(10, Tb), {reclaim_expired_group, GPart}, S8),
    {S10, {ok, 1}} = run(?META(11, Tb + 1), reclaim(256), S9),
    ?assertEqual([DelId], maps:keys(maps:get(idempotency, S10))),
    ?assertEqual(#{}, maps:get(group_action_targets, S10, #{})),
    ?assertEqual([Key], maps:keys(maps:get(delete_source_witnesses, S10))),
    ?assertEqual(1, counter(idempotency_reclaimed, S10)),
    ?assertEqual(0, counter(delete_witnesses_reclaimed, S10)),
    %% Nothing can target the retired source, and its retry is an old request.
    Edit = #{kind => edit, target => EvId, id => <<"edit">>, window_ms => 86400000,
             content => <<"new">>, target_msg_id => Id},
    {ok, ActionEvent} = imboy_journal_group_auth:action_event(G, E, Edit, At(Tb + 2)),
    {_, {error, group_action_target_unavailable}} =
        run(?META(12, Tb + 2), {append_group_action, G, E, Edit, At(Tb + 2), ActionEvent}, S10),
    {_, {error, request_expired}} = Send(?META(13, Tb + 2), At(Tb + 2), S10),
    %% The delete's replay window passes: the delete and the witness retire together.
    Tend = Td + 10 + ?HOUR + 100,
    {S11, ok, _} = apply_raw(?META(14, Tend), {reclaim_expired_group, DP}, S10),
    {S12, {ok, 2}} = run(?META(15, Tend + 1), reclaim(256), S11),
    ?assertEqual(#{}, maps:get(idempotency, S12)),
    ?assertEqual(#{}, maps:get(event_ids, S12)),
    ?assertEqual(#{}, maps:get(delete_source_witnesses, S12)),
    ?assertEqual(gb_sets:empty(), maps:get(idem_expiry, S12)),
    ?assertEqual(2, counter(idempotency_reclaimed, S12)),
    ?assertEqual(1, counter(delete_witnesses_reclaimed, S12)),
    {_, {error, delete_source_witness_unavailable}} = run(?META(16, Tend + 2), Delete(At(Tend + 2)), S12).

%%--------------------------------------------------------------------
%% Revision fences
%%--------------------------------------------------------------------

only_a_resolved_revision_fence_retires_test() ->
    S0 = init(#{}),
    T = <<"tenant">>,
    K = <<"friend:1:2">>,
    Fence = fun(Operation) -> {revision_fence, T, Operation} end,
    {S1, ok} = run(?META(1, ?T0), Fence({prepare, K, 7, <<>>}), S0),
    {S2, {error, revision_fence_pending}} = run(?META(2, ?T0), Fence({retire, K}), S1),
    ?assertEqual(1, maps:get(revision_fence_keys, ?WAL_MACHINE:overview(S2))),
    {S3, ok} = run(?META(3, ?T0), Fence({resolve, K, 7, <<"v">>}), S2),
    {S4, {resolved, 7, <<"v">>}} = run(?META(4, ?T0), Fence({read, K}), S3),
    ?assert(imboy_journal_fenced_append:matches(T, {K, 7, <<"v">>}, maps:get(revision_fences, S3))),
    {S5, ok} = run(?META(5, ?T0), Fence({retire, K}), S4),
    %% A read answers the value itself, or `missing` once the key is gone.
    {S6, missing} = run(?META(6, ?T0), Fence({read, K}), S5),
    ?assertEqual(0, maps:get(revision_fence_keys, ?WAL_MACHINE:overview(S5))),
    %% Retiring an absent key is idempotent, and the old triple no longer matches.
    {S7, ok} = run(?META(7, ?T0), Fence({retire, K}), S6),
    ?assertNot(imboy_journal_fenced_append:matches(T, {K, 7, <<"v">>}, maps:get(revision_fences, S7, #{}))),
    {_, {error, revision_fence_conflict}} = run(?META(8, ?T0), Fence({resolve, K, 7, <<"v">>}), S7),
    %% An invalid key is refused instead of retiring anything.
    {_, {error, invalid_revision_fence}} = run(?META(9, ?T0), Fence({retire, <<>>}), S7),
    %% The retired key behaves like a brand-new one. An old revision cannot pass the
    %% Backend precondition, because reading the key answers `missing`.
    {S8, ok} = run(?META(10, ?T0), Fence({prepare, K, 8, <<>>}), S7),
    {_, {pending, 8}} = run(?META(11, ?T0), Fence({read, K}), S8).

%% Through the append command itself, with the policy enabled: once a resolved
%% fence is retired, a new request that still carries the old revision is refused
%% before anything is appended, and a request with the next revision commits.
retired_fence_refuses_the_command_with_the_old_revision_test() ->
    Tenant = <<"channel-test">>, T = ?T0 + 1000,
    S0 = enabled(#{}),
    Identity = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"session">>},
    {S1, {ok, Versions}} = run(?META(1, T), {ensure_lease_versions, session, Identity}, S0),
    Role = <<"channel-admin:17:11">>, Old = {Role, 1, <<1>>},
    Fence = fun(Operation) -> {revision_fence, Tenant, Operation} end,
    {S2, ok} = run(?META(2, T), Fence({prepare, Role, 1, <<>>}), S1),
    {S3, ok} = run(?META(3, T), Fence({resolve, Role, 1, <<1>>}), S2),
    Request = fun(Id, Head, Revisions) ->
                     #{scope => <<"channel:17">>, request_id => Id, payload => <<"opaque">>,
                       expected_head => Head, expected_revisions => Revisions}
             end,
    Send = fun(Index, Time, Req, State) ->
                  Proof = Identity#{aud => session, versions => Versions, issued_at_ms => Time,
                                    expires_at_ms => Time + 30000},
                  {ok, Event} = imboy_journal_fenced_append:event(Req, Proof),
                  run(?META(Index, Time), {append_fenced_event, Req, Proof, Event}, State)
          end,
    {S4, {ok, committed, _, Part, 1}} = Send(4, T, Request(<<"req1">>, 0, [Old]), S3),
    %% The entity's life ends and its resolved fence is retired.
    {S5, ok} = run(?META(5, T + 1), Fence({retire, Role}), S4),
    %% A new request with the old revision is refused and appends nothing.
    {S6, {error, revision_precondition_failed}} = Send(6, T + 2, Request(<<"req2">>, 1, [Old]), S5),
    ?assertEqual(S5, S6),
    ?assertEqual(1, maps:get(Part, maps:get(partition_seq, S6))),
    %% The next revision is resolved; a request that carries it commits.
    {S7, ok} = run(?META(7, T + 3), Fence({prepare, Role, 2, <<>>}), S6),
    {S8, ok} = run(?META(8, T + 3), Fence({resolve, Role, 2, <<2>>}), S7),
    {_, {ok, committed, _, Part, 2}} = Send(9, T + 4, Request(<<"req3">>, 1, [{Role, 2, <<2>>}]), S8).

revision_fence_watermarks_test() ->
    Cap = imboy_journal_revision_fence:capacity(),
    ?assertEqual(100000, Cap),
    Levels = [{0, ok}, {80 * Cap div 100 - 1, ok}, {80 * Cap div 100, warning}, {Cap - 1, critical}],
    S = lists:foldl(
        fun({N, Mark}, Acc) ->
            State = fill_fences(Acc, N - map_size(maps:get(revision_fences, Acc, #{}))),
            ?assertEqual(Mark, maps:get(revision_fence_watermark, ?WAL_MACHINE:overview(State))),
            State
        end,
        init(#{}),
        Levels
    ),
    Full = fill_fences(S, 1),
    ?assertEqual(full, maps:get(revision_fence_watermark, ?WAL_MACHINE:overview(Full))),
    %% At the cap a new key is refused; nothing is evicted for it.
    {_, {error, revision_fence_capacity_exceeded}} =
        run(?META(900, ?T0), {revision_fence, <<"tenant">>, {prepare, <<"last">>, 1, <<>>}}, Full).

%%--------------------------------------------------------------------
%% Old logs and old snapshots
%%--------------------------------------------------------------------

old_log_entries_and_old_snapshots_add_no_new_state_test() ->
    %% A v58 log entry replayed by v60 code must produce exactly the v58 state.
    S0 = init(#{max_dedup_entries => 1}),
    Old = #{index => 1, term => 1, system_time => ?T0, machine_version => 58},
    {S1, {ok, committed, _, _, 1}} = ?WAL_MACHINE:apply(Old, {append, event(1)}, S0),
    ?assertNot(maps:is_key(capacity_counters, S1)),
    ?assertNot(maps:is_key(idem_expiry, S1)),
    ?assertNot(maps:is_key(idem_delete_refs, S1)),
    {S2, {error, dedup_capacity_exceeded}} =
        ?WAL_MACHINE:apply(Old#{index := 2, system_time := ?T0 + ?HOUR}, {append, event(2)}, S1),
    ?assertEqual(S1, S2),
    %% v60 reads that state, reports the wall, and reclaims nothing until told to.
    ?assertEqual(full, maps:get(idempotency_watermark, ?WAL_MACHINE:overview(S2))),
    ?assertEqual(false, maps:get(retention_enabled, ?WAL_MACHINE:overview(S2))),
    ?assertEqual([], ?WAL_MACHINE:tick(?T0 + 48 * ?HOUR, S2)),
    {S3, {ok, 0}} = run(?META(3, ?T0 + 48 * ?HOUR), reclaim(256), S2),
    ?assertEqual(S2, S3).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

init(Conf) ->
    ?WAL_MACHINE:init(maps:merge(#{name => retention, required_consumers => [<<"pg">>]}, Conf)).

horizons(Overrides) ->
    maps:merge(
        #{ack => ?HORIZON, action => ?HORIZON, cs => 2 * ?HORIZON, delete => ?HORIZON,
          enterprise => ?HORIZON, fenced => 2 * ?HORIZON, legacy => 2 * ?HORIZON,
          message => ?HORIZON, mutation => ?HORIZON, notice => ?HORIZON},
        Overrides
    ).

policy(Overrides) ->
    maps:merge(
        #{enabled => true, horizons_ms => horizons(#{}), margin_ms => ?MARGIN,
          future_skew_ms => 1000, clock_tolerance_ms => 10000, untimed => allow,
          reserve_entries => 0, reserve_classes => [], witness_retention_ms => ?HORIZON + ?MARGIN},
        Overrides
    ).

%% Enable the policy and run the (empty) backfill pass to completion.
enabled(Conf) ->
    enabled(Conf, #{}).

enabled(Conf, Overrides) ->
    S0 = init(Conf),
    {S1, ok} = run(?META(1, ?T0 - ?HOUR), {set_retention_policy, policy(Overrides)}, S0),
    finish_backfill(S1, ?T0 - ?HOUR + 1, 2).

finish_backfill(State, Time, Index) ->
    finish_backfill(State, Time, Index, 0).

finish_backfill(_State, _Time, _Index, 70) ->
    error(backfill_did_not_finish);
finish_backfill(State, _Time, _Index, _Done) when not is_map_key(idem_backfill, State) ->
    State;
finish_backfill(State, Time, Index, Done) ->
    {Next, {ok, 0}} = run(?META(Index, Time), reclaim(256), State),
    finish_backfill(Next, Time, Index + 1, Done + 1).

reclaim(Limit) ->
    {reclaim_expired_idempotency, Limit}.

meta(Index, Time) ->
    #{index => Index, term => 1, system_time => Time, machine_version => ?WAL_MACHINE:version()}.

run(Meta, Command, State) ->
    case ?WAL_MACHINE:apply(Meta, Command, State) of
        {Next, Reply} -> {Next, Reply};
        {Next, Reply, _Effects} -> {Next, Reply}
    end.

apply_raw(Meta, Command, State) ->
    ?WAL_MACHINE:apply(Meta, Command, State).

checkpoint(State, Partition, Through, Time, Index) ->
    {Next, {ok, checkpointed, Through}} =
        run(?META(Index, Time), {checkpoint, <<"pg">>, Partition, Through}, State),
    Next.

fill(State, FirstIndex, Count, Time, Maker) ->
    fill(State, FirstIndex, Count, Time, Maker, entries(State)).

fill(State, _FirstIndex, 0, _Time, _Maker, _Base) ->
    State;
fill(State, FirstIndex, Count, Time, Maker, Base) ->
    N = Base + 1,
    {Next, {ok, committed, _, _, _}} = run(?META(FirstIndex, Time), {append, Maker(N)}, State),
    fill(Next, FirstIndex + 1, Count - 1, Time, Maker, N).

fill_fences(State, 0) ->
    State;
fill_fences(State, Count) ->
    Base = map_size(maps:get(revision_fences, State, #{})),
    Key = iolist_to_binary(["key-", integer_to_binary(Base)]),
    {Next, ok} = run(?META(Base, ?T0), {revision_fence, <<"tenant">>, {prepare, Key, 1, <<>>}}, State),
    fill_fences(Next, Count - 1).

entries(State) ->
    map_size(maps:get(idempotency, State)).

counter(Name, State) ->
    maps:get(Name, maps:get(capacity_counters, State, #{}), 0).

counters(State) ->
    maps:get(capacity_counters, State, #{}).

event(N) ->
    base(N).

timed(N, Requested) ->
    (base(N))#{request_time_ms => Requested}.

base(N) ->
    Id = iolist_to_binary(["event-", integer_to_binary(N)]),
    #{
        event_id => Id,
        idempotency_key => Id,
        partition_key => <<"partition-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
