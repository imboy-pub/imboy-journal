-module(imboy_journal_enterprise_group_member_batch_tests).
-include_lib("eunit/include/eunit.hrl").

-define(MOD, imboy_journal_enterprise_group_member_batch).
-define(MAX, 16#7fffffffffffffff).

member(V, Status) -> #{version => V, status => Status, muted_until_ms => 0}.
baseline() -> {#{1 => member(1, active), 2 => member(1, active)},
    #{1 => {1, 5}, 2 => {1, 3}}}.
limits(Members, MaxActive) -> #{max_active => MaxActive, max_retained => 5000,
    max_global_retained => 100000, global_retained => map_size(Members)}.
run(Op, Targets, Expected, Members, Roles, MaxActive) ->
    ?MOD:plan(1, Op, Targets, Expected, Members, Roles, limits(Members, MaxActive)).

add_order_and_idempotent_duplicate_test() ->
    {M, R} = baseline(),
    {ok, #{effects := [E1, E2, E3], members := New, roles := Ranks,
        active_count := 4, changed := 2, unchanged := 1, retained_count := 4}} =
        run(add, [3, 4, 3], #{3 => absent, 4 => absent}, M, R, 4),
    ?assertMatch(#{uid := 3, ordinal := 1, kind := admit, before := absent, 'after' := {active, 1, 1}}, E1),
    ?assertMatch(#{uid := 4, ordinal := 2, kind := admit}, E2),
    ?assertMatch(#{uid := 3, ordinal := 3, kind := already_member, changed := false}, E3),
    ?assertEqual(member(1, active), maps:get(3, New)),
    ?assertEqual({1, 1}, maps:get(4, Ranks)),
    ?assertEqual({1, 3}, maps:get(2, Ranks)).

capacity_second_item_no_partial_result_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, system_member_capacity_exceeded},
        run(add, [3, 4], #{3 => absent, 4 => absent}, M, R, 3)),
    ?assertEqual(absent, ?MOD:snapshot(3, M, R)).

owner_last_item_no_partial_result_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, system_member_owner_invariant},
        run(remove, [2, 1], #{1 => {active, 1, 5}, 2 => {active, 1, 3}}, M, R, 2)),
    ?assertEqual({active, 1, 3}, ?MOD:snapshot(2, M, R)).

role_duplicate_order_previous_rank_test() ->
    {M, R} = baseline(),
    {ok, #{effects := [E1, E2, E3], members := M, roles := Next,
        changed := 2, unchanged := 1}} =
        run(roles, [{2, 1}, {2, 4}, {2, 4}], #{2 => {active, 1, 3}}, M, R, 2),
    ?assertMatch(#{kind := role_changed, before := {active, 1, 3}, 'after' := {active, 1, 1}}, E1),
    ?assertMatch(#{kind := role_changed, before := {active, 1, 1}, 'after' := {active, 1, 4}}, E2),
    ?assertMatch(#{kind := role_unchanged, before := {active, 1, 4}, 'after' := {active, 1, 4}}, E3),
    ?assertEqual({1, 4}, maps:get(2, Next)).

role_absent_and_owner_rejected_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, system_member_not_active},
        run(roles, [{2, 1}, {3, 3}], #{2 => {active, 1, 3}, 3 => absent}, M, R, 3)),
    ?assertEqual({error, system_member_owner_invariant},
        run(roles, [{2, 1}, {1, 4}], #{2 => {active, 1, 3}, 1 => {active, 1, 5}}, M, R, 3)),
    ?assertEqual({error, invalid_system_member_batch},
        run(roles, [{2, 5}], #{2 => {active, 1, 3}}, M, R, 3)).

rejoin_resets_old_role_and_mute_test() ->
    {M0, R0} = baseline(),
    M = M0#{3 => (member(2, revoked))#{muted_until_ms := 99}},
    R = R0#{3 => {1, 4}},
    {ok, #{effects := [E], members := Next, roles := NextRoles,
        active_count := 3, retained_count := 3}} =
        run(add, [3], #{3 => {revoked, 2}}, M, R, 3),
    ?assertMatch(#{kind := rejoin, before := {revoked, 2}, 'after' := {active, 3, 1}}, E),
    ?assertEqual(member(3, active), maps:get(3, Next)),
    ?assertEqual({3, 1}, maps:get(3, NextRoles)).

remove_then_readd_new_tenure_test() ->
    {M, R} = baseline(),
    {ok, #{members := Revoked, roles := Roles, effects := [Removed, Already, Missing],
        changed := 1, unchanged := 2, active_count := 1}} =
        run(remove, [2, 2, 3], #{2 => {active, 1, 3}, 3 => absent}, M, R, 2),
    ?assertMatch(#{kind := revoke, 'after' := {revoked, 2}}, Removed),
    ?assertMatch(#{kind := already_absent, changed := false}, Already),
    ?assertMatch(#{kind := already_absent, before := absent}, Missing),
    ?assertEqual(false, maps:is_key(2, Roles)),
    {ok, #{effects := [Rejoined]}} =
        run(add, [2], #{2 => {revoked, 2}}, Revoked, Roles, 2),
    ?assertMatch(#{kind := rejoin, 'after' := {active, 3, 1}}, Rejoined).

retained_and_global_capacity_test() ->
    {M, R} = baseline(),
    L = limits(M, 4),
    ?assertEqual({error, system_member_capacity_exceeded},
        ?MOD:plan(1, add, [3], #{3 => absent}, M, R, L#{max_retained := 2})),
    ?assertEqual({error, system_member_capacity_exceeded},
        ?MOD:plan(1, add, [3], #{3 => absent}, M, R, L#{max_global_retained := 2})),
    {ok, #{effects := [Already]}} = run(add, [2], #{2 => {active, 1, 3}}, M, R, 2),
    ?assertMatch(#{kind := already_member}, Already).

stale_snapshot_or_extra_target_rejected_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, system_member_snapshot_changed},
        run(remove, [2], #{2 => {active, 2, 3}}, M, R, 2)),
    ?assertEqual({error, system_member_snapshot_changed},
        run(roles, [{2, 4}], #{2 => {active, 1, 1}}, M, R, 2)),
    ?assertEqual({error, invalid_system_member_batch},
        run(remove, [2], #{2 => {active, 1, 3}, 3 => absent}, M, R, 2)).

invalid_roster_owner_or_role_consistency_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, system_member_roster_inconsistent},
        ?MOD:plan(2, add, [3], #{3 => absent}, M, R, limits(M, 3))),
    ?assertEqual({error, system_member_roster_inconsistent},
        run(add, [3], #{3 => absent}, M, R#{2 := {1, 5}}, 3)),
    ?assertEqual({error, system_member_roster_inconsistent},
        run(add, [3], #{3 => absent}, M, maps:remove(2, R), 3)).

version_exhaustion_test() ->
    {M0, R0} = baseline(),
    M = M0#{2 := member(?MAX, active), 3 => member(?MAX, revoked)},
    R = R0#{2 := {?MAX, 3}},
    ?assertEqual({error, system_member_version_exhausted},
        run(remove, [2], #{2 => {active, ?MAX, 3}}, M, R, 3)),
    ?assertEqual({error, system_member_version_exhausted},
        run(add, [3], #{3 => {revoked, ?MAX}}, M, R, 3)).

invalid_shape_and_batch_bound_test() ->
    {M, R} = baseline(),
    ?assertEqual({error, invalid_system_member_batch},
        run(add, [], #{}, M, R, 3)),
    ?assertEqual({error, invalid_system_member_batch},
        run(add, lists:duplicate(201, 3), #{3 => absent}, M, R, 3)),
    ?assertEqual({error, invalid_system_member_batch},
        run(add, [0], #{0 => absent}, M, R, 3)).
