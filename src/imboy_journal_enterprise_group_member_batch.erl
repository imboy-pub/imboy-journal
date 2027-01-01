-module(imboy_journal_enterprise_group_member_batch).
-moduledoc "Pure ordered batch planner for a separately authenticated enterprise system group mutation.".

%% This module grants no authority and performs no Ra/PG write. The typed V68
%% caller must validate principal/credential, tenant, group/epoch, owner binding,
%% scoped parent hold, entitlement revision and operation receipt before plan/7.
%% Publish none of the returned provisional state unless EVERY typed control
%% append and final batch receipt succeeds inside one Ra apply.
-export([plan/7, snapshot/3]).

-define(MAX_INT, 16#7fffffffffffffff).
-define(MAX_BATCH, 200).
-define(MAX_RETAINED_PER_GROUP, 5000).
-define(MAX_RETAINED_GLOBAL, 100000).

-type uid() :: pos_integer().
-type member() :: #{version := pos_integer(), status := active | revoked,
    muted_until_ms := non_neg_integer()}.
-type role() :: {pos_integer(), 1..5}.
-type expected() :: absent | {active, pos_integer(), 1..5} | {revoked, pos_integer()}.
-type operation() :: add | remove | roles.
-type target() :: uid() | {uid(), 1..4}.
-type limits() :: #{max_active := pos_integer(), max_retained := pos_integer(),
    max_global_retained := pos_integer(), global_retained := non_neg_integer()}.

%% Targets retain normalized existing API item order, including duplicate role
%% assignments and external aliases mapping to one UID. Expected is the exact
%% *initial* target set/snapshot, never a caller guess for intermediate ranks.
-spec plan(uid(), operation(), [target()], #{uid() => expected()},
    #{uid() => member()}, #{uid() => role()}, limits()) ->
    {ok, map()} | {error, atom()}.
plan(Owner, Op, Targets, Expected, Members, Roles, Limits)
    when is_list(Targets), length(Targets) > 0, length(Targets) =< ?MAX_BATCH,
         is_map(Expected), is_map(Members), is_map(Roles), is_map(Limits) ->
    case valid_request(Owner, Op, Targets, Expected) of
        false -> {error, invalid_system_member_batch};
        true ->
            case roster(Owner, Members, Roles, Limits) of
                {ok, Counts} ->
                    case expected_matches(Op, Targets, Expected, Members, Roles) of
                        true ->
                            Acc = Counts#{members => Members, roles => Roles,
                                effects => [], changed => 0, unchanged => 0, item_index => 0},
                            finish(fold(Owner, Op, Targets, Limits, Acc));
                        false -> {error, system_member_snapshot_changed}
                    end;
                {error, _} = Error -> Error
            end
    end;
plan(_, _, _, _, _, _, _) ->
    {error, invalid_system_member_batch}.

valid_request(Owner, Op, Targets, Expected) ->
    positive(Owner) andalso
        (Op =:= add orelse Op =:= remove orelse Op =:= roles) andalso
        lists:all(fun(T) -> valid_target(Op, T) end, Targets) andalso
        lists:sort(maps:keys(Expected)) =:=
            lists:usort([target_uid(Op, T) || T <- Targets]).

valid_target(roles, {Uid, Rank}) ->
    positive(Uid) andalso is_integer(Rank) andalso Rank >= 1 andalso Rank =< 4;
valid_target(roles, _) -> false;
valid_target(Op, Uid) when Op =:= add; Op =:= remove -> positive(Uid);
valid_target(_, _) -> false.

target_uid(roles, {Uid, _}) -> Uid;
target_uid(_, Uid) -> Uid.

roster(Owner, Members, Roles, #{max_active := MaxActive, max_retained := MaxRetained,
        max_global_retained := MaxGlobal, global_retained := Global})
    when is_integer(MaxActive), MaxActive > 0, MaxActive =< ?MAX_RETAINED_PER_GROUP,
         is_integer(MaxRetained), MaxRetained > 0, MaxRetained =< ?MAX_RETAINED_PER_GROUP,
         is_integer(MaxGlobal), MaxGlobal > 0, MaxGlobal =< ?MAX_RETAINED_GLOBAL,
         is_integer(Global), Global >= 0, Global =< ?MAX_RETAINED_GLOBAL,
         map_size(Members) =< ?MAX_RETAINED_PER_GROUP, Global >= map_size(Members) ->
    case maps:fold(fun(Uid, M, Acc) -> count_roster(Uid, M, Roles, Acc) end,
            {ok, 0, []}, Members) of
        {ok, Active, [Owner]} ->
            {ok, #{active_count => Active, retained_count => map_size(Members),
                global_retained => Global}};
        _ -> {error, system_member_roster_inconsistent}
    end;
roster(_, _, _, _) -> {error, invalid_system_member_limits}.

count_roster(Uid, Member, Roles, {ok, Active, Owners}) ->
    case positive(Uid) andalso valid_member(Member) of
        true ->
            case Member of
                #{status := active, version := V} ->
                    case maps:get(Uid, Roles, undefined) of
                        {V, Rank} when is_integer(Rank), Rank >= 1, Rank =< 5 ->
                            NewOwners = case Rank of 5 -> [Uid | Owners]; _ -> Owners end,
                            {ok, Active + 1, NewOwners};
                        _ -> error
                    end;
                #{status := revoked} -> {ok, Active, Owners}
            end;
        false -> error
    end;
count_roster(_, _, _, error) -> error.

valid_member(#{version := V, status := Status, muted_until_ms := Muted} = M) ->
    map_size(M) =:= 3 andalso positive(V) andalso
        (Status =:= active orelse Status =:= revoked) andalso
        is_integer(Muted) andalso Muted >= 0 andalso Muted =< ?MAX_INT;
valid_member(_) -> false.

%% Effective rank of a revoked member is deliberately not returned; historical
%% stale role binding never authorizes a new tenure.
-spec snapshot(uid(), #{uid() => member()}, #{uid() => role()}) ->
    expected() | invalid.
snapshot(Uid, Members, Roles) ->
    case maps:find(Uid, Members) of
        error -> absent;
        {ok, #{status := revoked, version := V}} -> {revoked, V};
        {ok, #{status := active, version := V}} ->
            case maps:get(Uid, Roles, undefined) of
                {V, Rank} when is_integer(Rank), Rank >= 1, Rank =< 5 -> {active, V, Rank};
                _ -> invalid
            end;
        _ -> invalid
    end.

expected_matches(Op, Targets, Expected, Members, Roles) ->
    lists:all(fun(T) ->
        Uid = target_uid(Op, T),
        Actual = snapshot(Uid, Members, Roles),
        Actual =/= invalid andalso Actual =:= maps:get(Uid, Expected)
    end, Targets).

fold(_, _, [], _, Acc) -> {ok, Acc};
fold(Owner, Op, [T | Rest], Limits, Acc) ->
    Uid = target_uid(Op, T),
    case step(Owner, Op, T, Limits, Acc) of
        {ok, Kind, Next} ->
            Before = snapshot(Uid, maps:get(members, Acc), maps:get(roles, Acc)),
            After = snapshot(Uid, maps:get(members, Next), maps:get(roles, Next)),
            Changed = Before =/= After,
            Ordinal = maps:get(item_index, Acc) + 1,
            Effect = #{uid => Uid, ordinal => Ordinal, kind => Kind, before => Before,
                'after' => After, changed => Changed},
            Updated = case Changed of
                true -> Next#{changed := maps:get(changed, Next) + 1};
                false -> Next#{unchanged := maps:get(unchanged, Next) + 1}
            end,
            fold(Owner, Op, Rest, Limits,
                Updated#{effects := [Effect | maps:get(effects, Updated)], item_index := Ordinal});
        {error, _} = Error -> Error
    end.

%% No partial Acc escapes on any error: caller receives only a reason.
step(Owner, remove, Owner, _, _) -> {error, system_member_owner_invariant};
step(Owner, roles, {Owner, _}, _, _) -> {error, system_member_owner_invariant};
step(_, add, Uid, Limits, Acc) ->
    case current(Uid, Acc) of
        {active, _, _} -> {ok, already_member, Acc};
        absent -> admit(Uid, 1, true, Limits, Acc);
        {revoked, V} when V < ?MAX_INT -> admit(Uid, V + 1, false, Limits, Acc);
        {revoked, _} -> {error, system_member_version_exhausted};
        _ -> {error, system_member_roster_inconsistent}
    end;
step(_, remove, Uid, _, Acc) ->
    case current(Uid, Acc) of
        {active, V, _} when V < ?MAX_INT ->
            Members = maps:get(members, Acc),
            Roles = maps:get(roles, Acc),
            New = #{version => V + 1, status => revoked, muted_until_ms => 0},
            {ok, revoke, Acc#{members := Members#{Uid := New},
                roles := maps:remove(Uid, Roles),
                active_count := maps:get(active_count, Acc) - 1}};
        {active, _, _} -> {error, system_member_version_exhausted};
        {revoked, _} -> {ok, already_absent, Acc};
        absent -> {ok, already_absent, Acc};
        _ -> {error, system_member_roster_inconsistent}
    end;
step(_, roles, {Uid, Rank}, _, Acc) ->
    case current(Uid, Acc) of
        {active, _, Rank} -> {ok, role_unchanged, Acc};
        {active, V, Current} when Current < 5 ->
            Roles = maps:get(roles, Acc),
            {ok, role_changed, Acc#{roles := Roles#{Uid := {V, Rank}}}};
        {active, _, _} -> {error, system_member_owner_invariant};
        _ -> {error, system_member_not_active}
    end.

admit(Uid, Version, NewRetained, Limits, Acc) ->
    Active = maps:get(active_count, Acc),
    Retained = maps:get(retained_count, Acc),
    Global = maps:get(global_retained, Acc),
    Inc = case NewRetained of true -> 1; false -> 0 end,
    Fits = Active < maps:get(max_active, Limits) andalso
        (not NewRetained orelse (Retained < maps:get(max_retained, Limits)
            andalso Global < maps:get(max_global_retained, Limits))),
    case Fits of
        false -> {error, system_member_capacity_exceeded};
        true ->
            Members = maps:get(members, Acc),
            Roles = maps:get(roles, Acc),
            Member = #{version => Version, status => active, muted_until_ms => 0},
            Kind = case NewRetained of true -> admit; false -> rejoin end,
            {ok, Kind, Acc#{members := Members#{Uid => Member},
                roles := Roles#{Uid => {Version, 1}},
                active_count := Active + 1, retained_count := Retained + Inc,
                global_retained := Global + Inc}}
    end.

current(Uid, Acc) -> snapshot(Uid, maps:get(members, Acc), maps:get(roles, Acc)).

finish({ok, Acc}) ->
    {ok, maps:remove(item_index, Acc#{effects := lists:reverse(maps:get(effects, Acc))})};
finish({error, _} = Error) -> Error.

positive(Value) -> is_integer(Value) andalso Value > 0 andalso Value =< ?MAX_INT.
