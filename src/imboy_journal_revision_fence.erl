-module(imboy_journal_revision_fence).
-moduledoc "Tenant-scoped revision fences for externally resolved state transitions.".
-export([apply/3, capacity/0, valid_expected/1, matches_expected/3, expected_digest/1]).

-define(MAX_KEYS, 100000).
-define(MAX_REVISION, 16#7fffffffffffffff).

-spec capacity() -> pos_integer().
capacity() ->
    ?MAX_KEYS.

%% ADR-0006 R1/R2: only a resolved fence may retire, and only on an explicit
%% command from the owner of the entity's lifecycle. A pending fence must stay so
%% that a late resolve still finds it. Revisions come from a PostgreSQL sequence
%% and are never reused, so a retired key cannot revive an old revision.
apply(Tenant, {retire, Key}, State) when is_binary(Tenant), byte_size(Tenant) > 0,
        byte_size(Tenant) =< 256, is_binary(Key), byte_size(Key) > 0, byte_size(Key) =< 256 ->
    Fences = maps:get(revision_fences, State, #{}),
    case maps:take({Tenant, Key}, Fences) of
        error -> {State, ok};
        {{resolved, _, _}, Remaining} -> {State#{revision_fences => Remaining}, ok};
        {{pending, _}, _} -> {State, {error, revision_fence_pending}};
        _ -> {State, {error, revision_fence_conflict}}
    end;
apply(Tenant, {read, Key}, State) when is_binary(Tenant), byte_size(Tenant) > 0,
        byte_size(Tenant) =< 256, is_binary(Key), byte_size(Key) > 0, byte_size(Key) =< 256 ->
    Fences = maps:get(revision_fences, State, #{}),
    {State, maps:get({Tenant, Key}, Fences, missing)};
apply(Tenant, {read_many, Keys}, State) when is_binary(Tenant), byte_size(Tenant) > 0,
        byte_size(Tenant) =< 256, is_list(Keys), Keys =/= [], length(Keys) =< 16 ->
    case lists:all(fun valid_key/1, Keys) of
        true ->
            Fences = maps:get(revision_fences, State, #{}),
            {State, {ok, maps:from_list([{Key, maps:get({Tenant, Key}, Fences, missing)} || Key <- Keys])}};
        false -> {State, {error, invalid_revision_fence}}
    end;
apply(Tenant, {Operation, Key, Revision, Value}, State)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 256,
         is_binary(Key), byte_size(Key) > 0, byte_size(Key) =< 256,
         is_integer(Revision), Revision > 0, Revision =< ?MAX_REVISION,
         is_binary(Value), byte_size(Value) =< 256 ->
    Fences = maps:get(revision_fences, State, #{}),
    Id = {Tenant, Key},
    Current = maps:get(Id, Fences, missing),
    case transition(Operation, Revision, Value, Current, map_size(Fences)) of
        {ok, Current} -> {State, ok};
        {ok, Next} -> {State#{revision_fences => Fences#{Id => Next}}, ok};
        {error, _} = Error -> {State, Error}
    end;
apply(_, _, State) ->
    {State, {error, invalid_revision_fence}}.

valid_key(Key) ->
    is_binary(Key) andalso byte_size(Key) > 0 andalso byte_size(Key) =< 256.

transition(prepare, Revision, <<>>, {pending, Revision} = Current, _) ->
    {ok, Current};
transition(prepare, Revision, <<>>, {resolved, Previous, _}, _) when Revision > Previous ->
    {ok, {pending, Revision}};
transition(prepare, Revision, <<>>, missing, Size) when Size < ?MAX_KEYS ->
    {ok, {pending, Revision}};
transition(prepare, _, <<>>, missing, _) ->
    {error, revision_fence_capacity_exceeded};
transition(resolve, Revision, Value, {pending, Revision}, _) ->
    {ok, {resolved, Revision, Value}};
transition(resolve, Revision, Value, {resolved, Revision, Value} = Current, _) ->
    {ok, Current};
transition(_, _, _, _, _) ->
    {error, revision_fence_conflict}.


%% Generic atomic append preconditions. Bounded, nonempty, exact keys with
%% no ambiguous duplicates; callers own the business meaning of each key.
-spec valid_expected(term()) -> boolean().
valid_expected(Rs) when is_list(Rs), Rs=/=[], length(Rs)=<16 ->
    lists:all(fun
        ({K,R,V}) when is_integer(R), R>0, R=< ?MAX_REVISION,
                       is_binary(V), byte_size(V)=<256 -> valid_key(K);
        (_) -> false
    end,Rs) andalso length(lists:usort([K||{K,_,_}<-Rs]))=:=length(Rs);
valid_expected(_) -> false.

-spec matches_expected(binary(), list(), map()) -> boolean().
matches_expected(Tenant,Rs,State) ->
    valid_expected(Rs) andalso lists:all(fun(R)->
        imboy_journal_fenced_append:matches(Tenant,R,maps:get(revision_fences,State,#{}))
    end,Rs).

-spec expected_digest(list()) -> binary().
expected_digest(Rs) ->
    crypto:hash(sha256,term_to_binary(lists:sort(Rs),[deterministic,{minor_version,2}])).
