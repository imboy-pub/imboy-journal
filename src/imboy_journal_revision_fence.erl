-module(imboy_journal_revision_fence).
-moduledoc "Tenant-scoped revision fences for externally resolved state transitions.".
-export([apply/3]).

-define(MAX_KEYS, 100000).
-define(MAX_REVISION, 16#7fffffffffffffff).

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
