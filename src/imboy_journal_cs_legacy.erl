-module(imboy_journal_cs_legacy).
-moduledoc "Resumable reservation of a conversation's pre-WAL request keys.".
-export([prepare/3, apply/4, authorize/4]).

-define(MAX_BATCH, 128).
-define(MAX_REQUEST, 40).
-define(IS_CUTOVER(Id), (is_binary(Id) andalso byte_size(Id) >= 16 andalso byte_size(Id) =< 64)).

%% The privileged control sends only conversation-scoped digests to Ra.
prepare(Tenant, Scope, Operation) ->
    case valid_scope(Tenant, Scope) of
        true -> prepare_operation(Tenant, Scope, Operation);
        false -> {error, invalid_cs_seed_request}
    end.

prepare_operation(_, _, status) ->
    {ok, status};
prepare_operation(_, _, {begin_seed, Cutover, Expected} = Operation)
    when ?IS_CUTOVER(Cutover), is_integer(Expected), Expected >= 0, Expected =< 16#7fffffffffffffff ->
    {ok, Operation};
prepare_operation(_, _, {finish_seed, Cutover} = Operation) when ?IS_CUTOVER(Cutover) ->
    {ok, Operation};
prepare_operation(Tenant, Scope, {reserve_batch, Cutover, Keys})
    when ?IS_CUTOVER(Cutover), is_list(Keys), Keys =/= [], length(Keys) =< ?MAX_BATCH ->
    case lists:all(fun valid_request/1, Keys) of
        true ->
            Ids = lists:usort([imboy_journal_fenced_append:cs_identity(Tenant, Scope, Key) || Key <- Keys]),
            {ok, {reserve_batch, Cutover, Ids}};
        false -> {error, invalid_cs_seed_request}
    end;
prepare_operation(_, _, _) ->
    {error, invalid_cs_seed_request}.

valid_request(Key) ->
    is_binary(Key) andalso byte_size(Key) > 0 andalso byte_size(Key) =< ?MAX_REQUEST.

valid_scope(Tenant, Scope) ->
    is_binary(Tenant) andalso byte_size(Tenant) > 0 andalso byte_size(Tenant) =< 128
        andalso imboy_journal_fenced_append:valid_cs_scope(Scope).

authorize(Version, _, _, _) when Version < 54 -> ok;
authorize(_, #{tenant := Tenant}, Scope, State) ->
    case current({Tenant, Scope}, State) of
        #{phase := ready} -> ok;
        _ -> {error, cs_seed_not_ready}
    end.

apply(Tenant, Scope, Operation, State) ->
    Key = {Tenant, Scope},
    case valid_scope(Tenant, Scope) of
        true -> transition(Key, Operation, current(Key, State), State);
        false -> {State, {error, invalid_cs_seed_request}}
    end.

transition(_, status, Existing, State) ->
    {State, Existing};
transition(Key, {begin_seed, Cutover, Expected}, missing, State)
    when ?IS_CUTOVER(Cutover), is_integer(Expected), Expected >= 0 ->
    Seeds = maps:get(cs_legacy_seeds, State, #{}),
    case map_size(Seeds) < maps:get(max_partitions, State)
        andalso Expected =< maps:get(max_dedup_entries, State) of
        true ->
            Entry = #{phase => pending, cutover_id => Cutover, expected_count => Expected, reserved_count => 0},
            save(Key, Entry, State);
        false -> {State, {error, cs_seed_capacity}}
    end;
transition(_, {begin_seed, Cutover, Expected},
           #{cutover_id := Cutover, expected_count := Expected} = Existing, State) ->
    {State, Existing};
transition(Key, {reserve_batch, Cutover, Ids}, #{cutover_id := Cutover} = Existing, State)
    when is_list(Ids), Ids =/= [], length(Ids) =< ?MAX_BATCH ->
    case lists:all(fun valid_id/1, Ids) of
        true -> reserve(Key, lists:usort(Ids), Existing, State);
        false -> {State, {error, invalid_cs_seed_request}}
    end;
transition(Key, {finish_seed, Cutover},
           #{cutover_id := Cutover, expected_count := Count, reserved_count := Count} = Existing, State) ->
    save(Key, Existing#{phase := ready}, State);
transition(_, {finish_seed, Cutover}, #{cutover_id := Cutover}, State) ->
    {State, {error, cs_seed_incomplete}};
transition(_, {begin_seed, _, _}, missing, State) ->
    {State, {error, invalid_cs_seed_request}};
transition(_, {reserve_batch, _, _}, missing, State) ->
    {State, {error, cs_seed_not_ready}};
transition(_, {finish_seed, _}, missing, State) ->
    {State, {error, cs_seed_not_ready}};
transition(_, _, _, State) ->
    {State, {error, cs_seed_conflict}}.

reserve({Tenant, Scope} = Key, Ids,
        #{phase := Phase, cutover_id := Cutover, expected_count := Expected, reserved_count := Count} = Entry, State) ->
    Partition = imboy_journal_fenced_append:partition(Tenant, Scope),
    Seen = maps:get(idempotency, State),
    case new_reservations(Ids, Cutover, Partition, Seen, []) of
        [] -> {State, Entry};
        {error, _} = Error -> {State, Error};
        New when Phase =:= pending, Count + length(New) =< Expected ->
            case map_size(Seen) + length(New) =< maps:get(max_dedup_entries, State) of
                true ->
                    Updated = maps:merge(Seen, maps:from_list(New)),
                    save(Key, Entry#{reserved_count := Count + length(New)}, State#{idempotency := Updated});
                false -> {State, {error, cs_seed_capacity}}
            end;
        _ -> {State, {error, cs_seed_conflict}}
    end.

new_reservations([], _, _, _, Acc) ->
    Acc;
new_reservations([Id | Rest], Cutover, Partition, Seen, Acc) ->
    Entry = {Id, {cs_legacy_v54, Cutover}, Partition, 0},
    case maps:get(Id, Seen, missing) of
        Entry -> new_reservations(Rest, Cutover, Partition, Seen, Acc);
        missing -> new_reservations(Rest, Cutover, Partition, Seen, [{Id, Entry} | Acc]);
        _ -> {error, cs_seed_conflict}
    end.

valid_id(<<"fenced-event:", Hex:64/binary>>) ->
    try binary:decode_hex(Hex) of
        Digest -> binary:encode_hex(Digest) =:= Hex
    catch error:badarg -> false end;
valid_id(_) -> false.

current(Key, State) ->
    maps:get(Key, maps:get(cs_legacy_seeds, State, #{}), missing).

save(Key, Entry, State) ->
    Seeds = maps:get(cs_legacy_seeds, State, #{}),
    {State#{cs_legacy_seeds => Seeds#{Key => Entry}}, Entry}.
