%% Internal decision logic only. Never take Evidence from a Ra command.
%% The future verifier must bind PG commit, identity and lease validity to
%% this exact apply index. A leader timestamp cannot prove apply-time validity.
-module(imboy_journal_checkpoint_owner).
-export([transition/4, authorize/4]).
-export_type([evidence/0, identity/0, key/0]).

-type key() :: {binary(), binary()}.
-type identity() :: {binary(), pos_integer(), binary()}.
-type action() :: install | activate | freeze.
-type evidence() :: {verified, pos_integer(), key(), identity(), handoff | active,
                     non_neg_integer(), action() | {checkpoint, non_neg_integer()}}.

-spec transition(map(), {action(), key(), identity()}, evidence() | unavailable, map()) ->
    {map(), ok | {error, atom()}}.
transition(#{index := Index}, {Action, K, Id}, {verified, Index, K, Id, Phase, Prefix, Action}, State)
  when is_integer(Index), Index > 0 ->
    case valid(K, Id, Prefix, State) of
        true -> change(Action, K, Id, Phase, Prefix, State);
        false -> {State, {error, invalid_owner_proof}}
    end;
transition(_, _, _, State) ->
    {State, {error, owner_proof_required}}.

valid({_, <<"rtc:", _/binary>>}, _, _, _) -> false;
valid({Consumer, Partition} = K, {Instance, Epoch, Handoff}, Prefix, State) ->
    is_binary(Consumer) andalso byte_size(Consumer) > 0 andalso
    is_binary(Partition) andalso byte_size(Partition) > 0 andalso byte_size(Partition) =< 256 andalso
    lists:member(Consumer, maps:get(required_consumers, State)) andalso
    is_binary(Instance) andalso byte_size(Instance) > 0 andalso byte_size(Instance) =< 128 andalso
    is_integer(Epoch) andalso Epoch > 0 andalso Epoch =< 16#7fffffffffffffff andalso
    is_binary(Handoff) andalso byte_size(Handoff) > 0 andalso byte_size(Handoff) =< 128 andalso
    is_integer(Prefix) andalso Prefix >= maps:get(K, maps:get(checkpoints, State), 0) andalso
    Prefix =< maps:get(Partition, maps:get(partition_seq, State), 0) andalso
    prefix_valid(K, Prefix, maps:get(checkpoint_owners, State, #{}));
valid(_, _, _, _) -> false.

%% A PG restore behind the last observed prefix is unsafe even if J lags P.
prefix_valid(K, Prefix, Owners) when is_map(Owners) ->
    case maps:find(K, Owners) of
        error -> true;
        {ok, {_, _, Floor}} when is_integer(Floor), Floor >= 0 -> Prefix >= Floor;
        _ -> false
    end;
prefix_valid(_, _, _) -> false.

change(Action, K, Id, Phase, Prefix, State) ->
    Owners = maps:get(checkpoint_owners, State, #{}),
    %% Empty partitions may register before their first append.
    Limit = maps:get(max_partitions, State, 0) * length(maps:get(required_consumers, State)),
    case next(Action, Id, Phase, maps:get(K, Owners, none)) of
        rejected -> {State, {error, owner_transition_rejected}};
        installed when not is_map_key(K, Owners), map_size(Owners) >= Limit ->
            {State, {error, capacity_exceeded}};
        Stage -> {State#{checkpoint_owners => Owners#{K => {Stage, Id, Prefix}}}, ok}
    end.

%% Frozen identities are tombstones: neither retries nor delayed activation
%% may make a previous generation active again, even for the same node name.
next(install, {_, 1, _}, handoff, none) -> installed;
next(install, Id, handoff, {installed, Id, _}) -> installed;
next(install, {_, Next, New}, handoff, {frozen, {_, Prev, Old}, _})
  when Next =:= Prev + 1, New =/= Old -> installed;
next(activate, Id, active, {installed, Id, _}) -> active;
next(activate, Id, active, {active, Id, _}) -> active;
next(freeze, Id, handoff, {installed, Id, _}) -> frozen;
next(freeze, Id, active, {installed, Id, _}) -> frozen;
next(freeze, Id, handoff, {frozen, Id, _}) -> frozen;
next(freeze, Id, active, {active, Id, _}) -> frozen;
next(freeze, Id, active, {frozen, Id, _}) -> frozen;
next(_, _, _, _) -> rejected.

-spec authorize(map(), {key(), identity(), non_neg_integer()}, evidence() | unavailable, map()) ->
    {ok, map()} | {error, atom()}.
authorize(#{index := Index}, {K, Id, Seq}, {verified, Index, K, Id, active, Prefix, {checkpoint, Seq}}, State)
  when is_integer(Index), Index > 0, is_integer(Seq) ->
    case maps:get(checkpoint_owners, State, #{}) of
        #{K := {active, Id, _}} = Owners ->
            case valid(K, Id, Prefix, State) andalso Seq =< Prefix andalso
                 Seq >= maps:get(K, maps:get(checkpoints, State), 0) of
                true -> {ok, State#{checkpoint_owners => Owners#{K => {active, Id, Prefix}}}};
                false -> {error, invalid_checkpoint}
            end;
        _ -> {error, owner_not_active}
    end;
authorize(_, _, _, _) ->
    {error, owner_proof_required}.
