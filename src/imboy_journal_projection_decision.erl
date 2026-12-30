%% A coordinator signs only after reading PG's committed decision.
%% Trust roots are replicated bootstrap data, never command fields.
-module(imboy_journal_projection_decision).
-export([apply/3, validate_publication/3, settle/3]).
-define(OWNER, imboy_journal_checkpoint_owner).
-type outcome() :: {ok, map()} | {advance, map(), binary(), binary(), pos_integer()}
                 | {duplicate, pos_integer()} | {error, atom()}.

%% The publication signature cannot be reused as a checkpoint command.
%% Validate the origin and event, discarding all trial state transitions.
validate_publication(#{machine_version := 66}=M,
    {imboy_publish_v1,D,K,A,{_,_,_,_,_,_,_}=Op,Until}=Payload,
    {Sig,#{projection_authority := {D,Key},projection_deadline := true}=S})
  when is_integer(Until), Until > 0, Until < 1 bsl 63 ->
    case verify(M,Payload,Sig,Key,K,A,Op,S) of
        {advance,_,_,_,_} -> ok;
        _ -> error
    end;
validate_publication(_,_,_) -> error.

%% Caller verifies the committed PG result against the exact pending slot.
settle(M,{imboy_publish_v1,_,K,A,Op,_},S) -> dispatch(M,K,A,Op,S).

-spec apply(map(), term(), map()) -> outcome().
%% Ra system_time is command creation time. It cannot certify time spent in the log.
apply(#{system_time := Ts}=Meta,
      {projection_decision,{imboy_projection_v2,Domain,K,Id,Op,Until}=Payload,Sig},
      #{projection_authority := {Domain,Key},projection_deadline := true}=State)
  when is_integer(Ts), Ts > 0, is_integer(Until), Ts < Until, Until < 1 bsl 63 ->
    verify(Meta,Payload,Sig,Key,K,Id,Op,State);
apply(Meta,{projection_decision,{imboy_projection_v1,Domain,K,Id,Op}=Payload,Sig},
      #{projection_authority := {Domain,Key}}=State)
  when not is_map_key(projection_deadline,State); element(1,Op) =:= install; element(1,Op) =:= freeze ->
    verify(Meta,Payload,Sig,Key,K,Id,Op,State);
apply(_,_,_) ->
    {error,invalid_projection_authority}.

verify(#{index := Index,machine_version := V}=Meta,Payload,Sig,Key,K,Id,Op,
       #{projection_authority := {Domain,Key}}=State)
  when (V =:= 63 orelse V =:= 65 orelse V =:= 66), is_integer(Index), Index > 0, is_binary(Key), byte_size(Key) =:= 32,
       is_binary(Sig), byte_size(Sig) =:= 64 ->
    case valid_domain(Domain) andalso valid_key(K) andalso valid_id(Id)
         andalso valid_op(Op) andalso
         crypto:verify(eddsa, none, encode(Payload), Sig, [Key, ed25519]) of
        true -> dispatch(Meta, K, Id, Op, State);
        false -> {error, invalid_projection_decision}
    end;
verify(_, _, _, _, _, _, _, _) ->
    {error, invalid_projection_authority}.

encode(Term) -> term_to_binary(Term, [deterministic]).

valid_binary(B) -> is_binary(B) andalso byte_size(B) > 0 andalso byte_size(B) =< 256.
valid_seq(N) -> is_integer(N) andalso N >= 0 andalso N =< 16#7fffffffffffffff.

valid_domain({D,T,L}) -> valid_binary(D) andalso valid_binary(T) andalso valid_binary(L);
valid_domain(_) -> false.

valid_key({C,P}) -> valid_binary(C) andalso valid_binary(P);
valid_key(_) -> false.

valid_id({I,E,H}) ->
    valid_binary(I) andalso byte_size(I) =< 128 andalso valid_seq(E) andalso E > 0
        andalso valid_binary(H) andalso byte_size(H) =< 128;
valid_id(_) -> false.

valid_op({Action, P}) when Action =:= install; Action =:= activate; Action =:= freeze ->
    valid_seq(P);
valid_op({Mode, Origin, D, From, To, Event, P}) when Mode =:= commit; Mode =:= recover ->
    valid_id(Origin) andalso valid_binary(D) andalso
    is_binary(Event) andalso byte_size(Event) > 0 andalso byte_size(Event) =< 1024 andalso
    valid_seq(From) andalso valid_seq(To) andalso To =:= From + 1 andalso
    valid_seq(P) andalso P >= To;
valid_op(_) -> false.

dispatch(Meta, K, Id, {Action, P}, State) ->
    Prior = maps:get(K, maps:get(checkpoint_owners, State, #{}), none),
    case phase(Action, Id, P, Prior) of
        invalid -> {error, owner_transition_rejected};
        Phase ->
            Evidence = {verified, maps:get(index, Meta), K, Id, Phase, P, Action},
            case ?OWNER:transition(Meta, {Action, K, Id}, Evidence, State) of
                {Next, ok} -> record_transition(Action, K, Id, P, Prior, Next);
                {_, Error} -> Error
            end
    end;
dispatch(Meta, K, Id, Op, State) ->
    case maps:get(checkpoint_owners, State, #{}) of
        #{K := {active, Id, _}} -> materialize(Meta, K, Id, Op, State);
        _ -> {error, owner_not_active}
    end.

%% PG closes admission and drains old transactions before signing freeze.
%% Neither install nor activation may change the final frozen prefix.
phase(install, _, 0, none) -> handoff;
phase(install, _, P, {frozen, _, P}) -> handoff;
phase(install, Id, P, {installed, Id, P}) -> handoff;
phase(activate, Id, P, {installed, Id, P}) -> active;
phase(activate, Id, P, {active, Id, P}) -> active;
phase(freeze, Id, P, {installed, Id, P}) -> handoff;
phase(freeze, Id, _, {active, Id, _}) -> active;
phase(freeze, Id, P, {frozen, Id, P}) -> active;
phase(_, _, _, _) -> invalid.

record_transition(install, K, _, P, _, State) ->
    Starts = maps:get(projection_starts, State, #{}),
    {ok, State#{projection_starts => Starts#{K => P}}};
record_transition(freeze, K, {_, Epoch, _} = Id, P, {active, _, _}, State) ->
    case maps:get(projection_starts, State, #{}) of
        #{K := Start} ->
            J = maps:get(K, maps:get(checkpoints, State), 0),
            case P > max(Start, J) of
                true ->
                    History = maps:get(projection_origins, State, #{}),
                    {ok, State#{projection_origins => History#{{K, Epoch} => {Id, Start, P}}}};
                false -> {ok, State}
            end;
        _ -> {error, missing_projection_boundary}
    end;
record_transition(_, _, _, _, _, State) -> {ok, State}.

materialize(Meta, K, {_, Current, _} = Id,
            {Mode, {_, Epoch, _} = Origin, Decision, From, To, Event, _} = Op, State)
  when Mode =:= commit, Origin =:= Id; Mode =:= recover, Epoch < Current ->
    J = maps:get(K, maps:get(checkpoints, State), 0),
    Receipts = maps:get(projection_receipts, State, #{}),
    %% Recovery changes the courier and current PG prefix, not the decision.
    Digest = crypto:hash(sha256, encode({K, Origin, From, To, Event})),
    Capacity = maps:get(max_dedup_entries, State),
    case Receipts of
        #{Decision := Digest} when To =< J -> {duplicate, To};
        #{Decision := _} -> {error, projection_decision_conflict};
        _ when From =/= J -> {error, projection_not_contiguous};
        _ when map_size(Receipts) >= Capacity -> {error, projection_receipts_full};
        _ ->
            case validate_origin(K, Id, Op, State) of
                {ok, Next} ->
                    WithReceipt = Next#{projection_receipts => Receipts#{Decision => Digest}},
                    authorize(Meta, K, Id, Op, WithReceipt);
                Error -> Error
            end
    end;
materialize(_, _, _, _, _) -> {error, invalid_projection_origin}.

validate_origin(K, Actor, {commit, Actor, _, From, _, _, _}, State) ->
    case maps:get(projection_starts, State, #{}) of
        #{K := Start} when From >= Start -> {ok, State};
        _ -> {error, projection_recovery_required}
    end;
validate_origin(K, {_, Current, _}, {recover, {_, Epoch, _} = Origin, _, From, To, _, _}, State)
  when Epoch < Current ->
    Key = {K, Epoch},
    case maps:get(projection_origins, State, #{}) of
        #{Key := {Origin, Start, End}} = History when From >= Start, To =< End ->
            case To =:= End of
                true -> {ok, State#{projection_origins := maps:remove(Key, History)}};
                false -> {ok, State}
            end;
        _ -> {error, invalid_projection_origin}
    end;
validate_origin(_, _, _, _) -> {error, invalid_projection_origin}.

authorize(Meta, {C, P} = K, Id, {_, _, _, _, To, Event, Prefix}, State) ->
    Evidence = {verified, maps:get(index, Meta), K, Id, active, Prefix, {checkpoint, To}},
    case ?OWNER:authorize(Meta, {K, Id, To}, Evidence, State) of
        {ok, Next} ->
            case matches_event(P, To, Event, Next) of
                true -> {advance, Next, C, P, To};
                false -> {error, projection_event_mismatch}
            end;
        Error -> Error
    end.

matches_event(P, To, Event, #{events := Events, partition_index := Index}) ->
    case {Events, Index} of
        {#{Event := #{event_id := Event, partition_key := P, partition_seq := To}}, #{P := Tree}} ->
            case gb_trees:lookup(To, Tree) of
                {value, {Event, _}} -> true;
                _ -> false
            end;
        _ -> false
    end.
