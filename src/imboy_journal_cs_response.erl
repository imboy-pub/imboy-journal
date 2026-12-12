-module(imboy_journal_cs_response).
-moduledoc "Track the typed response fact for one enrolled customer-service session.".
-export([seed/5, read/4, transition/6, validate_seed/1, admission_matches/3, widget_transition/6]).

-define(MAX_ID, 16#7fffffffffffffff).
-define(ID(N), (is_integer(N) andalso N > 0 andalso N =< ?MAX_ID)).

validate_seed(#{cutover_id := <<_:256>>, session_id := Session, stage_nonce := <<_:256>>,
                state := State, consumer := Consumer, expected_revisions := Revisions} = Seed)
    when map_size(Seed) =:= 6, ?ID(Session), is_binary(Consumer), byte_size(Consumer) > 0,
         byte_size(Consumer) =< 256, is_list(Revisions), length(Revisions) =:= 2 ->
    state_encoding(State) =/= invalid;
validate_seed(_) -> false.

seed(Tenant, Scope, Seed, Progress, State) ->
    case validate_seed(Seed) andalso imboy_journal_fenced_append:valid_cs_scope(Scope) of
        true -> seed_checked(Tenant, Scope, Seed, Progress, State);
        false -> {State, {error, invalid_cs_response_seed}}
    end.

seed_checked(Tenant, Scope, #{cutover_id := Cutover, session_id := Session, stage_nonce := Nonce,
                            state := Baseline, expected_revisions := Revisions}, Progress, State) ->
    <<"cs-conversation:", Suffix/binary>> = Scope,
    Enrollment = <<"cs-response-enrollment:", Suffix/binary>>,
    Owner = <<"cs-conversation-owner:", Suffix/binary>>,
    Encoded = state_encoding(Baseline),
    Value = <<1, Cutover/binary, Session:64, Nonce/binary, Encoded/binary>>,
    Fences = maps:get(revision_fences, State, #{}),
    {_, Reservation} = imboy_journal_cs_legacy:apply(Tenant, Scope, status, State),
    case {Progress, Reservation, fence_matches(Tenant, Scope, <<1, 0>>, Revisions, Fences),
          fence_matches(Tenant, Enrollment, Value, Revisions, Fences),
          maps:is_key({Tenant, Owner}, Fences)} of
        {#{head := 0, checkpoint := 0}, #{phase := ready, cutover_id := Cutover}, true, true, false} ->
            store_seed({Tenant, Scope}, Session, Nonce, Baseline, State);
        _ -> {State, {error, cs_response_seed_precondition_failed}}
    end.

fence_matches(Tenant, Key, Value, Revisions, Fences) ->
    case lists:keyfind(Key, 1, Revisions) of
        {Key, Rev, Value} when ?ID(Rev) ->
            maps:get({Tenant, Key}, Fences, missing) =:= {resolved, Rev, Value};
        _ -> false
    end.

state_encoding(no_visitor) -> <<0, 0:64, 0:64>>;
state_encoding({awaiting_first_human, Visitor, At}) when ?ID(Visitor), ?ID(At), At =< ?MAX_ID div 1000 ->
    <<1, Visitor:64, At:64>>;
state_encoding(completed) -> <<2, 0:64, 0:64>>;
state_encoding(measurement_disabled) -> <<3, 0:64, 0:64>>;
state_encoding(_) -> invalid.

store_seed(Key, Session, Nonce, Baseline, State) ->
    Entries = maps:get(cs_response_state, State, #{}),
    Entry = {Session, Nonce, Baseline},
    Reply = {ok, #{head => 0, session_id => Session, state => Baseline}},
    case maps:get(Key, Entries, missing) of
        Entry -> {State, Reply};
        missing -> {State#{cs_response_state => Entries#{Key => Entry}}, Reply};
        _ -> {State, {error, cs_response_seed_conflict}}
    end.

read(Key, Session, Head, State) ->
    case maps:get(Key, maps:get(cs_response_state, State, #{}), missing) of
        {Session, _, Response} -> {ok, #{session_id => Session, state => Response, head => Head}};
        _ -> {error, cs_response_state_unavailable}
    end.

admission_matches(<<"cs-conversation:", Suffix/binary>>, Session, Revisions) ->
    Owner = <<"cs-conversation-owner:", Suffix/binary>>,
    Admission = <<"cs-conversation-admission:", Suffix/binary>>,
    case {lists:keyfind(Owner, 1, Revisions), lists:keyfind(Admission, 1, Revisions)} of
        {{Owner, _, <<"owned">>}, {Admission, _, <<1, Session:64, _:64, _:32, _:32, _:32, _:64, _:256>>}} -> true;
        _ -> false
    end.

transition(#{system_time := Now}, #{scope := Scope, session_id := Session,
           request_id := RequestId, expected_revisions := Revisions},
           #{tenant := Tenant, actor := Actor}, #{payload := Payload},
           #{value := <<1, Message:64>>}, State) when ?ID(Message) ->
    case lists:keyfind(Scope, 1, Revisions) of
        {Scope, _, <<1, 1, Actor:64, Identity:64>>} ->
            case accepted_fact(Payload, Scope, Actor, Identity, Message, RequestId) of
                {ok, Session, Effect} -> apply_fact({Tenant, Scope}, Session, Effect, Now, State);
                _ -> {error, invalid_cs_response_payload}
            end;
        _ -> {error, invalid_cs_response_payload}
    end;
transition(_, _, _, _, _, _) ->
    {error, invalid_cs_response_payload}.

accepted_fact(<<"imboy-cs-accepted:", 1, Org:64, Workspace:64, Conversation:64, Session:64, Message:64,
                Actor:64, Identity:64, _:64, _:64, _:64, _:32, _:32, _:32, _:128/binary,
                Tag, Visitor:64, VisitorAt:64, N:16, Cipher:32, Assets:8, Client:N/binary, Body/binary>>,
              Scope, Actor, Identity, Message, RequestId)
    when ?ID(Org), ?ID(Workspace), ?ID(Conversation), ?ID(Session), N > 0, N =< 256,
         Cipher > 0, Cipher =< 131072, Assets =< 64, byte_size(Body) =:= Cipher + Assets * 8 ->
    ExpectedScope = <<"cs-conversation:", (integer_to_binary(Org))/binary, $:,
                      (integer_to_binary(Workspace))/binary, $:, (integer_to_binary(Conversation))/binary>>,
    ExpectedKey = <<"cs-msg:", (crypto:hash(sha256, Client))/binary>>,
    case Scope =:= ExpectedScope andalso RequestId =:= ExpectedKey of
        true -> accepted_effect(Session, Tag, Visitor, VisitorAt);
        false -> error
    end;
accepted_fact(_, _, _, _, _, _) -> error.

accepted_effect(Session, 0, 0, 0) -> {ok, Session, none};
accepted_effect(Session, 1, Visitor, At) when ?ID(Visitor), ?ID(At), At =< ?MAX_ID div 1000 ->
    {ok, Session, {first_human, Visitor, At}};
accepted_effect(_, _, _, _) -> error.

apply_fact(Key, Session, Effect, Now, State) ->
    Entries = maps:get(cs_response_state, State, #{}),
    case maps:get(Key, Entries, missing) of
        {Session, Nonce, {awaiting_first_human, Visitor, At}} when Effect =:= {first_human, Visitor, At} ->
            case Now >= At * 1000 of
                true -> {ok, State#{cs_response_state => Entries#{Key := {Session, Nonce, completed}}}};
                false -> {error, cs_acceptance_clock_before_minimum}
            end;
        {Session, _, Response}
            when Effect =:= none, (Response =:= no_visitor orelse Response =:= completed
                                  orelse Response =:= measurement_disabled) ->
            {ok, State};
        {Session, _, _} -> {error, cs_response_effect_mismatch};
        _ -> {error, cs_response_state_unavailable}
    end.


widget_transition(Tenant, Scope, Session, Message, {Tag, Now}, State) ->
    Key = {Tenant, Scope},
    Entries = maps:get(cs_response_state, State, #{}),
    case maps:get(Key, Entries, missing) of
        {Session, Nonce, no_visitor} when Tag =:= 1, is_integer(Now), Now >= 1000, Now =< ?MAX_ID ->
            First = {awaiting_first_human, Message, Now div 1000},
            {ok, State#{cs_response_state => Entries#{Key := {Session, Nonce, First}}}};
        {Session, _, {awaiting_first_human, _, _}} when Tag =:= 0 -> {ok, State};
        {Session, _, Response}
            when Tag =:= 0, (Response =:= completed orelse Response =:= measurement_disabled) -> {ok, State};
        {Session, _, _} -> {error, cs_response_effect_mismatch};
        _ -> {error, cs_response_state_unavailable}
    end.
