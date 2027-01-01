-module(imboy_journal_group_removal).
-moduledoc """
Prepare a personal-group removal against the current replicated state.
The caller may publish the resulting state only with its durable control
event and notification batch. No actor identity is taken from the request.
""".
-export([prepare/6, event/4, transition/6, valid_batch/3, batch_items/5]).
-export([workspace_transition/6]).

-define(MAX_INT, 16#7fffffffffffffff).

-spec prepare(pos_integer(), pos_integer(), map(), map(), map(), map()) ->
    {map(), {ok, revoked, pos_integer()} | {error, term()}}.
prepare(Group, Epoch, #{target := Target, actor_version := AV, target_version := TV},
        #{actor := Actor, tenant := Tenant} = Proof, Meta, State)
    when Actor =/= Target, is_integer(Target), Target > 0, Target =< ?MAX_INT,
         is_integer(TV), TV > 0, TV < ?MAX_INT, is_integer(AV), AV > 0 ->
    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
    Parent = maps:is_key({Group, Epoch}, maps:get(group_parent_authority, State, #{})),
    case {Scope, Parent, imboy_journal_lease:check(session, Proof, Meta, State)} of
        {{Tenant, Epoch}, false, ok} ->
            case imboy_journal_group_auth:check_moderation_roles(Group, Tenant, Epoch, Actor, Target, State) of
                {ok, AV, TV} -> revoke(Group, Tenant, Epoch, Target, TV, State);
                {ok, _, _} -> {State, {error, group_member_version_mismatch}};
                Error -> {State, Error}
            end;
        {_, _, {error, _} = Error} -> {State, Error};
        _ -> {State, {error, group_role_scope_unavailable}}
    end;
prepare(_, _, _, _, _, State) ->
    {State, {error, invalid_group_removal}}.

revoke(Group, Tenant, Epoch, Target, Version, State) ->
    Next = Version + 1,
    Members = maps:get({Group, Epoch}, maps:get(group_members, State)),
    Member = (maps:get(Target, Members))#{version := Next, status := revoked},
    case imboy_journal_group_auth:set_member(Group, Tenant, Epoch, Target, Member, State) of
        {Changed, ok} -> {Changed, {ok, revoked, Next}};
        Error -> Error
    end.

%% One terminal identity per membership tenure, shared with self-leave.
%% The event fingerprint additionally binds the moderator and both versions.
-spec event(pos_integer(), pos_integer(), map(), map()) -> {ok, map()} | {error, atom()}.
event(Group, Epoch, #{target := Target, actor_version := AV, target_version := TV} = Input,
      #{actor := Actor})
  when map_size(Input) =:= 3, Actor =/= Target, is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
       is_integer(AV), AV > 0, AV =< ?MAX_INT ->
    case imboy_journal_group_auth:leave_event(Group, Epoch, TV, #{actor => Target}) of
        {ok, #{payload := Body} = Base} ->
            {ok, Base#{event_type := <<"group.member.removed">>, producer_id := integer_to_binary(Actor),
                       payload := <<Body/binary, Actor:64, AV:64>>}};
        _ -> {error, invalid_group_removal}
    end;
event(_, _, _, _) -> {error, invalid_group_removal}.

%% An already revoked target is only a retry candidate. The WAL machine
%% must verify the original receipt before returning success.
-spec transition(pos_integer(), pos_integer(), map(), map(), map(), map()) ->
    {map(), {ok, revoked | retry, pos_integer()} | {error, term()}}.
transition(G, E, R, P, Meta, S) ->
    case prepare(G, E, R, P, Meta, S) of
        {S, {error, Why}} = Failure when Why =:= group_moderation_authority_changed;
                                          Why =:= group_moderation_authority_unavailable ->
            #{tenant := T, actor := A} = P,
            #{actor_version := AV, target_version := TV, target := U} = R,
            %% Backfill only binds active members. A missing revoked target
            %% may retry the exact WAL receipt, never authorize a new removal.
            Roles = maps:get({G, E}, maps:get(group_moderation_roles, S, #{}), #{}),
            case {maps:find(A, Roles),
                  imboy_journal_group_auth:member_status(G, T, E, A, S),
                  imboy_journal_group_auth:member_status(G, T, E, U, S)} of
                {{ok, {AV, Rank}}, {ok, active, AV}, {ok, revoked, V}}
                        when Rank >= 3, V =:= TV + 1 ->
                    {S, {ok, retry, V}};
                _ -> Failure
            end;
        Result -> Result
    end.


%% Workspace-local human moderation is distinct from parent departure and
%% system/OA membership mutation. The current parent grant is retained for
%% authorized QR rejoin, but cannot authorize the revoked member generation.
%% Invoked only by the explicit V68 workspace command identities.
-spec workspace_transition(pos_integer(), pos_integer(), map(), map(), map(), map()) ->
    {map(), {ok, revoked | retry, pos_integer()} | {error, term()}}.
workspace_transition(G,E,#{target:=U,actor_version:=AV,target_version:=TV},
        #{actor:=A,tenant:=T}=P,#{system_time:=Now}=Meta,S)
    when U =/= A, is_integer(U), U>0, U=< ?MAX_INT,
         is_integer(TV), TV>0, TV< ?MAX_INT, is_integer(AV), AV>0, AV=< ?MAX_INT ->
    Key={G,E},
    Parent=maps:get(Key,maps:get(group_parent_authority,S,#{}),undefined),
    Personal=maps:get(G,maps:get(personal_group_scopes,S,#{}),undefined),
    Channel=maps:is_key(Key,maps:get(channel_discussion_role_scopes,S,#{})),
    Pending=maps:get(Key,maps:get(enterprise_group_member_receipts,S,#{}),undefined),
    case {Personal,Channel,Parent,Pending,imboy_journal_lease:check(session,P,Meta,S)} of
        {undefined,false,{T,_,{active,_,_,Grants}},Settled,ok}
            when is_map(Grants), (Settled=:=undefined orelse
                (is_map(Settled) andalso map_get(settled,Settled)=:=true)) ->
            case imboy_journal_parent_auth:check_write(T,G,E,A,Meta,S) of
                ok -> workspace_target(G,E,U,A,T,AV,TV,Grants,Now,Meta,S);
                Error -> {S,Error}
            end;
        {undefined,false,{T,_,{active,_,_,_}},_,ok} ->
            {S,{error,system_member_receipt_pending}};
        {_,_,_,_,{error,_}=Error} -> {S,Error};
        _ -> {S,{error,group_role_scope_unavailable}}
    end;
workspace_transition(_,_,_,_,_,S) -> {S,{error,invalid_group_removal}}.

workspace_target(G,E,U,A,T,AV,TV,Grants,Now,Meta,S) ->
    case imboy_journal_group_auth:member_status(G,T,E,U,S) of
        {ok,active,TV} ->
            case imboy_journal_parent_auth:check_write(T,G,E,U,Meta,S) of
                ok ->
                    case imboy_journal_group_auth:check_moderation_roles(G,T,E,A,U,S) of
                        {ok,AV,TV} -> revoke(G,T,E,U,TV,S);
                        {ok,_,_} -> {S,{error,group_member_version_mismatch}};
                        Error -> {S,Error}
                    end;
                Error -> {S,Error}
            end;
        {ok,revoked,Next} when Next=:=TV+1 ->
            %% The append still has to verify the exact WAL receipt. A revoked
            %% parent grant or a later tenure is never an authorization to retry.
            Roles=maps:get({G,E},maps:get(group_moderation_roles,S,#{}),#{}),
            case {maps:get(A,Roles,undefined),maps:get(U,Grants,undefined),
                  imboy_journal_group_auth:member_status(G,T,E,A,S)} of
                {{AV,Rank},{TV,Deadline},{ok,active,AV}} when is_integer(Rank), Rank>=3, Rank=<5, is_integer(Deadline), Now<Deadline ->
                    {S,{ok,retry,Next}};
                _ -> {S,{error,group_moderation_authority_unavailable}}
            end;
        _ -> {S,{error,group_member_version_mismatch}}
    end.


%% The HTTP list carries one common tenure. Limit a single Ra command and
%% reject duplicate targets before constructing any per-recipient indexes.
valid_batch([#{actor_version := AV, target_version := TV} | _] = Rows, G, E)
        when is_list(Rows), length(Rows) >= 2, length(Rows) =< 128,
             is_integer(G), G > 0, is_integer(E), E > 0,
             is_integer(AV), AV > 0, AV =< ?MAX_INT, is_integer(TV), TV > 0, TV < ?MAX_INT ->
    Targets = [U || #{target := U, actor_version := A, target_version := V} = R <- Rows,
                    map_size(R) =:= 3, A =:= AV, V =:= TV, is_integer(U), U > 0, U =< ?MAX_INT],
    length(lists:usort(Targets)) =:= length(Rows);
valid_batch(_, _, _) -> false.

batch_items(G,E,Rows,#{tenant := T} = P,Audience) ->
    {Items,_} = lists:mapfoldl(fun(#{target := U} = R,Active) ->
        {ok,Event} = event(G,E,R,P),
        Recipients = case lists:member(U,Active) of true -> Active; false -> [] end,
        Notices = imboy_journal_group_auth:leave_notices(T,Event,Recipients),
        Index = imboy_journal_group_auth:group_notice_index(Notices),
        {{R,Event,Index},lists:delete(U,Active)}
    end,Audience,Rows),
    Items.
