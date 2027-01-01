-module(imboy_journal_parent_auth).
-moduledoc "Ordered authority snapshots for groups with mutable parent access.".

-export([hold/6, publish/8, check/6, rejoin_allowed/7, rebind_rejoined_grant/5, held/6, revocation_event/4, departure_snapshot/7, departure_ready/5]).
-export([initial_hold/5, check_read/6, check_write/6, check_role_replay/7]).

-define(MAX_GROUPS, 100000).
-define(MAX_GRANTS, 5000).
-define(MAX_INT, 16#7fffffffffffffff).

initial_hold(Tenant, Group, Epoch, Token, State) ->
    case maps:find({Group, Epoch}, maps:get(group_parent_authority, State, #{})) of
        {ok, {Tenant, 1, {active, Token, _, _}}} -> {State, ok};
        _ -> hold(Tenant, Group, Epoch, 1, Token, State)
    end.

%% A trusted caller holds the next revision before changing parent authority.
%% The previous grant cannot be used while the PostgreSQL outcome is unresolved.
hold(Tenant, Group, Epoch, Revision, Token, State) ->
    case pending_typed_receipt_allows(Tenant,Group,Epoch,Revision,Token,State) of
        true->hold_unblocked(Tenant,Group,Epoch,Revision,Token,State);
        false->{State,{error,system_member_receipt_pending}}
    end.

hold_unblocked(Tenant, Group, Epoch, Revision, Token, State) ->
    Parents = maps:get(group_parent_authority, State, #{}),
    Key = {Group, Epoch},
    case {valid_revision(Revision) andalso valid_token(Token), imboy_journal_group_auth:mute_audience(Tenant, Group, Epoch, State),
          maps:find(Key, Parents)} of
        {true, {ok, _}, {ok, {Tenant, Revision, {held, Token, _}}}} -> {State, ok};
        {true, {ok, _}, {ok, {Tenant, Previous, {active, _, _, Grants}}}} when Revision =:= Previous + 1 ->
            {State#{group_parent_authority => Parents#{Key => {Tenant, Revision, {held, Token, Grants}}}}, ok};
        {true, {ok, _}, error} when Revision =:= 1, map_size(Parents) < ?MAX_GROUPS ->
            {State#{group_parent_authority => Parents#{Key => {Tenant, Revision, {held, Token, uninitialized}}}}, ok};
        _ -> {State, {error, group_parent_revision_mismatch}}
    end.

%% Only a committed scoped snapshot may release an outstanding hold.
%% Missing users remain denied. A retry must use the exact same snapshot.
publish(Tenant, Group, Epoch, Revision, Token, Grants, #{system_time := Now, machine_version := Machine}, State)
    when is_map(Grants), map_size(Grants) =< ?MAX_GRANTS, is_integer(Now), Now > 0 ->
    case pending_typed_receipt_allows(Tenant,Group,Epoch,Revision,Token,State) of
        true->publish_unblocked(Tenant,Group,Epoch,Revision,Token,Grants,Machine,State);
        false->{State,{error,system_member_receipt_pending}}
    end;
publish(_, _, _, _, _, _, _, State) ->
    {State, {error, invalid_group_parent_grants}}.

publish_unblocked(Tenant,Group,Epoch,Revision,Token,Grants,Machine,State)->
    Parents = maps:get(group_parent_authority, State, #{}),
    Key = {Group, Epoch},
    Digest = crypto:hash(sha256, term_to_binary(Grants, [deterministic, {minor_version, 2}])),
    case maps:find(Key, Parents) of
        {ok, {Tenant, Revision, {active, Token, Digest, _Current}}} -> {State, ok};
        {ok, {Tenant, Revision, {held, Token, _}}} ->
            publish_grants(Key, Tenant, Revision, Token, Digest, Grants, Machine, Parents, State);
        {ok, {Tenant, Previous, {active, _, _, _}}}
            when Machine >= 42, Revision =:= Previous + 1 ->
            case Token of
                <<"workspace-refresh:", _/binary>> when byte_size(Token) =< 128 ->
                    publish_grants(Key, Tenant, Revision, Token, Digest, Grants, Machine, Parents, State);
                _ -> {State, {error, group_parent_revision_mismatch}}
            end;
        _ -> {State, {error, group_parent_revision_mismatch}}
    end.

%% An unsettled typed receipt owns precisely its parent revision/token.
%% Central hold/publish gate covers ordinary mutation and workspace refresh,
%% even if no Backend PG candidate is available/current. Legacy snapshots
%% have no such receipt map and continue unchanged. Same-token retry allowed.
pending_typed_receipt_allows(Tenant,Group,Epoch,Revision,Token,State) ->
    case maps:get({Group,Epoch},maps:get(enterprise_group_member_receipts,State,#{}),undefined) of
        #{settled:=false,identity:=#{tenant:=Tenant,parent_revision:=Revision,parent_token_digest:=Digest}} when is_binary(Token) ->
            crypto:hash(sha256,Token)=:=Digest;
        #{settled:=false}->false;
        _->true
    end.

publish_grants({Group, Epoch} = Key, Tenant, Revision, Token, Digest, Grants, Machine, Parents, State) ->
    case lists:all(fun(Entry) -> valid_versioned_grant(Entry, Machine, Group, Tenant, Epoch, State) end,
            maps:to_list(Grants)) of
        true ->
            {State#{group_parent_authority => Parents#{Key => {Tenant, Revision, {active, Token, Digest, Grants}}}}, ok};
        false -> {State, {error, invalid_group_parent_grants}}
    end.

held(Tenant, Group, Epoch, Revision, Token, State) ->
    case maps:get({Group, Epoch}, maps:get(group_parent_authority, State, #{}), undefined) of
        {Tenant, Revision, {held, Token, _}} -> true;
        _ -> false
    end.

departure_ready(Tenant, Group, Epoch, Token, State) ->
    Parents = maps:get(group_parent_authority, State, #{}),
    case maps:get({Group, Epoch}, Parents, undefined) of
        {Tenant, _, {active, _, _, _}} -> true;
        {Tenant, _, {held, Token, Grants}} when is_map(Grants) -> true;
        _ -> false
    end.

%% A removal only narrows the previous grant set. The coordinator must stage
%% this exact map with the committed PG removal, before publishing the revision.
departure_snapshot(Tenant, Group, Epoch, Revision, Token, Uid, State) ->
    Parents = maps:get(group_parent_authority, State, #{}),
    case {maps:find({Group, Epoch}, Parents),
          imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Uid, State)} of
        {{ok, {Tenant, Revision, {held, Token, Grants}}}, {ok, revoked, _}} when is_map(Grants) ->
            {ok, maps:remove(Uid, Grants)};
        _ -> {error, group_parent_departure_snapshot_unavailable}
    end.

revocation_event(Group, Epoch, Uid, Version) ->
    case imboy_journal_group_auth:leave_event(Group, Epoch, Version, #{actor => Uid}) of
        {ok, #{payload := Payload} = Event} ->
            Id = <<"group-parent-revoke:", (binary:encode_hex(Payload))/binary>>,
            {ok, Event#{event_id := Id, idempotency_key := Id,
                event_type := <<"group.member.parent.revoked">>}};
        Error -> Error
    end.

%% The current Ra member generation and lease deadline are checked at use.
%% This contract is shared by delivery admission and subsequent mutations.
check(Tenant, Group, Epoch, Uid, Now, State) when is_integer(Now), Now > 0 ->
    Parents = maps:get(group_parent_authority, State, #{}),
    case maps:find({Group, Epoch}, Parents) of
        {ok, {Tenant, Revision, {active, _Token, _Published, Grants}}} ->
            case read_grant(maps:get(Uid, Grants, undefined)) of
                {Version, Deadline} when Now < Deadline ->
                    case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Uid, State) of
                        {ok, active, Version} -> {ok, Revision, Version};
                        _ -> {error, group_parent_denied}
                    end;
                _ -> {error, group_parent_denied}
            end;
        _ -> {error, group_parent_authority_unavailable}
    end;
check(_, _, _, _, _, _) ->
    {error, group_parent_authority_unavailable}.

check_read(Tenant, Group, Epoch, Uid, #{machine_version := Machine, system_time := Now}, State)
    when Machine >= 42 ->
    case maps:is_key({Group, Epoch}, maps:get(group_parent_authority, State, #{})) of
        false -> ok;
        true ->
            case check(Tenant, Group, Epoch, Uid, Now, State) of
                {ok, _, _} -> ok;
                Error -> Error
            end
    end;
check_read(_, _, _, _, _, _) -> ok.

check_write(Tenant, Group, Epoch, Uid, #{machine_version := Machine} = Meta, State)
    when Machine >= 42 ->
    case maps:find({Group, Epoch}, maps:get(group_parent_authority, State, #{})) of
        error -> ok;
        {ok, {Tenant, _, {active, _, _, Grants}}} ->
            case maps:get(Uid, Grants, undefined) of
                {_, _, read_only} -> {error, group_parent_read_only};
                _ -> check_read(Tenant, Group, Epoch, Uid, Meta, State)
            end;
        _ -> {error, group_parent_authority_unavailable}
    end;
check_write(_, _, _, _, _, _) -> ok.

%% An expired grant at the same tenure can be refreshed. It is not proof
%% that the recipient has lost access to an already committed role notice.
check_role_replay(Tenant, Group, Epoch, Uid, Version, Now, State) ->
    case maps:find({Group, Epoch}, maps:get(group_parent_authority, State, #{})) of
        error -> true;
        {ok, {Tenant, _, {active, _, _, Grants}}} ->
            case read_grant(maps:get(Uid, Grants, undefined)) of
                {Version, Deadline} when Now < Deadline -> true;
                {Version, _} -> unavailable;
                _ -> false
            end;
        {ok, _} -> unavailable
    end.

read_grant({Version, Deadline, read_only}) -> {Version, Deadline};
read_grant(Grant) -> Grant.

%% A parent mutation can invalidate an already staged rejoin. Keep its
%% ordering coordinates pending until the authoritative snapshot is released.
rejoin_allowed(Tenant, Group, Epoch, Actor, RevokedVersion, Now, State) ->
    Parents = maps:get(group_parent_authority, State, #{}),
    case maps:find({Group, Epoch}, Parents) of
        {ok, {Tenant, _, {held, _, _}}} -> {error, group_parent_authority_unavailable};
        {ok, {Tenant, _, {active, _, _, Grants}}} ->
            case maps:get(Actor, Grants, undefined) of
                {_, _, read_only} -> {error, group_parent_read_only};
                {Previous, Deadline} when Previous + 1 =:= RevokedVersion, Now < Deadline -> ok;
                _ -> {error, group_parent_denied}
            end;
        error -> ok;
        _ -> {error, group_parent_denied}
    end.

rebind_rejoined_grant(Group, Epoch, Actor, Version, State) ->
    Parents = maps:get(group_parent_authority, State, #{}),
    Key = {Group, Epoch},
    case maps:find(Key, Parents) of
        {ok, {Tenant, Revision, {active, Token, Published, Grants}}} ->
            {_, Deadline} = maps:get(Actor, Grants),
            Updated = {Tenant, Revision, {active, Token, Published, Grants#{Actor := {Version, Deadline}}}},
            State#{group_parent_authority := Parents#{Key := Updated}};
        _ -> State
    end.

%% A delayed publication may contain an expired grant or a now-revoked
%% generation. Keeping the exact snapshot is safe because checks reject both.
valid_versioned_grant({Uid, {Version, Deadline, read_only}}, Machine, Group, Tenant, Epoch, State)
    when Machine >= 42 ->
    valid_grant({Uid, {Version, Deadline}}, Group, Tenant, Epoch, State);
valid_versioned_grant(Grant, _, Group, Tenant, Epoch, State) ->
    valid_grant(Grant, Group, Tenant, Epoch, State).

valid_grant({Uid, {Version, Deadline}}, Group, Tenant, Epoch, State)
    when is_integer(Version), Version > 0, is_integer(Deadline), Deadline > 0, Deadline =< ?MAX_INT ->
    case imboy_journal_group_auth:member_status(Group, Tenant, Epoch, Uid, State) of
        {ok, active, Current} when Current >= Version -> true;
        {ok, revoked, Current} when Current > Version -> true;
        _ -> false
    end;
valid_grant(_, _, _, _, _) ->
    false.

valid_revision(Revision) ->
    is_integer(Revision) andalso Revision > 0 andalso Revision =< ?MAX_INT.

valid_token(Token) ->
    is_binary(Token) andalso byte_size(Token) >= 16 andalso byte_size(Token) =< 128.
