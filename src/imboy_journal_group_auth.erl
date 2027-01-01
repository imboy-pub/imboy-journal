-module(imboy_journal_group_auth).

-export([bootstrap/4, set_member/6, leave/6, leave_event/4, dissolve_event/4, dissolve_notices/6, dissolve_notice/6, group_notice_index/1, leave_notices/3, leave_notice/3, active_recipients/3, receipt_event/4, action_event/4, action_recipients/4, member_status/5, check_send/6, check_receive/6, send_context/5, recipients_match/4]).

-export([admission_event/5, admit/6, enterprise_system_send_context/5]).
-export([rejoin_event/6, rejoin_notice/5, rejoin/8]).
-export([workspace_rejoin_token/9]).
-export([alias_event/6, alias_notice/5, alias_index/3, alias_audience/6]).
-export([bind_moderation_roles/5, bind_parent_moderation_roles/5, bind_channel_moderation_roles/5, parent_moderation_roles_ready/4, check_moderation_roles/6, rejoin_moderation_role/4]).
-export([mute_event/4, decode_mute_event/1, apply_mute/5, mute_audience/4, mute_notice/5]).
-export([role_change_event/4, role_change_notice/4, apply_role_change/4]).

-define(MAX_INT, 16#7fffffffffffffff).
-define(MAX_MEMBERS, 100000).
-define(MAX_MEMBERS_PER_GROUP, 5000).

%% The caller publishes this state only if partition activation also succeeds.
%% A retry recognizes the original digest without replacing post-cutover updates.
bootstrap(Group, Epoch, Members, State) when
    is_map(Members), map_size(Members) > 0, map_size(Members) =< ?MAX_MEMBERS_PER_GROUP
->
    Key = {Group, Epoch},
    Digests = maps:get(group_member_baselines, State, #{}),
    Digest = crypto:hash(sha256, term_to_binary(Members, [deterministic, {minor_version, 2}])),
    case maps:find(Key, Digests) of
        {ok, Digest} -> {State, ok};
        {ok, _} -> {State, {error, group_baseline_conflict}};
        error -> install_baseline(Key, Members, Digest, Digests, State)
    end;
bootstrap(_, _, _, State) ->
    {State, {error, invalid_group_baseline}}.

install_baseline(Key, Members, Digest, Digests, State) ->
    Groups = maps:get(group_members, State, #{}),
    Count = maps:get(group_member_count, State, 0) + map_size(Members),
    case {maps:is_key(Key, Groups), Count =< ?MAX_MEMBERS,
          maps:fold(fun(Actor, Member, Acc) ->
              Acc andalso positive(Actor) andalso valid_member(Member)
          end, true, Members)} of
        {true, _, _} -> {State, {error, group_baseline_conflict}};
        {false, false, _} -> {State, {error, group_member_capacity_exceeded}};
        {false, true, false} -> {State, {error, invalid_group_baseline}};
        {false, true, true} ->
            {State#{group_members => Groups#{Key => Members}, group_member_count => Count,
                    group_member_baselines => Digests#{Key => Digest}}, ok}
    end.

set_member(Group, Tenant, Epoch, Actor, Member, State) ->
    case {owned_group(Group, Tenant, Epoch, State), positive(Actor), valid_member(Member)} of
        {true, true, true} ->
            put_member({Group, Epoch}, Actor, Member, State);
        _ ->
            {State, {error, invalid_group_member_update}}
    end.

%% The Backend must authorize the administrator role before calling this
%% trusted command. Ra independently fences both membership generations.
mute_event(Tenant, Group, Epoch,
        #{actor := Actor, actor_version := ActorVersion, target := Target,
          target_version := TargetVersion, until_ms := Until, request_id := Request})
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Request), byte_size(Request) > 0, byte_size(Request) =< 128,
         is_integer(Until), Until >= 0, Until =< ?MAX_INT, Actor =/= Target ->
    case lists:all(fun positive/1, [Group, Epoch, Actor, ActorVersion, Target, TargetVersion]) of
        true ->
            IdKey = term_to_binary({Tenant, Group, Epoch, Actor, Request},
                [deterministic, {minor_version, 2}]),
            Id = <<"group-mute:", (binary:encode_hex(crypto:hash(sha256, IdKey)))/binary>>,
            Payload = <<Group:64, Epoch:64, Actor:64, ActorVersion:64,
                Target:64, TargetVersion:64, Until:64, (byte_size(Tenant)):8, Tenant/binary, Request/binary>>,
            {ok, #{event_id => Id, idempotency_key => Id,
                partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
                event_type => <<"group.member.mute.changed">>, schema_version => 1,
                producer_id => integer_to_binary(Actor), payload => Payload}};
        false -> {error, invalid_group_mute}
    end;
mute_event(_, _, _, _) ->
    {error, invalid_group_mute}.

decode_mute_event(#{payload := <<Group:64, Epoch:64, Actor:64, ActorVersion:64,
        Target:64, TargetVersion:64, Until:64, TenantLength:8,
        Tenant:TenantLength/binary, RequestId/binary>>} = Event) ->
    Request = #{actor => Actor, actor_version => ActorVersion, target => Target,
        target_version => TargetVersion, until_ms => Until, request_id => RequestId},
    Canonical = maps:remove(partition_seq, Event),
    case mute_event(Tenant, Group, Epoch, Request) of
        {ok, Canonical} -> {ok, Tenant, Group, Epoch, Request};
        _ -> {error, invalid_group_mute}
    end;
decode_mute_event(_) ->
    {error, invalid_group_mute}.

%% The Backend installs ranks from the frozen PG roster for standalone groups.
%% A rank is immutable for one tenure, and a new tenure requires a new binding.
bind_moderation_roles(Group, Tenant, Epoch, Roles, State) ->
    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
    bind_moderation_roles_scoped(Scope =:= {Tenant, Epoch}, Group, Tenant, Epoch, Roles, State).

bind_parent_moderation_roles(Group, Tenant, Epoch, Roles, State) ->
    case parent_moderation_roles_ready(Group, Tenant, Epoch, State) of
        {ok, true} -> {State, ok};
        {ok, false} -> bind_moderation_roles_scoped(true, Group, Tenant, Epoch, Roles, State);
        {error, _} = Error -> {State, Error}
    end.

bind_channel_moderation_roles(Group, Tenant, Epoch, Roles, State) ->
    case bind_parent_moderation_roles(Group, Tenant, Epoch, Roles, State) of
        {Bound, ok} ->
            Channels = maps:get(channel_discussion_role_scopes, Bound, #{}),
            {Bound#{channel_discussion_role_scopes => Channels#{{Group, Epoch} => Tenant}}, ok};
        Error -> Error
    end.

parent_moderation_roles_ready(Group, Tenant, Epoch, State) ->
    Key = {Group, Epoch},
    Parent = maps:get(Key, maps:get(group_parent_authority, State, #{}), undefined),
    case Parent of
        {Tenant, _, {active, _, _, _}} ->
            {ok, maps:is_key(Key, maps:get(group_moderation_roles, State, #{}))};
        _ -> {error, group_parent_authority_unavailable}
    end.

bind_moderation_roles_scoped(Scoped, Group, Tenant, Epoch, Roles, State) ->
    Bindings = maps:get(group_moderation_roles, State, #{}),
    Key = {Group, Epoch},
    Current = maps:get(Key, Bindings, #{}),
    ActiveCount = length(active_recipients(Group, Epoch, State)),
    case Scoped andalso ActiveCount > 0 andalso map_size(Roles) =:= ActiveCount andalso
            maps:fold(fun(Uid, Entry, Valid) ->
                Valid andalso valid_role_binding(Group, Tenant, Epoch, Uid, Entry, Current, State)
            end, true, Roles) of
        true ->
            {State#{group_moderation_roles => Bindings#{Key => Roles}}, ok};
        false -> {State, {error, group_moderation_authority_changed}}
    end.

valid_role_binding(Group, Tenant, Epoch, Uid, {Version, Rank}, Current, State)
    when is_integer(Rank), Rank >= 1, Rank =< 5, (Version =:= 1 orelse Rank =:= 1) ->
    case {member_status(Group, Tenant, Epoch, Uid, State), maps:get(Uid, Current, undefined)} of
        {{ok, active, Version}, {Version, Rank}} -> true;
        {{ok, active, Version}, {Older, _}} when Older < Version -> true;
        {{ok, active, Version}, undefined} -> true;
        _ -> false
    end;
valid_role_binding(_, _, _, _, _, _, _) ->
    false.

%% The trusted rejoin command admits ordinary members. Never carry the
%% previous tenure's rank into the new membership.
rejoin_moderation_role(Group, Epoch, {Actor, Version}, State) ->
    Bindings = maps:get(group_moderation_roles, State, #{}),
    Key = {Group, Epoch},
    case maps:find(Key, Bindings) of
        {ok, Roles} ->
            State#{group_moderation_roles := Bindings#{Key := Roles#{Actor => {Version, 1}}}};
        error -> State
    end.

check_moderation_roles(Group, Tenant, Epoch, Actor, Target, State) ->
    Bindings = maps:get(group_moderation_roles, State, #{}),
    Roles = maps:get({Group, Epoch}, Bindings, #{}),
    case {maps:find(Actor, Roles), maps:find(Target, Roles)} of
        {{ok, {ActorVersion, ActorRank}}, {ok, {TargetVersion, TargetRank}}}
            when ActorRank >= 3, ActorRank > TargetRank ->
            case {member_status(Group, Tenant, Epoch, Actor, State),
                  member_status(Group, Tenant, Epoch, Target, State)} of
                {{ok, active, ActorVersion}, {ok, active, TargetVersion}} ->
                    {ok, ActorVersion, TargetVersion};
                _ -> {error, group_moderation_authority_changed}
            end;
        {{ok, _}, {ok, _}} -> {error, group_moderation_denied};
        _ -> {error, group_moderation_authority_unavailable}
    end.

role_change_event(Tenant, Group, Epoch,
        #{actor := Actor, actor_version := AV, target := Target, target_version := TV,
          kind := Kind, rank := Rank, request_id := Request} = Input)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Request), byte_size(Request) > 0, byte_size(Request) =< 128,
         (Kind =:= set_role andalso is_integer(Rank) andalso Rank >= 1 andalso Rank =< 4) orelse
         (Kind =:= transfer andalso (Rank =:= 1 orelse Rank =:= 4)) ->
    case Actor =/= Target andalso lists:all(fun positive/1, [Group, Epoch, Actor, AV, Target, TV]) of
        true ->
            Identity = {Tenant, Group, Epoch, Actor, Request},
            Id = <<"group-role:", (binary:encode_hex(crypto:hash(sha256,
                term_to_binary(Identity, [deterministic, {minor_version, 2}]))))/binary>>,
            Fields = maps:with([actor, actor_version, target, target_version, kind, rank, request_id], Input),
            {ok, #{event_id => Id, idempotency_key => Id,
                partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
                event_type => <<"group.member.role.changed">>, schema_version => 1,
                producer_id => integer_to_binary(Actor),
                payload => term_to_binary({Tenant, Group, Epoch, Fields}, [deterministic, {minor_version, 2}])}};
        false -> {error, invalid_group_role_change}
    end;
role_change_event(_, _, _, _) ->
    {error, invalid_group_role_change}.

%% The caller has checked the current signed session, ownership and generations.
%% Update both role bindings together for transfer without changing the tenure.
apply_role_change(Group, Epoch, #{kind := transfer} = Request, State) ->
    case maps:is_key({Group, Epoch}, maps:get(channel_discussion_role_scopes, State, #{})) of
        true -> {error, channel_discussion_owner_transfer_denied};
        false -> apply_role_change_authorized(Group, Epoch, Request, State)
    end;
apply_role_change(Group, Epoch, Request, State) ->
    apply_role_change_authorized(Group, Epoch, Request, State).

apply_role_change_authorized(Group, Epoch,
        #{actor := Actor, actor_version := AV, target := Target, target_version := TV,
          kind := Kind, rank := Rank}, State) ->
    Key = {Group, Epoch},
    Bindings = maps:get(group_moderation_roles, State, #{}),
    Roles = maps:get(Key, Bindings, #{}),
    ActorRole = maps:get(Actor, Roles, undefined),
    TargetRole = maps:get(Target, Roles, undefined),
    case {Kind, ActorRole, TargetRole} of
        {set_role, {AV, Caller}, {TV, Current}}
            when Caller >= 3, Caller > Current, Caller > Rank ->
            {ok, State#{group_moderation_roles := Bindings#{Key := Roles#{Target := {TV, Rank}}}}};
        {transfer, {AV, 5}, {TV, Current}} when Current < 5 ->
            Changed = Roles#{Actor := {AV, Rank}, Target := {TV, 5}},
            {ok, State#{group_moderation_roles := Bindings#{Key := Changed}}};
        _ ->
            {error, group_role_change_denied}
    end.

role_change_notice(#{event_id := Source, payload := Encoded}, Recipient, Version, Revision) ->
    {Tenant, Group, Epoch,
     #{actor := Actor, actor_version := AV, target := Target, target_version := TV, kind := Kind, rank := Rank}} =
        binary_to_term(Encoded, [safe]),
    Base = #{<<"gid">> => integer_to_binary(Group),
             <<"journal_member_epoch">> => integer_to_binary(Epoch),
             <<"journal_member_version">> => integer_to_binary(Version),
             <<"journal_subject_member_version">> => integer_to_binary(TV),
             <<"journal_control_seq">> => integer_to_binary(Revision)},
    {Action, Body} = case Kind of
        set_role ->
            {<<"group_member_role">>, Base#{<<"user_id">> => integer_to_binary(Target),
                                            <<"role">> => persisted_role(Rank)}};
        transfer ->
            {<<"group_transfer">>, Base#{<<"from_owner_uid">> => integer_to_binary(Actor),
                <<"to_owner_uid">> => integer_to_binary(Target),
                <<"journal_former_owner_version">> => integer_to_binary(AV),
                <<"former_owner_role">> => persisted_role(Rank)}}
    end,
    Payload = iolist_to_binary(json:encode(#{<<"from_id">> => Actor, <<"action">> => Action, <<"payload">> => Body})),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Recipient, Source, Payload),
    Notice.

persisted_role(4) -> 5;
persisted_role(Rank) -> Rank.

mute_audience(Tenant, Group, Epoch, State) ->
    case owned_group(Group, Tenant, Epoch, State) of
        true ->
            Members = group_members(Group, Epoch, State),
            {ok, [{Uid, V} || Uid := #{status := active, version := V} <- Members]};
        false -> {error, group_mute_authority_changed}
    end.

mute_notice(Tenant, #{event_id := Source} = Event, Recipient, Version, Revision) ->
    {ok, Tenant, Group, Epoch, #{actor := Actor, target := Target,
        target_version := TargetVersion, until_ms := Until}} = decode_mute_event(Event),
    Payload = iolist_to_binary(json:encode(#{
        <<"from_id">> => Actor,
        <<"action">> => <<"group_member_mute">>,
        <<"payload">> => #{
            <<"gid">> => integer_to_binary(Group),
            <<"user_id">> => integer_to_binary(Target),
            <<"mute_until">> => Until,
            <<"journal_member_epoch">> => integer_to_binary(Epoch),
            <<"journal_member_version">> => integer_to_binary(Version),
            <<"journal_subject_member_version">> => integer_to_binary(TargetVersion),
            <<"journal_control_seq">> => integer_to_binary(Revision)
        }
    })),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Recipient, Source, Payload),
    Notice.

apply_mute(Tenant, Group, Epoch,
        #{actor := Actor, actor_version := ActorVersion, target := Target,
          target_version := TargetVersion, until_ms := Until}, State) ->
    Members = group_members(Group, Epoch, State),
    case {owned_group(Group, Tenant, Epoch, State), maps:get(Actor, Members, undefined),
            maps:get(Target, Members, undefined)} of
        {true, #{version := ActorVersion, status := active},
            #{version := TargetVersion, status := active} = TargetMember} ->
            Groups = maps:get(group_members, State),
            Changed = Members#{Target => TargetMember#{muted_until_ms := Until}},
            {State#{group_members := Groups#{{Group, Epoch} := Changed}}, ok};
        _ -> {State, {error, group_mute_authority_changed}}
    end.

%% The control event identity is stable across placement retries. Membership
%% generation and the exact edit are part of the immutable payload.
-spec alias_event(binary(), pos_integer(), pos_integer(), pos_integer(), pos_integer(), map()) ->
    {ok, map()} | {error, invalid_group_alias}.
alias_event(Tenant, Group, Epoch, Actor, Version,
        #{request_id := Request, alias := Alias, description := Description})
  when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
       is_integer(Version), Version > 0, Version =< ?MAX_INT,
       is_binary(Request), byte_size(Request) > 0, byte_size(Request) =< 128,
       is_binary(Alias), byte_size(Alias) =< 256,
       is_binary(Description), byte_size(Description) =< 2048 ->
    case valid_alias_text(Alias, 120) andalso valid_alias_text(Description, 2048) of
        true ->
            Identity = term_to_binary({Tenant, Group, Epoch, Actor, Version, Request},
                [deterministic, {minor_version, 2}]),
            Digest = binary:encode_hex(crypto:hash(sha256, Identity)),
            Id = <<"group-alias:", Digest/binary>>,
            Payload = term_to_binary({Tenant, Group, Epoch, Actor, Version, Request, Alias, Description},
                [deterministic, {minor_version, 2}]),
            {ok, #{event_id => Id, idempotency_key => Id,
                   partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
                   event_type => <<"group.member.alias.changed">>, schema_version => 1,
                   producer_id => integer_to_binary(Actor), payload => Payload}};
        _ -> {error, invalid_group_alias}
    end;
alias_event(_, _, _, _, _, _) ->
    {error, invalid_group_alias}.

valid_alias_text(Binary, Limit) ->
    case unicode:characters_to_list(Binary) of
        Text when is_list(Text) -> length(Text) =< Limit andalso not lists:member(0, Text);
        _ -> false
    end.

alias_audience(Group, Epoch, Version, #{actor := Actor, tenant := Tenant} = Proof, Meta, State) ->
    Scope = maps:get(Group, maps:get(personal_group_scopes, State, #{}), undefined),
    case {Scope, member_status(Group, Tenant, Epoch, Actor, State)} of
        {{Tenant, Epoch}, {ok, active, Version}} ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok ->
                    Members = group_members(Group, Epoch, State),
                    {ok, [{Uid, V} || Uid := #{status := active, version := V} <- Members]};
                Error -> Error
            end;
        {{Tenant, Epoch}, _} -> {error, group_member_version_mismatch};
        _ -> {error, group_alias_scope_unavailable}
    end;
alias_audience(_, _, _, _, _, _) ->
    {error, invalid_lease_proof}.

alias_index(Tenant, #{event_id := Source}, Audience) ->
    maps:from_list([
        begin
            {ok, #{event_id := Id}} = imboy_journal_recipient:event(Tenant, Uid, Source, <<>>),
            {Id, {Uid, Version}}
        end || {Uid, Version} <- Audience
    ]).

%% Rebuild from the logged control event, revision and recipient tenure.
-spec alias_notice(binary(), map(), pos_integer(), pos_integer(), pos_integer()) -> map().
alias_notice(Tenant, #{event_id := Source, payload := Body}, Recipient, RecipientVersion, Revision) ->
    {Tenant, Group, Epoch, Actor, ActorVersion, _Request, Alias, Description} = binary_to_term(Body, [safe]),
    Payload = iolist_to_binary(json:encode(#{
        <<"from_id">> => Actor,
        <<"action">> => <<"group_member_alias">>,
        <<"payload">> => #{
            <<"gid">> => integer_to_binary(Group),
            <<"user_id">> => integer_to_binary(Actor),
            <<"alias">> => Alias,
            <<"description">> => Description,
            <<"journal_member_epoch">> => integer_to_binary(Epoch),
            <<"journal_member_version">> => integer_to_binary(RecipientVersion),
            <<"journal_subject_member_version">> => integer_to_binary(ActorVersion),
            <<"journal_control_seq">> => integer_to_binary(Revision)
        }
    })),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Recipient, Source, Payload),
    Notice.

admission_event(Tenant, Group, Epoch, Actor, Token)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Token), byte_size(Token) > 0, byte_size(Token) =< 128 ->
    case lists:all(fun positive/1, [Group, Epoch, Actor]) of
        true ->
            Identity = <<Group:64, Epoch:64, Actor:64>>,
            Id = <<"group-admit:", (binary:encode_hex(Identity))/binary>>,
            {ok, #{event_id => Id, idempotency_key => Id,
                partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
                event_type => <<"group.member.admitted">>, schema_version => 1,
                producer_id => integer_to_binary(Actor),
                payload => <<Identity/binary, (byte_size(Tenant)):8, Tenant/binary, Token/binary>>}};
        false -> {error, invalid_group_admission}
    end;
admission_event(_, _, _, _, _) ->
    {error, invalid_group_admission}.

admit(Group, Tenant, Epoch, Actor, MaxMembers, State)
    when is_integer(MaxMembers), MaxMembers > 0, MaxMembers =< ?MAX_MEMBERS_PER_GROUP ->
    case member_status(Group, Tenant, Epoch, Actor, State) of
        {ok, absent} ->
            case length(active_recipients(Group, Epoch, State)) < MaxMembers of
                true ->
                    Member = #{version => 1, status => active, muted_until_ms => 0},
                    set_member(Group, Tenant, Epoch, Actor, Member, State);
                false -> {State, {error, group_member_capacity_exceeded}}
            end;
        {ok, _, _} -> {State, {error, group_member_version_mismatch}};
        {error, _} = Error -> {State, Error}
    end;
admit(_, _, _, _, _, State) ->
    {State, {error, invalid_group_capacity}}.

%% Only a trusted, already authorized control caller may request readmission.
rejoin_event(Tenant, Group, Epoch, Actor, Version, Position)
  when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
       is_integer(Version), Version > 1, Version < ?MAX_INT,
       is_integer(Position), Position >= 0, Position =< ?MAX_INT ->
    Identity = <<Group:64, Epoch:64, Actor:64, Version:64>>,
    Id = <<"group-rejoin:", (binary:encode_hex(Identity))/binary>>,
    {ok, #{event_id => Id, idempotency_key => Id,
           partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
           event_type => <<"group.member.rejoined">>, schema_version => 1,
           producer_id => integer_to_binary(Actor),
           payload => <<Identity/binary, Position:64, Tenant/binary>>}};
rejoin_event(_, _, _, _, _, _) ->
    {error, invalid_group_rejoin}.

%% Canonical token authority for one verified workspace QR rejoin attempt.
%% The previous parent revision is part of identity, so another refresh cannot
%% publish stale eligibility under an already-used token.
-spec workspace_rejoin_token(binary(),pos_integer(),pos_integer(),pos_integer(),pos_integer(),
    pos_integer(),pos_integer(),binary(),pos_integer()) -> {ok,binary()} | {error,invalid_group_invitation}.
workspace_rejoin_token(T,G,E,U,V,I,IV,H,Base) when is_binary(T), byte_size(T)>0, byte_size(T)=<128,
        is_integer(G),G>0,G=< ?MAX_INT,is_integer(E),E>0,E=< ?MAX_INT,
        is_integer(U),U>0,U=< ?MAX_INT,is_integer(V),V>1,V< ?MAX_INT,
        is_integer(I),I>0,I=< ?MAX_INT,U=/=I,is_integer(IV),IV>0,IV=< ?MAX_INT,
        is_binary(H),byte_size(H)=:=32,is_integer(Base),Base>0,Base< ?MAX_INT ->
    Digest=crypto:hash(sha256,term_to_binary({workspace_qr_rejoin_v1,T,G,E,U,V,I,IV,H,Base},
        [deterministic,{minor_version,2}])),
    {ok,<<"workspace-refresh:qr-rejoin:",(binary:encode_hex(Digest,lowercase))/binary>>};
workspace_rejoin_token(_,_,_,_,_,_,_,_,_) -> {error,invalid_group_invitation}.

%% The notice is generated from ordered input and reproducible from the WAL.
rejoin_notice(Tenant, Group, Epoch, Actor, #{event_id := Source, payload :=
        <<Group:64, Epoch:64, Actor:64, Revoked:64, _Position:64, Tenant/binary>>}) ->
    Payload = iolist_to_binary(io_lib:format(
        "{\"from_id\":~B,\"action\":\"group_member_tenure\",\"payload\":"
        "{\"gid\":\"~B\",\"user_id\":\"~B\",\"journal_member_epoch\":\"~B\","
        "\"journal_member_version\":\"~B\"}}",
        [Actor, Group, Actor, Epoch, Revoked + 1])),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Actor, Source, Payload),
    Notice.

rejoin(Group, Tenant, Epoch, Actor, Version, MaxMembers, Authority, State)
  when is_integer(MaxMembers), MaxMembers > 0 ->
    case join_authorized(Group, Tenant, Epoch, Authority, State) of
        ok -> rejoin_member(Group, Tenant, Epoch, Actor, Version, MaxMembers, State);
        Error -> {State, Error}
    end;
rejoin(_, _, _, _, _, _, _, State) ->
    {State, {error, invalid_group_capacity}}.

join_authorized(_, _, _, public_self_join, _) ->
    ok;
join_authorized(Group, Tenant, Epoch, {inviter, Inviter, Version}, State) ->
    case member_status(Group, Tenant, Epoch, Inviter, State) of
        {ok, active, Version} when is_integer(Version), Version > 0 -> ok;
        _ -> {error, invalid_group_invitation}
    end;
join_authorized(_, _, _, _, _) ->
    {error, invalid_group_invitation}.

rejoin_member(Group, Tenant, Epoch, Actor, Version, MaxMembers, State) ->
    case member_status(Group, Tenant, Epoch, Actor, State) of
        {ok, revoked, Version} ->
            Members = group_members(Group, Epoch, State),
            ActiveCount = maps:fold(fun
                (_, #{status := active}, Count) -> Count + 1;
                (_, _, Count) -> Count
            end, 0, Members),
            case ActiveCount < MaxMembers of
                true ->
                    Member = maps:get(Actor, Members),
                    set_member(Group, Tenant, Epoch, Actor, Member#{version := Version + 1, status := active}, State);
                false -> {State, {error, group_member_capacity_exceeded}}
            end;
        {ok, _} -> {State, {error, group_member_version_mismatch}};
        {ok, _, _} -> {State, {error, group_member_version_mismatch}};
        {error, _} = Error -> {State, Error}
    end.

leave_event(Group, Epoch, Version, #{actor := Actor})
  when is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Version), Version > 0, Version < ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT ->
    Body = <<Group:64, Epoch:64, Actor:64, Version:64>>,
    Id = <<"group-leave:", (binary:encode_hex(Body))/binary>>,
    {ok, #{event_id => Id, idempotency_key => Id,
           partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
           event_type => <<"group.member.left">>, schema_version => 1,
           producer_id => integer_to_binary(Actor), payload => Body}};
leave_event(_, _, _, _) ->
    {error, invalid_group_leave}.

%% Trusted control-plane operation: caller authorizes the administrative
%% intent before sending this command. Group and epoch identify one outcome.
dissolve_event(Tenant, Group, Epoch, Actor)
  when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT ->
    Key = term_to_binary({Tenant, Group, Epoch}, [deterministic]),
    Id = <<"group-dissolve:", (binary:encode_hex(crypto:hash(sha256, Key)))/binary>>,
    {ok, #{event_id => Id, idempotency_key => Id,
        partition_key => <<"c2gctl:", (integer_to_binary(Group))/binary>>,
        event_type => <<"group.dissolved">>, schema_version => 1,
        producer_id => integer_to_binary(Actor),
        payload => term_to_binary({Tenant, Group, Epoch, Actor}, [deterministic])}};
dissolve_event(_, _, _, _) ->
    {error, invalid_group_dissolution}.

%% Construct the same bytes at admission and Ra replay, independent of JSON map ordering.
dissolve_notices(Tenant, Group, Epoch, Actor, Source, Recipients) ->
    [{Recipient, dissolve_notice(Tenant, Group, Epoch, Actor, Source, Recipient)}
     || Recipient <- Recipients].

dissolve_notice(Tenant, Group, Epoch, Actor, Source, Recipient) ->
    Payload = iolist_to_binary(io_lib:format(
        "{\"from_id\":~B,\"action\":\"group_dissolve\",\"payload\":{\"gid\":~B,\"group_terminal_epoch\":~B}}",
        [Actor, Group, Epoch])),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Recipient, Source, Payload),
    Notice.

group_notice_index(Notices) ->
    maps:from_list([{Id, Recipient} || {Recipient, #{event_id := Id}} <- Notices]).

leave_notices(Tenant, Event, Recipients) ->
    [{Recipient, leave_notice(Tenant, Event, Recipient)} || Recipient <- Recipients].

leave_notice(Tenant, #{event_type := <<"group.member.removed">>,
                       payload := <<Body:32/binary, _:128>>} = Event, Recipient) ->
    leave_notice(Tenant, Event#{payload := Body}, Recipient);
leave_notice(Tenant, #{event_id := Source, payload := <<Group:64, Epoch:64, Actor:64, Version:64>>}, Recipient) ->
    Payload = iolist_to_binary(io_lib:format(
        "{\"from_id\":~B,\"action\":\"group_member_leave\",\"payload\":{\"gid\":~B,\"leave_uid\":~B,\"leave_epoch\":~B,\"leave_version\":~B}}",
        [Actor, Group, Actor, Epoch, Version + 1])),
    {ok, Notice} = imboy_journal_recipient:event(Tenant, Recipient, Source, Payload),
    Notice.

%% Identity is scoped to the device and the original committed WAL event.
receipt_event(Group, Epoch, #{event_id := TargetId, partition_seq := TargetSeq},
        #{actor := Actor, device := Device})
  when is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
       is_integer(TargetSeq), TargetSeq > 0, TargetSeq =< ?MAX_INT,
       is_binary(TargetId), byte_size(TargetId) > 0, byte_size(TargetId) =< 256,
       is_binary(Device), byte_size(Device) > 0, byte_size(Device) =< 256 ->
    Body = term_to_binary({Group, Epoch, Actor, Device, TargetId, TargetSeq}, [deterministic]),
    Id = <<"group-device-ack:", (binary:encode_hex(crypto:hash(sha256, Body)))/binary>>,
    {ok, #{event_id => Id, idempotency_key => Id,
           partition_key => <<"c2gack:", (integer_to_binary(Group))/binary>>,
           event_type => <<"sync.c2g_device_ack.v1">>, schema_version => 1,
           producer_id => integer_to_binary(Actor), payload => Body}};
receipt_event(_, _, _, _) ->
    {error, invalid_group_device_ack}.

%% The ID is scoped to the action request rather than its mutable content.
%% Reusing the same ID with different content is an idempotency conflict.
%% `target_msg_id` is the client-visible id of the addressed message; the
%% machine addresses the WAL by `target` (the deterministic message event id),
%% but delivery and the read model need the id a client can match on. It is
%% part of the body, not of the event id derivation.
action_event(Group, Epoch, #{kind := read, member_version := Version,
        read_msg_ids := Ids, target := Target, target_msg_id := Last} = Request, Proof)
  when is_integer(Version), Version > 0, Version =< ?MAX_INT,
       is_list(Ids), Ids =/= [], length(Ids) =< 100, map_size(Request) =:= 8 ->
    Legacy = maps:without([member_version, read_msg_ids], Request),
    case {valid_read_batch(Ids, Last, Target), action_event(Group, Epoch, Legacy, Proof)} of
        {true, {ok, Event}} ->
            #{actor := Actor} = Proof,
            Body = term_to_binary({Group, Epoch, Actor, Request}, [deterministic]),
            {ok, Event#{schema_version => 2, payload => Body}};
        _ -> {error, invalid_group_action}
    end;
action_event(Group, Epoch, #{id := Id, target := Target, kind := Kind,
        content := Content, window_ms := Window, target_msg_id := TargetMsgId} = Request,
        #{actor := Actor})
  when is_integer(Group), Group > 0, Group =< ?MAX_INT,
       is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_INT,
       is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
       is_binary(Id), byte_size(Id) > 0, byte_size(Id) =< 40,
       is_binary(Target), byte_size(Target) > 0, byte_size(Target) =< 256,
       is_binary(TargetMsgId), byte_size(TargetMsgId) > 0, byte_size(TargetMsgId) =< 40,
       is_binary(Content), byte_size(Content) =< 65535,
       is_integer(Window), Window >= 0, Window =< ?MAX_INT,
       map_size(Request) =:= 6 ->
    case valid_action(Kind, Content, Window) of
        true ->
            Key = term_to_binary({Group, Epoch, Actor, Kind, Id}, [deterministic]),
            EventId = <<"group-action:", (binary:encode_hex(crypto:hash(sha256, Key)))/binary>>,
            Body = term_to_binary({Group, Epoch, Actor, Request}, [deterministic]),
            {ok, #{event_id => EventId, idempotency_key => EventId,
                partition_key => <<"c2gact:", (integer_to_binary(Group))/binary>>,
                event_type => <<"message.c2g.action.v1">>, schema_version => 1,
                producer_id => integer_to_binary(Actor), payload => Body}};
        false ->
            {error, invalid_group_action}
    end;
action_event(_, _, _, _) ->
    {error, invalid_group_action}.

valid_read_batch(Ids, Last, Target) ->
    lists:all(fun(Id) -> is_binary(Id) andalso byte_size(Id) > 0 andalso byte_size(Id) =< 40 end, Ids)
        andalso length(lists:usort(Ids)) =:= length(Ids)
        andalso lists:last(Ids) =:= Last
        andalso read_target_id(Last) =:= Target.

read_target_id(Id) ->
    <<"c2g:", (binary:encode_hex(crypto:hash(sha256, Id)))/binary>>.

valid_action(read, <<>>, 0) -> true;
valid_action(revoke, <<>>, 120000) -> true;
valid_action(edit, Content, _) -> byte_size(Content) > 0;
valid_action(_, _, _) -> false.

%% Active membership of the acting generation, for fan-out and replay gating.
%% Only an active member of the owned generation may enumerate it; the WAL
%% machine has already verified the session lease. The list is not an authority
%% for delivery — each recipient still passes check_receive on its own proof.
action_recipients(Group, Epoch, #{actor := Actor, tenant := Tenant}, State) ->
    case {owned_group(Group, Tenant, Epoch, State),
          maps:get(Actor, group_members(Group, Epoch, State), undefined)} of
        {true, #{status := active}} ->
            {ok, active_recipients(Group, Epoch, State)};
        {true, _} ->
            {error, group_action_denied};
        _ ->
            {error, group_owner_mismatch}
    end;
action_recipients(_, _, _, _) ->
    {error, invalid_lease_proof}.

leave(Group, Epoch, Version, #{actor := Actor, tenant := Tenant} = Proof, Meta, State)
  when is_integer(Version), Version > 0, Version < ?MAX_INT ->
    case owned_group(Group, Tenant, Epoch, State) of
        true ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok -> leave_member({Group, Epoch}, Actor, Version, Meta, State);
                Error -> {State, Error}
            end;
        false ->
            {State, {error, group_owner_mismatch}}
    end;
leave(_, _, _, _, _, State) ->
    {State, {error, invalid_group_leave}}.

leave_member({Group, Epoch} = Key, Actor, Version, Meta, State) ->
    NextVersion = Version + 1,
    case maps:get(Actor, group_members(Group, Epoch, State), undefined) of
        #{version := Version, status := active} = Member ->
            case self_leave_allowed(Meta, Key, Actor, Version, State) of
                ok ->
                    Revoked = Member#{version => NextVersion, status => revoked},
                    {Next, ok} = put_member(Key, Actor, Revoked, State),
                    {Next, {ok, revoked, NextVersion}};
                Error -> {State, Error}
            end;
        #{version := NextVersion, status := revoked} ->
            {State, {ok, already_revoked, NextVersion}};
        _ ->
            {State, {error, group_member_version_mismatch}}
    end.

%% Transfer changes the rank without changing the tenure. Check in both the
%% audience query and the final append, including requests from older nodes.
self_leave_allowed(#{machine_version := V}, Key, Actor, Version, State) when V >= 48 ->
    Roles = maps:get(Key, maps:get(group_moderation_roles, State, #{}), #{}),
    case maps:get(Actor, Roles, undefined) of
        {Version, 5} -> {error, owner_must_transfer_or_disband};
        {Version, Rank} when is_integer(Rank), Rank >= 1, Rank < 5 -> ok;
        _ -> {error, group_role_authority_unavailable}
    end;
self_leave_allowed(_, _, _, _, _) ->
    ok. % Replay through v47.

member_status(Group, Tenant, Epoch, Actor, State)
  when is_integer(Actor), Actor > 0, Actor =< ?MAX_INT ->
    case owned_group(Group, Tenant, Epoch, State) of
        true ->
            case maps:get(Actor, group_members(Group, Epoch, State), undefined) of
                #{status := Status, version := Version} -> {ok, Status, Version};
                undefined -> {ok, absent}
            end;
        false -> {error, group_owner_mismatch}
    end;
member_status(_, _, _, _, _) ->
    {error, invalid_group_member}.

check_send(Group, Epoch, MemberVersion, #{actor := Actor, tenant := Tenant} = Proof, Meta, State) ->
    case owned_group(Group, Tenant, Epoch, State) of
        true ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok ->
                    case imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Actor, Meta, State) of
                        ok -> check_member(Group, Epoch, Actor, MemberVersion, maps:get(system_time, Meta), State);
                        Error -> Error
                    end;
                Error -> Error
            end;
        false ->
            {error, group_owner_mismatch}
    end;
check_send(_, _, _, _, _, _) ->
    {error, invalid_lease_proof}.

check_receive(Group, Epoch, Recipients, #{actor := Actor, tenant := Tenant} = Proof, Meta, State) ->
    Member = maps:get(Actor, group_members(Group, Epoch, State), undefined),
    case {owned_group(Group, Tenant, Epoch, State), Member, sets:is_element(Actor, Recipients)} of
        {true, #{status := active}, true} ->
            case imboy_journal_lease:check(session, Proof, Meta, State) of
                ok -> imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Actor, Meta, State);
                Error -> Error
            end;
        _ ->
            {error, group_delivery_denied}
    end;
check_receive(_, _, _, _, _, _) ->
    {error, invalid_lease_proof}.

send_context(Group, Epoch, #{actor := Actor} = Proof, Meta, State) ->
    Member = maps:get(Actor, group_members(Group, Epoch, State), #{}),
    Version = maps:get(version, Member, undefined),
    case check_send(Group, Epoch, Version, Proof, Meta, State) of
        ok ->
            {ok, #{member_version => Version, recipient_uids => active_recipients(Group, Epoch, State)}};
        Error ->
            Error
    end;
send_context(_, _, _, _, _) ->
    {error, invalid_lease_proof}.

%% Explicit enterprise system principal: no fabricated member or rank.
%% Its source/target grant is independently checked by the committed command.
enterprise_system_send_context(Group, Epoch,
        #{tenant := Tenant, actor := Shadow, device := <<"enterprise-http:v1">>} = Proof,
        Meta, State) ->
    Parent = maps:get({Group, Epoch}, maps:get(group_parent_authority, State, #{}), undefined),
    case {owned_group(Group, Tenant, Epoch, State), Parent,
          imboy_journal_lease:check(session, Proof, Meta, State)} of
        {true, {Tenant, _, {active, _, _, _}}, ok} ->
            Uids = active_recipients(Group, Epoch, State),
            %% Recipients need current read authority; an entirely read-only
            %% parent cannot accept a new announcement. Shadow is never a
            %% recipient/member, even if corrupt data would list it.
            Valid = Uids =/= [] andalso member_status(Group, Tenant, Epoch, Shadow, State) =:= {ok, absent} andalso
                lists:all(fun(Uid) ->
                    imboy_journal_parent_auth:check_read(Tenant, Group, Epoch, Uid, Meta, State) =:= ok
                end, Uids) andalso
                lists:any(fun(Uid) ->
                    imboy_journal_parent_auth:check_write(Tenant, Group, Epoch, Uid, Meta, State) =:= ok
                end, Uids),
            case Valid of
                true -> {ok, #{recipient_uids => Uids}};
                false -> {error, group_parent_authority_unavailable}
            end;
        {false, _, _} -> {error, group_owner_mismatch};
        {true, _, {error, _} = Error} -> Error;
        _ -> {error, group_parent_authority_unavailable}
    end;
enterprise_system_send_context(_, _, _, _, _) -> {error, invalid_lease_proof}.

owned_group(Group, Tenant, Epoch, State) when is_integer(Group), Group > 0, Group =< ?MAX_INT ->
    Partition = <<"c2g:", (integer_to_binary(Group))/binary>>,
    Owners = maps:get(partition_owners, State, #{}),
    Cutovers = maps:get(partition_cutovers, State, #{}),
    case {maps:get(Partition, Owners, undefined), maps:get(Partition, Cutovers, undefined)} of
        {{_, {active, Epoch}}, #{tenant := Tenant, cutover_epoch := Epoch}} -> true;
        _ -> false
    end;
owned_group(_, _, _, _) ->
    false.

put_member(Key, Actor, #{version := Version} = Member, State) ->
    Groups = maps:get(group_members, State, #{}),
    Members = maps:get(Key, Groups, #{}),
    Count = maps:get(group_member_count, State, 0),
    case maps:find(Actor, Members) of
        {ok, Member} ->
            {State, ok};
        {ok, #{version := Previous}} when Version =< Previous ->
            {State, {error, stale_group_member_version}};
        error when Count >= ?MAX_MEMBERS; map_size(Members) >= ?MAX_MEMBERS_PER_GROUP ->
            {State, {error, group_member_capacity_exceeded}};
        Existing ->
            Added = case Existing of error -> 1; _ -> 0 end,
            {State#{group_members => Groups#{Key => Members#{Actor => Member}},
                    group_member_count => Count + Added}, ok}
    end.

check_member(Group, Epoch, Actor, Version, Now, State) ->
    case maps:get(Actor, group_members(Group, Epoch, State), undefined) of
        #{version := Version, status := active, muted_until_ms := MutedUntil} when Now >= MutedUntil ->
            ok;
        #{version := Version, status := active} ->
            {error, group_member_muted};
        _ ->
            {error, group_member_version_mismatch}
    end.

%% Compare the caller-supplied WAL snapshot with the ordered active membership.
%% Canonical ordering makes identical retries independent of map traversal order.
recipients_match(Group, Epoch, Recipients, State) ->
    Recipients =:= active_recipients(Group, Epoch, State).

active_recipients(Group, Epoch, State) ->
    Active = maps:fold(fun
        (Actor, #{status := active}, Acc) -> [Actor | Acc];
        (_Actor, _Member, Acc) -> Acc
    end, [], group_members(Group, Epoch, State)),
    lists:sort(Active).

group_members(Group, Epoch, State) ->
    maps:get({Group, Epoch}, maps:get(group_members, State, #{}), #{}).

valid_member(#{version := V, status := Status, muted_until_ms := MutedUntil} = Member) ->
    map_size(Member) =:= 3 andalso positive(V) andalso
        (Status =:= active orelse Status =:= revoked) andalso
        is_integer(MutedUntil) andalso MutedUntil >= 0 andalso MutedUntil =< ?MAX_INT;
valid_member(_) ->
    false.

positive(Value) ->
    is_integer(Value) andalso Value > 0 andalso Value =< ?MAX_INT.
