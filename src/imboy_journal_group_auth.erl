-module(imboy_journal_group_auth).

-export([bootstrap/4, set_member/6, leave/6, leave_event/4, receipt_event/4, action_event/4, action_recipients/4, member_status/5, check_send/6, check_receive/6, send_context/5, recipients_match/4]).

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
                ok -> leave_member({Group, Epoch}, Actor, Version, State);
                Error -> {State, Error}
            end;
        false ->
            {State, {error, group_owner_mismatch}}
    end;
leave(_, _, _, _, _, State) ->
    {State, {error, invalid_group_leave}}.

leave_member({Group, Epoch} = Key, Actor, Version, State) ->
    NextVersion = Version + 1,
    case maps:get(Actor, group_members(Group, Epoch, State), undefined) of
        #{version := Version, status := active} = Member ->
            {Next, ok} = put_member(Key, Actor, Member#{version => NextVersion, status => revoked}, State),
            {Next, {ok, revoked, NextVersion}};
        #{version := NextVersion, status := revoked} ->
            {State, {ok, already_revoked, NextVersion}};
        _ ->
            {State, {error, group_member_version_mismatch}}
    end.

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
                ok -> check_member(Group, Epoch, Actor, MemberVersion, maps:get(system_time, Meta), State);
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
            imboy_journal_lease:check(session, Proof, Meta, State);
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
