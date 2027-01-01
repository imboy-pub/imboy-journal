-module(imboy_journal).
-export([cs_legacy_reservation/4, cs_conversation_replay/3, cs_response_state/4, cs_conversation_response/3]).
-export([append_cs_widget_event/3, cs_widget_receipt/3, cs_widget_replay/3, cs_widget_response/3]).
-export([append_cs_device_ack/3, verify_cs_device_ack/2]).
-export([peer_leave_status/8, remove_group_member/5]).
-export([append_fenced_event/3, fenced_event_receipt/3, fenced_event_id/4, fenced_event_id_for_request/2, fenced_event_partition/2, verify_fenced_event/2]).

-export([enable_group_encryption/5]).
-export([rejoin_group/9, group_rejoin_context/5, check_group_replay_tenure/5]).
-export([group_control_ready/1, append_group_alias/6, record_personal_group_scope/4, personal_group_scope_ready/4, check_group_alias_notice/8, group_alias_member_context/3]).
-export([hold_group_parent_authority/6, publish_group_parent_authority/7, check_group_parent_authority/5, revoke_group_parent_member/8, group_parent_departure_snapshot/7, group_parent_departure_ready/5]).
-export([supports_personal_group_activation/1, supports_workspace_group_activation/1, supports_read_only_group_parent/1, activate_parent_group_baseline/7, admit_channel_group_member/8, supports_channel_admission/1]).
-export([append_enterprise_channel/4, channel_audience/3]).
-export([append_group_with_sequence/6, append_enterprise_group/7, enterprise_group_send_context/4]).
-export([enterprise_system_group_member_context/2,mutate_enterprise_system_group_members/4,
    enterprise_system_group_member_context_with_reader_epoch/4,
    mutate_enterprise_system_group_members_with_reader_epoch/6,
    enterprise_system_group_member_receipt/4, enterprise_system_group_member_publication/3, settle_enterprise_system_group_member_receipt/4,
    install_enterprise_group_member_control_floor/3]).
-export([enterprise_system_group_send_context/7, append_enterprise_system_group/6,
    append_enterprise_system_group_with_reader_epoch/8, install_c2g_system_reader_floor/5]).
-export([register_embedded_system_reader/2, install_embedded_system_reader_floor/5,
    embedded_system_reader_epoch/1]).
-export([c2g_reader_floor_status/1, c2g_attachment_write_ready/1, c2g_attachment_reader_identity/1, ensure_embedded_reader_floor/2, install_c2g_reader_floor/5, append_group_with_reader_epoch/8]).
-export([append_group_role_change/4, group_role_receipt/4, check_group_role_notice/5, bind_parent_group_moderation_roles/5, bind_channel_group_moderation_roles/5, parent_group_moderation_roles_ready/5]).
-export([append_group_mute/5, append_authorized_group_mute/4, check_group_mute_notice/8, bind_group_moderation_roles/5]).
-export([expiring_grant/3, publish_enterprise_resource/3, reserve_enterprise_nonce/4, enterprise_nonce_cutover/3, enterprise_receipt_cutover/3, claim_external_enterprise_receipt/4, settle_external_enterprise_receipt/4]).
-export([revision_fence/3, append_c2c_mutation/4, verify_c2c_mutation/2, c2c_read_source_positions/2, c2c_projected_read_source_positions/2, c2c_mutation_accepted_at/2, c2c_mutation_replay_refs/4]).
-export([due_recipient_hints/2, complete_recipient_hint/3, scheduled_recipient_mutation/6, scheduled_recipient_holds/4]).
-export([append_recipient/5, append_recipient_at/6, cancel_scheduled_recipient/4, recipient_replay_refs/4, s2c_replay_refs/4, verify_recipient/2]).
-export([confirmed_c2c_devices/5, append_group_device_ack/5, c2c_replay_refs/4, append_c2c_device_ack/3, append_c2c_message_ack/3]).
-export([append_s2c_device_ack/3, verify_s2c_device_ack/2, s2c_delete_replay_refs/4, verify_s2c_delete/2, append_s2c_delete/6, s2c_group_recipient_status/6, check_s2c_group_recipient/5]).
-export([activate_group_cutover/5, activate_group_baseline/6, set_group_member/6, leave_group/5, dissolve_group/5, group_member_status/5, group_member_status_batch/4, check_group_send/5, group_send_context/4, group_replay_ranges/2, check_group_replay/5, check_group_delivery/5, check_group_delivery_batch/5, append_group/6, append_group_action/5, group_action_recipients/4, group_action_replay_ranges/2, check_group_action_replay/5]).

-export([
    append/1,
    append/2,
    append/3,
    append_if_owner/3,
    append_if_sequence/3,
    append_rtc_signal/4,
    rtc_partition/3,
    rtc_connection_key/1,
    read_rtc_call/3,
    reclaim_expired_rtc/2,
    append_if_owner_and_lease/4,
    append_if_owner_and_revisions/5,
    append_if_session_lease/3,
    append_enterprise_c2c/5,
    transition_partition_owner/4,
    partition_owner/2,
    activate_partition_cutover/7,
    partition_cutover/2,
    current_lease_versions/3, ensure_lease_versions/3, ensure_enterprise_lease_versions_at/3, set_lease_fence/4, protect_partition/3, check_session_lease/2, check_c2c_lease/2,
    check_rtc_delivery_leases/4,
    check_rtc_sibling_leases/4,
    check_rtc_sender_at_head/3,
    get_event/1,
    get_event/2,
    get_event/3,
    read_partition/2,
    read_partition/3,
    read_partition/4,
    read_partition_page/4,
    read_partition_page/5,
    snapshot/1, snapshot/2,
    checkpoint/3,
    checkpoint/4,
    checkpoint_position/2,
    list_partitions/0,
    partition_head/2,
    fenced_partition_progress/3,
    overview/0,
    set_retention_policy/1, set_retention_policy/2,
    health/0,
    health/1,
    server_id/0
]).

-type server_id() :: {atom(), node()}.
-type event() :: map().
-type timeout_ms() :: pos_integer() | infinity.

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    try imboy_journal_cluster:server_id()
    catch
        exit:_ -> {error, not_started}
    end.

-spec append(event()) -> term().
append(Event) ->
    append(Event, default_timeout()).

-spec append(event(), timeout_ms()) -> term().
append(Event, Timeout) ->
    with_server(fun(ServerId) -> append(ServerId, Event, Timeout) end).

-spec append(server_id(), event(), timeout_ms()) -> term().
append(ServerId, Event, Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    case validate(Event) of
        ok -> append_command(ServerId, {append, Event}, Event, Timeout);
        Error -> Error
    end;
append(_ServerId, _Event, _Timeout) ->
    {error, invalid_timeout}.

safe_call(Fun) ->
    try Fun()
    catch exit:Reason -> {error, {journal_unavailable, Reason}}
    end.

-type partition_owner() :: unowned | {active | retired, pos_integer()}.

-spec append_if_owner(event(), pos_integer(), timeout_ms()) -> term().
append_if_owner(Event, Epoch, Timeout) ->
    case validate(Event) of
        ok -> append_command_for_server({append_if_owner, Epoch, Event}, Event, Timeout);
        Error -> Error
    end.

-spec append_if_sequence(event(), non_neg_integer(), timeout_ms()) -> term().
append_if_sequence(Event, ExpectedSequence, Timeout)
    when is_integer(ExpectedSequence), ExpectedSequence >= 0 ->
    case validate(Event) of
        ok -> append_command_for_server({append_if_sequence, ExpectedSequence, Event}, Event, Timeout);
        Error -> Error
    end;
append_if_sequence(_, _, _) ->
    {error, invalid_expected_sequence}.

-spec rtc_partition(binary(), pos_integer(), pos_integer()) -> binary().
rtc_partition(Tenant, Actor, Peer) ->
    imboy_journal_lease:rtc_partition(Tenant, Actor, Peer).

-spec append_rtc_signal(event(), non_neg_integer(), map(), timeout_ms()) -> term().
append_rtc_signal(Event, ExpectedSeq, Proof, Timeout)
    when is_integer(ExpectedSeq), ExpectedSeq >= 0, is_map(Proof) ->
    case validate(Event) of
        ok -> append_command_for_server({append_rtc_signal, ExpectedSeq, Proof, Event}, Event, Timeout);
        Error -> Error
    end;
append_rtc_signal(_, _, _, _) ->
    {error, invalid_rtc_append}.

append_command_for_server(Command, Event, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    with_server(fun(ServerId) -> append_command(ServerId, Command, Event, Timeout) end);
append_command_for_server(_Command, _Event, _Timeout) ->
    {error, invalid_timeout}.

%% A previous WAL fingerprint version may require reading the retained original payload.
%% A legacy hash mismatch can result from the atom order in the VM that wrote
%% the snapshot. The append has already checked the partition owner/protection.
%% Only a complete retained WAL event equal to the request proves a duplicate.
append_command(ServerId, Command, Event, Timeout) ->
    Deadline = deadline(Timeout),
    case admitted_command(ServerId, Command, Deadline, Timeout) of
        {ok, {error, legacy_idempotency_unverified}, _} = Result ->
            verify_historical_retry(ServerId, Event, Deadline, Result);
        Result -> Result
    end.

admitted_command(ServerId, Command, Deadline, Timeout) ->
    Bytes = erlang:external_size(Command),
    case safe_call(fun() -> ra:consistent_aux(ServerId, {admit, Bytes}, Timeout) end) of
        {ok, ok, Leader} ->
            Remaining = remaining(Deadline),
            case Remaining > 0 of
                true -> safe_call(fun() -> ra:process_command(Leader, Command, Remaining) end);
                false -> {timeout, ServerId}
            end;
        {ok, {error, _} = Error, _Leader} -> Error;
        Other -> Other
    end.

verify_historical_retry(ServerId, #{event_id := Id, partition_key := P} = Event, Deadline, Fallback) ->
    case wal_read_command(ServerId, fun(Ref) -> {read_event, Id, self(), Ref} end,
                          remaining(Deadline)) of
        {ok, {ok, #{partition_seq := Seq} = Stored}, ReadServer} ->
            case maps:remove(partition_seq, Stored) =:= Event of
                true -> {ok, {ok, duplicate, Id, P, Seq}, ReadServer};
                false -> {ok, {error, idempotency_conflict}, ReadServer}
            end;
        {ok, {error, not_found}, _} -> Fallback;
        Error -> Error
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

remaining(infinity) -> infinity;
remaining(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

%% Lease validity is linearized at the replicated Ra command admission
%% timestamp (Meta.system_time), not at local enqueue or delayed apply time.
%% A command admitted before expiry may commit after expiry when quorum returns.
%% Revocation is ordered by the same Ra log: a revocation before this command
%% rejects it; a revocation after it cannot retroactively revoke the append.
-spec append_if_owner_and_lease(event(), pos_integer(), map(), timeout_ms()) -> term().
append_if_owner_and_lease(Event, _, _, _)
    when is_map_key(revision_preconditions_required,Event);
         is_map_key(revision_precondition_digest,Event) ->
    {error,revision_precondition_required};
append_if_owner_and_lease(Event, Epoch, Proof, Timeout)
    when is_integer(Epoch), Epoch > 0, is_map(Proof) ->
    case {validate(Event), imboy_journal_lease:valid_proof(c2c_send, Proof)} of
        {ok, true} ->
            append_command_for_server(
                {append_if_owner_and_lease, Epoch, Proof, Event}, Event, Timeout
            );
        {{error, _} = Error, _} -> Error;
        {_, false} -> {error, invalid_lease_proof}
    end;
append_if_owner_and_lease(_, _, _, _) ->
    {error, invalid_owner_lease_append}.

-spec append_if_owner_and_revisions(event(), pos_integer(), map(), list(), timeout_ms()) -> term().
append_if_owner_and_revisions(#{revision_preconditions_required:=true}=Event,Epoch,Proof,Expected,Timeout)
    when is_integer(Epoch),Epoch>0,is_map(Proof),not is_map_key(revision_precondition_digest,Event) ->
    case {validate(Event),imboy_journal_lease:valid_proof(c2c_send,Proof),
          imboy_journal_revision_fence:valid_expected(Expected)} of
        {ok,true,true} ->
            append_command_for_server({append_if_owner_and_revisions,Epoch,Proof,Expected,Event},Event,Timeout);
        {{error,_}=Error,_,_} -> Error;
        {_,false,_} -> {error,invalid_lease_proof};
        _ -> {error,invalid_revision_precondition}
    end;
append_if_owner_and_revisions(_,_,_,_,_) -> {error,invalid_revision_precondition}.

%% Atomic machine-verified session lease append for proof-derived channels
%% (devack device_ack and act read/ack). Used identically by embedded local
%% routing and the narrow transport so local/remote fencing never diverge.
-spec append_if_session_lease(map(), event(), timeout_ms()) -> term().
append_if_session_lease(Proof, Event, Timeout) when is_map(Proof), is_map(Event) ->
    case {validate(Event), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} ->
            append_command_for_server(
                {append_if_session_lease, Proof, Event}, Event, Timeout
            );
        {{error, _} = Error, _} -> Error;
        {_, false} -> {error, invalid_lease_proof}
    end;
append_if_session_lease(_, _, _) ->
    {error, invalid_lease_proof}.

%% Authority is constructed by the trusted caller from the verified signed
%% request and all required resource fences. The device lease is independent.
-spec append_enterprise_c2c(event(), pos_integer(), map(), map(), timeout_ms()) -> term().
append_enterprise_c2c(Event, Epoch, Lease, Authority, Timeout)
    when is_integer(Epoch), Epoch > 0, is_map(Lease), is_map(Authority) ->
    case {validate(Event), imboy_journal_lease:valid_enterprise_proof(Lease)} of
        {ok, true} ->
            append_command_for_server({append_enterprise_c2c_bound, Epoch, Lease, Authority, Event}, Event, Timeout);
        {{error, _} = Error, _} -> Error;
        {_, false} -> {error, invalid_lease_proof}
    end;
append_enterprise_c2c(_, _, _, _, _) ->
    {error, invalid_owner_lease_append}.

%% Ownership is a routing fence. A minority or an older machine must never
%% answer "unowned" and send the caller to a second writer.
-spec partition_owner(binary(), timeout_ms()) -> term().
partition_owner(Partition, Timeout)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    wal_owner_command({partition_owner, Partition}, Timeout);
partition_owner(_, _) ->
    {error, invalid_partition_key}.

%% Persist the legacy sequence bridge beside ownership in the same Ra log.
%% Backend must never need PostgreSQL to recover the conversation sequence offset.
-spec activate_partition_cutover(binary(), binary(), pos_integer(), pos_integer(),
                                  pos_integer(), non_neg_integer(), timeout_ms()) -> term().
activate_partition_cutover(Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater, Timeout) ->
    wal_owner_command(
        {activate_partition_cutover, Partition, Tenant, Epoch, JournalStart, ConvStart, LegacyHighWater},
        Timeout
    ).

-spec partition_cutover(binary(), timeout_ms()) -> term().
partition_cutover(Partition, Timeout)
    when is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 256 ->
    wal_owner_command({partition_cutover, Partition}, Timeout);
partition_cutover(_, _) ->
    {error, invalid_partition_key}.

-spec transition_partition_owner(binary(), partition_owner(), partition_owner(), timeout_ms()) -> term().
transition_partition_owner(Partition, From, To, Timeout) ->
    wal_owner_command({transition_partition_owner, Partition, From, To}, Timeout).

%% Requires a committed PostgreSQL group write fence supplied by the trusted
%% cutover coordinator. Older Ra machine versions reject the command.
-spec activate_group_cutover(pos_integer(), binary(), pos_integer(), non_neg_integer(), timeout_ms()) -> term().
activate_group_cutover(Group, Tenant, Epoch, PGHighWater, Timeout) ->
    wal_owner_command({activate_group_cutover, Group, Tenant, Epoch, PGHighWater}, Timeout).

%% Snapshot and partition ownership become observable together.
-spec activate_group_baseline(pos_integer(), binary(), pos_integer(), non_neg_integer(), map(), timeout_ms()) -> term().
activate_group_baseline(Group, Tenant, Epoch, PGHighWater, Members, Timeout)
    when is_map(Members), map_size(Members) > 0, map_size(Members) =< 5000 ->
    wal_owner_command({activate_group_baseline, Group, Tenant, Epoch, PGHighWater, Members}, Timeout);
activate_group_baseline(_, _, _, _, _, _) ->
    {error, invalid_group_baseline}.

activate_parent_group_baseline(Group, Tenant, Epoch, PGHighWater, Members, Token, Timeout)
    when is_map(Members), map_size(Members) > 0, map_size(Members) =< 5000 ->
    wal_owner_command({activate_parent_group_baseline, Group, Tenant, Epoch, PGHighWater, Members, Token}, Timeout);
activate_parent_group_baseline(_, _, _, _, _, _, _) ->
    {error, invalid_group_baseline}.

supports_channel_admission(Timeout) ->
    wal_owner_command(supports_channel_admission, Timeout).

%% The Backend must verify channel eligibility and reserve the exact Ra hold.
admit_channel_group_member(Tenant, Group, Epoch, Actor, Capacity, Revision, Token, Timeout) ->
    wal_owner_command({admit_channel_group_member, Tenant, Group, Epoch, Actor, Capacity, Revision, Token}, Timeout).

%% Ordered probe for deployment admission. A local code version cannot prove
%% that the Ra cluster has activated the corresponding command contract.
-spec group_control_ready(timeout_ms()) -> term().
group_control_ready(Timeout) ->
    wal_owner_command(group_control_ready, Timeout).

%% Trusted Backend caller; authorization must precede the command.
-spec append_group_mute(binary(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
append_group_mute(Tenant, Group, Epoch, Request, Timeout) ->
    case imboy_journal_group_auth:mute_event(Tenant, Group, Epoch, Request) of
        {ok, Event} ->
            Deadline = deadline(Timeout),
            case wal_owner_command({group_mute_context, Tenant, Group, Epoch}, remaining(Deadline)) of
                {ok, {ok, Revision, Audience}, _} ->
                    Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
                    Command = {append_group_mute, Tenant, Group, Epoch, Request, Event, Revision, Index},
                    append_command_for_server(Command, Event, remaining(Deadline));
                Error -> Error
            end;
        Error -> Error
    end.

append_authorized_group_mute(Group, #{target := Target} = Input,
        #{tenant := Tenant, actor := Actor} = Proof, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    case imboy_journal_lease:valid_proof(session, Proof) of
        false -> {error, invalid_lease_proof};
        true ->
            case wal_owner_command({authorized_group_mute_context, Group, Target, Proof}, remaining(Deadline)) of
                {ok, {ok, Epoch, ActorVersion, TargetVersion, Revision, Audience}, _} ->
                    Request = Input#{actor => Actor, actor_version => ActorVersion, target_version => TargetVersion},
                    case imboy_journal_group_auth:mute_event(Tenant, Group, Epoch, Request) of
                        {ok, Event} ->
                            Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
                            Command = {append_group_mute, Tenant, Group, Epoch, Request, Event, Revision, Index},
                            append_command_for_server({authorized_group_mute, Proof, Command}, Event, remaining(Deadline));
                        Error -> Error
                    end;
                Error -> Error
            end
    end;
append_authorized_group_mute(_, _, _, _) ->
    {error, invalid_group_mute}.

-spec append_group_role_change(pos_integer(), map(), map(), timeout_ms()) -> term().
append_group_role_change(Group, #{target := Target} = Input,
        #{tenant := Tenant, actor := Actor} = Proof, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    case imboy_journal_lease:valid_proof(session, Proof) of
        false -> {error, invalid_lease_proof};
        true ->
            Context = case wal_owner_command({group_role_request_context, Group, Input, Proof}, remaining(Deadline)) of
                {ok, {error, unsupported_command}, _} ->
                    wal_owner_command({group_role_change_context, Group, Target, Proof}, remaining(Deadline));
                Other -> Other
            end,
            case Context of
                {ok, {ok, Epoch, AV, TV, Revision, Audience}, _} ->
                    Request = Input#{actor => Actor, actor_version => AV, target_version => TV},
                    case imboy_journal_group_auth:role_change_event(Tenant, Group, Epoch, Request) of
                        {ok, Event} ->
                            Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
                            Command = {append_group_role_change, Group, Epoch, Request, Proof, Event, Revision, Index},
                            append_command_for_server(Command, Event, remaining(Deadline));
                        Error -> Error
                    end;
                Error -> Error
            end
    end;
append_group_role_change(_, _, _, _) ->
    {error, invalid_group_role_change}.

-spec group_role_receipt(pos_integer(), map(), map(), timeout_ms()) -> term().
group_role_receipt(Group, Input, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_role_receipt, Group, Input, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

-spec check_group_role_notice(binary(), pos_integer(), pos_integer(),
    [{pos_integer(), pos_integer()}], timeout_ms()) -> term().
check_group_role_notice(Tenant, Group, Epoch, Members, Timeout) ->
    wal_owner_command({check_group_role_notice, Tenant, Group, Epoch, Members}, Timeout).

check_group_mute_notice(Tenant, Group, Epoch, Target, TargetVersion, Recipient, RecipientVersion, Timeout) ->
    wal_owner_command({check_group_mute_notice, Tenant, Group, Epoch, Target, TargetVersion,
        Recipient, RecipientVersion}, Timeout).

%% Trusted control plane: hold the next revision before mutating parent policy.
hold_group_parent_authority(Tenant, Group, Epoch, Revision, Token, Timeout) ->
    wal_owner_command({hold_group_parent_authority, Tenant, Group, Epoch, Revision, Token}, Timeout).

publish_group_parent_authority(Tenant,Group,Epoch,Revision,<<"workspace-refresh:qr-rejoin:",_/binary>>=Token,Grants,Timeout)
  when Timeout=:=infinity; is_integer(Timeout),Timeout>0 ->
    End=deadline(Timeout),
    case workspace_cohort_ready(End) of
        true->wal_owner_command({publish_workspace_rejoin_parent,Tenant,Group,Epoch,Revision,Token,Grants},remaining(End));
        false->{error,workspace_human_cohort_unverified}
    end;
publish_group_parent_authority(Tenant, Group, Epoch, Revision, Token, Grants, Timeout) ->
    wal_owner_command({publish_group_parent_authority, Tenant, Group, Epoch, Revision, Token, Grants}, Timeout).

supports_read_only_group_parent(Timeout) ->
    wal_owner_command(supports_read_only_group_parent, Timeout).

%% Probe an already-replicated capability (V >= 42, above the personal
%% scope V39 and role-binding V41 boundaries). No new Ra command or state.
-spec supports_personal_group_activation(timeout_ms()) -> term().
supports_personal_group_activation(Timeout) ->
    supports_read_only_group_parent(Timeout).

%% The committed Ra capability must cover the existing V46 parent-role binder.
%% A pre-V46/old binary cannot advertise successful workspace activation.
-spec supports_workspace_group_activation(timeout_ms()) -> term().
supports_workspace_group_activation(Timeout) ->
    wal_owner_command(supports_workspace_group_activation, Timeout).

check_group_parent_authority(Tenant, Group, Epoch, Uid, Timeout) ->
    wal_owner_command({check_group_parent_authority, Tenant, Group, Epoch, Uid}, Timeout).

group_parent_departure_ready(Tenant, Group, Epoch, Token, Timeout) ->
    wal_owner_command({group_parent_departure_ready, Tenant, Group, Epoch, Token}, Timeout).

group_parent_departure_snapshot(Tenant, Group, Epoch, Revision, Token, Uid, Timeout) ->
    wal_owner_command({group_parent_departure_snapshot, Tenant, Group, Epoch, Revision, Token, Uid}, Timeout).

revoke_group_parent_member(Tenant, Group, Epoch, Uid, Version, Revision, Token, Timeout) ->
    case imboy_journal_parent_auth:revocation_event(Group, Epoch, Uid, Version) of
        {ok, Event} ->
            Command = {revoke_group_parent_member, Tenant, Group, Epoch, Uid, Version, Revision, Token, Event},
            append_command_for_server(Command, Event, Timeout);
        Error -> Error
    end.

%% Only the trusted cutover path may publish the frozen role roster.
parent_group_moderation_roles_ready(Tenant, Group, Epoch, Scope, Timeout) ->
    wal_owner_command({parent_group_moderation_roles_ready, Tenant, Group, Epoch, Scope}, Timeout).

bind_channel_group_moderation_roles(Tenant, Group, Epoch, Roles, Timeout) ->
    wal_owner_command({bind_channel_group_moderation_roles, Tenant, Group, Epoch, Roles}, Timeout).

bind_parent_group_moderation_roles(Tenant, Group, Epoch, Roles, Timeout) ->
    wal_owner_command({bind_parent_group_moderation_roles, Tenant, Group, Epoch, Roles}, Timeout).

bind_group_moderation_roles(Tenant, Group, Epoch, Roles, Timeout) ->
    wal_owner_command({bind_group_moderation_roles, Tenant, Group, Epoch, Roles}, Timeout).

%% Trusted control callers order membership changes on the same Ra log.
-spec set_group_member(pos_integer(), binary(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
set_group_member(Group, Tenant, Epoch, Actor, Member, Timeout) ->
    wal_owner_command({set_group_member, Group, Tenant, Epoch, Actor, Member}, Timeout).

%% A trusted caller passes the group capacity checked by its admission policy.
%% The machine compares the observed WAL position and checks capacity again
%% against the ordered Ra membership, so concurrent joins cannot overbook.
-spec rejoin_group(binary(), pos_integer(), pos_integer(), pos_integer(),
                   pos_integer(), non_neg_integer(), pos_integer(), term(), timeout_ms()) -> term().
rejoin_group(Tenant, Group, Epoch, Actor, Version, Position, MaxMembers, Authority, Timeout) ->
    case imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, Actor, Version, Position) of
        {ok, Event} ->
            case Authority of
                {workspace_inviter,_,_,_,_,_} ->
                    workspace_rejoin_command(Tenant,Group,Epoch,Actor,Version,Position,MaxMembers,Authority,Event,Timeout);
                {workspace_inviter_replay,_,_,_} ->
                    workspace_rejoin_command(Tenant,Group,Epoch,Actor,Version,Position,MaxMembers,Authority,Event,Timeout);
                _ ->
                    Command = {rejoin_group, Tenant, Group, Epoch, Actor, Version, Position, MaxMembers, Authority, Event},
                    append_command_for_server(Command, Event, Timeout)
            end;
        Error -> Error
    end.

workspace_rejoin_command(T,G,E,U,V,Position,Capacity,Authority,Event,Timeout)
  when Timeout=:=infinity; is_integer(Timeout),Timeout>0 ->
    End=deadline(Timeout),
    case workspace_cohort_ready(End) of
        true -> append_command_for_server({rejoin_workspace_group,T,G,E,U,V,Position,Capacity,Authority,Event},
                    Event,remaining(End));
        false -> {error,workspace_human_cohort_unverified}
    end;
workspace_rejoin_command(_,_,_,_,_,_,_,_,_,_)->{error,invalid_timeout}.

%% Trusted cutover caller records the group scope from the fenced PostgreSQL row.
-spec record_personal_group_scope(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
record_personal_group_scope(Tenant, Group, Epoch, Timeout) ->
    wal_owner_command({record_personal_group_scope, Tenant, Group, Epoch}, Timeout).

-spec personal_group_scope_ready(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
personal_group_scope_ready(Tenant, Group, Epoch, Timeout) ->
    wal_owner_command({personal_group_scope_ready, Tenant, Group, Epoch}, Timeout).

-spec group_alias_member_context(pos_integer(), map(), timeout_ms()) -> term().
group_alias_member_context(Group, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_alias_member_context, Group, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

-spec check_group_alias_notice(binary(), pos_integer(), pos_integer(), pos_integer(),
    pos_integer(), pos_integer(), pos_integer(), timeout_ms()) -> term().
check_group_alias_notice(Tenant, Group, Epoch, Actor, ActorVersion, Recipient, RecipientVersion, Timeout) ->
    wal_owner_command({check_group_alias_notice, Tenant, Group, Epoch, Actor, ActorVersion,
                       Recipient, RecipientVersion}, Timeout).

-spec append_group_alias(pos_integer(), pos_integer(), pos_integer(), map(), map(), timeout_ms()) -> term().
append_group_alias(Group, Epoch, Version, Request, #{actor := Actor, tenant := Tenant} = Proof, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    case {imboy_journal_lease:valid_proof(session, Proof),
          imboy_journal_group_auth:alias_event(Tenant, Group, Epoch, Actor, Version, Request)} of
        {true, {ok, Event}} ->
            case wal_owner_command({group_alias_context, Group, Epoch, Version, Proof}, remaining(Deadline)) of
                {ok, {ok, Revision, Audience}, _} ->
                    Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
                    Command = {append_group_alias, Group, Epoch, Version, Proof, Request, Event, Revision, Index},
                    append_command_for_server(Command, Event, remaining(Deadline));
                Error -> Error
            end;
        _ -> {error, invalid_group_alias}
    end;
append_group_alias(_, _, _, _, _, _) -> {error, invalid_group_alias}.

-spec group_rejoin_context(binary(), pos_integer(), pos_integer(), pos_integer(), timeout_ms()) -> term().
group_rejoin_context(Tenant, Group, Epoch, Actor, Timeout) ->
    wal_owner_command({group_rejoin_context, Tenant, Group, Epoch, Actor}, Timeout).

%% The actor is derived only from the signed session proof. ExpectedVersion
%% makes a retried leave unable to revoke a later membership generation.
%% Personal-group moderation. Both tenures must remain pinned across retries.
-spec remove_group_member(pos_integer(), pos_integer(), map() | [map()], map(), timeout_ms()) -> term().
remove_group_member(G,E,Rows,P,Timeout) when is_list(Rows),
        (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    End = deadline(Timeout),
    case imboy_journal_lease:valid_proof(session,P) andalso
         imboy_journal_group_removal:valid_batch(Rows,G,E) of
        false -> {error,invalid_group_removal};
        true ->
            case removal_audience(group_batch_audience,workspace_group_batch_audience,G,E,Rows,P,End) of
                {ok,Scope,Audience} when (Scope=:=personal orelse Scope=:=workspace), is_list(Audience) ->
                    Items = imboy_journal_group_removal:batch_items(G,E,Rows,P,Audience),
                    Op=removal_command(Scope,remove_group_batch,remove_workspace_group_batch),
                    case workspace_append_ready(Scope,End) of
                        true->case remaining(End) of
                            0 -> {error,group_leave_timeout};
                            Budget -> with_server(fun(Server) ->
                                admitted_command(Server,{Op,G,E,Items,P},End,Budget)
                            end)
                        end;
                        false->{error,workspace_human_cohort_unverified}
                    end;
                Error -> Error
            end
    end;
remove_group_member(Group, Epoch, Request, Proof, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    End = deadline(Timeout),
    case {imboy_journal_lease:valid_proof(session, Proof),
          imboy_journal_group_removal:event(Group, Epoch, Request, Proof)} of
        {true, {ok, Event}} ->
            case removal_audience(group_removal_audience,workspace_group_removal_audience,
                    Group,Epoch,Request,Proof,End) of
                {ok,Scope,Audience} when (Scope=:=personal orelse Scope=:=workspace), is_list(Audience) ->
                    Notices = imboy_journal_group_auth:leave_notices(maps:get(tenant, Proof), Event, Audience),
                    Index = imboy_journal_group_auth:group_notice_index(Notices),
                    Op=removal_command(Scope,remove_group_with_notices,remove_workspace_group_with_notices),
                    Command = {Op, Group, Epoch, Request, Proof, Event, Index},
                    case workspace_append_ready(Scope,End) of
                        true->case remaining(End) of
                            0 -> {error, group_leave_timeout};
                            Budget -> append_command_for_server(Command, Event, Budget)
                        end;
                        false->{error,workspace_human_cohort_unverified}
                    end;
                Other -> Other
            end;
        {false, _} -> {error, invalid_lease_proof};
        {true, Error} -> Error
    end;
remove_group_member(_, _, _, _, _) ->
    {error, invalid_timeout}.

%% This is scope selection, never a legacy write fallback. Only the exact
%% personal-scope denial selects a new, separately authorized V68 command.
%% Timeouts, revoked leases, role denial and all other errors are terminal.
removal_audience(Personal,Workspace,G,E,R,P,End) ->
    case wal_owner_command({Personal,G,E,R,P},remaining(End)) of
        {ok,{ok,Audience},_} -> {ok,personal,Audience};
        {ok,{error,group_role_scope_unavailable},_}=Denied ->
            case workspace_cohort_ready(End) of
                true->case wal_owner_command({Workspace,G,E,R,P},remaining(End)) of
                    {ok,{ok,Audience},_} -> {ok,workspace,Audience};
                    {ok,{error,unsupported_command},_} -> Denied;
                    Error -> Error
                end;
                false->{error,workspace_human_cohort_unverified}
            end;
        Error -> Error
    end.

removal_command(personal,Personal,_) -> Personal;
removal_command(workspace,_,Workspace) -> Workspace.

workspace_append_ready(personal,_)->true;
workspace_append_ready(workspace,End)->workspace_cohort_ready(End).

workspace_cohort_ready(End)->
    with_server(fun(Server)->imboy_journal_member_receipt:workspace_ready(Server,remaining(End)) end)=:=true.



-spec leave_group(pos_integer(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
leave_group(Group, Epoch, ExpectedVersion, Proof, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    End = deadline(Timeout),
    case {imboy_journal_lease:valid_proof(session, Proof),
          imboy_journal_group_auth:leave_event(Group, Epoch, ExpectedVersion, Proof)} of
        {true, {ok, OldEvent}} ->
            case wal_owner_command({group_self_leave_audience, Group, Epoch, ExpectedVersion, Proof}, remaining(End)) of
                {ok, {ok, Audience}, _} ->
                    Event = OldEvent#{schema_version := 2},
                    Notices = imboy_journal_group_auth:leave_notices(maps:get(tenant, Proof), Event, Audience),
                    Index = imboy_journal_group_auth:group_notice_index(Notices),
                    Command = {leave_group_with_notices, Group, Epoch, ExpectedVersion, Proof, Event, Index},
                    case remaining(End) of
                        0 -> {error, group_leave_timeout};
                        Budget -> append_command_for_server(Command, Event, Budget)
                    end;
                Other -> Other
            end;
        {false, _} -> {error, invalid_lease_proof};
        {true, Error} -> Error
    end;
leave_group(_, _, _, _, _) ->
    {error, invalid_timeout}.

%% Trusted control caller; never accept this command from a user socket.
%% One-way, generation-scoped. Unknown outcomes are retried with the same identity.
-spec enable_group_encryption(binary(), pos_integer(), pos_integer(), pos_integer(), timeout_ms()) -> term().
enable_group_encryption(Tenant, Group, Epoch, Actor, Timeout) ->
    wal_owner_command({enable_group_encryption, Tenant, Group, Epoch, Actor}, Timeout).

-spec dissolve_group(binary(), pos_integer(), pos_integer(), pos_integer(), timeout_ms()) -> term().
dissolve_group(Tenant, Group, Epoch, Actor, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    End = deadline(Timeout),
    case imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor) of
        {ok, #{event_id := Source} = OldEvent} ->
            case wal_owner_command({group_dissolution_audience, Tenant, Group, Epoch}, remaining(End)) of
                {ok, {ok, Audience}, _} ->
                    Notices = case Audience of
                        retired -> [];
                        _ -> imboy_journal_group_auth:dissolve_notices(Tenant, Group, Epoch, Actor, Source, Audience)
                    end,
                    Event = OldEvent#{schema_version := 2},
                    Index = imboy_journal_group_auth:group_notice_index(Notices),
                    Command = {dissolve_group_with_notices, Tenant, Group, Epoch, Actor, Event, Index},
                    case remaining(End) of
                        0 -> {error, group_dissolution_timeout};
                        Budget -> append_command_for_server(Command, Event, Budget)
                    end;
                Other -> Other
            end;
        Error -> Error
    end;
dissolve_group(_, _, _, _, _) ->
    {error, invalid_timeout}.

%% Called by the trusted Backend after authenticating the requesting user.
-spec group_member_status(pos_integer(), binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
group_member_status(Group, Tenant, Epoch, Actor, Timeout) ->
    wal_owner_command({group_member_status, Group, Tenant, Epoch, Actor}, Timeout).

%% True only if all referenced PostgreSQL baseline memberships still exist.
-spec group_member_status_batch(binary(), pos_integer(), [{pos_integer(), pos_integer()}], timeout_ms()) -> term().
group_member_status_batch(Tenant, Actor, Groups, Timeout)
  when is_list(Groups), Groups =/= [], length(Groups) =< 1000 ->
    wal_owner_command({group_member_status_batch, Tenant, Actor, Groups}, Timeout);
group_member_status_batch(_, _, _, _) ->
    {error, invalid_group_member_batch}.

%% An advisory read for diagnostics. A future append must run this check inside
%% the same apply command that commits the event.
-spec check_group_send(pos_integer(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
check_group_send(Group, Epoch, MemberVersion, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({check_group_send, Group, Epoch, MemberVersion, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% Read the ordered membership without PostgreSQL. The returned context is
%% provisional: append_group/6 rechecks it in the commit command.
-spec group_send_context(pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
group_send_context(Group, Epoch, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_send_context, Group, Epoch, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

-spec enterprise_group_send_context(pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
enterprise_group_send_context(Group, Epoch, Proof, Timeout) ->
    case imboy_journal_lease:valid_enterprise_group_proof(Proof) of
        true -> wal_owner_command({enterprise_group_send_context, Group, Epoch, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% Authorize delivery of this exact committed event and return its conversation sequence.
-spec check_group_delivery(pos_integer(), pos_integer(), event(), map(), timeout_ms()) -> term().
check_group_delivery(Group, Epoch, #{partition_seq := Seq} = Event, Proof, Timeout)
  when is_integer(Seq), Seq > 0 ->
    case {validate(maps:without([partition_seq, enterprise_admitted], Event)), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} ->
            wal_owner_command({check_group_delivery, Group, Epoch, Event, Proof}, Timeout);
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end;
check_group_delivery(_, _, _, _, _) ->
    {error, invalid_group_delivery}.

%% Return the conversation sequence and a result list in proof order. Each element independently authorizes
%% one receiving session against the same committed event and Ra state.
-spec check_group_delivery_batch(pos_integer(), pos_integer(), event(), [map()], timeout_ms()) -> term().
check_group_delivery_batch(Group, Epoch, #{partition_seq := Seq} = Event, Proofs, Timeout)
  when is_integer(Seq), Seq > 0, is_list(Proofs), Proofs =/= [], length(Proofs) =< 256 ->
    case {validate(maps:without([partition_seq, enterprise_admitted], Event)),
          lists:all(fun(P) -> imboy_journal_lease:valid_proof(session, P) end, Proofs)} of
        {ok, true} ->
            wal_owner_command({check_group_delivery_batch, Group, Epoch, Event, Proofs}, Timeout);
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end;
check_group_delivery_batch(_, _, _, _, _) ->
    {error, invalid_group_delivery_batch}.

%% An exact target event ID is required. A client message ID or a conversation
%% sequence alone cannot prove which message this device applied.
-spec append_c2c_device_ack(binary(), map(), timeout_ms()) -> term().
append_c2c_device_ack(TargetId, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true ->
            case imboy_journal_c2c_receipt:event(TargetId, Proof) of
                {ok, Event} ->
                    append_command_for_server({append_c2c_device_ack, TargetId, Proof, Event}, Event, Timeout);
                Error -> Error
            end;
        false -> {error, invalid_lease_proof}
    end.

%% Resolve an existing client's wire ID, then recheck the binding in the
%% ordered append so an intervening conflicting message cannot be confirmed.
-spec append_c2c_message_ack(binary(), map(), timeout_ms()) -> term().
append_c2c_message_ack(MsgId, Proof, Timeout)
  when is_binary(MsgId), byte_size(MsgId) > 0, byte_size(MsgId) =< 40,
       (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> append_resolved_c2c_ack(MsgId, Proof, Timeout);
        false -> {error, invalid_lease_proof}
    end;
append_c2c_message_ack(_, _, _) ->
    {error, invalid_c2c_device_ack}.

append_resolved_c2c_ack(MsgId, Proof, Timeout) ->
    Started = erlang:monotonic_time(millisecond),
    case wal_owner_command({c2c_ack_target, MsgId, Proof}, Timeout) of
        {ok, {ok, Target}, _} ->
            case imboy_journal_c2c_receipt:event(Target, Proof) of
                {ok, Event} ->
                    Command = {append_c2c_message_ack, MsgId, Target, Proof, Event},
                    case Timeout of
                        infinity -> append_command_for_server(Command, Event, infinity);
                        _ ->
                            Remaining = Timeout - (erlang:monotonic_time(millisecond) - Started),
                            case Remaining > 0 of
                                true -> append_command_for_server(Command, Event, Remaining);
                                false -> {error, timeout}
                            end
                    end;
                Error -> Error
            end;
        Error -> Error
    end.

%% Return references and the requesting device's confirmation state.
-spec c2c_replay_refs(map(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
c2c_replay_refs(Proof, After, Limit, Timeout)
  when is_integer(After), After >= 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({c2c_replay_refs, Proof, After, Limit}, Timeout);
        false -> {error, invalid_lease_proof}
    end;
c2c_replay_refs(_, _, _, _) ->
    {error, invalid_c2c_replay_request}.

%% Discover replay ranges under the same ordered session fence as delivery.
-spec group_replay_ranges(map(), timeout_ms()) -> term().
group_replay_ranges(Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_replay_ranges, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% Replay is eligible only for the current generation and an unconfirmed device.
-spec check_group_replay(pos_integer(), pos_integer(), event(), map(), timeout_ms()) -> term().
check_group_replay(Group, Epoch, Event, Proof, Timeout) ->
    group_replay_command(check_group_replay, Group, Epoch, Event, Proof, Timeout).

%% Include the authorized device owner's tenure from the same ordered read.
-spec check_group_replay_tenure(pos_integer(), pos_integer(), event(), map(), timeout_ms()) -> term().
check_group_replay_tenure(Group, Epoch, Event, Proof, Timeout) ->
    group_replay_command(check_group_replay_tenure, Group, Epoch, Event, Proof, Timeout).

group_replay_command(Command, Group, Epoch, #{partition_seq := Seq} = Event, Proof, Timeout)
  when is_integer(Seq), Seq > 0 ->
    case {validate(maps:without([partition_seq, enterprise_admitted], Event)), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} -> wal_owner_command({Command, Group, Epoch, Event, Proof}, Timeout);
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end;
group_replay_command(_, _, _, _, _, _) ->
    {error, invalid_group_delivery}.

%% Atomically authorize a delivery receipt against the same Ra state
%% that verifies the committed original message and appends this receipt.
-spec append_group_device_ack(pos_integer(), pos_integer(), event(), map(), timeout_ms()) -> term().
append_group_device_ack(Group, Epoch, Target, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true ->
            case imboy_journal_group_auth:receipt_event(Group, Epoch, Target, Proof) of
                {ok, Event} ->
                    append_command_for_server(
                        {append_group_device_ack, Group, Epoch, Target, Proof, Event},
                        Event, Timeout
                    );
                Error -> Error
            end;
        false -> {error, invalid_lease_proof}
    end.

-spec append_fenced_event(map(), map(), timeout_ms()) -> term().
append_fenced_event(#{idempotency_profile := cs_conversation_v1} = Request, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> append_cs_conversation_event(Request, Proof, Timeout);
        false -> {error, invalid_lease_proof}
    end;
append_fenced_event(#{idempotency_profile := _}, _, _) ->
    {error, invalid_idempotency_profile};
append_fenced_event(#{scope := <<"cs-conversation:", _/binary>>}, _, _) ->
    {error, invalid_idempotency_profile};
append_fenced_event(Request, Proof, Timeout) ->
    case {imboy_journal_lease:valid_proof(session, Proof), imboy_journal_fenced_append:event(Request, Proof)} of
        {true, {ok, Event}} ->
            case maps:find(receipt, Request) of
                error -> append_command_for_server({append_fenced_event, Request, Proof, Event}, Event, Timeout);
                {ok, Receipt} ->
                    case imboy_journal_fenced_append:valid_receipt(Receipt) of
                        true -> append_command_for_server(
                            {append_fenced_event_with_receipt, Request, Proof, Event}, Event, Timeout);
                        false -> {error, invalid_fenced_receipt}
                    end
            end;
        {false, _} -> {error, invalid_lease_proof};
        {_, Error} -> Error
    end.

append_cs_conversation_event(#{receipt := Receipt} = Request, Proof, Timeout) ->
    case {imboy_journal_fenced_append:cs_event(Request, Proof),
          imboy_journal_fenced_append:valid_receipt(Receipt)} of
        {{ok, Event}, true} ->
            append_command_for_server({append_cs_conversation_event_v56, Request, Proof, Event}, Event, Timeout);
        {{error, _} = Error, _} -> Error;
        {_, false} -> {error, invalid_fenced_receipt}
    end;
append_cs_conversation_event(_, _, _) ->
    {error, invalid_fenced_receipt}.

%% Use the current lease and fences even when the source payload has been reclaimed.
-spec fenced_event_receipt(map(), map(), timeout_ms()) -> term().
fenced_event_receipt(#{idempotency_profile := cs_conversation_v1} = Request, Proof, Timeout) ->
    query_fenced_receipt(cs_conversation_event_receipt_v56, Request, Proof, Timeout);
fenced_event_receipt(#{idempotency_profile := _}, _, _) ->
    {error, invalid_idempotency_profile};
fenced_event_receipt(#{scope := <<"cs-conversation:", _/binary>>}, _, _) ->
    {error, invalid_idempotency_profile};
fenced_event_receipt(Request, Proof, Timeout) when is_map(Request) ->
    query_fenced_receipt(fenced_event_receipt, Request, Proof, Timeout);
fenced_event_receipt(_, _, _) ->
    {error, invalid_fenced_event_request}.

query_fenced_receipt(Command, Request, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({Command, Request, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% User replay is authorized by the same Ra command that captures the page.
-spec cs_conversation_replay(map(), map(), timeout_ms()) -> term().
cs_conversation_replay(Request, Proof, Timeout) when is_map(Request) ->
    Page = maps:with([scope, expected_revisions, after_seq, limit, through_seq], Request),
    case imboy_journal_lease:valid_proof(session, Proof) of
        true ->
            with_server(fun(Server) ->
                wal_read_command(Server, fun(Ref) ->
                    {cs_conversation_replay, Page, Proof, self(), Ref}
                end, Timeout)
            end);
        false -> {error, invalid_lease_proof}
    end;
cs_conversation_replay(_, _, _) ->
    {error, invalid_page_request}.

%% Seed while the exact enrolled conversation assignment remains closed.
-spec cs_response_state(binary(), binary(), {seed, map()}, timeout_ms()) -> term().
cs_response_state(Tenant, Scope, {seed, Seed}, Timeout)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    case imboy_journal_fenced_append:valid_cs_scope(Scope)
            andalso imboy_journal_cs_response:validate_seed(Seed) of
        true ->
            Command = {cs_response_seed, Tenant, Scope, Seed},
            with_server(fun(Server) -> admitted_command(Server, Command, deadline(Timeout), Timeout) end);
        false -> {error, invalid_cs_response_seed}
    end;
cs_response_state(_, _, _, _) ->
    {error, invalid_cs_response_seed}.

-spec cs_conversation_response(map(), map(), timeout_ms()) -> term().
cs_conversation_response(Request, Proof, Timeout) when is_map(Request) ->
    Snapshot = maps:with([scope, session_id, expected_revisions], Request),
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({cs_response_state, Snapshot, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end;
cs_conversation_response(_, _, _) ->
    {error, invalid_fenced_event_request}.

%% The DID is bound by the native session proof, never by the ACK payload.
-spec append_cs_device_ack(map(), map(), timeout_ms()) -> term().
append_cs_device_ack(Request, Proof, Timeout) when is_map(Request) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true ->
            case imboy_journal_cs_device_ack:event(Request, Proof) of
                {ok, Event} ->
                    Ack = maps:with([scope, session_id, expected_revisions, target_event_id,
                                     target_partition_seq, target_message_id, legacy_target], Request),
                    case valid_cs_ack_target_witness(Ack) of
                        true -> append_command_for_server({append_cs_device_ack, Ack, Proof, Event}, Event, Timeout);
                        false -> {error, invalid_cs_device_ack}
                    end;
                Error -> Error
            end;
        false -> {error, invalid_lease_proof}
    end;
append_cs_device_ack(_, _, _) ->
    {error, invalid_cs_device_ack}.

valid_cs_ack_target_witness(#{legacy_target := #{payload := Payload} = Target}) ->
    is_binary(Payload) andalso byte_size(Payload) =< 132000 andalso erlang:external_size(Target) =< 134000;
valid_cs_ack_target_witness(#{legacy_target := _}) -> false;
valid_cs_ack_target_witness(_) -> true.

-spec verify_cs_device_ack(map(), timeout_ms()) -> term().
verify_cs_device_ack(#{event_id := Id, idempotency_key := Id, partition_key := Partition,
                       partition_seq := Seq, accepted_at_ms := Accepted} = Event, Timeout) ->
    Original = maps:without([partition_seq, accepted_at_ms], Event),
    Digest = crypto:hash(sha256, term_to_binary(Original, [deterministic, {minor_version, 2}])),
    wal_owner_command({verify_cs_device_ack, Id, Partition, Seq, Accepted, Digest}, Timeout);
verify_cs_device_ack(_, _) ->
    {error, invalid_cs_device_ack}.

%% Widget proofs are distinct from native session proofs. The shared secret
%% never reaches Ra; only its digest locates the installed token revision.
-spec append_cs_widget_event(map(), map(), timeout_ms()) -> term().
append_cs_widget_event(#{asset_ids := [_ | _]}, _, _) ->
    {error, cs_journal_asset_reservation_unavailable};
append_cs_widget_event(#{payload := Payload, receipt := Receipt} = Request, Proof, Timeout)
    when is_binary(Payload), byte_size(Payload) > 0, byte_size(Payload) =< 132000,
         (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    case {imboy_journal_cs_widget:valid_proof(Proof), imboy_journal_fenced_append:valid_receipt(Receipt)} of
        {true, true} ->
            Append = maps:with([scope, session_id, expected_revisions, request_id, expected_head, payload, receipt], Request),
            Command = {append_cs_widget_event, Append, Proof},
            with_server(fun(Server) -> admitted_command(Server, Command, deadline(Timeout), Timeout) end);
        {false, _} -> {error, invalid_widget_proof};
        {_, false} -> {error, invalid_fenced_receipt}
    end;
append_cs_widget_event(_, _, _) ->
    {error, invalid_cs_widget_payload}.

-spec cs_widget_receipt(map(), map(), timeout_ms()) -> term().
cs_widget_receipt(Request, Proof, Timeout) when is_map(Request) ->
    widget_command(cs_widget_receipt, [request_id, request_sha256], Request, Proof, Timeout);
cs_widget_receipt(_, _, _) ->
    {error, invalid_cs_widget_payload}.

-spec cs_widget_response(map(), map(), timeout_ms()) -> term().
cs_widget_response(Request, Proof, Timeout) when is_map(Request) ->
    widget_command(cs_widget_response, [], Request, Proof, Timeout);
cs_widget_response(_, _, _) ->
    {error, invalid_cs_widget_payload}.

widget_command(Command, Keys, Request, Proof, Timeout) ->
    case imboy_journal_cs_widget:valid_proof(Proof) of
        true ->
            Safe = maps:with([scope, session_id, expected_revisions | Keys], Request),
            wal_owner_command({Command, Safe, Proof}, Timeout);
        false -> {error, invalid_widget_proof}
    end.

-spec cs_widget_replay(map(), map(), timeout_ms()) -> term().
cs_widget_replay(Request, Proof, Timeout) when is_map(Request) ->
    case imboy_journal_cs_widget:valid_proof(Proof) of
        true ->
            Page = maps:with([scope, session_id, expected_revisions, after_seq, limit, through_seq], Request),
            with_server(fun(Server) ->
                wal_read_command(Server, fun(Ref) ->
                    {cs_widget_replay, Page, Proof, self(), Ref}
                end, Timeout)
            end);
        false -> {error, invalid_widget_proof}
    end;
cs_widget_replay(_, _, _) ->
    {error, invalid_page_request}.

-spec append_enterprise_channel(map(), map(), map(), timeout_ms()) -> term().
append_enterprise_channel(Request, Proof, Authority, Timeout) when is_map(Authority) ->
    case {imboy_journal_lease:valid_enterprise_group_proof(Proof), imboy_journal_fenced_append:event(Request, Proof)} of
        {true, {ok, Event}} ->
            append_command_for_server({append_enterprise_channel, Request, Proof, Authority, Event}, Event, Timeout);
        {false, _} -> {error, invalid_lease_proof};
        {_, Error} -> Error
    end;
append_enterprise_channel(_, _, _, _) ->
    {error, invalid_enterprise_authority}.

-spec fenced_event_id(binary(), binary(), pos_integer(), binary()) -> {ok, binary()} | {error, term()}.
fenced_event_id(Tenant, Scope, Actor, RequestId) ->
    Request = #{scope => Scope, request_id => RequestId, payload => <<0>>},
    case imboy_journal_fenced_append:event(Request, #{tenant => Tenant, actor => Actor}) of
        {ok, #{event_id := Id}} -> {ok, Id};
        {error, _} = Error -> Error
    end.

%% Derivation is intentionally independent of the Ra cluster version.
-spec fenced_event_id_for_request(map(), map()) -> {ok, binary()} | {error, term()}.
fenced_event_id_for_request(#{idempotency_profile := cs_conversation_v1} = Request, Proof) ->
    case imboy_journal_fenced_append:cs_event(Request#{payload => <<0>>}, Proof) of
        {ok, #{event_id := Id}} -> {ok, Id};
        Error -> Error
    end;
fenced_event_id_for_request(_, _) ->
    {error, invalid_idempotency_profile}.

-spec fenced_event_partition(binary(), binary()) -> binary().
fenced_event_partition(Tenant, Scope) ->
    imboy_journal_fenced_append:partition(Tenant, Scope).

-spec verify_fenced_event(map(), timeout_ms()) -> term().
verify_fenced_event(#{event_id := Id, partition_key := Partition, partition_seq := Seq,
                      accepted_at_ms := Stamp} = Event, Timeout) ->
    Original = maps:without([partition_seq, accepted_at_ms, enterprise_admitted], Event),
    Hash = crypto:hash(sha256, term_to_binary(Original, [deterministic, {minor_version, 2}])),
    Command = case maps:get(enterprise_admitted, Event, false) of
        true -> {verify_enterprise_channel, Id, Partition, Seq, Stamp, Hash};
        false -> {verify_fenced_event, Id, Partition, Seq, Stamp, Hash}
    end,
    wal_owner_command(Command, Timeout);
verify_fenced_event(_, _) ->
    {error, invalid_fenced_event}.

-spec append_c2c_mutation(pos_integer(), map(), map(), timeout_ms()) -> term().
append_c2c_mutation(Epoch, Request, Proof, Timeout) ->
    case {imboy_journal_lease:valid_proof(c2c_send, Proof),
          imboy_journal_c2c_mutation:event(Epoch, Request, Proof)} of
        {true, {ok, Event}} ->
            append_command_for_server({append_c2c_mutation, Epoch, Request, Proof, Event}, Event, Timeout);
        {false, _} -> {error, invalid_lease_proof};
        {_, Error} -> Error
    end.

-spec verify_c2c_mutation(map(), timeout_ms()) -> term().
verify_c2c_mutation(#{event_id := Id, partition_key := Partition,
                      partition_seq := Seq} = Event, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    AcceptedAt = maps:get(accepted_at_ms, Event, undefined),
    Original = maps:without([partition_seq, accepted_at_ms], Event),
    Digest = crypto:hash(sha256, term_to_binary(Original, [deterministic, {minor_version, 2}])),
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server,
                {imboy_journal_c2c_mutation, verify, [Id, Partition, Seq, AcceptedAt, Digest]}, Timeout)
        end)
    end);
verify_c2c_mutation(_, _) -> {error, invalid_c2c_mutation}.

-spec c2c_read_source_positions(map(), timeout_ms()) -> term().
c2c_read_source_positions(Event, Timeout)
  when is_map(Event), (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_c2c_mutation, read_source_positions, [Event]}, Timeout)
        end)
    end);
c2c_read_source_positions(_, _) ->
    {error, invalid_c2c_mutation}.

%% Trusted projector query. Historical source position, not device authorization.
-spec c2c_projected_read_source_positions(map(), timeout_ms()) -> term().
c2c_projected_read_source_positions(Event, Timeout)
  when is_map(Event), (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_c2c_mutation, projected_read_source_positions, [Event]}, Timeout)
        end)
    end);
c2c_projected_read_source_positions(_, _) -> {error, invalid_c2c_mutation}.

-spec c2c_mutation_accepted_at(binary(), timeout_ms()) -> term().
c2c_mutation_accepted_at(<<"c2cmut:", Digest:64/binary>> = Id, Timeout)
  when byte_size(Digest) =:= 64, (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_c2c_mutation, accepted_at, [Id]}, Timeout)
        end)
    end);
c2c_mutation_accepted_at(_, _) -> {error, invalid_c2c_mutation}.

%% The group action and its authorization are decided by the same Ra command.
-spec append_group_action(pos_integer(), pos_integer(), map(), map(), timeout_ms()) -> term().
append_group_action(Group, Epoch, Request, Proof, Timeout) ->
    case {imboy_journal_lease:valid_proof(session, Proof),
          imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof)} of
        {true, {ok, Event}} ->
            append_command_for_server(
                {append_group_action, Group, Epoch, Request, Proof, Event}, Event, Timeout
            );
        {false, _} -> {error, invalid_lease_proof};
        {_, Error} -> Error
    end.

%% Active membership of the acting generation: action fan-out and replay gating.
%% Read-only; delivery still needs each device's own proof.
-spec group_action_recipients(pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
group_action_recipients(Group, Epoch, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_action_recipients, Group, Epoch, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% The retained action log a reconnecting device may pull. Same session fence as
%% the message replay ranges, but a separate range set: the action lane owns its
%% own sequence.
-spec group_action_replay_ranges(map(), timeout_ms()) -> term().
group_action_replay_ranges(Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({group_action_replay_ranges, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

%% An action is replayed only to an active member of its own generation, and only
%% until that device confirms it.
-spec check_group_action_replay(pos_integer(), pos_integer(), event(), map(), timeout_ms()) ->
    term().
check_group_action_replay(Group, Epoch, #{partition_seq := Seq} = Event, Proof, Timeout)
  when is_integer(Seq), Seq > 0 ->
    case {imboy_journal_lease:valid_proof(session, Proof), is_integer(Epoch), Epoch > 0} of
        {true, true, true} ->
            wal_owner_command({check_group_action_replay, Group, Epoch, Event, Proof}, Timeout);
        {false, _, _} -> {error, invalid_lease_proof};
        _ -> {error, invalid_group_action}
    end;
check_group_action_replay(_, _, _, _, _) ->
    {error, invalid_group_action}.

%% Recipient IDs must be the exact ordered membership snapshot. Ra verifies
%% this together with the session proof before assigning a sequence.
-spec append_group(event(), pos_integer(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
append_group(Event, Group, Epoch, MemberVersion, Proof, Timeout) ->
    append_group_command(append_group, Event, Group, Epoch, MemberVersion, Proof, Timeout).

append_group_with_sequence(#{schema_version := 4} = Event, Group, Epoch, MemberVersion, Proof, Timeout) ->
    case embedded_reader_epoch(Timeout) of
        {ok, Fp, ReaderEpoch} ->
            append_group_with_reader_epoch(Event, Group, Epoch, MemberVersion, Proof, Fp, ReaderEpoch, Timeout);
        _ -> {error, reader_admission_required}
    end;
append_group_with_sequence(Event, Group, Epoch, MemberVersion, Proof, Timeout) ->
    append_group_command(append_group_with_sequence, Event, Group, Epoch, MemberVersion, Proof, Timeout).

%% A single dedicated transport owner serializes the reader drain and durable
%% admission update. This local admin control is intentionally not wire-exposed.
-spec install_c2g_reader_floor(pos_integer(), [binary()], [binary()], binary(), timeout_ms()) -> term().
install_c2g_reader_floor(Epoch, Cohort, Retiring, Receipt, Timeout) ->
    case self() =:= whereis(imboy_journal_transport) of
        true -> wal_owner_command({install_c2g_reader_floor, Epoch, Cohort, Retiring, Receipt}, Timeout);
        false -> {error, reader_floor_controller_required}
    end.

%% Embedded single member owns the WAL and its only ordinary consumer.
%% No remote listener may be configured or running; the logical fingerprint
%% is independent of the Erlang release node name (metadata-only rekey).
embedded_reader_identity() ->
    case {application:get_env(imboy_journal, mode, single),
          imboy_journal_sup:transport_children(), whereis(imboy_journal_transport), health()} of
        {single, [], undefined, {ok, [Member], Member}} when element(2, Member) =:= node() ->
            {ok,binary:encode_hex(crypto:hash(sha256, <<"imboy-embedded-reader-v4">>), lowercase)};
        _ -> {error, reader_topology_unverified}
    end.

embedded_reader_epoch(Timeout) ->
    case c2g_reader_floor_status(Timeout) of
        {ok,#{schema := 5},_} -> embedded_system_reader_epoch(Timeout);
        {ok,#{schema := 4,epoch := Epoch,cohort := [Fp]},_} ->
            case embedded_reader_identity() of
                {ok,Fp} -> {ok,Fp,Epoch};
                _ -> {error,reader_admission_required}
            end;
        _ -> {error,reader_admission_required}
    end.

%% Registration never installs/upgrades a floor. On restart the actual
%% bundle must exactly match the existing committed v5 cohort.
-spec register_embedded_system_reader([atom()], timeout_ms()) -> ok | {error, term()}.
register_embedded_system_reader(Modules, Timeout) ->
    case {embedded_reader_identity(), imboy_journal_embedded_reader:identity(Modules),
          c2g_reader_floor_status(Timeout)} of
        {{ok,_}, {ok,Fp,_}, {ok,#{schema:=5,epoch:=Epoch,cohort:=[Fp]},_}} ->
            imboy_journal_embedded_reader:register(Modules,Fp,Epoch);
        _ -> {error,reader_admission_required}
    end.

%% Explicit trusted local deployment-control action only. Backend checks
%% drained/starting and actual bundle inventory before invoking. No normal
%% send/read/bootstrap caller may automatically invoke this transition.
-spec install_embedded_system_reader_floor(pos_integer(), [atom()], [binary()], binary(), timeout_ms()) -> term().
install_embedded_system_reader_floor(Epoch, Modules, Retiring, Receipt, Timeout) ->
    case {embedded_reader_identity(), imboy_journal_embedded_reader:identity(Modules)} of
        {{ok,_},{ok,Fp,_}} ->
            case wal_owner_command({install_c2g_system_reader_floor,Epoch,[Fp],Retiring,Receipt},Timeout) of
                {ok,ok,_}=Success ->
                    case register_embedded_system_reader(Modules,Timeout) of
                        ok -> Success;
                        {error,_}=Error -> Error
                    end;
                Other -> Other
            end;
        _ -> {error,reader_topology_or_bundle_unverified}
    end.

-spec embedded_system_reader_epoch(timeout_ms()) -> {ok,binary(),pos_integer()} | {error,term()}.
embedded_system_reader_epoch(Timeout) ->
    case {embedded_reader_identity(), imboy_journal_embedded_reader:registered(),
          c2g_reader_floor_status(Timeout)} of
        {{ok,_},{ok,Fp,Epoch},{ok,#{schema:=5,epoch:=Epoch,cohort:=[Fp]},_}} -> {ok,Fp,Epoch};
        _ -> {error,reader_admission_required}
    end.

%% Called by the embedded deployment's trusted application, after binding the
%% loaded reader module identities. Never expose this action through transport.
-spec ensure_embedded_reader_floor(binary(), timeout_ms()) -> boolean().
ensure_embedded_reader_floor(Receipt, Timeout) when is_binary(Receipt), byte_size(Receipt) =:= 32,
    is_integer(Timeout), Timeout > 0 ->
    case {embedded_reader_identity(), c2g_reader_floor_status(Timeout)} of
        {{ok,Fp}, {ok,legacy,_}} ->
            case wal_owner_command({install_c2g_reader_floor,1,[Fp],Receipt}, Timeout) of
                {ok,ok,_} -> c2g_attachment_write_ready(Timeout);
                _ -> false
            end;
        {{ok,Fp}, {ok,#{schema:=4,cohort := [Fp]},_}} -> true;
        {{ok,_}, {ok,#{schema:=5},_}} ->
            case embedded_system_reader_epoch(Timeout) of {ok,_,_}->true; _->false end;
        _ -> false
    end;
ensure_embedded_reader_floor(_,_) -> false.

-spec c2g_attachment_write_ready(timeout_ms()) -> boolean() | {error, invalid_timeout}.
c2g_attachment_write_ready(Timeout) when is_integer(Timeout), Timeout > 0 ->
    case embedded_reader_epoch(Timeout) of {ok,_,_} -> true; _ -> false end;
c2g_attachment_write_ready(_) -> {error, invalid_timeout}.
%% Remote peer identity is transport-derived; the local facade cannot assert it.
-spec c2g_attachment_reader_identity(timeout_ms()) -> {error, reader_admission_required | invalid_timeout}.
c2g_attachment_reader_identity(Timeout) when is_integer(Timeout), Timeout > 0 ->
    {error,reader_admission_required};
c2g_attachment_reader_identity(_) -> {error,invalid_timeout}.

-spec c2g_reader_floor_status(timeout_ms()) -> term().
c2g_reader_floor_status(Timeout) ->
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_reader_floor, status, []}, Timeout)
        end)
    end).

%% Peer certificate and epoch are derived by the transport, not wire values.
-spec append_group_with_reader_epoch(event(), pos_integer(), pos_integer(), pos_integer(),
    map(), binary(), pos_integer(), timeout_ms()) -> term().
append_group_with_reader_epoch(#{schema_version := 4} = Event, Group, Epoch, MemberVersion,
    Proof, Fingerprint, ReaderEpoch, Timeout) ->
    case {validate(Event), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok,true} ->
            Command = {append_group_with_reader_epoch, Group, Epoch, MemberVersion,
                Proof, Event, Fingerprint, ReaderEpoch},
            append_command_for_server(Command, Event, Timeout);
        {{error,_}=Error,_} -> Error;
        _ -> {error,invalid_lease_proof}
    end;
append_group_with_reader_epoch(_,_,_,_,_,_,_,_) -> {error,invalid_event}.

%% System-origin typed route. Embedded send requires explicit compatible
%% reader cohort and current actual loaded bundle registration; no inferred
%% schema-5 proof from the existing schema-4 identity.
%% These typed membership entry points receive mTLS-derived reader identity
%% from transport or exact current registered embedded bundle, never wire identity.
enterprise_system_group_member_context(Command,Timeout) ->
    case embedded_system_reader_epoch(Timeout) of
        {ok,Fp,Epoch}->enterprise_system_group_member_context_with_reader_epoch(Command,Fp,Epoch,Timeout);
        {error,_}=Error->Error
    end.
mutate_enterprise_system_group_members(Command,Receipt,Events,Timeout) ->
    case embedded_system_reader_epoch(Timeout) of
        {ok,Fp,Epoch}->mutate_enterprise_system_group_members_with_reader_epoch(Command,Receipt,Events,Fp,Epoch,Timeout);
        {error,_}=Error->Error
    end.

-spec enterprise_system_group_member_context_with_reader_epoch(map(),binary(),pos_integer(),timeout_ms())->term().
enterprise_system_group_member_context_with_reader_epoch(Command,Fingerprint,ReaderEpoch,Timeout)
    when is_map(Command),is_binary(Fingerprint),is_integer(ReaderEpoch),ReaderEpoch>0->
    case local_or_transport_reader_admitted(Fingerprint,ReaderEpoch,Timeout) of
        true -> wal_owner_command({enterprise_system_group_member_context,Command,Fingerprint,ReaderEpoch},Timeout);
        false -> {error,reader_admission_required}
    end;
enterprise_system_group_member_context_with_reader_epoch(_,_,_,_)->{error,invalid_enterprise_authority}.

-spec mutate_enterprise_system_group_members_with_reader_epoch(map(),map()|undefined,list(),
    binary(),pos_integer(),timeout_ms())->term().
mutate_enterprise_system_group_members_with_reader_epoch(Command,Receipt,Events,Fingerprint,ReaderEpoch,Timeout)
    when is_map(Command),(is_map(Receipt) orelse Receipt=:=undefined),is_list(Events),length(Events)=<200,
         is_binary(Fingerprint),is_integer(ReaderEpoch),ReaderEpoch>0->
    case local_or_transport_reader_admitted(Fingerprint,ReaderEpoch,Timeout) of
        true -> wal_owner_command({mutate_enterprise_system_group_members,Command,Receipt,Events,Fingerprint,ReaderEpoch},Timeout);
        false -> {error,reader_admission_required}
    end;
mutate_enterprise_system_group_members_with_reader_epoch(_,_,_,_,_,_)->{error,invalid_enterprise_authority}.

-spec enterprise_system_group_member_receipt(pos_integer(),pos_integer(),map(),timeout_ms())->term().
enterprise_system_group_member_receipt(Group,Epoch,Intent,Timeout)
    when is_integer(Group),Group>0,is_integer(Epoch),Epoch>0,is_map(Intent)->
    wal_owner_command({enterprise_system_group_member_receipt,Group,Epoch,Intent},Timeout);
enterprise_system_group_member_receipt(_,_,_,_)->{error,invalid_enterprise_authority}.

-spec enterprise_system_group_member_publication(map(),binary(),timeout_ms())->term().
enterprise_system_group_member_publication(Intent,<<_:256>>=Digest,Timeout) when is_map(Intent)->
    wal_owner_command({enterprise_system_group_member_publication,Intent,Digest},Timeout);
enterprise_system_group_member_publication(_,_,_)->{error,invalid_enterprise_authority}.

-spec settle_enterprise_system_group_member_receipt(map(),binary(),binary(),timeout_ms())->term().
settle_enterprise_system_group_member_receipt(Intent,<<_:256>>=Digest,Token,Timeout)
    when is_map(Intent),is_binary(Token),byte_size(Token)>0,byte_size(Token)=<128->
    wal_owner_command({settle_enterprise_system_group_member_receipt,Intent,Digest,Token},Timeout);
settle_enterprise_system_group_member_receipt(_,_,_,_)->{error,invalid_enterprise_authority}.

%% Trusted deployment coordinator only, not an advertised Backend op.
-spec install_enterprise_group_member_control_floor(pos_integer(),binary(),timeout_ms())->term().
install_enterprise_group_member_control_floor(Epoch,<<_:256>>=Digest,Timeout)
    when is_integer(Epoch),Epoch>0->
    case self() =:= whereis(imboy_journal_transport) orelse
        case embedded_system_reader_epoch(Timeout) of {ok,_,Epoch}->true; _->false end of
        true -> wal_owner_command({install_enterprise_group_member_control_floor,Epoch,Digest},Timeout);
        false -> {error,reader_floor_controller_required}
    end;
install_enterprise_group_member_control_floor(_,_,_)->{error,reader_admission_required}.

-spec enterprise_system_group_send_context(pos_integer(), pos_integer(), map(), pos_integer(), binary(), map(), timeout_ms()) -> term().
enterprise_system_group_send_context(Group, Epoch, Proof, Source, Display, Authority, Timeout)
    when is_map(Authority), is_integer(Source), Source > 0, is_binary(Display),
         byte_size(Display) > 0, byte_size(Display) =< 256 ->
    case imboy_journal_lease:valid_enterprise_group_proof(Proof) of
        true -> wal_owner_command({enterprise_system_group_send_context, Group, Epoch, Proof,
            Source, Display, Authority}, Timeout);
        false -> {error, invalid_lease_proof}
    end;
enterprise_system_group_send_context(_,_,_,_,_,_,_) -> {error, invalid_enterprise_authority}.

-spec append_enterprise_system_group(event(), pos_integer(), pos_integer(), map(), map(), timeout_ms()) -> term().
append_enterprise_system_group(Event,Group,Epoch,Proof,Authority,Timeout) ->
    case embedded_system_reader_epoch(Timeout) of
        {ok,Fp,ReaderEpoch} -> append_enterprise_system_group_with_reader_epoch(
            Event,Group,Epoch,Proof,Authority,Fp,ReaderEpoch,Timeout);
        {error,_}=Error -> Error
    end.

-spec install_c2g_system_reader_floor(pos_integer(), [binary()], [binary()], binary(), timeout_ms()) -> term().
install_c2g_system_reader_floor(Epoch, Cohort, Retiring, Receipt, Timeout) ->
    case self() =:= whereis(imboy_journal_transport) of
        true -> wal_owner_command({install_c2g_system_reader_floor, Epoch, Cohort, Retiring, Receipt}, Timeout);
        false -> {error, reader_floor_controller_required}
    end.

%% The fingerprint/reader epoch come only from trusted transport admission,
%% never from wire arguments. Committed machine also checks schema-5 floor.
-spec append_enterprise_system_group_with_reader_epoch(event(), pos_integer(), pos_integer(),
        map(), map(), binary(), pos_integer(), timeout_ms()) -> term().
append_enterprise_system_group_with_reader_epoch(#{schema_version := 5} = Event, Group, Epoch,
        Proof, Authority, Fingerprint, ReaderEpoch, Timeout) when is_map(Authority) ->
    case {validate(Event), imboy_journal_lease:valid_enterprise_group_proof(Proof),
          local_or_transport_reader_admitted(Fingerprint,ReaderEpoch,Timeout)} of
        {ok,true,true} ->
            Command = {append_enterprise_system_group, Group, Epoch, Proof, Authority, Event,
                Fingerprint, ReaderEpoch},
            append_command_for_server(Command, Event, Timeout);
        {{error,_}=Error,_,_} -> Error;
        {ok,true,false} -> {error,reader_admission_required};
        _ -> {error, invalid_lease_proof}
    end;
append_enterprise_system_group_with_reader_epoch(_,_,_,_,_,_,_,_) -> {error, invalid_enterprise_authority}.

%% Dedicated callers are admitted by their actual transport certificate.
%% Embedded caller may not fabricate the committed fingerprint/epoch.
local_or_transport_reader_admitted(Fingerprint,ReaderEpoch,Timeout) ->
    case is_pid(whereis(imboy_journal_transport)) of
        true -> imboy_journal_transport:active_reader(Fingerprint,ReaderEpoch);
        false -> embedded_system_reader_epoch(Timeout) =:= {ok,Fingerprint,ReaderEpoch}
    end.

-spec append_enterprise_group(event(), pos_integer(), pos_integer(), pos_integer(), map(), map(), timeout_ms()) -> term().
append_enterprise_group(Event, Group, Epoch, MemberVersion, Proof, Authority, Timeout) when is_map(Authority) ->
    case {validate(Event), imboy_journal_lease:valid_enterprise_group_proof(Proof)} of
        {ok, true} ->
            Command = {append_enterprise_group, Group, Epoch, MemberVersion, Proof, Authority, Event},
            append_command_for_server(Command, Event, Timeout);
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end;
append_enterprise_group(_, _, _, _, _, _, _) -> {error, invalid_enterprise_authority}.

append_group_command(Command, Event, Group, Epoch, MemberVersion, Proof, Timeout) ->
    case {validate(Event), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} ->
            append_command_for_server(
                {Command, Group, Epoch, MemberVersion, Proof, Event}, Event, Timeout
            );
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end.

%% A preparation supplies the precise payload to the WAL command. It grants no
%% acceptance. The applying member repeats all authority and audience checks.
-spec append_s2c_delete(binary(),pos_integer(),binary(),pos_integer(),map(),timeout_ms()) -> term().
append_s2c_delete(Action,Scope,Target,Epoch,Proof,Timeout)
  when (is_integer(Timeout) andalso Timeout > 0) orelse Timeout =:= infinity ->
    case is_integer(Scope) andalso Scope > 0 andalso Scope =< 16#7fffffffffffffff andalso
         is_integer(Epoch) andalso Epoch > 0 andalso Epoch =< 16#7fffffffffffffff andalso
         is_binary(Target) andalso byte_size(Target) > 0 andalso byte_size(Target) =< 40 andalso
         lists:member(Action, [<<"C2C_DEL_EVERYONE">>, <<"C2G_DEL_EVERYONE">>, <<"C2G_DEL_FOR_ME">>]) of
        true -> prepare_s2c_delete(Action,Scope,Target,Epoch,Proof,Timeout);
        false -> {error,invalid_s2c_delete}
    end;
append_s2c_delete(_,_,_,_,_,_) -> {error,invalid_timeout}.

prepare_s2c_delete(Action,Scope,Target,Epoch,Proof,Timeout) ->
    Aud = case Action of <<"C2C_DEL_EVERYONE">> -> c2c_send; _ -> session end,
    case imboy_journal_lease:valid_proof(Aud,Proof) of
        false -> {error,invalid_lease_proof};
        true ->
            End = deadline(Timeout),
            case wal_owner_command({prepare_s2c_delete,Action,Scope,Target,Epoch,Proof}, Timeout) of
                {ok,{ok,Event},_} when is_map(Event) ->
                    case remaining(End) of
                        0 -> {error,delete_prepare_timeout};
                        Budget ->
                            Command = {append_s2c_delete,Action,Scope,Target,Epoch,Proof,Event},
                            append_command_for_server(Command,Event,Budget)
                    end;
                Other -> Other
            end
    end.

%% Verify retained/replayed business payloads before applying effects. This
%% also excludes lookalike events created before the reserved prefix existed.
-spec verify_s2c_delete(map(),timeout_ms()) -> term().
verify_s2c_delete(#{event_id := Id, idempotency_key := Id, partition_key := P,
                    partition_seq := Seq} = Event,Timeout) ->
    Digest = crypto:hash(sha256,term_to_binary(maps:remove(partition_seq, Event),
                                               [deterministic,{minor_version,2}])),
    s2c_query(verify_digest,[Id,P,Seq,Digest],Timeout);
verify_s2c_delete(_,_) -> {error,invalid_s2c_delete}.

-spec verify_s2c_device_ack(map(), timeout_ms()) -> term().
verify_s2c_device_ack(#{event_id := Id, idempotency_key := Id, partition_key := Partition,
                        partition_seq := Seq} = Event, Timeout) ->
    Canonical = term_to_binary(maps:remove(partition_seq, Event), [deterministic, {minor_version, 2}]),
    s2c_query(verify_receipt_digest, [Id, Partition, Seq, crypto:hash(sha256, Canonical)], Timeout);
verify_s2c_device_ack(_, _) ->
    {error, invalid_s2c_device_ack}.

-spec s2c_group_recipient_status(pos_integer(),binary(),pos_integer(),pos_integer(),pos_integer(),timeout_ms()) -> term().
s2c_group_recipient_status(G,Tenant,E,I,Uid,Timeout) ->
    s2c_query(recipient_status,[G,Tenant,E,I,Uid],Timeout).

s2c_query(F,Args,Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    with_server(fun(Server) ->
        safe_call(fun() -> ra:consistent_query(Server,{imboy_journal_s2c_delete,F,Args},Timeout) end)
    end);
s2c_query(_,_,_) -> {error,invalid_timeout}.

-spec append_s2c_device_ack(binary(), map(), timeout_ms()) -> term().
append_s2c_device_ack(Target, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true ->
            case imboy_journal_s2c_delete:receipt_event(Target, Proof) of
                {ok, Event} ->
                    append_command_for_server({append_s2c_device_ack, Target, Proof, Event}, Event, Timeout);
                Error -> Error
            end;
        false -> {error, invalid_lease_proof}
    end.

-spec s2c_delete_replay_refs(map(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
s2c_delete_replay_refs(Proof, After, Limit, Timeout)
  when is_integer(After), After >= 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({s2c_delete_replay_refs, Proof, After, Limit}, Timeout);
        false -> {error, invalid_lease_proof}
    end;
s2c_delete_replay_refs(_, _, _, _) ->
    {error, invalid_s2c_replay_request}.

%% Trusted producer only. Source identifies the committed business occurrence.
-spec append_recipient(binary(), pos_integer(), binary(), binary(), timeout_ms()) -> term().
append_recipient(Tenant, Recipient, Source, Payload, Timeout) ->
    case imboy_journal_recipient:event(Tenant, Recipient, Source, Payload) of
        {ok, Event} ->
            append_command_for_server({append_recipient, Tenant, Recipient, Source, Event}, Event, Timeout);
        Error -> Error
    end.

-spec append_recipient_at(binary(), pos_integer(), binary(), binary(), pos_integer(), timeout_ms()) -> term().
append_recipient_at(Tenant, Recipient, Source, Payload, Due, Timeout) ->
    case imboy_journal_recipient:event_at(Tenant, Recipient, Source, Payload, Due) of
        {ok, Event} ->
            append_command_for_server({append_recipient, Tenant, Recipient, Source, Event}, Event, Timeout);
        Error -> Error
    end.

%% Trusted scheduler only. Cancellation is accepted until the ordered due time.
-spec cancel_scheduled_recipient(binary(), pos_integer(), binary(), timeout_ms()) -> term().
cancel_scheduled_recipient(Tenant, Recipient, Source, Timeout) ->
    case imboy_journal_recipient:event(Tenant, Recipient, Source, <<>>) of
        {ok, #{event_id := Id}} ->
            wal_owner_command({cancel_scheduled_recipient, Tenant, Recipient, Id}, Timeout);
        Error -> Error
    end.

%% Trusted scheduler. Only the mutation that installed a hold may resolve it.
-spec scheduled_recipient_mutation(binary(), pos_integer(), binary(), hold | release | cancel,
                                  binary(), timeout_ms()) -> term().
scheduled_recipient_mutation(Tenant, Recipient, Source, Action, Token, Timeout)
    when (Action =:= hold orelse Action =:= release orelse Action =:= cancel),
         is_binary(Token), byte_size(Token) > 0, byte_size(Token) =< 64 ->
    case imboy_journal_recipient:event(Tenant, Recipient, Source, <<>>) of
        {ok, #{event_id := Id}} ->
            wal_owner_command({scheduled_recipient_mutation, Tenant, Recipient, Id, Action, Token}, Timeout);
        Error -> Error
    end;
scheduled_recipient_mutation(_, _, _, _, _, _) ->
    {error, invalid_scheduled_recipient_mutation}.

-spec scheduled_recipient_holds(binary(), binary(), pos_integer(), timeout_ms()) -> term().
scheduled_recipient_holds(Tenant, After, Limit, Timeout)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(After), byte_size(After) =< 74, is_integer(Limit), Limit > 0, Limit =< 64 ->
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server,
                {imboy_journal_wal_machine, query_scheduled_recipient_holds, [Tenant, After, Limit]}, Timeout)
        end)
    end);
scheduled_recipient_holds(_, _, _, _) ->
    {error, invalid_scheduled_recipient_holds_request}.

-spec due_recipient_hints(pos_integer(), timeout_ms()) -> term().
due_recipient_hints(Limit, Timeout) when is_integer(Limit), Limit > 0, Limit =< 64 ->
    wal_owner_command({due_recipient_hints, Limit}, Timeout);
due_recipient_hints(_, _) ->
    {error, invalid_recipient_hint_limit}.

-spec complete_recipient_hint(pos_integer(), binary(), timeout_ms()) -> term().
complete_recipient_hint(Due, Id, Timeout) when is_integer(Due), Due > 0, is_binary(Id) ->
    wal_owner_command({complete_recipient_hint, Due, Id}, Timeout);
complete_recipient_hint(_, _, _) ->
    {error, invalid_recipient_hint}.

-spec peer_leave_status(binary(), binary(), pos_integer(), pos_integer(), pos_integer(),
    pos_integer(), pos_integer(), timeout_ms()) -> term().
peer_leave_status(Id, Tenant, Recipient, Group, Epoch, Actor, RevokedVersion, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Args = [Id, Tenant, Recipient, Group, Epoch, Actor, RevokedVersion],
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_recipient, peer_leave_status, Args}, Timeout)
        end)
    end);
peer_leave_status(_, _, _, _, _, _, _, _) ->
    {error, invalid_peer_leave}.

-spec verify_recipient(map(), timeout_ms()) -> term().
verify_recipient(#{event_id := Id, idempotency_key := Id, partition_key := Partition,
                   partition_seq := Seq} = Event, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Canonical = term_to_binary(maps:remove(partition_seq, Event), [deterministic, {minor_version, 2}]),
    Hash = crypto:hash(sha256, Canonical),
    with_server(fun(Server) ->
        safe_call(fun() ->
            ra:consistent_query(Server, {imboy_journal_recipient, verify, [Id, Partition, Seq, Hash]}, Timeout)
        end)
    end);
verify_recipient(_, _) ->
    {error, invalid_recipient_event}.

-spec recipient_replay_refs(map(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
recipient_replay_refs(Proof, After, Limit, Timeout) ->
    replay_refs(recipient_replay_refs, Proof, After, Limit, Timeout).

-spec c2c_mutation_replay_refs(map(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
c2c_mutation_replay_refs(Proof, After, Limit, Timeout) ->
    replay_refs(c2c_mutation_replay_refs, Proof, After, Limit, Timeout).

-spec s2c_replay_refs(map(), non_neg_integer(), pos_integer(), timeout_ms()) -> term().
s2c_replay_refs(Proof, After, Limit, Timeout) ->
    replay_refs(s2c_replay_refs, Proof, After, Limit, Timeout).

replay_refs(Command, Proof, After, Limit, Timeout)
  when is_integer(After), After >= 0, is_integer(Limit), Limit > 0, Limit =< 64 ->
    case imboy_journal_lease:valid_proof(session, Proof) of
        true -> wal_owner_command({Command, Proof, After, Limit}, Timeout);
        false -> {error, invalid_lease_proof}
    end;
replay_refs(_, _, _, _, _) ->
    {error, invalid_s2c_replay_request}.

-spec check_s2c_group_recipient(pos_integer(),pos_integer(),pos_integer(),map(),timeout_ms()) -> term().
check_s2c_group_recipient(G,E,I,Proof,Timeout) ->
    case imboy_journal_lease:valid_proof(session,Proof) of
        true -> wal_owner_command({check_s2c_group_recipient,G,E,I,Proof},Timeout);
        false -> {error,invalid_lease_proof}
    end.

%% Trusted internal callers only. Validate proofs before putting anything in the Ra log.
-spec set_lease_fence(tuple(), pos_integer(), active | revoked, timeout_ms()) -> term().
set_lease_fence(Key, Version, Status, Timeout) ->
    case imboy_journal_lease:valid_control(Key, Version, Status) of
        true -> wal_owner_command({set_lease_fence, Key, Version, Status}, Timeout);
        false -> {error, invalid_lease_fence}
    end.

%% ADR-0006: the retention policy is replicated Ra state. Enabling it requires a
%% witness retention window; see imboy_journal_retention:default_policy/0.
-spec set_retention_policy(map()) -> term().
set_retention_policy(Policy) ->
    set_retention_policy(Policy, default_timeout()).

-spec set_retention_policy(map(), timeout_ms()) -> term().
set_retention_policy(Policy, Timeout)
    when is_map(Policy), (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    wal_owner_command({set_retention_policy, Policy}, Timeout);
set_retention_policy(_Policy, _Timeout) ->
    {error, invalid_retention_policy}.

-spec protect_partition(binary(), binary(), timeout_ms()) -> term().
protect_partition(Partition, Tenant, Timeout) ->
    case imboy_journal_lease:valid_binding(Partition, Tenant) of
        true -> wal_owner_command({protect_partition, Partition, Tenant}, Timeout);
        false -> {error, invalid_lease_binding}
    end.

-spec current_lease_versions(session | c2c_send, map(), timeout_ms()) -> term().
current_lease_versions(Audience, Identity, Timeout) ->
    case imboy_journal_lease:valid_identity(Audience, Identity) of
        true -> wal_owner_command({current_lease_versions, Audience, Identity}, Timeout);
        false -> {error, invalid_lease_identity}
    end.

-spec ensure_lease_versions(session | c2c_send, map(), timeout_ms()) -> term().
ensure_lease_versions(Audience, Identity, Timeout) ->
    wal_owner_command({ensure_lease_versions, Audience, Identity}, Timeout).

%% The timestamp and fence versions are one replicated decision, not the
%% Backend's wall clock or an earlier read. V68 only; do not fall back to
%% the legacy reply if this command is unsupported.
-spec ensure_enterprise_lease_versions_at(session | c2c_send, map(), timeout_ms()) -> term().
ensure_enterprise_lease_versions_at(Audience, #{device := <<"enterprise-http:v1">>} = Identity, Timeout) ->
    case imboy_journal_lease:valid_identity(Audience, Identity) of
        true -> wal_owner_command({ensure_enterprise_lease_versions_at, Audience, Identity}, Timeout);
        false -> {error, invalid_lease_identity}
    end;
ensure_enterprise_lease_versions_at(_, _, _) -> {error, invalid_lease_identity}.

%% The machine answers {check_lease, ...} with `ok | {error, atom()}` and ra
%% wraps it as {ok, Reply, Leader}; transport failures can also time out.
-spec check_session_lease(map(), timeout_ms()) ->
    {ok, ok | {error, atom()}, server_id()} | {error, term()} | {timeout, server_id()}.
check_session_lease(Proof, Timeout) -> check_lease(session, Proof, Timeout).

-spec check_c2c_lease(map(), timeout_ms()) ->
    {ok, ok | {error, atom()}, server_id()} | {error, term()} | {timeout, server_id()}.
check_c2c_lease(Proof, Timeout) -> check_lease(c2c_send, Proof, Timeout).

%% A purpose-specific correlation key for a verified Native connection.
-spec rtc_connection_key(map()) -> binary().
rtc_connection_key(#{tenant := Tenant, actor := Actor, device := Device, session := Session}) ->
    crypto:hash(sha256, term_to_binary({Tenant, Actor, Device, Session}, [deterministic])).

-spec reclaim_expired_rtc(binary(), timeout_ms()) -> term().
reclaim_expired_rtc(Partition, Timeout) ->
    wal_owner_command({reclaim_expired_rtc, Partition}, Timeout).

-spec read_rtc_call(binary(), {pos_integer(), pos_integer(), binary()}, timeout_ms()) -> term().
read_rtc_call(Tenant, {Actor, Peer, CallKey}, Timeout) ->
    wal_owner_command({read_rtc_call, Tenant, Actor, Peer, CallKey}, Timeout).

-spec check_rtc_delivery_leases(map(), map(), pos_integer(), timeout_ms()) -> term().
check_rtc_delivery_leases(Sender, Recipient, Sequence, Timeout) ->
    check_rtc_leases(check_rtc_delivery_leases, Sender, Recipient, Sequence, Timeout).

-spec check_rtc_sender_at_head(map(), pos_integer(), timeout_ms()) -> term().
check_rtc_sender_at_head(Proof, Sequence, Timeout) ->
    case imboy_journal_lease:valid_proof(c2c_send, Proof) of
        true -> wal_owner_command({check_rtc_sender_at_head, Proof, Sequence}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

-spec check_rtc_sibling_leases(map(), map(), pos_integer(), timeout_ms()) -> term().
check_rtc_sibling_leases(Winner, Sibling, Sequence, Timeout) ->
    check_rtc_leases(check_rtc_sibling_leases, Winner, Sibling, Sequence, Timeout).

check_rtc_leases(Command, Sender, Recipient, Sequence, Timeout) ->
    case imboy_journal_lease:valid_proof(c2c_send, Sender) andalso
        imboy_journal_lease:valid_proof(c2c_send, Recipient) of
        true -> wal_owner_command({Command, Sender, Recipient, Sequence}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

check_lease(Aud, Proof, Timeout) ->
    case imboy_journal_lease:valid_proof(Aud, Proof) of
        true -> wal_owner_command({check_lease, Aud, Proof}, Timeout);
        false -> {error, invalid_lease_proof}
    end.

-spec channel_audience(binary(), tuple(), timeout_ms()) -> term().
channel_audience(Tenant, {put, _, _, _} = Operation, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {channel_audience, Tenant, Operation},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
channel_audience(Tenant, {read, _} = Operation, Timeout) ->
    wal_owner_command({channel_audience, Tenant, Operation}, Timeout);
channel_audience(_, _, _) ->
    {error, invalid_channel_audience}.

-spec revision_fence(binary(), tuple(), timeout_ms()) -> term().
revision_fence(Tenant, Operation, Timeout) ->
    wal_owner_command({revision_fence, Tenant, Operation}, Timeout).

%% Only for short-lived, already-authorized admission grants. The caller
%% still has to bind and verify the actual lease on every message append.
-spec expiring_grant(binary(), imboy_journal_expiring_grant:operation(), timeout_ms()) ->
    {ok, imboy_journal_expiring_grant:reply(), server_id()} | {error, term()} | {timeout, server_id()}.
expiring_grant(Tenant, {put, _, _, _, _} = Operation, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {expiring_grant, Tenant, Operation},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
expiring_grant(Tenant, Operation, Timeout) ->
    wal_owner_command({expiring_grant, Tenant, Operation}, Timeout).

%% Atomically check the source and resource revisions before replacing a reusable grant.
-spec publish_enterprise_resource(binary(), map(), timeout_ms()) -> term().
publish_enterprise_resource(Tenant, Request, Timeout) when is_map(Request),
        (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    Command = {publish_enterprise_resource, Tenant, Request},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
publish_enterprise_resource(_, _, _) -> {error, invalid_enterprise_resource}.

%% The request signature must already be verified. Ra, not the caller's
%% local clock, enforces the timestamp window at the nonce write.
-spec reserve_enterprise_nonce(binary(), binary(), pos_integer(), timeout_ms()) ->
    {ok, ok | {error, atom()}, server_id()} | {error, term()} | {timeout, server_id()}.
reserve_enterprise_nonce(Tenant, Key, SignedAt, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {reserve_enterprise_nonce, Tenant, Key, SignedAt},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
reserve_enterprise_nonce(_, _, _, _) ->
    {error, invalid_timeout}.

-spec enterprise_nonce_cutover(binary(), term(), timeout_ms()) ->
    {ok, term(), server_id()} | {error, term()} | {timeout, server_id()}.
enterprise_nonce_cutover(Tenant, status, Timeout) ->
    wal_owner_command({enterprise_nonce_cutover, Tenant, status}, Timeout);
enterprise_nonce_cutover(Tenant, Operation, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {enterprise_nonce_cutover, Tenant, Operation},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
enterprise_nonce_cutover(_, _, _) ->
    {error, invalid_timeout}.

-spec enterprise_receipt_cutover(binary(), term(), timeout_ms()) ->
    {ok, term(), server_id()} | {error, term()} | {timeout, server_id()}.
enterprise_receipt_cutover(Tenant, status, Timeout) ->
    wal_owner_command({enterprise_receipt_cutover, Tenant, status}, Timeout);
enterprise_receipt_cutover(Tenant, Operation, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {enterprise_receipt_cutover, Tenant, Operation},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
enterprise_receipt_cutover(_, _, _) ->
    {error, invalid_timeout}.

%% Privileged cutover control. The caller must fence the legacy producer before seeding.
-spec cs_legacy_reservation(binary(), binary(), term(), timeout_ms()) -> term().
cs_legacy_reservation(Tenant, Scope, Operation, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    case imboy_journal_cs_legacy:prepare(Tenant, Scope, Operation) of
        {ok, status} -> wal_owner_command({cs_legacy_reservation, Tenant, Scope, status}, Timeout);
        {ok, Prepared} ->
            Command = {cs_legacy_reservation, Tenant, Scope, Prepared},
            with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
        Error -> Error
    end;
cs_legacy_reservation(_, _, _, _) ->
    {error, invalid_timeout}.

-spec claim_external_enterprise_receipt(binary(), pos_integer(), map(), timeout_ms()) ->
    {ok, term(), server_id()} | {error, term()} | {timeout, server_id()}.
claim_external_enterprise_receipt(Tenant, Epoch, Request, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {claim_external_enterprise_receipt, Tenant, Epoch, Request},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
claim_external_enterprise_receipt(_, _, _, _) ->
    {error, invalid_timeout}.

-spec settle_external_enterprise_receipt(binary(), pos_integer(), map(), timeout_ms()) ->
    {ok, term(), server_id()} | {error, term()} | {timeout, server_id()}.
settle_external_enterprise_receipt(Tenant, Epoch, Request, Timeout)
  when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Command = {settle_external_enterprise_receipt, Tenant, Epoch, Request},
    with_server(fun(ServerId) -> admitted_command(ServerId, Command, deadline(Timeout), Timeout) end);
settle_external_enterprise_receipt(_, _, _, _) ->
    {error, invalid_timeout}.

wal_owner_command(Command, Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    with_server(fun(ServerId) ->
        safe_call(fun() -> ra:process_command(ServerId, Command, Timeout) end)
    end);
wal_owner_command(_, _) -> {error, invalid_timeout}.

-spec get_event(binary()) -> term().
get_event(EventId) ->
    get_event(EventId, default_timeout()).

-spec get_event(binary(), timeout_ms()) -> term().
get_event(EventId, Timeout) ->
    with_server(fun(ServerId) -> get_event(ServerId, EventId, Timeout) end).

-spec get_event(server_id(), binary(), timeout_ms()) -> term().
get_event(ServerId, EventId, Timeout) ->
    wal_read_command(ServerId, fun(Ref) -> {read_event, EventId, self(), Ref} end, Timeout).

-spec read_partition(binary(), pos_integer()) -> term().
read_partition(Partition, FromSeq) ->
    read_partition(Partition, FromSeq, default_timeout()).

-spec read_partition(binary(), pos_integer(), timeout_ms()) -> term().
read_partition(Partition, FromSeq, Timeout) ->
    with_server(fun(ServerId) -> read_partition(ServerId, Partition, FromSeq, Timeout) end).

-spec read_partition(server_id(), binary(), pos_integer(), timeout_ms()) -> term().
read_partition(ServerId, Partition, FromSeq, Timeout) ->
    read_partition_page(ServerId, Partition, FromSeq, max_read_page_size(), Timeout).

-spec read_partition_page(binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(Partition, FromSeq, Limit, Timeout) ->
    with_server(fun(ServerId) -> read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) end).

-spec read_partition_page(server_id(), binary(), pos_integer(), pos_integer(), timeout_ms()) -> term().
read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) ->
    wal_read_command(ServerId, fun(Ref) ->
        {read_partition_page, Partition, FromSeq, Limit, self(), Ref}
    end, Timeout).

-spec snapshot(timeout_ms()) -> term().
snapshot(Timeout) -> with_server(fun(ServerId) -> snapshot(ServerId, Timeout) end).

-spec snapshot(server_id(), timeout_ms()) -> term().
snapshot(ServerId, Timeout) -> command(ServerId, snapshot, Timeout).

command(ServerId, Command, Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    normalize_command(safe_call(fun() -> ra:process_command(ServerId, Command, Timeout) end));
command(_ServerId, _Command, _Timeout) -> {error, invalid_timeout}.

normalize_command({ok, Result, _Leader}) -> Result;
normalize_command(Other) -> normalize_failure(Other).

normalize_failure({timeout, _ServerId}) -> {error, timeout_unknown};
normalize_failure(Other) -> Other.

-spec checkpoint(binary(), binary(), non_neg_integer()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq) ->
    checkpoint(ConsumerId, Partition, ThroughSeq, default_timeout()).

-spec checkpoint(binary(), binary(), non_neg_integer(), timeout_ms()) -> term().
checkpoint(ConsumerId, Partition, ThroughSeq, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    with_server(fun(ServerId) ->
        safe_call(fun() ->
            ra:process_command(ServerId, {checkpoint, ConsumerId, Partition, ThroughSeq}, Timeout)
        end)
    end);
checkpoint(_ConsumerId, _Partition, _ThroughSeq, _Timeout) ->
    {error, invalid_timeout}.

-spec checkpoint_position(binary(), binary()) -> term().
checkpoint_position(ConsumerId, Partition) ->
    with_server(fun(ServerId) ->
        safe_call(fun() ->
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_checkpoint, [ConsumerId, Partition]},
                default_timeout()
            )
        end)
    end).

%% Read one partition watermark without enumerating unrelated partitions.
-spec partition_head(binary(), timeout_ms()) -> term().
partition_head(Partition, Timeout) when is_binary(Partition), byte_size(Partition) > 0,
        (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    with_server(fun(ServerId) ->
        safe_call(fun() ->
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_partition_head, [Partition]}, Timeout)
        end)
    end);
partition_head(_, _) ->
    {error, invalid_partition_head_request}.

%% Observe the commit and consumer watermarks at the same Ra linearization point.
-spec fenced_partition_progress(binary(), binary(), timeout_ms()) -> term().
fenced_partition_progress(Consumer, <<"fenced:", _:64/binary>> = Partition, Timeout)
    when is_binary(Consumer), byte_size(Consumer) > 0,
         (Timeout =:= infinity orelse (is_integer(Timeout) andalso Timeout > 0)) ->
    Deadline = deadline(Timeout),
    with_server(fun(Server) ->
        safe_call(fun() -> query_fenced_partition_progress(Server, Consumer, Partition, Deadline) end)
    end);
fenced_partition_progress(_, _, _) ->
    {error, invalid_fenced_partition_progress_request}.

query_fenced_partition_progress(Server, Consumer, Partition, Deadline) ->
    %% A pre-v52 leader lacks the new query callback. Require an effective
    %% cluster version, not just the local release version, before using it.
    case ra:member_overview(Server, remaining(Deadline)) of
        {ok, #{effective_machine_version := Version}, _} when Version >= 52 ->
            case remaining(Deadline) of
                0 -> {timeout, Server};
                Budget ->
                    ra:consistent_query(Server,
                        {imboy_journal_wal_machine, query_partition_progress, [Consumer, Partition]}, Budget)
            end;
        {ok, _, _} -> {error, unsupported_machine_version};
        Error -> Error
    end.

-spec list_partitions() -> term().
list_partitions() ->
    with_server(fun(ServerId) ->
        safe_call(fun() ->
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_partitions, []},
                            default_timeout())
        end)
    end).

-spec overview() -> term().
overview() ->
    with_server(fun(ServerId) ->
        safe_call(fun() ->
            ra:leader_query(ServerId, {imboy_journal_wal_machine, overview, []},
                            default_timeout())
        end)
    end).

wal_read_command(ServerId, CommandFun, Timeout)
    when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    Deadline = deadline(Timeout),
    Ref = make_ref(),
    Command = CommandFun(Ref),
    case safe_call(fun() -> ra:process_command(ServerId, Command, Timeout) end) of
        {ok, {ok, read_accepted}, _Leader} ->
            receive
                {imboy_journal_wal_reply, Ref, Result} ->
                    case guarded_new_reader_result(Result, remaining(Deadline)) of
                        ok -> {ok, Result, ServerId};
                        {error,_}=Error -> Error
                    end
            after remaining(Deadline) ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end;
wal_read_command(_ServerId, _CommandFun, _Timeout) ->
    {error, invalid_timeout}.

%% Dedicated remote reads have already entered the transport's mTLS
%% certificate cohort drain ledger. Embedded reads of new event families
%% need independently verified local registration. Old formats unaffected.
guarded_new_reader_result(Result, Timeout) ->
    case imboy_journal_embedded_reader:restricted_result(Result) of
        false -> ok;
        true ->
            case is_pid(whereis(imboy_journal_transport)) of
                true -> case imboy_journal_transport:active_reader() of
                    true -> ok; false -> {error,reader_admission_required}
                end;
                false ->
                    case embedded_system_reader_epoch(Timeout) of
                        {ok,_,_}->ok;
                        _->{error,reader_admission_required}
                    end
            end
    end.

max_read_page_size() ->
    application:get_env(imboy_journal, max_read_page_size, 1000).

-spec health() -> term().
health() ->
    with_server(fun health/1).

-spec health(server_id()) -> term().
health(ServerId) ->
    safe_call(fun() -> ra:members(ServerId) end).

-spec default_timeout() -> timeout_ms().
default_timeout() ->
    application:get_env(imboy_journal, default_timeout, 5000).

with_server(Fun) ->
    case server_id() of
        {ok, ServerId} ->
            try Fun(ServerId)
            catch
                exit:Reason -> {error, {journal_unavailable, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

validate(Event) when is_map(Event) ->
    Required = [event_id, idempotency_key, partition_key, schema_version, event_type, payload],
    case maps:is_key(partition_seq, Event) orelse maps:is_key(raft_index, Event) orelse
         maps:is_key(enterprise_admitted, Event) of
        true ->
            {error, reserved_field};
        false ->
            case lists:all(fun(Key) -> maps:is_key(Key, Event) end, Required) of
                true -> ok;
                false -> {error, missing_required_field}
            end
    end;
validate(_) ->
    {error, invalid_event}.

%% Trusted recovery workers only. This query confers no delivery permissions.
-spec confirmed_c2c_devices(binary(), binary(), pos_integer(), [binary()], timeout_ms()) -> term().
confirmed_c2c_devices(Target, Tenant, Actor, Devices, Timeout)
  when is_binary(Target), byte_size(Target) > 0, byte_size(Target) =< 256,
       is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
       is_integer(Actor), Actor > 0, is_list(Devices), length(Devices) =< 64,
       (Timeout =:= infinity orelse is_integer(Timeout) andalso Timeout > 0) ->
    case lists:all(fun(D) -> is_binary(D) andalso byte_size(D) > 0 andalso byte_size(D) =< 256 end, Devices) of
        true ->
            %% Only positive committed receipts suppress a compensation offer.
            %% A lagging follower can cause a retry, never an omitted delivery.
            with_server(fun
                ({_, Node} = Server) when Node =:= node() ->
                    safe_call(fun() ->
                        Query = {imboy_journal_c2c_receipt, confirmed_devices, [Target, Tenant, Actor, Devices]},
                        case ra:local_query(Server, Query, Timeout) of
                            {ok, {_, Found}, Leader} -> {ok, Found, Leader};
                            Other -> Other
                        end
                    end);
                (_) -> {error, nonlocal_member}
            end);
        false -> {error, invalid_device_batch}
    end;
confirmed_c2c_devices(_, _, _, _, _) -> {error, invalid_device_batch}.
