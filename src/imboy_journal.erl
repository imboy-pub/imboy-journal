-module(imboy_journal).

-export([append_group_device_ack/5, c2c_replay_refs/4, append_c2c_device_ack/3, append_c2c_message_ack/3]).
-export([verify_s2c_delete/2, append_s2c_delete/6, s2c_group_recipient_status/6, check_s2c_group_recipient/5]).
-export([activate_group_cutover/5, activate_group_baseline/6, set_group_member/6, leave_group/5, group_member_status/5, group_member_status_batch/4, check_group_send/5, group_send_context/4, group_replay_ranges/2, check_group_replay/5, check_group_delivery/5, check_group_delivery_batch/5, append_group/6, append_group_action/5, group_action_recipients/4, group_action_replay_ranges/2, check_group_action_replay/5]).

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
    transition_partition_owner/4,
    partition_owner/2,
    activate_partition_cutover/7,
    partition_cutover/2,
    current_lease_versions/3, ensure_lease_versions/3, set_lease_fence/4, protect_partition/3, check_session_lease/2, check_c2c_lease/2,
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
    overview/0,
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
    Bytes = erlang:external_size(Command),
    case safe_call(fun() -> ra:consistent_aux(ServerId, {admit, Bytes}, Timeout) end) of
        {ok, ok, Leader} ->
            Remaining = remaining(Deadline),
            case Remaining > 0 of
                true ->
                    case safe_call(fun() -> ra:process_command(Leader, Command, Remaining) end) of
                        {ok, {error, legacy_idempotency_unverified}, _} = Result ->
                            verify_historical_retry(ServerId, Event, Deadline, Result);
                        Result -> Result
                    end;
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

%% Trusted control callers order membership changes on the same Ra log.
-spec set_group_member(pos_integer(), binary(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
set_group_member(Group, Tenant, Epoch, Actor, Member, Timeout) ->
    wal_owner_command({set_group_member, Group, Tenant, Epoch, Actor, Member}, Timeout).

%% The actor is derived only from the signed session proof. ExpectedVersion
%% makes a retried leave unable to revoke a later membership generation.
-spec leave_group(pos_integer(), pos_integer(), pos_integer(), map(), timeout_ms()) -> term().
leave_group(Group, Epoch, ExpectedVersion, Proof, Timeout) ->
    case {imboy_journal_lease:valid_proof(session, Proof),
          imboy_journal_group_auth:leave_event(Group, Epoch, ExpectedVersion, Proof)} of
        {true, {ok, Event}} ->
            append_command_for_server(
                {leave_group_and_append, Group, Epoch, ExpectedVersion, Proof, Event}, Event, Timeout
            );
        {false, _} -> {error, invalid_lease_proof};
        {true, Error} -> Error
    end.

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

%% Authorize delivery of this exact committed event and return its conversation sequence.
-spec check_group_delivery(pos_integer(), pos_integer(), event(), map(), timeout_ms()) -> term().
check_group_delivery(Group, Epoch, #{partition_seq := Seq} = Event, Proof, Timeout)
  when is_integer(Seq), Seq > 0 ->
    case {validate(maps:remove(partition_seq, Event)), imboy_journal_lease:valid_proof(session, Proof)} of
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
    case {validate(maps:remove(partition_seq, Event)),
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
check_group_replay(Group, Epoch, #{partition_seq := Seq} = Event, Proof, Timeout)
  when is_integer(Seq), Seq > 0 ->
    case {validate(maps:remove(partition_seq, Event)), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} ->
            wal_owner_command({check_group_replay, Group, Epoch, Event, Proof}, Timeout);
        {{error, _} = Error, _} -> Error;
        _ -> {error, invalid_lease_proof}
    end;
check_group_replay(_, _, _, _, _) ->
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
    case {validate(Event), imboy_journal_lease:valid_proof(session, Proof)} of
        {ok, true} ->
            append_command_for_server(
                {append_group, Group, Epoch, MemberVersion, Proof, Event}, Event, Timeout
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

-spec s2c_group_recipient_status(pos_integer(),binary(),pos_integer(),pos_integer(),pos_integer(),timeout_ms()) -> term().
s2c_group_recipient_status(G,Tenant,E,I,Uid,Timeout) ->
    s2c_query(recipient_status,[G,Tenant,E,I,Uid],Timeout).

s2c_query(F,Args,Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout > 0 ->
    with_server(fun(Server) ->
        safe_call(fun() -> ra:consistent_query(Server,{imboy_journal_s2c_delete,F,Args},Timeout) end)
    end);
s2c_query(_,_,_) -> {error,invalid_timeout}.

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

%% The machine answers {check_lease, ...} with `ok | {error, atom()}` and ra
%% wraps it as {ok, Reply, Meta}; transport failures surface as {error, _}.
-spec check_session_lease(map(), timeout_ms()) ->
    {ok, ok | {error, atom()}, map()} | {error, term()}.
check_session_lease(Proof, Timeout) -> check_lease(session, Proof, Timeout).

-spec check_c2c_lease(map(), timeout_ms()) ->
    {ok, ok | {error, atom()}, map()} | {error, term()}.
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
                    {ok, Result, ServerId}
            after remaining(Deadline) ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end;
wal_read_command(_ServerId, _CommandFun, _Timeout) ->
    {error, invalid_timeout}.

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
    case maps:is_key(partition_seq, Event) orelse maps:is_key(raft_index, Event) of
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
