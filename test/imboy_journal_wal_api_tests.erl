-module(imboy_journal_wal_api_tests).
-include_lib("eunit/include/eunit.hrl").

wal_machine_is_available_through_public_api_test_() ->
    {timeout, 90, fun wal_machine_is_available_through_public_api/0}.

wal_machine_is_available_through_public_api() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("imboy_journal_wal_api_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_wal_api_cluster_" ++ Suffix),
    DataDir = filename:join("/tmp", "imboy-journal-wal-api-" ++ Suffix),
    EnvKeys = [disk_guard_enabled, mode, ra_system, cluster_name, data_dir, required_consumers,
               max_events, max_payload_bytes, max_read_page_size,
               max_pending_payload_bytes, max_dedup_entries, max_partitions, default_timeout],
    OldEnv = [{Key, application:get_env(imboy_journal, Key)} || Key <- EnvKeys],
    ok = application:set_env(imboy_journal, disk_guard_enabled, false),
    ok = application:set_env(imboy_journal, mode, single),
    ok = application:set_env(imboy_journal, ra_system, SystemName),
    ok = application:set_env(imboy_journal, cluster_name, ClusterName),
    ok = application:set_env(imboy_journal, data_dir, DataDir),
    ok = application:set_env(imboy_journal, required_consumers, [<<"pg_projector">>]),
    ok = application:set_env(imboy_journal, max_events, 100),
    ok = application:set_env(imboy_journal, max_payload_bytes, 4096),
    ok = application:set_env(imboy_journal, max_read_page_size, 10),
    ok = application:set_env(imboy_journal, max_pending_payload_bytes, 65536),
    ok = application:set_env(imboy_journal, max_dedup_entries, 100),
    ok = application:set_env(imboy_journal, max_partitions, 100),
    ok = application:set_env(imboy_journal, default_timeout, 5000),
    Event = event(<<"api-event-1">>, <<"api-key-1">>),
    try
        {ok, Sup1} = imboy_journal_sup:start_link(),
        unlink(Sup1),
        {ok, {ok, committed, <<"api-event-1">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event, infinity),
        ?assertEqual({error, invalid_timeout}, imboy_journal:partition_owner(<<"conversation-1">>, bad)),
        {ok, {_PartitionMeta, [{<<"conversation-1">>, 1}]}, _} =
            imboy_journal:list_partitions(),
        {ok, {_OverviewMeta, Overview}, _OverviewLeader} = imboy_journal:overview(),
        ?assertEqual(1, maps:get(pending_count, Overview)),
        {ok, {ok, EventWithSeq}, _} = imboy_journal:get_event(<<"api-event-1">>),
        ?assertEqual(Event#{partition_seq => 1}, EventWithSeq),
        {ok, {ok, [PageEvent]}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        ?assertEqual(Event#{partition_seq => 1}, PageEvent),
        {ok, {ok, checkpointed, 1}, _} =
            imboy_journal:checkpoint(<<"pg_projector">>, <<"conversation-1">>, 1),
        {ok, {error, not_found}, _} = imboy_journal:get_event(<<"api-event-1">>),
        {ok, {error, {sequence_reclaimed, 1}}, _} =
            imboy_journal:read_partition_page(<<"conversation-1">>, 1, 10, 5000),
        {ok, {_Meta1, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>, <<"conversation-1">>, 1}, _} = imboy_journal:append(Event),
        lease_append_uses_ra_admission_time(),
        {Target, AckProof, AckId, AckPartition} = c2c_receipt_before_restart(),
        Rtc = rtc_append_before_restart(),
        owner_before_restart(),
        stop_supervisor(Sup1),
        ok = ra_system:stop(SystemName),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        {ok, {_Meta2, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>, <<"conversation-1">>, 1}, _} = imboy_journal:append(Event),
        owner_after_restart(),
        {ok, {ok, [#{event_id := Target, acknowledged := true}], false}, _} =
            imboy_journal:c2c_replay_refs(AckProof, 0, 8, 5000),
        {ok, {ok, duplicate, AckId, AckPartition, 1}, _} =
            imboy_journal:append_c2c_device_ack(Target, AckProof, 5000),
        c2c_wire_id_collision(AckProof, Target),
        {ok, {ok, Rtc}, _} = imboy_journal:get_event(<<"rtc-api-signal">>),
        stop_supervisor(Sup2),
        ok = ra_system:stop(SystemName),
        ok = file:delete(filename:join(DataDir, ".imboy_journal_storage_format")),
        ok = file:write_file(filename:join(DataDir, ".imboy_journal_storage_engine"), <<"unknown">>),
        ?assertEqual({stop, {unsupported_previous_storage_engine, <<"unknown">>}}, imboy_journal_cluster:init([]))
    after
        _ = try whereis(imboy_journal_sup) of
                Pid when is_pid(Pid) -> stop_supervisor(Pid);
                _ -> ok
            catch _:_ -> ok end,
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir),
        restore_env(OldEnv)
    end.

rtc_append_before_restart() ->
    Tenant = <<"rtc-fixture">>,
    Actor = 303,
    Peer = 404,
    Device = <<"rtc-device">>,
    Session = <<"rtc-session">>,
    Identity = #{tenant => Tenant, actor => Actor, subject => Peer, device => Device, session => Session},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(c2c_send, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => c2c_send, versions => Versions, issued_at_ms => Now, expires_at_ms => Now + 60000},
    PeerIdentity = Identity#{actor := Peer, subject := Actor, device := <<"peer-device">>, session := <<"peer-session">>},
    {ok, {ok, PeerVersions}, _} = imboy_journal:ensure_lease_versions(c2c_send, PeerIdentity, 5000),
    PeerProof = Proof#{actor := Peer, subject := Actor, device := <<"peer-device">>,
        session := <<"peer-session">>, versions := PeerVersions},
    Id = <<"rtc-api-signal">>,
    Partition = imboy_journal:rtc_partition(Tenant, Actor, Peer),
    CallKey = binary:copy(<<"A">>, 64),
    Payload = iolist_to_binary(json:encode(#{
        <<"call_key">> => CallKey, <<"actor">> => Actor, <<"peer">> => Peer,
        <<"action">> => <<"offer">>, <<"digest">> => binary:copy(<<"B">>, 64),
        <<"transition_at">> => Now, <<"call_expires_at">> => Now + 60000
    })),
    Event = (event(Id, Id))#{
        partition_key => Partition, producer_id => integer_to_binary(Actor),
        event_type => <<"rtc.signal.accepted">>, payload => Payload
    },
    {ok, {error, authorization_required}, _} = imboy_journal:append(Event),
    {ok, {ok, committed, Id, Partition, 1}, _} = imboy_journal:append_rtc_signal(Event, 0, Proof, 5000),
    ConnectionKey = imboy_journal:rtc_connection_key(Proof),
    {ok, {ok, 1, [#{event_id := Id, partition_seq := 1, rtc_connection_key := ConnectionKey,
                    rtc_metadata := #{<<"call_key">> := CallKey}}]}, _} =
        imboy_journal:read_rtc_call(Tenant, {Peer, Actor, CallKey}, 5000),
    {ok, {ok, 1, []}, _} = imboy_journal:read_rtc_call(Tenant, {Actor, Peer, binary:copy(<<"C">>, 64)}, 5000),
    {ok, {error, partition_sequence_mismatch}, _} =
        imboy_journal:check_rtc_delivery_leases(Proof, PeerProof, 2, 5000),
    {ok, ok, _} = imboy_journal:check_rtc_delivery_leases(Proof, PeerProof, 1, 5000),
    {ok, ok, _} = imboy_journal:check_rtc_sender_at_head(Proof, 1, 5000),
    {ok, {error, partition_sequence_mismatch}, _} = imboy_journal:check_rtc_sender_at_head(Proof, 2, 5000),
    SiblingIdentity = Identity#{device := <<"rtc-sibling">>, session := <<"rtc-sibling-session">>},
    {ok, {ok, SiblingVersions}, _} = imboy_journal:ensure_lease_versions(c2c_send, SiblingIdentity, 5000),
    SiblingProof = SiblingIdentity#{aud => c2c_send, versions => SiblingVersions,
        issued_at_ms => Now, expires_at_ms => Now + 60000},
    {ok, ok, _} = imboy_journal:check_rtc_sibling_leases(Proof, SiblingProof, 1, 5000),
    {ok, {error, lease_event_identity_mismatch}, _} =
        imboy_journal:check_rtc_sibling_leases(Proof, Proof, 1, 5000),
    {ok, {error, lease_event_identity_mismatch}, _} =
        imboy_journal:check_rtc_sibling_leases(Proof, PeerProof, 1, 5000),
    {ok, ok, _} = imboy_journal:set_lease_fence(
        {device, Tenant, Actor, <<"rtc-sibling">>}, maps:get(device, SiblingVersions) + 1, revoked, 5000
    ),
    {ok, {error, lease_fence_mismatch}, _} = imboy_journal:check_rtc_sibling_leases(Proof, SiblingProof, 1, 5000),
    {ok, {error, lease_event_identity_mismatch}, _} = imboy_journal:check_rtc_delivery_leases(Proof, Proof, 1, 5000),
    {ok, ok, _} = imboy_journal:set_lease_fence(
        {device, Tenant, Peer, <<"peer-device">>}, maps:get(device, PeerVersions) + 1, revoked, 5000
    ),
    {ok, {error, lease_fence_mismatch}, _} = imboy_journal:check_rtc_delivery_leases(Proof, PeerProof, 1, 5000),
    {ok, ok, _} = imboy_journal:check_c2c_lease(Proof, 5000),
    {ok, {error, partition_sequence_mismatch}, _} = imboy_journal:append_rtc_signal(Event, 0, Proof, 5000),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = imboy_journal:append_rtc_signal(Event, 1, Proof, 5000),
    {ok, ok, _} = imboy_journal:set_lease_fence({relation, Tenant, Peer, Actor}, maps:get(reverse, Versions) + 1, revoked, 5000),
    End = Event#{event_id => <<"rtc-api-end">>, idempotency_key => <<"rtc-api-end">>},
    {ok, {error, lease_fence_mismatch}, _} = imboy_journal:append_rtc_signal(End, 1, Proof, 5000),
    Stored = Event#{partition_seq => 1},
    {ok, {ok, [Stored]}, _} = imboy_journal:read_partition(Partition, 1, 5000),
    Stored.

lease_append_uses_ra_admission_time() ->
    P = <<"c2c:101:202">>, T = <<"tenant-A">>, D = <<"D1">>, Session = <<"S1">>,
    Scopes = [{user,T,101}, {user,T,202}, {device,T,101,D}, {session,T,101,Session},
              {relation,T,101,202}, {relation,T,202,101}],
    lists:foreach(fun(Key) ->
        {ok, ok, _} = imboy_journal:set_lease_fence(Key, 1, active, 5000)
    end, Scopes),
    {ok, {ok, {active, 1}}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 1}, 5000),
    {ok, ok, _} = imboy_journal:protect_partition(P, T, 5000),
    Identity = #{tenant => T, actor => 101, subject => 202, device => D, session => Session},
    {ok, {ok, Versions}, _} = imboy_journal:current_lease_versions(c2c_send, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => c2c_send, versions => Versions,
                      issued_at_ms => Now, expires_at_ms => Now + 60000},
    Target = <<"c2c:101:2:D1:6:leased">>,
    Event = c2c_wire_event(Target, D, P),
    %% None of the public payload write paths may bypass leader admission.
    ok = application:set_env(imboy_journal, disk_guard_enabled, true),
    try
        ?assertEqual({error, disk_guard_unavailable}, imboy_journal:append(Event)),
        ?assertEqual({error, disk_guard_unavailable}, imboy_journal:append_if_owner(Event, 1, 5000)),
        ?assertEqual({error, disk_guard_unavailable},
                     imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000)),
        {ok, {error, not_found}, _} = imboy_journal:get_event(Target)
    after
        ok = application:set_env(imboy_journal, disk_guard_enabled, false)
    end,
    {ok, {ok, committed, Target, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    %% Lost response / same idempotency key returns the original committed receipt.
    {ok, {ok, duplicate, Target, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    %% A later revocation is ordered after the committed append. It cannot
    %% erase that receipt, but it fences any new message using the stale proof.
    {ok, ok, _} = imboy_journal:set_lease_fence({relation,T,101,202}, 2, revoked, 5000),
    {ok, {ok, duplicate, Target, P, 1}, _} =
        imboy_journal:append_if_owner_and_lease(Event, 1, Proof, 5000),
    NewEvent = Event#{event_id => <<"leased-after-revoke">>,
                      idempotency_key => <<"leased-after-revoke">>},
    {ok, {error, lease_fence_mismatch}, _} =
        imboy_journal:append_if_owner_and_lease(NewEvent, 1, Proof, 5000),
    ExpiredProof = Proof#{issued_at_ms => Now - 60000, expires_at_ms => Now - 1},
    ExpiredEvent = Event#{event_id => <<"leased-expired">>,
                          idempotency_key => <<"leased-expired">>},
    {ok, {error, lease_expired}, _} =
        imboy_journal:append_if_owner_and_lease(ExpiredEvent, 1, ExpiredProof, 5000),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"leased-after-revoke">>),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"leased-expired">>),
    {ok, {ok, [#{event_id := Target, partition_seq := 1}]}, _} =
        imboy_journal:read_partition_page(P, 1, 10, 5000).

c2c_receipt_before_restart() ->
    T = <<"tenant-A">>, Target = <<"c2c:101:2:D1:6:leased">>,
    First = session_proof(T, 202, <<"phone">>),
    Second = session_proof(T, 202, <<"desktop">>),
    Sender = session_proof(T, 101, <<"D1">>),
    OtherTenant = session_proof(<<"other">>, 202, <<"phone">>),
    {ok, {error, c2c_delivery_denied}, _} =
        imboy_journal:append_c2c_device_ack(Target, Sender, 5000),
    {ok, {error, c2c_delivery_denied}, _} =
        imboy_journal:append_c2c_device_ack(Target, OtherTenant, 5000),
    {ok, {error, c2c_delivery_denied}, _} =
        imboy_journal:append_c2c_device_ack(<<"unknown">>, First, 5000),
    Now = erlang:system_time(millisecond),
    Expired = First#{issued_at_ms := Now - 60000, expires_at_ms := Now - 1},
    {ok, {error, lease_expired}, _} =
        imboy_journal:append_c2c_device_ack(Target, Expired, 5000),
    {ok, #{event_id := Id, partition_key := ReceiptPartition} = Event} =
        imboy_journal_c2c_receipt:event(Target, First),
    {ok, {error, authorization_required}, _} = imboy_journal:append(Event, 5000),
    {ok, {error, c2c_ack_target_unavailable}, _} =
        imboy_journal:append_c2c_message_ack(<<"unknown">>, First, 5000),
    {ok, {ok, committed, Id, ReceiptPartition, 1}, _} =
        imboy_journal:append_c2c_message_ack(<<"leased">>, First, 5000),
    {ok, {ok, duplicate, Id, ReceiptPartition, 1}, _} =
        imboy_journal:append_c2c_message_ack(<<"leased">>, First, 5000),
    {ok, {ok, #{partition_seq := 1, event_type := <<"sync.c2c_device_ack.v1">>}}, _} =
        imboy_journal:get_event(Id, 5000),
    {ok, {ok, checkpointed, 1}, _} =
        imboy_journal:checkpoint(<<"pg_projector">>, ReceiptPartition, 1, 5000),
    {ok, {error, not_found}, _} = imboy_journal:get_event(Id, 5000),
    Devices = [<<"desktop">>, <<"phone">>],
    {ok, [<<"phone">>], _} = imboy_journal:confirmed_c2c_devices(Target, T, 202, Devices, 5000),
    {ok, [], _} = imboy_journal:confirmed_c2c_devices(Target, T, 101, Devices, 5000),
    {ok, [], _} = imboy_journal:confirmed_c2c_devices(Target, <<"other">>, 202, Devices, 5000),
    {error, invalid_device_batch} =
        imboy_journal:confirmed_c2c_devices(Target, T, 202, lists:duplicate(65, <<"phone">>), 5000),
    {ok, {ok, [#{event_id := Target, acknowledged := false}], false}, _} =
        imboy_journal:c2c_replay_refs(Second, 0, 8, 5000),
    {ok, ok, _} =
        imboy_journal:set_lease_fence({device, T, 202, <<"desktop">>}, 2, revoked, 5000),
    {ok, {error, lease_fence_mismatch}, _} =
        imboy_journal:append_c2c_device_ack(Target, Second, 5000),
    {Target, First, Id, ReceiptPartition}.

c2c_wire_id_collision(#{tenant := T} = Recipient, Original) ->
    P = <<"c2c:101:202">>,
    {ok, ok, _} = imboy_journal:set_lease_fence({relation,T,101,202}, 3, active, 5000),
    Id = <<"c2c:101:2:D2:6:leased">>,
    Identity = #{tenant => T, actor => 101, subject => 202, device => <<"D2">>, session => <<"S1">>},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(c2c_send, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Send = Identity#{aud => c2c_send, versions => Versions, issued_at_ms => Now, expires_at_ms => Now + 60000},
    {ok, {ok, committed, Id, P, 2}, _} =
        imboy_journal:append_if_owner_and_lease(c2c_wire_event(Id, <<"D2">>, P), 1, Send, 5000),
    {ok, {error, ambiguous_c2c_ack_target}, _} =
        imboy_journal:append_c2c_message_ack(<<"leased">>, Recipient, 5000),
    {ok, Server} = imboy_journal:server_id(),
    {ok, Receipt} = imboy_journal_c2c_receipt:event(Original, Recipient),
    {ok, {error, ambiguous_c2c_ack_target}, _} = ra:process_command(Server,
        {append_c2c_message_ack, <<"leased">>, Original, Recipient, Receipt}, 5000).

c2c_wire_event(Id, Device, Partition) ->
    (event(Id, Id))#{partition_key => Partition, producer_id => <<"101">>,
        event_type => <<"message.c2c.accepted">>, payload => iolist_to_binary(json:encode(
            #{<<"from_id">> => 101, <<"to_id">> => 202, <<"sender_did">> => Device,
              <<"msg_id">> => <<"leased">>}))}.

session_proof(Tenant, Actor, Device) ->
    Identity = #{tenant => Tenant, actor => Actor, device => Device, session => <<"S1">>},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(session, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Identity#{aud => session, versions => Versions, issued_at_ms => Now, expires_at_ms => Now + 60000}.

owner_before_restart() ->
    P = <<"owned">>,
    A = (event(<<"owned-a">>, <<"owned-a">>))#{partition_key => P},
    B = (event(<<"owned-b">>, <<"owned-b">>))#{partition_key => P},
    {ok, {ok, unowned}, _} = imboy_journal:partition_owner(P, 5000),
    ?assertEqual({error, invalid_partition_key},
                 imboy_journal:partition_owner(binary:copy(<<"x">>, 257), 5000)),
    {ok, {ok, committed, _, P, 1}, _} = imboy_journal:append(A),
    {ok, {ok, {active, 7}}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 7}, 5000),
    {ok, {ok, {active, 7}}, _} = imboy_journal:partition_owner(P, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append(B),
    {ok, {ok, committed, _, P, 2}, _} = imboy_journal:append_if_owner(B, 7, 5000),
    ExpectedB = B#{partition_seq => 2},
    Expected = [A#{partition_seq => 1}, ExpectedB],
    {ok, {ok, Expected}, _} = imboy_journal:read_partition_page(P, 1, 10, 5000),
    {ok, {ok, ExpectedB}, _} = imboy_journal:get_event(<<"owned-b">>),
    {ok, {ok, {retired, 7}}, _} = imboy_journal:transition_partition_owner(P, {active, 7}, {retired, 7}, 5000),
    {ok, {ok, checkpointed, 2}, _} = imboy_journal:checkpoint(<<"pg_projector">>, P, 2),
    {ok, {error, not_found}, _} = imboy_journal:get_event(<<"owned-b">>).

owner_after_restart() ->
    P = <<"owned">>,
    B = (event(<<"owned-b">>, <<"owned-b">>))#{partition_key => P},
    C = (event(<<"owned-c">>, <<"owned-c">>))#{partition_key => P},
    {ok, {ok, {retired, 7}}, _} = imboy_journal:transition_partition_owner(P, {active, 7}, {retired, 7}, 5000),
    {ok, {ok, {retired, 7}}, _} = imboy_journal:partition_owner(P, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:transition_partition_owner(P, unowned, {active, 7}, 5000),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append(C),
    {ok, {error, partition_owner_mismatch}, _} = imboy_journal:append_if_owner(B, 7, 5000),
    {ok, {error, {sequence_reclaimed, 2}}, _} = imboy_journal:read_partition_page(P, 1, 10, 5000),
    {ok, {ok, {active, 9}}, _} = imboy_journal:transition_partition_owner(P, {retired, 7}, {active, 9}, 5000),
    {ok, {ok, duplicate, _, P, 2}, _} = imboy_journal:append_if_owner(B, 9, 5000),
    {ok, {ok, committed, _, P, 3}, _} = imboy_journal:append_if_owner(C, 9, 5000).

stop_supervisor(Sup) ->
    Ref = erlang:monitor(process, Sup),
    exit(Sup, shutdown),
    receive
        {'DOWN', Ref, process, Sup, _Reason} -> ok
    after 5000 ->
        error(supervisor_shutdown_timeout)
    end.

event(EventId, IdempotencyKey) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext-body">>
    }.

restore_env(Env) ->
    lists:foreach(
        fun
            ({Key, undefined}) -> application:unset_env(imboy_journal, Key);
            ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end,
        Env
    ).
