-module(imboy_journal_wal_api_tests).
-include_lib("eunit/include/eunit.hrl").

wal_machine_is_available_through_public_api_test_() ->
    {timeout, 90, fun wal_machine_is_available_through_public_api/0}.

wal_machine_is_available_through_public_api() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("imboy_journal_wal_api_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_wal_api_cluster_" ++ Suffix),
    %% EUnit starts a fresh VM, so a unique_integer suffix alone can repeat
    %% across runs and reopen a stale fixture left by an interrupted test.
    DataDir = filename:join("/tmp", "imboy-journal-wal-api-" ++ os:getpid() ++ "-" ++ Suffix),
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
        {Enterprise, EnterpriseLease, EnterpriseAuthority, EnterpriseResponse} = enterprise_c2c_before_restart(),
        Compact = fenced_receipt_before_restart(),
        {CS, CSAck} = cs_receipt_before_restart(),
        Widget = widget_before_restart(),
        owner_before_restart(),
        SessionLeased = session_leased_before_restart(),
        stop_supervisor(Sup1),
        ok = ra_system:stop(SystemName),

        {ok, Sup2} = imboy_journal_sup:start_link(),
        unlink(Sup2),
        {ok, {_Meta2, 1}, _} =
            imboy_journal:checkpoint_position(<<"pg_projector">>, <<"conversation-1">>),
        {ok, {ok, duplicate, <<"api-event-1">>, <<"conversation-1">>, 1}, _} = imboy_journal:append(Event),
        owner_after_restart(),
        session_leased_after_restart(SessionLeased),
        verify_fenced_receipt(Compact),
        fenced_progress_after_restart(Compact),
        verify_cs_receipt(CS),
        verify_cs_device_acks(CSAck),
        verify_widget_after_restart(Widget),
        {ok, {ok, [#{event_id := Target, acknowledged := true}], false}, _} =
            imboy_journal:c2c_replay_refs(AckProof, 0, 8, 5000),
        {ok, {ok, duplicate, AckId, AckPartition, 1}, _} =
            imboy_journal:append_c2c_device_ack(Target, AckProof, 5000),
        c2c_wire_id_collision(AckProof, Target),
        {ok, {ok, Rtc}, _} = imboy_journal:get_event(<<"rtc-api-signal">>),
        #{partition_key := EnterprisePartition, event_id := EnterpriseId} = Enterprise,
        {ok, {ok, [Enterprise]}, _} = imboy_journal:read_partition(EnterprisePartition, 1, 5000),
        {ok, {ok, Enterprise}, _} = imboy_journal:get_event(EnterpriseId),
        {ok, {ready, 7, 1, _}, _} = imboy_journal:enterprise_receipt_cutover(
            maps:get(tenant, EnterpriseLease), status, 5000),
        AfterRestart = EnterpriseAuthority#{nonce_key := <<"enterprise-nonce:v1:", 3:256>>},
        OriginalEvent = maps:without([partition_seq, enterprise_admitted], Enterprise),
        {ok, {ok, duplicate, EnterpriseResponse}, _} =
            imboy_journal:append_enterprise_c2c(OriginalEvent, 1, EnterpriseLease, AfterRestart, 5000),
        OccupiedReceipt = (maps:get(receipt, EnterpriseAuthority))#{
            key := <<"enterprise-message-idempotency:v1:", 2:256>>, digest := <<9:256>>},
        Occupied = EnterpriseAuthority#{nonce_key := <<"enterprise-nonce:v1:", 4:256>>,
            receipt := OccupiedReceipt},
        {ok, {error, idempotency_conflict}, _} =
            imboy_journal:append_enterprise_c2c(OriginalEvent, 1, EnterpriseLease, bind_resource(maps:get(tenant, EnterpriseLease), Occupied, OriginalEvent), 5000),
        EnterpriseTenant = maps:get(tenant, EnterpriseLease),
        LiveExternal = OccupiedReceipt#{key := <<"enterprise-message-idempotency:v1:", 6:256>>, transaction_id => 77, primary => <<"pg-origin">>},
        {ok, {error, enterprise_receipt_not_ready}, _} =
            imboy_journal:claim_external_enterprise_receipt(EnterpriseTenant, 8, LiveExternal, 5000),
        {ok, {error, idempotency_conflict}, _} = imboy_journal:claim_external_enterprise_receipt(
            EnterpriseTenant, 7, (maps:get(receipt, EnterpriseAuthority))#{transaction_id => 78, primary => <<"pg-origin">>}, 5000),
        ConflictingAppend = Occupied#{receipt := LiveExternal, nonce_key := <<"enterprise-nonce:v1:", 5:256>>},
        {ok, {error, idempotency_conflict}, _} =
            imboy_journal:append_enterprise_c2c(OriginalEvent, 1, EnterpriseLease, bind_resource(EnterpriseTenant, ConflictingAppend, OriginalEvent), 5000),
        {ok, {ok, pending, ExternalGeneration, 77, <<"pg-origin">>}, _} =
            imboy_journal:claim_external_enterprise_receipt(EnterpriseTenant, 7, LiveExternal, 5000),
        Settlement = LiveExternal#{generation => ExternalGeneration,
            outcome => {committed, erlang:system_time(millisecond) + 30000}},
        {ok, ok, _} = imboy_journal:settle_external_enterprise_receipt(EnterpriseTenant, 7, Settlement, 5000),
        {ok, ok, _} = imboy_journal:settle_external_enterprise_receipt(EnterpriseTenant, 7, Settlement, 5000),
        {ok, {ok, existing, _}, _} =
            imboy_journal:claim_external_enterprise_receipt(EnterpriseTenant, 7, LiveExternal, 5000),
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

enterprise_c2c_before_restart() ->
    Tenant = <<"enterprise-fixture">>,
    Partition = <<"c2c:801:802">>,
    Identity = #{tenant => Tenant, actor => 801, subject => 802,
        device => <<"enterprise-http:v1">>, session => <<"enterprise-session">>},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(c2c_send, Identity, 5000),
    {ok, {ok, {active, 1}}, _} =
        imboy_journal:transition_partition_owner(Partition, unowned, {active, 1}, 5000),
    {ok, ok, _} = imboy_journal:protect_partition(Partition, Tenant, 5000),
    Now = erlang:system_time(millisecond),
    Lease = Identity#{aud => c2c_send, versions => Versions, issued_at_ms => Now - 1200000,
        expires_at_ms => Now + 2400000},
    {ok, ok, _} = imboy_journal:enterprise_nonce_cutover(Tenant, {begin_import, 1, 0}, 5000),
    {ok, ok, _} = imboy_journal:enterprise_nonce_cutover(Tenant, {ready, 1}, 5000),
    External = #{key => <<"enterprise-message-idempotency:v1:", 2:256>>, digest => <<9:256>>,
        expires_at_ms => Now + 60000, occupancy => external_route},
    Digest = imboy_journal_enterprise_receipt_cutover:digest_rows([External]),
    {ok, ok, _} = imboy_journal:enterprise_receipt_cutover(Tenant, {begin_import, 7, 1, Digest}, 5000),
    {ok, ok, _} = imboy_journal:enterprise_receipt_cutover(Tenant, {import, 7, 0, [External]}, 5000),
    {ok, ok, _} = imboy_journal:enterprise_receipt_cutover(Tenant, {ready, 7}, 5000),
    Key = <<"test-grant">>,
    Value = <<"opaque-artificial-grant">>,
    {ok, ok, _} = imboy_journal:expiring_grant(Tenant, {put, Key, missing, Now + 60000, Value}, 5000),
    Credential = <<"enterprise-credential-authority:application:7">>,
    Source = <<"enterprise-source-authority:application:8">>,
    lists:foreach(fun(Fence) ->
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Fence, 1, <<>>}, 5000),
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Fence, 1, <<1>>}, 5000)
    end, [Credential, Source]),
    Org = <<"organization-lifecycle:3">>,
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Org, 1, <<>>}, 5000),
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Org, 1, <<"active">>}, 5000),
    Directory = <<"enterprise-application-directory:8">>,
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Directory, 1, <<>>}, 5000),
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Directory, 1, <<"mapping-v1">>}, 5000),
    Response = #{resource_id => null, response_code => 200, response_body => <<"original-response">>},
    Receipt = #{key => <<"enterprise-message-idempotency:v1:", 3:256>>, digest => <<4:256>>,
        ttl_ms => 86400000, response => Response},
    Unbound = #{credential_domain => application, organization_id => 3, organization_selection => explicit, receipt => Receipt, receipt_epoch => 7, nonce_epoch => 1, grant_key => Key, grant_digest => crypto:hash(sha256, Value),
        nonce_key => <<"enterprise-nonce:v1:", 1:256>>, signed_at_ms => Now,
        authority_revisions => [{Credential, 1, <<1>>}, {Source, 1, <<1>>}, {Org, 1, <<"active">>}, {Directory, 1, <<"mapping-v1">>}]},
    MsgId = <<"enterprise-api-c2c">>,
    Id = <<"c2c:801:0::18:enterprise-api-c2c">>,
    Payload = iolist_to_binary(json:encode(#{<<"msg_id">> => MsgId, <<"from_id">> => 801, <<"to_id">> => 802,
        <<"sender_did">> => <<>>, <<"enterprise_attribution">> => #{<<"organization_id">> => 3,
            <<"source_kind">> => <<"application">>, <<"source_id">> => 8, <<"sender_kind">> => <<"human">>,
            <<"row_id">> => 123}})),
    Event = (event(Id, Id))#{partition_key => Partition, producer_id => <<"801">>,
        event_type => <<"message.c2c.accepted">>, payload => Payload},
    {error, reserved_field} = imboy_journal:append(Event#{enterprise_admitted => true}),
    {ok, {error, invalid_enterprise_resource}, _} =
        imboy_journal:append_enterprise_c2c(Event, 1, Lease, Unbound, 5000),
    Authority = bind_resource(Tenant, Unbound#{message_fingerprint => <<1:256>>,
        resource_revisions => [{Org, 1, <<"active">>}]}, Event),
    ReusableKey = <<"enterprise-direct-reuse:v1:", 3:256>>,
    ReusableValue = binary:copy(<<"x">>, 512),
    Publication = #{key => ReusableKey, expected => missing, expires_at_ms => Now+30000,
        value => ReusableValue, authority => Authority, resource_revisions => [{Org, 1, <<"active">>}]},
    {ok, {error, invalid_expiring_grant}, _} =
        imboy_journal:expiring_grant(Tenant, {put, ReusableKey, missing, Now+30000, <<"small">>}, 5000),
    {ok, ok, _} = imboy_journal:publish_enterprise_resource(Tenant, Publication, 5000),
    {ok, {grant, _, ReusableValue}, _} = imboy_journal:expiring_grant(Tenant, {read, ReusableKey}, 5000),
    {ok, {error, invalid_enterprise_resource}, _} =
        imboy_journal:append_enterprise_c2c(Event#{payload := <<"different">>}, 1, Lease, Authority, 5000),
    {ok, {ok, committed, Response, {Id, Partition, 1}}, _} =
        imboy_journal:append_enterprise_c2c(Event, 1, Lease, Authority, 5000),
    {ok, {error, nonce_replayed}, _} =
        imboy_journal:append_enterprise_c2c(Event, 1, Lease, Authority, 5000),
    {ok, {ok, [{Due, Id, Tenant, {wal_recipient, 802}}]}, _} = imboy_journal:due_recipient_hints(8, 5000),
    {ok, ok, _} = imboy_journal:complete_recipient_hint(Due, Id, 5000),
    RetryEarly = Authority#{nonce_key := <<"enterprise-nonce:v1:", 99:256>>},
    {ok, {ok, duplicate, Response}, _} =
        imboy_journal:append_enterprise_c2c(Event, 1, Lease, RetryEarly, 5000),
    {ok, {ok, []}, _} = imboy_journal:due_recipient_hints(8, 5000),
    Reader = #{tenant => Tenant, actor => 802, subject => 801, device => <<"reader-device">>, session => <<"reader">>},
    {ok, {ok, ReaderVersions}, _} = imboy_journal:ensure_lease_versions(c2c_send, Reader, 5000),
    ReaderProof = Reader#{aud => c2c_send, versions => ReaderVersions, issued_at_ms => Now,
        expires_at_ms => Now + 60000},
    Read = #{kind => read, target => [MsgId], request_id => <<"enterprise-read">>, content => <<>>},
    {ok, {ok, committed, ReadId, _, 1}, _} = imboy_journal:append_c2c_mutation(1, Read, ReaderProof, 5000),
    {ok, {ok, ReadEvent}, _} = imboy_journal:get_event(ReadId),
    {ok, {ok, Partition, [{MsgId, 1}]}, _} = imboy_journal:c2c_projected_read_source_positions(ReadEvent, 5000),
    FirstDevice = session_proof(Tenant, 802, <<"reader-device">>),
    SecondDevice = session_proof(Tenant, 802, <<"reader-secondary">>),
    {ok, {ok, committed, _, _, _}, _} = imboy_journal:append_c2c_message_ack(MsgId, FirstDevice, 5000),
    {ok, {ok, [#{event_id := Id, acknowledged := true}], false}, _} =
        imboy_journal:c2c_replay_refs(FirstDevice, 0, 8, 5000),
    {ok, {ok, [#{event_id := Id, acknowledged := false}], false}, _} =
        imboy_journal:c2c_replay_refs(SecondDevice, 0, 8, 5000),
    Retried = Authority#{nonce_key := <<"enterprise-nonce:v1:", 2:256>>},
    {ok, {ok, duplicate, Response}, _} =
        imboy_journal:append_enterprise_c2c(Event, 1, Lease, Retried, 5000),
    LiveExternal = Receipt#{key := <<"enterprise-message-idempotency:v1:", 6:256>>,
        digest := <<9:256>>, transaction_id => 77, primary => <<"pg-origin">>},
    {ok, {ok, pending, _, 77, <<"pg-origin">>}, _} = imboy_journal:claim_external_enterprise_receipt(Tenant, 7, LiveExternal, 5000),
    Stored = Event#{partition_seq => 1, enterprise_admitted => true},
    {ok, {ok, [Stored]}, _} = imboy_journal:read_partition(Partition, 1, 5000),
    ok = enterprise_channel_api(Tenant, Authority, Receipt, Now),
    {Stored, Lease, Authority, Response}.

enterprise_channel_api(Tenant, Authority, Receipt, Now) ->
    Proof = session_proof(Tenant, 801, <<"channel-device">>),
    Rows = [#{<<"user_id">> => 801, <<"activation_version">> => 1, <<"valid_until_ms">> => null}],
    Digest = crypto:hash(sha256, term_to_binary([{801, 1, null}], [deterministic, {minor_version, 2}])),
    Fences = [{<<"channel-feed-owner:17">>, 1, <<"owned">>},
        {<<"channel-feed-status:17">>, 1, <<"active:workspace:organization:", 3:64, 2:64>>},
        {<<"channel-feed-audience:17">>, 1, Digest}],
    lists:foreach(fun({Key, Revision, Value}) ->
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Key, Revision, <<>>}, 5000),
        {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Key, Revision, Value}, 5000)
    end, Fences),
    {ok, missing, _} = imboy_journal:channel_audience(Tenant, {read, 17}, 5000),
    {ok, {error, revision_precondition_failed}, _} =
        imboy_journal:channel_audience(Tenant, {put, 17, 1, []}, 5000),
    {ok, ok, _} = imboy_journal:channel_audience(Tenant, {put, 17, 1, Rows}, 5000),
    {ok, {ok, {<<"channel-feed-audience:17">>, 1, Digest}, Rows}, _} =
        imboy_journal:channel_audience(Tenant, {read, 17}, 5000),
    MsgId = <<"channel-api-enterprise">>,
    Payload = #{<<"domain">> => <<"channel_feed">>, <<"kind">> => <<"publish">>, <<"channel_id">> => 17,
        <<"message_id">> => 123, <<"actor_id">> => 801, <<"msg_type">> => <<"text">>,
        <<"content">> => <<"channel API">>, <<"recipients">> => Rows, <<"message_payload">> => #{},
        <<"author_name">> => <<>>, <<"author_avatar">> => <<>>,
        <<"enterprise_attribution">> => #{<<"organization_id">> => 3, <<"source_kind">> => <<"application">>,
            <<"source_id">> => 8, <<"sender_kind">> => <<"human">>, <<"msg_id">> => MsgId}},
    Request = #{scope => <<"channel:17">>, request_id => MsgId, expected_head => 0, expected_revisions => Fences,
        payload => iolist_to_binary(json:encode(Payload))},
    {ok, #{event_id := Id, partition_key := Partition} = Event} = imboy_journal_fenced_append:event(Request, Proof),
    Response = #{resource_id => 123, response_code => 200, response_body => <<"channel-response">>},
    ChannelReceipt = Receipt#{key := <<"enterprise-message-idempotency:v1:", 66:256>>, response := Response},
    Bound = bind_resource(Tenant, Authority#{receipt := ChannelReceipt, signed_at_ms := Now,
        nonce_key := <<"enterprise-nonce:v1:", 66:256>>}, Event),
    {ok, {ok, committed, Response, {Id, Partition, 1}}, _} =
        imboy_journal:append_enterprise_channel(Request, Proof, Bound, 5000),
    {ok, {ok, #{enterprise_admitted := true, partition_seq := 1} = Read}, _} = imboy_journal:get_event(Id),
    {ok, ok, _} = imboy_journal:verify_fenced_event(Read, 5000),
    {ok, {error, untrusted_fenced_event}, _} =
        imboy_journal:verify_fenced_event(maps:remove(enterprise_admitted, Read), 5000),
    {ok, {ok, duplicate, Response}, _} = imboy_journal:append_enterprise_channel(Request, Proof,
        Bound#{nonce_key := <<"enterprise-nonce:v1:", 67:256>>}, 5000),
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, <<"channel-feed-audience:17">>, 2, <<>>}, 5000),
    {ok, missing, _} = imboy_journal:channel_audience(Tenant, {read, 17}, 5000),
    ok.

bind_resource(Tenant, Authority, Event) ->
    {ok, Key, Digest} = imboy_journal_expiring_grant:enterprise_resource_binding(Authority, Event),
    Expires = erlang:system_time(millisecond) + 30000,
    {ok, ok, _} = imboy_journal:expiring_grant(Tenant, {put, Key, missing, Expires, Digest}, 5000),
    Authority#{resource_grant_key => Key}.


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

session_leased_before_restart() ->
    T = <<"tenant-SL">>,
    U = 401,
    D = <<"D-SL">>,
    Sess = <<"S-SL">>,
    Identity = #{tenant => T, actor => U, device => D, session => Sess},
    {ok, {ok, _}, _} = imboy_journal:ensure_lease_versions(session, Identity, 5000),
    {ok, {ok, Versions}, _} = imboy_journal:current_lease_versions(session, Identity, 5000),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{
        aud => session, versions => Versions, issued_at_ms => Now, expires_at_ms => Now + 60000
    },
    Part = <<"devack:401:D-SL">>,
    EId = <<"devack:401:4:D-SL:c2c:401:402:1">>,
    DE = #{
        event_id => EId,
        idempotency_key => EId,
        partition_key => Part,
        schema_version => 1,
        event_type => <<"sync.device_ack.v1">>,
        producer_id => <<"device_ack_service">>,
        payload => <<"{\"applied_seq\":1}">>
    },
    {ok, {ok, committed, EId, Part, 1}, _} =
        imboy_journal:append_if_session_lease(Proof, DE, 5000),
    %% read_partition_page decodes the WAL command back into the exact event.
    {ok, {ok, [PageE]}, _} = imboy_journal:read_partition_page(Part, 1, 10, 5000),
    ?assertEqual(DE#{partition_seq => 1}, PageE),
    %% Fence revocation blocks new writes but recovers committed idempotent retries.
    {ok, ok, _} = imboy_journal:set_lease_fence({device, T, U, D}, 2, revoked, 5000),
    DE2 = DE#{event_id => <<"devack:401:new">>, idempotency_key => <<"devack:401:new">>},
    {ok, {error, lease_fence_mismatch}, _} =
        imboy_journal:append_if_session_lease(Proof, DE2, 5000),
    {ok, {ok, duplicate, EId, Part, 1}, _} =
        imboy_journal:append_if_session_lease(Proof, DE, 5000),
    #{partition => Part, event => DE#{partition_seq => 1}}.

session_leased_after_restart(#{partition := Part, event := Expected}) ->
    {ok, {ok, [PageE]}, _} = imboy_journal:read_partition_page(Part, 1, 10, 5000),
    ?assertEqual(Expected, PageE),
    ok.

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


fenced_receipt_before_restart() ->
    Now = erlang:system_time(millisecond),
    Tenant = <<"api-fenced-receipt">>,
    Key = <<"api-publish-role">>,
    Identity = #{tenant => Tenant, actor => 78, device => <<"test-device">>, session => <<"test-session">>},
    {ok, {ok, Versions}, _} = imboy_journal:ensure_lease_versions(session, Identity, 5000),
    Proof = Identity#{aud => session, versions => Versions, issued_at_ms => Now - 1,
                    expires_at_ms => Now + 30000},
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Key, 1, <<>>}, 5000),
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Key, 1, <<1>>}, 5000),
    Lookup = #{scope => <<"api-fenced">>, request_id => <<"receipt-1">>,
               expected_revisions => [{Key, 1, <<1>>}]},
    Receipt = #{request_sha256 => crypto:hash(sha256, <<"api-input">>), value => <<"api-receipt">>},
    Request = Lookup#{expected_head => 0, receipt => Receipt, payload => <<"api-body">>},
    P = imboy_journal:fenced_event_partition(Tenant, maps:get(scope, Lookup)),
    Consumer = <<"pg_projector">>,
    {ok, #{head := 0, checkpoint := 0}, _} = imboy_journal:fenced_partition_progress(Consumer, P, 5000),
    {ok, {error, unknown_consumer}, _} = imboy_journal:fenced_partition_progress(<<"unknown">>, P, 5000),
    ?assertEqual({error, invalid_fenced_partition_progress_request},
        imboy_journal:fenced_partition_progress(Consumer, <<"ordinary">>, 5000)),
    {ok, missing, _} = imboy_journal:fenced_event_receipt(Lookup, Proof, 5000),
    {ok, {ok, committed, Id, Partition, 1}, _} = imboy_journal:append_fenced_event(Request, Proof, 5000),
    {ok, {ok, Exact}, _} = imboy_journal:fenced_event_receipt(Lookup, Proof, 5000),
    ?assertMatch(#{event_id := Id, partition_key := Partition, partition_seq := 1}, Exact),
    ?assertEqual(Receipt, maps:with([request_sha256, value], Exact)),
    Check = {Lookup, Proof, Exact},
    verify_fenced_receipt(Check),
    {ok, #{head := 1, checkpoint := 0}, _} = imboy_journal:fenced_partition_progress(Consumer, P, 5000),
    {ok, {ok, checkpointed, 1}, _} = imboy_journal:checkpoint(Consumer, P, 1, 5000),
    Check.

fenced_progress_after_restart({_, _, #{partition_key := Partition}}) ->
    {ok, #{head := 1, checkpoint := 1}, _} =
        imboy_journal:fenced_partition_progress(<<"pg_projector">>, Partition, 5000).

verify_fenced_receipt({Lookup, Proof, #{event_id := Id, partition_key := Partition,
                                      accepted_at_ms := Accepted} = Receipt}) ->
    {ok, {ok, Receipt}, _} = imboy_journal:fenced_event_receipt(Lookup, Proof, 5000),
    {ok, {ok, #{event_id := Id, partition_seq := 1, accepted_at_ms := Accepted,
                payload := <<"api-body">>} = Event}, _} = imboy_journal:get_event(Id, 5000),
    {ok, {ok, [Event]}, _} = imboy_journal:read_partition_page(Partition, 1, 10, 5000),
    {ok, ok, _} = imboy_journal:verify_fenced_event(Event, 5000).


cs_receipt_before_restart() ->
    Tenant = <<"api-cs-receipt">>,
    Key = <<"cs-conversation:17:18:19">>,
    Assigned = <<1, 1, 21:64, 121:64>>,
    A = session_proof(Tenant, 21, <<"device-a">>),
    B = session_proof(Tenant, 22, <<"device-b">>),
    warm_cs_fence(Tenant, Key, 1, <<1, 0>>),
    Workspace = <<"cs-workspace:17:18">>,
    Seat = <<"cs-seat:17:121">>,
    Session = 220,
    Owner = <<"cs-conversation-owner:17:18:19">>,
    Admission = <<"cs-conversation-admission:17:18:19">>,
    Parents = [{Workspace, 1, <<"active">>}, {Seat, 1, <<1, 1, 21:64>>}, {Owner, 1, <<"owned">>},
               {Admission, 1, <<1, Session:64, 1:64, 1:32, 1:32, 1:32, 1:64, 0:256>>},
               {<<"organization-lifecycle:17">>, 1, <<"active">>}, {<<"organization-member:17:21">>, 1, <<"member">>},
               {<<"workspace-member:18:21">>, 1, <<1>>}, {<<"cs-retention:17:18">>, 1, <<1, 1:64, 1:32, 1:32>>}],
    Cutover = <<42:256>>,
    {ok, missing, _} = imboy_journal:cs_legacy_reservation(Tenant, Key, status, 5000),
    {ok, #{phase := pending, reserved_count := 0}, _} =
        imboy_journal:cs_legacy_reservation(Tenant, Key, {begin_seed, Cutover, 1}, 5000),
    {ok, #{phase := pending, reserved_count := 1}, _} =
        imboy_journal:cs_legacy_reservation(Tenant, Key, {reserve_batch, Cutover, [<<"legacy">>]}, 5000),
    {ok, #{phase := ready, reserved_count := 1}, _} =
        imboy_journal:cs_legacy_reservation(Tenant, Key, {finish_seed, Cutover}, 5000),
    Visitor = 811,
    VisitorAt = erlang:system_time(second) - 1,
    Baseline = {awaiting_first_human, Visitor, VisitorAt},
    Enrollment = <<"cs-response-enrollment:17:18:19">>,
    Nonce = <<87:256>>,
    SeedValue = <<1, Cutover/binary, Session:64, Nonce/binary, 1, Visitor:64, VisitorAt:64>>,
    warm_cs_fence(Tenant, Enrollment, 1, SeedValue),
    Seed = #{cutover_id => Cutover, session_id => Session, stage_nonce => Nonce,
             state => Baseline, consumer => <<"pg_projector">>,
             expected_revisions => [{Key, 1, <<1, 0>>}, {Enrollment, 1, SeedValue}]},
    {ok, {ok, Seeded = #{head := 0, session_id := Session, state := Baseline}}, _} =
        imboy_journal:cs_response_state(Tenant, Key, {seed, Seed}, 5000),
    {ok, {ok, Seeded}, _} = imboy_journal:cs_response_state(Tenant, Key, {seed, Seed}, 5000),
    warm_cs_fence(Tenant, Key, 2, Assigned),
    lists:foreach(fun({Fence, Rev, Value}) -> warm_cs_fence(Tenant, Fence, Rev, Value) end, Parents),
    Lookup = #{scope => Key, session_id => Session, idempotency_profile => cs_conversation_v1,
               expected_revisions => [{Key, 2, Assigned} | Parents]},
    Request = cs_request(Lookup, <<"cs-req">>, 510, 0, {1, Visitor, VisitorAt}),
    {ok, Id} = imboy_journal:fenced_event_id_for_request(Request, A),
    {ok, Id} = imboy_journal:fenced_event_id_for_request(Request, B),
    {ok, {ok, committed, Id, Partition, 1}, _} = imboy_journal:append_fenced_event(Request, A, 5000),
    Verify = {Request, A, B, Partition, Id},
    verify_cs_receipt(Verify),
    cs_replay_pins_captured_head(Lookup, A, Id),
    AckRequest = Lookup#{target_event_id => Id, target_partition_seq => 1, target_message_id => 510},
    {ok, {error, cs_ack_target_mismatch}, _} =
        imboy_journal:append_cs_device_ack(AckRequest#{target_message_id := 511}, A, 5000),
    SecondDevice = session_proof(Tenant, 21, <<"device-a2">>),
    {ok, {ok, committed, AckA, AckPartition, 1}, _} =
        imboy_journal:append_cs_device_ack(AckRequest#{device => <<"untrusted">>}, A, 5000),
    {ok, {ok, duplicate, AckA, AckPartition, 1}, _} = imboy_journal:append_cs_device_ack(AckRequest, A, 5000),
    {ok, {ok, committed, AckA2, AckPartition, 2}, _} =
        imboy_journal:append_cs_device_ack(AckRequest, SecondDevice, 5000),
    ?assertNotEqual(AckA, AckA2),
    Ack = {AckRequest, AckPartition, AckA, AckA2, Tenant, Key, Session, Id},
    verify_cs_device_acks(Ack),
    {Verify, Ack}.

verify_cs_device_acks({_Request, AckPartition, AckA, AckA2, Tenant, Scope, Session, Target}) ->
    {ok, {ok, [#{event_id := AckA, partition_seq := 1, payload := PayloadA, accepted_at_ms := AtA} = EventA,
               #{event_id := AckA2, partition_seq := 2, payload := PayloadA2, accepted_at_ms := AtA2} = EventA2]}, _} =
        imboy_journal:read_partition_page(AckPartition, 1, 2, 5000),
    ?assertEqual({cs_device_ack_v1, Tenant, Scope, Session, 21, <<"device-a">>, Target, 1, 510, 121},
                 binary_to_term(PayloadA, [safe])),
    ?assertEqual({cs_device_ack_v1, Tenant, Scope, Session, 21, <<"device-a2">>, Target, 1, 510, 121},
                 binary_to_term(PayloadA2, [safe])),
    ?assert(AtA > 0 andalso AtA2 >= AtA),
    {ok, {ok, EventA}, _} = imboy_journal:get_event(AckA, 5000),
    {ok, ok, _} = imboy_journal:verify_cs_device_ack(EventA, 5000),
    {ok, ok, _} = imboy_journal:verify_cs_device_ack(EventA2, 5000),
    {ok, {error, untrusted_cs_device_ack}, _} =
        imboy_journal:verify_cs_device_ack(EventA2#{payload := PayloadA}, 5000),
    {ok, {error, untrusted_cs_device_ack}, _} =
        imboy_journal:verify_cs_device_ack(EventA2#{accepted_at_ms := AtA2 + 1}, 5000).


warm_cs_fence(Tenant, Key, Revision, Value) ->
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {prepare, Key, Revision, <<>>}, 5000),
    {ok, ok, _} = imboy_journal:revision_fence(Tenant, {resolve, Key, Revision, Value}, 5000).

cs_request(#{session_id := Session} = Lookup, Client, Message, Head, {Tag, Visitor, VisitorAt}) ->
    Digest = crypto:hash(sha256, Client),
    Payload = <<"imboy-cs-accepted:", 1, 17:64, 18:64, 19:64, Session:64, Message:64,
        21:64, 121:64, 1:64, 1:64, 1:64, 1:32, 1:32, 1:32, 0:1024,
        Tag, Visitor:64, VisitorAt:64, (byte_size(Client)):16, 1:32, 0:8, Client/binary, 1>>,
    Lookup#{request_id => <<"cs-msg:", Digest/binary>>, request_sha256 => Digest, expected_head => Head,
            payload => Payload, receipt => #{request_sha256 => Digest, value => <<1, Message:64>>}}.

cs_replay_pins_captured_head(Lookup, Proof, Id) ->
    PageRequest = Lookup#{after_seq => 0, limit => 1},
    {ok, {ok, #{head := 1, through_seq := 1, next_after := 1, has_more := false,
                events := [#{event_id := Id, partition_seq := 1}]}}, _} =
        imboy_journal:cs_conversation_replay(PageRequest, Proof, 5000),
    Next = cs_request(Lookup, <<"cs-second">>, 511, 1, {0, 0, 0}),
    {ok, {ok, committed, Id2, _, 2}, _} = imboy_journal:append_fenced_event(Next, Proof, 5000),
    {ok, {ok, #{head := 2, through_seq := 1, next_after := 1, has_more := false, events := []}}, _} =
        imboy_journal:cs_conversation_replay(PageRequest#{after_seq := 1, through_seq => 1}, Proof, 5000),
    {ok, {ok, #{head := 2, through_seq := 2, next_after := 1, has_more := true,
                events := [#{event_id := Id}]}}, _} =
        imboy_journal:cs_conversation_replay(PageRequest, Proof, 5000),
    {ok, {ok, #{head := 2, through_seq := 2, next_after := 2, has_more := false,
                events := [#{event_id := Id2, partition_seq := 2}]}}, _} =
        imboy_journal:cs_conversation_replay(PageRequest#{after_seq := 1, through_seq => 2}, Proof, 5000),
    {ok, {error, invalid_page_cursor}, _} =
        imboy_journal:cs_conversation_replay(PageRequest#{through_seq => 3}, Proof, 5000).

verify_cs_receipt({Lookup, A, B, Partition, Id}) ->
    {ok, {ok, #{event_id := Id, partition_seq := 1, accepted_at_ms := Accepted,
                value := <<1, 510:64>>}}, _} = imboy_journal:fenced_event_receipt(Lookup, A, 5000),
    {ok, {error, invalid_cs_conversation_fence}, _} = imboy_journal:fenced_event_receipt(Lookup, B, 5000),
    {ok, {error, legacy_idempotency_conflict}, _} =
        imboy_journal:fenced_event_receipt(Lookup#{request_id := <<"legacy">>}, A, 5000),
    {ok, #{phase := ready, reserved_count := 1}, _} =
        imboy_journal:cs_legacy_reservation(maps:get(tenant, A), maps:get(scope, Lookup), status, 5000),
    #{payload := Payload} = Lookup,
    {ok, {ok, [#{event_id := Id, producer_id := <<"21">>, accepted_at_ms := Accepted,
                 payload := Payload} = Event]}, _} =
        imboy_journal:read_partition_page(Partition, 1, 1, 5000),
    {ok, ok, _} = imboy_journal:verify_fenced_event(Event, 5000),
    {ok, {ok, #{head := Head, session_id := 220, state := completed}}, _} =
        imboy_journal:cs_conversation_response(Lookup, A, 5000),
    ?assert(Head >= 1),
    {ok, {error, invalid_cs_conversation_fence}, _} =
        imboy_journal:cs_conversation_replay(Lookup#{after_seq => 0, limit => 1}, B, 5000).

widget_before_restart() ->
    Tenant = <<"api-cs-widget">>, Scope = <<"cs-conversation:21:22:23">>, Session = 24,
    TokenDigest = <<9:256>>, Installation = 25, Contact = 27,
    Proof = #{tenant => Tenant, installation_id => Installation, session_id => Session, token_sha256 => TokenDigest},
    Cutover = <<53:256>>, Nonce = <<54:256>>, Enrollment = <<"cs-response-enrollment:21:22:23">>,
    Stage = <<1, Cutover/binary, Session:64, Nonce/binary, 0, 0:128>>,
    warm_cs_fence(Tenant, Scope, 1, <<1, 0>>),
    warm_cs_fence(Tenant, Enrollment, 1, Stage),
    {ok, #{phase := pending}, _} =
        imboy_journal:cs_legacy_reservation(Tenant, Scope, {begin_seed, Cutover, 0}, 5000),
    {ok, #{phase := ready}, _} =
        imboy_journal:cs_legacy_reservation(Tenant, Scope, {finish_seed, Cutover}, 5000),
    Seed = #{cutover_id => Cutover, session_id => Session, stage_nonce => Nonce, state => no_visitor,
             consumer => <<"pg_projector">>, expected_revisions => [{Scope, 1, <<1, 0>>}, {Enrollment, 1, Stage}]},
    {ok, {ok, #{head := 0, state := no_visitor}}, _} =
        imboy_journal:cs_response_state(Tenant, Scope, {seed, Seed}, 5000),
    TokenKey = <<"cs-widget-token:25:", (binary:encode_hex(TokenDigest))/binary>>,
    Expiry = erlang:system_time(millisecond) + 60000,
    Fences = [{<<"cs-widget-installation:25">>, 1, <<1, 21:64, 22:64>>},
              {<<"cs-widget-session:24">>, 1, <<1, 21:64, 22:64, 23:64, Contact:64, 1>>},
              {TokenKey, 1, <<1, 21:64, 26:64, Contact:64, Expiry:64>>},
              {<<"cs-widget-default-workspace:21">>, 1, <<1, 1, 22:64>>},
              {<<"cs-workspace:21:22">>, 1, <<"active">>}, {<<"organization-lifecycle:21">>, 1, <<"active">>},
              {<<"cs-conversation-owner:21:22:23">>, 1, <<"owned">>},
              {<<"cs-conversation-admission:21:22:23">>, 1, <<1, Session:64, 1:64, 1:32, 1:32, 1:32, 1:64, 0:256>>}],
    lists:foreach(fun({Fence, Rev, Value}) -> warm_cs_fence(Tenant, Fence, Rev, Value) end, Fences),
    Lookup = #{scope => Scope, session_id => Session, expected_revisions => Fences},
    {ok, {ok, #{head := 0, state := no_visitor}}, _} = imboy_journal:cs_widget_response(Lookup, Proof, 5000),
    WrongTag = widget_request(Lookup, <<"widget-first">>, 28, 0, 0),
    {ok, {error, cs_response_effect_mismatch}, _} = imboy_journal:append_cs_widget_event(WrongTag, Proof, 5000),
    First = widget_request(Lookup, <<"widget-first">>, 28, 0, 1),
    #{payload := Wire} = First,
    {error, cs_journal_asset_reservation_unavailable} =
        imboy_journal:append_cs_widget_event(First#{asset_ids => [30]}, Proof, 5000),
    {ok, {error, invalid_cs_widget_payload}, _} =
        imboy_journal:append_cs_widget_event(First#{payload := <<Wire/binary, 1>>}, Proof, 5000),
    {ok, {ok, committed, Id, Partition, 1}, _} = imboy_journal:append_cs_widget_event(First, Proof, 5000),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = imboy_journal:append_cs_widget_event(First, Proof, 5000),
    Second = widget_request(Lookup, <<"widget-second">>, 29, 1, 0),
    {ok, {ok, committed, _, Partition, 2}, _} = imboy_journal:append_cs_widget_event(Second, Proof, 5000),
    Recorded = {First, Proof, Id, Partition},
    verify_widget_after_restart(Recorded),
    Recorded.

widget_request(#{session_id := Session} = Lookup, Client, Message, Head, Tag) ->
    Digest = crypto:hash(sha256, Client),
    Payload = <<"imboy-cs-accepted:", 3, 21:64, 22:64, 23:64, Session:64, Message:64, 27:64,
                1:64, 1:64, 1:64, 1:32, 1:32, 1:32, 0:1024, Tag,
                (byte_size(Client)):16, 1:32, Client/binary, 1>>,
    Lookup#{request_id => <<"cs-msg:", Digest/binary>>, request_sha256 => Digest, expected_head => Head,
            payload => Payload, receipt => #{request_sha256 => Digest, value => <<1, Message:64>>}}.

verify_widget_after_restart({First, Proof, Id, Partition}) ->
    {ok, {ok, #{partition_seq := 1, event_id := Id, accepted_at_ms := Accepted, value := <<1, 28:64>>}}, _} =
        imboy_journal:cs_widget_receipt(First, Proof, 5000),
    At = Accepted div 1000,
    {ok, {ok, #{head := 2, state := {awaiting_first_human, 28, At}}}, _} =
        imboy_journal:cs_widget_response(First, Proof, 5000),
    {ok, {ok, #{head := 2, through_seq := 2, has_more := true,
                events := [#{event_id := Id, producer_id := <<"cs-contact:27">>, partition_key := Partition,
                             accepted_at_ms := Accepted} = Event]}}, _} =
        imboy_journal:cs_widget_replay(First#{after_seq => 0, limit => 1}, Proof, 5000),
    {ok, {ok, Event}, _} = imboy_journal:get_event(Id, 5000),
    {ok, ok, _} = imboy_journal:verify_fenced_event(Event, 5000).
