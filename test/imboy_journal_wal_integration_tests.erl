-module(imboy_journal_wal_integration_tests).
-include_lib("eunit/include/eunit.hrl").

wal_payload_read_and_checkpoint_recovery_test_() ->
    {timeout, 120, fun wal_payload_read_and_checkpoint_recovery/0}.

wal_payload_read_and_checkpoint_recovery() ->
    {ok, _} = application:ensure_all_started(ra),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    DataDir = filename:join("/tmp", "imboy-journal-wal-eunit-" ++ Suffix),
    SystemName = list_to_atom("imboy_journal_wal_system_" ++ Suffix),
    ClusterName = list_to_atom("imboy_journal_wal_cluster_" ++ Suffix),
    ServerId = {ClusterName, node()},
    MachineConf = {module, imboy_journal_wal_machine, #{
        name => ClusterName,
        required_consumers => [<<"pg_projector">>],
        max_events => 5200,
        max_payload_bytes => 1048576,
        max_read_page_size => 10,
        snapshot_interval => 1
    }},
    ok = filelib:ensure_dir(filename:join(DataDir, "ra/.keep")),
    SystemConfig = #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => filename:join(DataDir, "ra"),
        wal_data_dir => filename:join(DataDir, "ra/wal"),
        wal_sync_method => datasync
    },
    try
        {ok, _RaPid} = ra_system:start(SystemConfig),
        ServerConfig = #{
            cluster_name => ClusterName,
            id => ServerId,
            uid => atom_to_binary(ClusterName, utf8),
            initial_members => [ServerId],
            machine => MachineConf,
            log_init_args => #{
                uid => atom_to_binary(ClusterName, utf8),
                min_snapshot_interval => 0
            }
        },
        {ok, [ServerId], []} = ra:start_cluster(SystemName, [ServerConfig]),
        LargePayload = binary:copy(<<"x">>, 524288),
        Event1 = event(<<"wal-event-1">>, <<"wal-key-1">>, <<"conversation-1">>, LargePayload),
        Event2 = event(<<"wal-event-2">>, <<"wal-key-2">>, <<"conversation-1">>, <<"ciphertext-2">>),
        {ok, {ok, committed, <<"wal-event-1">>, <<"conversation-1">>, 1}, _} =
            ra:process_command(ServerId, {append, Event1}, 5000),
        {ok, {ok, committed, <<"wal-event-2">>, <<"conversation-1">>, 2}, _} =
            ra:process_command(ServerId, {append_if_sequence, 1, Event2}, 5000),
        {ok, {error, partition_sequence_mismatch}, _} =
            ra:process_command(ServerId, {append_if_sequence, 1, Event2}, 5000),

        %% The replicated state machine stores metadata only; payloads are fetched from Ra log.
        ExpectedPage = [Event1#{partition_seq => 1}, Event2#{partition_seq => 2}],
        {ok, {ok, ExpectedPage}, _} =
            read_partition_page(ServerId, <<"conversation-1">>, 1, 10, 5000),
        {ok, {_Meta1, [Metadata1, Metadata2]}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        ?assertNot(maps:is_key(payload, Metadata1)),
        ?assertNot(maps:is_key(payload, Metadata2)),
        {ok, {_Meta2, LiveIndexes}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        ?assertEqual(
            lists:sort([maps:get(raft_index, Metadata1), maps:get(raft_index, Metadata2)]),
            LiveIndexes
        ),

        %% A snapshot must contain compact metadata, while live WAL payload indexes remain readable.
        ok = ra:trigger_compaction(ServerId),
        {ok, OverviewBeforeCheckpoint} = wait_for_snapshot(ServerId, 2, 15000),
        PreCheckpointLog = maps:get(log, OverviewBeforeCheckpoint),
        ?assert(maps:get(snapshot_size, PreCheckpointLog) < byte_size(LargePayload) div 4),
        {ok, {_MetaLive, LiveAfterSnapshot}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        ?assertEqual(LiveIndexes, LiveAfterSnapshot),
        {ok, {ok, ExpectedPage}, _} =
            read_partition_page(ServerId, <<"conversation-1">>, 1, 10, 5000),

        %% A required consumer checkpoint releases payload metadata only after its own durable progress.
        {ok, {ok, checkpointed, 2}, _} =
            ra:process_command(
                ServerId,
                {checkpoint, <<"pg_projector">>, <<"conversation-1">>, 2},
                5000
            ),
        ok = ra:trigger_compaction(ServerId),
        {ok, OverviewAfterCheckpoint} = wait_for_snapshot(ServerId, 4, 15000),
        SnapshotLog = maps:get(log, OverviewAfterCheckpoint),
        ?assert(is_integer(maps:get(snapshot_index, SnapshotLog))),
        %% Commands are: append x2, WAL read request, checkpoint. The
        %% snapshot must include the checkpoint command (index 4).
        ?assert(maps:get(snapshot_index, SnapshotLog) >= 4),
        ?assertEqual(0, maps:get(num_segments, SnapshotLog)),
        {ok, {_Meta3, []}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        {ok, {_Meta4, []}, _} =
            ra:leader_query(ServerId, {imboy_journal_wal_machine, query_live_indexes, []}, 5000),
        {ok, {ok, duplicate, <<"wal-event-1">>, <<"conversation-1">>, 1}, _} =
            ra:process_command(ServerId, {append, Event1}, 5000),

        Direct = <<"c2c:21:22">>,
        DirectId = <<"direct-replay">>,
        DirectEvent = (event(DirectId, <<"direct-replay-key">>, Direct, <<"retained">>))#{
            event_type => <<"message.c2c.accepted">>
        },
        {ok, {ok, committed, DirectId, Direct, 1}, _} =
            ra:process_command(ServerId, {append, DirectEvent}, 5000),
        {ok, {ok, checkpointed, 1}, _} =
            ra:process_command(ServerId, {checkpoint, <<"pg_projector">>, Direct, 1}, 5000),
        {ok, {ok, [#{event_id := DirectId, payload := <<"retained">>, partition_seq := 1}]}, _} =
            read_partition_page(ServerId, Direct, 1, 1, 5000),

        Fence = fun(Operation) ->
            ra:process_command(ServerId, {revision_fence, <<"tenant">>, Operation}, 5000)
        end,
        Resource = <<"test-role:123">>,
        {ok, ok, _} = Fence({prepare, Resource, 5, <<>>}),
        {ok, ok, _} = Fence({resolve, Resource, 5, <<2>>}),
        {ok, ok, _} = Fence({prepare, Resource, 6, <<>>}),
        {ok, {ok, #{Resource := {pending, 6}}}, _} = Fence({read_many, [Resource]}),
        {ok, ok, _} = ra:process_command(ServerId, snapshot, 5000),
        ok = ra:trigger_compaction(ServerId),

        ok = ra_system:stop(SystemName),
        {ok, _RaPid2} = ra_system:start(SystemConfig),
        {ok, [ServerId], []} =
            ra:start_or_restart_cluster(SystemName, ClusterName, MachineConf, [ServerId]),
        {ok, {_Meta5, []}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_partition_metadata,
                 [<<"conversation-1">>, 1, 10]},
                5000
            ),
        {ok, {_Meta6, 2}, _} =
            ra:leader_query(
                ServerId,
                {imboy_journal_wal_machine, query_checkpoint,
                 [<<"pg_projector">>, <<"conversation-1">>]},
                5000
            ),
        {ok, {ok, #{Resource := {pending, 6}}}, _} = Fence({read_many, [Resource]}),
        {ok, {error, revision_fence_conflict}, _} = Fence({resolve, Resource, 5, <<2>>}),
        {ok, ok, _} = Fence({resolve, Resource, 6, <<0>>}),
        {ok, {resolved, 6, <<0>>}, _} = Fence({read, Resource}),
        {ok, {ok, duplicate, <<"wal-event-2">>, <<"conversation-1">>, 2}, _} =
            ra:process_command(ServerId, {append, Event2}, 5000),
        {ok, {ok, [#{event_id := DirectId, payload := <<"retained">>, partition_seq := 1}]}, _} =
            read_partition_page(ServerId, Direct, 1, 1, 5000),
        Restart = fun() ->
            ok = ra_system:stop(SystemName),
            {ok, _} = ra_system:start(SystemConfig),
            {ok, [ServerId], []} =
                ra:start_or_restart_cluster(SystemName, ClusterName, MachineConf, [ServerId])
        end,
        assert_fenced_event_wal(ServerId, Restart),
        assert_direct_mutation_wal(ServerId, Restart),
        assert_dissolution_wal(ServerId),
        assert_self_leave_wal(ServerId),
        assert_group_alias_wal(ServerId, Restart),
        assert_authorized_group_mute_wal(ServerId, Restart),
        assert_max_group_dissolution_wal(ServerId, Restart)
    after
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = file:del_dir_r(DataDir)
    end.

assert_fenced_event_wal(ServerId, Restart) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Tenant = <<"fenced-test">>, Key = <<"source-ready">>, Audience = <<"audience-generation">>,
    Identity = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"s">>},
    {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
    {ok, ok, _} = Call({revision_fence, Tenant, {prepare, Key, 1, <<>>}}),
    {ok, ok, _} = Call({revision_fence, Tenant, {resolve, Key, 1, <<"ready">>}}),
    {ok, ok, _} = Call({revision_fence, Tenant, {prepare, Audience, 1, <<>>}}),
    {ok, ok, _} = Call({revision_fence, Tenant, {resolve, Audience, 1, <<"active">>}}),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => session, versions => Versions, issued_at_ms => Now - 10,
        expires_at_ms => Now + 60000},
    Request = #{scope => <<"scope">>, request_id => <<"request-1">>, payload => <<"opaque">>,
        expected_head => 0, expected_revisions => [{Key, 1, <<"ready">>}, {Audience, 1, <<"active">>}]},
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_fenced_append:event(Request, Proof),
    {ok, Id} = imboy_journal:fenced_event_id(Tenant, <<"scope">>, 11, <<"request-1">>),
    {ok, OtherActorId} = imboy_journal:fenced_event_id(Tenant, <<"scope">>, 12, <<"request-1">>),
    ?assertNotEqual(Id, OtherActorId),
    Cmd = {append_fenced_event, Request, Proof, Event},
    QueryHead = fun() -> ra:leader_query(ServerId,
        {imboy_journal_wal_machine, query_partition_head, [Partition]}, 5000) end,
    {ok, {_, 0}, _} = QueryHead(),
    {ok, {ok, committed, Id, Partition, 1}, _} = Call(Cmd),
    {ok, {_, 1}, _} = QueryHead(),
    ok = ra:trigger_compaction(ServerId),
    Restart(),
    {ok, {_, 1}, _} = QueryHead(),
    {ok, {ok, [#{event_id := Id, partition_seq := 1, payload := <<"opaque">>,
        accepted_at_ms := Accepted}]}, _} = read_partition_page(ServerId, Partition, 1, 1, 5000),
    {ok, {ok, #{event_id := Id, partition_seq := 1, accepted_at_ms := Accepted}}, _} =
        imboy_journal:get_event(ServerId, Id, 5000),
    Hash = crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])),
    {ok, ok, _} = Call({verify_fenced_event, Id, Partition, 1, Accepted, Hash}),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = Call(Cmd),
    assert_fenced_event_revision_changes(Call, Request, Proof, Partition, Key, Audience).

assert_fenced_event_revision_changes(Call, Request, Proof, Partition, Key, Audience) ->
    Next = Request#{request_id := <<"request-2">>},
    {ok, #{event_id := NextId} = NextEvent} = imboy_journal_fenced_append:event(Next, Proof),
    {ok, {error, partition_sequence_mismatch}, _} =
        Call({append_fenced_event, Next, Proof, NextEvent}),
    {ok, ok, _} = Call({revision_fence, maps:get(tenant, Proof), {prepare, Audience, 2, <<>>}}),
    AtHead = Next#{expected_head := 1},
    {ok, {error, revision_precondition_failed}, _} =
        Call({append_fenced_event, AtHead, Proof, NextEvent}),
    {ok, ok, _} = Call({revision_fence, maps:get(tenant, Proof), {resolve, Audience, 2, <<"active">>}}),
    {ok, {error, revision_precondition_failed}, _} =
        Call({append_fenced_event, AtHead, Proof, NextEvent}),
    Current = AtHead#{expected_revisions := [{Key, 1, <<"ready">>}, {Audience, 2, <<"active">>}]},
    {ok, {ok, committed, NextId, Partition, 2}, _} =
        Call({append_fenced_event, Current, Proof, NextEvent}).

assert_group_alias_wal(ServerId, Restart) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Tenant = <<"atomic-alias">>, Group = 195, Epoch = 3, Actor = 25, Peer = 26,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {ok, {ok, _}, _} = Call({activate_group_baseline, Group, Tenant, Epoch, 0,
                            #{Actor => Member, Peer => Member}}),
    Identity = #{tenant => Tenant, actor => Actor, device => <<"alias-device">>, session => <<"alias-session">>},
    {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => session, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions},
    Request = #{request_id => <<"alias-op-1">>, alias => <<"new name">>, description => <<>>},
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_group_auth:alias_event(Tenant, Group, Epoch, Actor, 1, Request),
    {ok, {error, group_alias_scope_unavailable}, _} = Call({group_alias_context, Group, Epoch, 1, Proof}),
    {ok, {error, group_alias_scope_unavailable}, _} = Call({group_alias_member_context, Group, Proof}),
    {ok, {ok, unowned}, _} = Call({group_alias_member_context, Group + 900000, Proof}),
    {ok, {error, group_owner_mismatch}, _} = Call({record_personal_group_scope, <<"wrong-tenant">>, Group, Epoch}),
    {ok, {error, group_owner_mismatch}, _} = Call({record_personal_group_scope, Tenant, Group, Epoch + 1}),
    {ok, ok, _} = Call({record_personal_group_scope, Tenant, Group, Epoch}),
    {ok, ok, _} = Call({record_personal_group_scope, Tenant, Group, Epoch}),
    {ok, {ok, 1, Audience}, _} = Call({group_alias_context, Group, Epoch, 1, Proof}),
    {ok, {ok, Epoch, 1}, _} = Call({group_alias_member_context, Group, Proof}),
    Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
    Make = fun(R, E, Revision, Recipients) ->
        {append_group_alias, Group, Epoch, 1, Proof, R, E, Revision, Recipients}
    end,
    {ok, {error, authorization_required}, _} = Call({append, Event}),
    {ok, {error, group_alias_context_changed}, _} = Call(Make(Request, Event, 2, Index)),
    {ok, {error, group_alias_context_changed}, _} = Call(Make(Request, Event, 1, #{})),
    {ok, {ok, []}, _} = read_partition_page(ServerId, Partition, 1, 5, 5000),
    Cmd = Make(Request, Event, 1, Index),
    {ok, {ok, committed, Id, Partition, 1}, _} = Call(Cmd),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = Call(Make(Request, Event, 2, Index)),
    Changed = Request#{alias := <<"changed retry">>},
    {ok, ChangedEvent} = imboy_journal_group_auth:alias_event(Tenant, Group, Epoch, Actor, 1, Changed),
    {ok, {error, idempotency_conflict}, _} = Call(Make(Changed, ChangedEvent, 2, Index)),
    #{partition_key := NoticePartition, event_id := NoticeId} = Notice =
        imboy_journal_group_auth:alias_notice(Tenant, Event, Peer, 1, 1),
    Restart(),
    {ok, {ok, [Read]}, _} = read_partition_page(ServerId, Partition, 1, 5, 5000),
    ?assertEqual(Event#{partition_seq => 1}, Read),
    {ok, {ok, NoticeRows}, _} = read_partition_page(ServerId, NoticePartition, 1, 10, 5000),
    [ExactNotice] = [N || #{event_id := NId} = N <- NoticeRows, NId =:= NoticeId],
    ?assertEqual(Notice, maps:remove(partition_seq, ExactNotice)),
    {ok, {ok, [#{event_id := OwnNoticeId, acknowledged := false}], _, false}, _} =
        Call({recipient_replay_refs, Proof, 0, 64}),
    {ok, #{event_id := AckId, partition_key := AckPartition} = Ack} =
        imboy_journal_s2c_delete:receipt_event(OwnNoticeId, Proof),
    AckCmd = {append_s2c_device_ack, OwnNoticeId, Proof, Ack},
    {ok, {ok, committed, AckId, AckPartition, 1}, _} = Call(AckCmd),
    {ok, {ok, duplicate, AckId, AckPartition, 1}, _} = Call(AckCmd),
    {ok, {ok, [#{event_id := OwnNoticeId, acknowledged := true}], _, false}, _} =
        Call({recipient_replay_refs, Proof, 0, 64}),
    Visible = {check_group_alias_notice, Tenant, Group, Epoch, Actor, 1, Peer, 1},
    {ok, {ok, true}, _} = Call(Visible),
    {ok, ok, _} = Call({set_group_member, Group, Tenant, Epoch, Peer, Member#{version := 2, status := revoked}}),
    {ok, {ok, false}, _} = Call(Visible),
    {ok, ok, _} = Call({set_group_member, Group, Tenant, Epoch, Peer, Member#{version := 3}}),
    {ok, {ok, false}, _} = Call(Visible),
    {ok, {ok, true}, _} = Call(setelement(8, Visible, 3)),
    {ok, ok, _} = Call({set_group_member, Group, Tenant, Epoch, Actor, Member#{version := 2, status := revoked}}),
    {ok, {ok, false}, _} = Call(setelement(8, Visible, 3)),
    {ok, {error, group_alias_scope_unavailable}, _} = Call({group_alias_member_context, Group, Proof}),
    {ok, {error, group_member_version_mismatch}, _} = Call(Cmd).

assert_authorized_group_mute_wal(ServerId, Restart) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Tenant = <<"authorized-mute">>, Group = 196, Epoch = 1, Actor = 27, Target = 28,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {ok, {ok, _}, _} = Call({activate_group_baseline, Group, Tenant, Epoch, 0,
        #{Actor => Member, Target => Member}}),
    {ok, ok, _} = Call({record_personal_group_scope, Tenant, Group, Epoch}),
    {ok, ok, _} = Call({bind_group_moderation_roles, Tenant, Group, Epoch, #{Actor => {1, 5}, Target => {1, 1}}}),
    Identity = #{tenant => Tenant, actor => Actor, device => <<"mute-device">>, session => <<"mute-session">>},
    {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => session, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions},
    Context = {authorized_group_mute_context, Group, Target, Proof},
    {ok, {ok, Epoch, 1, 1, 1, Audience}, _} = Call(Context),
    Make = fun(Id0, Until, Revision, TargetVersion, Recipients) ->
        Request = #{actor => Actor, actor_version => 1, target => Target, target_version => TargetVersion,
            until_ms => Until, request_id => Id0},
        {ok, Event0} = imboy_journal_group_auth:mute_event(Tenant, Group, Epoch, Request),
        Index = imboy_journal_group_auth:alias_index(Tenant, Event0, Recipients),
        {Event0, {authorized_group_mute, Proof,
            {append_group_mute, Tenant, Group, Epoch, Request, Event0, Revision, Index}}}
    end,
    {#{event_id := Id, partition_key := Partition} = Event, Mute} = Make(<<"mute">>, Now + 30000, 1, 1, Audience),
    {UnmuteEvent, Unmute} = Make(<<"unmute">>, 0, 2, 1, Audience),
    {ok, {ok, committed, Id, Partition, 1}, _} = Call(Mute),
    {ok, {ok, committed, _, Partition, 2}, _} = Call(Unmute),
    {ok, {ok, duplicate, Id, Partition, 1}, _} = Call(Mute),
    #{event_id := NoticeId, partition_key := NoticePartition} = Notice =
        imboy_journal_group_auth:mute_notice(Tenant, UnmuteEvent, Actor, 1, 2),
    Restart(),
    {ok, {ok, [ReadMute, ReadUnmute]}, _} = read_partition_page(ServerId, Partition, 1, 5, 5000),
    ?assertEqual(Event#{partition_seq => 1}, ReadMute),
    ?assertEqual(UnmuteEvent#{partition_seq => 2}, ReadUnmute),
    {ok, {ok, NoticeRows}, _} = read_partition_page(ServerId, NoticePartition, 1, 10, 5000),
    [ExactNotice] = [N || #{event_id := NId} = N <- NoticeRows, NId =:= NoticeId],
    ?assertEqual(Notice, maps:remove(partition_seq, ExactNotice)),
    {ok, #{event_id := AckId, partition_key := AckPartition} = Ack} =
        imboy_journal_s2c_delete:receipt_event(NoticeId, Proof),
    AckCmd = {append_s2c_device_ack, NoticeId, Proof, Ack},
    {ok, {ok, committed, AckId, AckPartition, AckSeq}, _} = Call(AckCmd),
    {ok, {ok, duplicate, AckId, AckPartition, AckSeq}, _} = Call(AckCmd),
    {ok, {ok, Refs, _, false}, _} = Call({recipient_replay_refs, Proof, 0, 64}),
    ?assert(lists:any(fun
        (#{event_id := Seen, acknowledged := true}) when Seen =:= NoticeId -> true;
        (_) -> false
    end, Refs)),
    TargetIdentity = Identity#{actor := Target, device := <<"target-phone">>},
    {ok, {ok, TargetVersions}, _} = Call({ensure_lease_versions, session, TargetIdentity}),
    TargetProof = Proof#{actor := Target, device := <<"target-phone">>, versions := TargetVersions},
    {ok, Left0} = imboy_journal_group_auth:leave_event(Group, Epoch, 1, TargetProof),
    Left = Left0#{schema_version := 2},
    LeaveNotices = imboy_journal_group_auth:leave_notices(Tenant, Left, lists:sort([Actor, Target])),
    LeftIndex = imboy_journal_group_auth:group_notice_index(LeaveNotices),
    {ok, {ok, revoked, 2}, _} = Call({leave_group_with_notices, Group, Epoch, 1, TargetProof, Left, LeftIndex}),
    {ok, {ok, false}, _} = Call({check_group_mute_notice, Tenant, Group, Epoch, Target, 1, Target, 1}),
    {ok, Rejoin} = imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, Target, 2, 0),
    {ok, {ok, committed, _, Partition, 4}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Target, 2, 0, 2, {inviter, Actor, 1}, Rejoin}),
    Restart(),
    {ok, {ok, false}, _} = Call({check_group_mute_notice, Tenant, Group, Epoch, Target, 1, Target, 1}),
    {ok, {ok, Epoch, 1, 3, 5, CurrentAudience}, _} = Call(Context),
    {ok, {error, group_moderation_denied}, _} = Call({authorized_group_mute_context, Group, Actor, TargetProof}),
    {ok, {error, group_moderation_authority_changed}, _} = Call(Mute),
    {#{event_id := NewId} = NewEvent, NewMute} = Make(<<"mute-after-rejoin">>, Now + 30000, 5, 3, CurrentAudience),
    {ok, {ok, committed, NewId, Partition, 5}, _} = Call(NewMute),
    {ok, {ok, true}, _} = Call({check_group_mute_notice, Tenant, Group, Epoch, Target, 3, Target, 3}),
    #{event_id := NewNoticeId} = imboy_journal_group_auth:mute_notice(Tenant, NewEvent, Target, 3, 5),
    {ok, #{event_id := NewAckId} = NewAck} = imboy_journal_s2c_delete:receipt_event(NewNoticeId, TargetProof),
    {ok, {ok, committed, NewAckId, _, _}, _} =
        Call({append_s2c_device_ack, NewNoticeId, TargetProof, NewAck}).

assert_dissolution_wal(ServerId) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Tenant = <<"atomic-dissolution">>, Group = 123, Epoch = 1, Owner = 12,
    {ok, #{event_id := Source} = OldControl} =
        imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Owner),
    Control = OldControl#{schema_version := 2},
    %% 257 users over 256 shards guarantees a collision without a hash fixture.
    Candidates = imboy_journal_group_auth:dissolve_notices(
        Tenant, Group, Epoch, Owner, Source, lists:seq(1, 257)),
    {Partition, Recipients} = same_recipient_partition(Candidates, #{}),
    Revoked = 258,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Members = maps:from_list([{Uid, Member} || Uid <- Recipients]),
    {ok, {ok, _}, _} = Call({activate_group_baseline, Group, Tenant, Epoch, 0,
                            Members#{Revoked => Member#{status := revoked}}}),
    {ok, {ok, Recipients}, _} = Call({group_dissolution_audience, Tenant, Group, Epoch}),
    Notices = imboy_journal_group_auth:dissolve_notices(Tenant, Group, Epoch, Owner, Source, Recipients),
    Batch = fun(Events) ->
        Index = imboy_journal_group_auth:group_notice_index(Events),
        {dissolve_group_with_notices, Tenant, Group, Epoch, Owner, Control, Index}
    end,
    {ok, {error, unsupported_command}, _} = Call({dissolve_group, Tenant, Group, Epoch, Owner, OldControl}),
    {ok, {error, group_dissolution_audience_changed}, _} = Call(Batch([])),
    {ok, {ok, {active, Epoch}}, _} = Call({partition_owner, <<"c2g:123">>}),
    {ok, {ok, committed, Source, <<"c2gctl:123">>, 1}, _} = Call(Batch(Notices)),
    {ok, {ok, retired}, _} = Call({group_dissolution_audience, Tenant, Group, Epoch}),
    {ok, {ok, duplicate, Source, <<"c2gctl:123">>, 1}, _} = Call(Batch([])),
    [{_, First}, {_, Second}] = Notices,
    {ok, {ok, [FirstRead, SecondRead]}, _} = read_partition_page(ServerId, Partition, 1, 2, 5000),
    ?assertEqual(First#{partition_seq => 1}, FirstRead),
    ?assertEqual(Second#{partition_seq => 2}, SecondRead),
    ?assertMatch({ok, {ok, [#{event_id := Source, schema_version := 2, partition_seq := 1}]}, _},
                 read_partition_page(ServerId, <<"c2gctl:123">>, 1, 1, 5000)),
    assert_group_control_recipients(Call, Tenant, Notices, Revoked).

assert_group_control_recipients(Call, Tenant, [{Recipient, #{event_id := Id}} | _], Revoked) ->
    {ok, {ok, Hints}, _} = Call({due_recipient_hints, 64}),
    ?assert(lists:any(fun
        ({_, EventId, Scope, {wal_recipient, Uid}}) ->
            EventId =:= Id andalso Scope =:= Tenant andalso Uid =:= Recipient;
        (_) -> false
    end, Hints)),
    Now = erlang:system_time(millisecond),
    Session = fun(User, Device) ->
        Identity = #{tenant => Tenant, actor => User, device => Device, session => Device},
        {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
        Identity#{aud => session, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions}
    end,
    Phone = Session(Recipient, <<"terminal-phone">>),
    Tablet = Session(Recipient, <<"terminal-tablet">>),
    FormerMember = Session(Revoked, <<"terminal-revoked">>),
    Replay = fun(Proof) -> Call({recipient_replay_refs, Proof, 0, 64}) end,
    {ok, {ok, [#{event_id := Id, acknowledged := false}], _, false}, _} = Replay(Phone),
    {ok, {ok, [], _, false}, _} = Replay(FormerMember),
    {ok, #{event_id := AckId} = Ack} = imboy_journal_s2c_delete:receipt_event(Id, Phone),
    {ok, {ok, committed, AckId, AckP, 1}, _} = Call({append_s2c_device_ack, Id, Phone, Ack}),
    {ok, {ok, duplicate, AckId, AckP, 1}, _} = Call({append_s2c_device_ack, Id, Phone, Ack}),
    {ok, {ok, [#{event_id := Id, acknowledged := true}], _, false}, _} = Replay(Phone),
    {ok, {ok, [#{event_id := Id, acknowledged := false}], _, false}, _} = Replay(Tablet).

assert_self_leave_wal(ServerId) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Tenant = <<"atomic-leave">>, Group = 124, Epoch = 1, Actor = 11, Peer = 12,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {ok, {ok, _}, _} = Call({activate_group_baseline, Group, Tenant, Epoch, 0,
                            #{Actor => Member, Peer => Member}}),
    {ok, ok, _} = Call({record_personal_group_scope, Tenant, Group, Epoch}),
    {ok, ok, _} = Call({bind_group_moderation_roles, Tenant, Group, Epoch,
                         #{Actor => {1, 1}, Peer => {1, 5}}}),
    Now = erlang:system_time(millisecond),
    MakeProof = fun(User) ->
        Identity = #{tenant => Tenant, actor => User, device => <<"test-device">>, session => <<"test-session">>},
        {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
        Identity#{aud => session, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions}
    end,
    Proof = MakeProof(Actor),
    Other = MakeProof(13),
    GroupPartition = <<"c2g:124">>,
    Prior = #{event_id => <<"before-self-rejoin">>, idempotency_key => <<"before-self-rejoin">>,
        partition_key => GroupPartition, schema_version => 1, event_type => <<"message.c2g.accepted">>,
        producer_id => <<"11">>, payload => <<"prior tenure">>, recipient_uids => [Actor, Peer]},
    {ok, {ok, committed, _, GroupPartition, 1}, _} =
        Call({append_group, Group, Epoch, 1, Proof, Prior}),
    PriorTarget = Prior#{partition_seq => 1},
    {ok, {ok, pending, 1}, _} = Call({check_group_replay, Group, Epoch, PriorTarget, Proof}),
    {ok, {ok, pending, 1, 1}, _} = Call({check_group_replay_tenure, Group, Epoch, PriorTarget, Proof}),
    {ok, {error, group_member_version_mismatch}, _} = Call({group_leave_audience, Group, Epoch, 1, Other}),
    {ok, {ok, [Actor, Peer]}, _} = Call({group_leave_audience, Group, Epoch, 1, Proof}),
    {ok, OldEvent} = imboy_journal_group_auth:leave_event(Group, Epoch, 1, Proof),
    {ok, {error, unsupported_command}, _} = Call({leave_group_and_append, Group, Epoch, 1, Proof, OldEvent}),
    Event = OldEvent#{schema_version := 2},
    Notices = imboy_journal_group_auth:leave_notices(Tenant, Event, [Actor, Peer]),
    Batch = fun(Index) -> {leave_group_with_notices, Group, Epoch, 1, Proof, Event, Index} end,
    {ok, {error, group_leave_audience_changed}, _} = Call(Batch(#{})),
    {ok, {ok, active, 1}, _} = Call({group_member_status, Group, Tenant, Epoch, Actor}),
    {ok, {ok, revoked, 2}, _} = Call(Batch(imboy_journal_group_auth:group_notice_index(Notices))),
    {ok, {ok, []}, _} = Call({group_leave_audience, Group, Epoch, 1, Proof}),
    {ok, {ok, already_revoked, 2}, _} = Call(Batch(#{})),
    lists:foreach(fun({_, #{partition_key := Partition} = Notice}) ->
        {ok, {ok, Read}, _} = read_partition_page(ServerId, Partition, 1, 10, 5000),
        ?assert(lists:member(Notice, [maps:remove(partition_seq, Item) || Item <- Read]))
    end, Notices),
    assert_group_control_recipients(Call, Tenant, Notices, 13),
    {ok, #{event_id := RejoinId, partition_key := ControlPartition} = Rejoin} =
        imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, Actor, 2, 1),
    {ok, WrongFloor} = imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, Actor, 2, 2),
    {ok, {error, group_rejoin_position_changed}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Actor, 2, 2, 2, {inviter, Peer, 1}, WrongFloor}),
    {ok, {ok, revoked, 2}, _} = Call({group_member_status, Group, Tenant, Epoch, Actor}),
    {ok, {error, authorization_required}, _} = Call({append, Rejoin}),
    {ok, {ok, 2, 1}, _} = Call({group_rejoin_context, Tenant, Group, Epoch, Actor}),
    {ok, {error, group_member_capacity_exceeded}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Actor, 2, 1, 1, {inviter, Peer, 1}, Rejoin}),
    {ok, {ok, revoked, 2}, _} = Call({group_member_status, Group, Tenant, Epoch, Actor}),
    {ok, {error, invalid_group_invitation}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Actor, 2, 1, 2, {inviter, Actor, 2}, Rejoin}),
    {ok, {error, invalid_group_invitation}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Actor, 2, 1, 2, {inviter, Peer, 99}, Rejoin}),
    Command = {rejoin_group, Tenant, Group, Epoch, Actor, 2, 1, 2, {inviter, Peer, 1}, Rejoin},
    {ok, {ok, committed, RejoinId, ControlPartition, 2}, _} = Call(Command),
    {ok, {ok, duplicate, RejoinId, ControlPartition, 2}, _} = Call(Command),
    {ok, {error, idempotency_conflict}, _} =
        Call({rejoin_group, Tenant, Group, Epoch, Actor, 2, 2, 2, {inviter, Peer, 1}, WrongFloor}),
    {ok, {ok, [ReadRejoin]}, _} = read_partition_page(ServerId, ControlPartition, 2, 1, 5000),
    ?assertEqual(Rejoin#{partition_seq => 2}, ReadRejoin),
    #{event_id := TenureId, partition_key := TenurePartition} = Tenure =
        imboy_journal_group_auth:rejoin_notice(Tenant, Group, Epoch, Actor, Rejoin),
    {ok, {ok, [_, ReadTenure]}, _} = read_partition_page(ServerId, TenurePartition, 1, 10, 5000),
    ?assertEqual(Tenure#{partition_seq => 2}, ReadTenure),
    Hash = crypto:hash(sha256, term_to_binary(Tenure, [deterministic, {minor_version, 2}])),
    {ok, {ok, {Tenant, Actor}}, _} = ra:consistent_query(ServerId,
        {imboy_journal_recipient, verify, [TenureId, TenurePartition, 2, Hash]}, 5000),
    {ok, {ok, Hints}, _} = Call({due_recipient_hints, 64}),
    ?assertMatch([_], [Hint || {_, HintId, _, {wal_recipient, Actor0}} = Hint <- Hints,
                              HintId =:= TenureId, Actor0 =:= Actor]),
    {ok, {ok, active, 3}, _} = Call({group_member_status, Group, Tenant, Epoch, Actor}),
    {ok, {error, group_member_version_mismatch}, _} = Call(Batch(#{})),
    {ok, {error, group_delivery_denied}, _} = Call({check_group_replay, Group, Epoch, PriorTarget, Proof}),
    {ok, OldAck} = imboy_journal_group_auth:receipt_event(Group, Epoch, PriorTarget, Proof),
    {ok, {error, group_delivery_denied}, _} =
        Call({append_group_device_ack, Group, Epoch, PriorTarget, Proof, OldAck}),
    New = Prior#{event_id := <<"after-self-rejoin">>, idempotency_key := <<"after-self-rejoin">>},
    {ok, {ok, committed, _, GroupPartition, 2}, _} =
        Call({append_group, Group, Epoch, 3, Proof, New}),
    {ok, {ok, duplicate, RejoinId, ControlPartition, 2}, _} = Call(Command),
    NewTarget = New#{partition_seq => 2},
    {ok, {ok, pending, 2}, _} = Call({check_group_replay, Group, Epoch, NewTarget, Proof}),
    {ok, {ok, pending, 2, 3}, _} = Call({check_group_replay_tenure, Group, Epoch, NewTarget, Proof}),
    {ok, {error, group_delivery_denied}, _} = Call({check_group_replay_tenure, Group, Epoch, PriorTarget, Proof}),
    {ok, NewAck} = imboy_journal_group_auth:receipt_event(Group, Epoch, NewTarget, Proof),
    {ok, {ok, committed, AckId, AckPartition, 1}, _} =
        Call({append_group_device_ack, Group, Epoch, NewTarget, Proof, NewAck}),
    {ok, {ok, duplicate, AckId, AckPartition, 1}, _} =
        Call({append_group_device_ack, Group, Epoch, NewTarget, Proof, NewAck}).

assert_max_group_dissolution_wal(ServerId, Restart) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 15000) end,
    Tenant = <<"max-group-dissolution">>, Group = 125, Epoch = 1, Owner = 5001,
    Recipients = lists:seq(5001, 10000),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Members = maps:from_list([{Uid, Member} || Uid <- Recipients]),
    {ok, {ok, _}, _} = Call({activate_group_baseline, Group, Tenant, Epoch, 0, Members}),
    {ok, {ok, Recipients}, _} = Call({group_dissolution_audience, Tenant, Group, Epoch}),
    {ok, #{event_id := Id} = OldEvent} = imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Owner),
    Event = OldEvent#{schema_version := 2},
    Notices = imboy_journal_group_auth:dissolve_notices(Tenant, Group, Epoch, Owner, Id, Recipients),
    Index = imboy_journal_group_auth:group_notice_index(Notices),
    Batch = {dissolve_group_with_notices, Tenant, Group, Epoch, Owner, Event, Index},
    Before = partition_high_water(ServerId),
    {CommitUs, {ok, {ok, committed, Id, <<"c2gctl:125">>, 1}, _}} = timer:tc(fun() -> Call(Batch) end),
    ByPartition = lists:foldl(fun({_, #{partition_key := Partition} = Notice}, Acc) ->
        maps:update_with(Partition, fun(Events) -> [Notice | Events] end, [Notice], Acc)
    end, #{}, Notices),
    ExpectedHighWater = maps:fold(fun(Partition, Events, Acc) ->
        Acc#{Partition => maps:get(Partition, Acc, 0) + length(Events)}
    end, Before#{<<"c2gctl:125">> => 1}, ByPartition),
    {ok, {ok, duplicate, Id, <<"c2gctl:125">>, 1}, _} =
        Call({dissolve_group_with_notices, Tenant, Group, Epoch, Owner, Event, #{}}),
    ?assertEqual(ExpectedHighWater, partition_high_water(ServerId)),
    Restart(),
    ?assertEqual(ExpectedHighWater, partition_high_water(ServerId)),
    {ReplayUs, Count} = timer:tc(fun() ->
        maps:fold(fun(Partition, Expected, Total) ->
            Total + verify_dissolution_pages(ServerId, Partition, lists:reverse(Expected), undefined)
        end, 0, ByPartition)
    end),
    ?assertEqual(5000, Count),
    io:format(user, "v36 5000-member dissolution command_bytes=~B commit_ms=~B replay_ms=~B shards=~B exact_events=~B~n",
        [erlang:external_size(Batch), CommitUs div 1000, ReplayUs div 1000, map_size(ByPartition), Count]).

partition_high_water(ServerId) ->
    {ok, {_, Partitions}, _} =
        ra:leader_query(ServerId, {imboy_journal_wal_machine, query_partitions, []}, 5000),
    maps:from_list(Partitions).

verify_dissolution_pages(_, _, [], _) -> 0;
verify_dissolution_pages(ServerId, Partition, [#{event_id := FirstId} | _] = Expected, undefined) ->
    {ok, {ok, #{partition_seq := FirstSeq}}, _} = imboy_journal:get_event(ServerId, FirstId, 5000),
    verify_dissolution_pages(ServerId, Partition, Expected, FirstSeq);
verify_dissolution_pages(ServerId, Partition, Expected, Seq) ->
    Count = min(length(Expected), 10),
    {Page, Rest} = lists:split(Count, Expected),
    {ok, {ok, Read}, _} = read_partition_page(ServerId, Partition, Seq, Count, 5000),
    ?assertEqual(Page, [maps:remove(partition_seq, Item) || Item <- Read]),
    ?assertEqual(lists:seq(Seq, Seq + Count - 1), [maps:get(partition_seq, Item) || Item <- Read]),
    Count + verify_dissolution_pages(ServerId, Partition, Rest, Seq + Count).

same_recipient_partition([{Uid, #{partition_key := Partition}} | Rest], Seen) ->
    case maps:find(Partition, Seen) of
        {ok, First} -> {Partition, [First, Uid]};
        error -> same_recipient_partition(Rest, Seen#{Partition => Uid})
    end.

assert_direct_mutation_wal(ServerId, Restart) ->
    Call = fun(Command) -> ra:process_command(ServerId, Command, 5000) end,
    Partition = <<"c2c:11:12">>,
    Tenant = <<"t">>,
    SourceId = <<"c2c:11:1:d:6:source">>,
    Identity = #{tenant => Tenant, actor => 11, subject => 12, device => <<"d">>, session => <<"s">>},
    {ok, {ok, _}, _} = Call({activate_partition_cutover, Partition, Tenant, 1, 1, 1, 0}),
    {ok, {ok, Versions}, _} = Call({ensure_lease_versions, c2c_send, Identity}),
    Now = erlang:system_time(millisecond),
    Proof = Identity#{aud => c2c_send, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions},
    Body = iolist_to_binary(json:encode(#{<<"from_id">> => 11, <<"to_id">> => 12,
                                        <<"sender_did">> => <<"d">>, <<"msg_id">> => <<"source">>})),
    Source = (event(SourceId, SourceId, Partition, Body))#{event_type => <<"message.c2c.accepted">>,
                                                        producer_id => <<"11">>},
    {ok, {ok, committed, SourceId, Partition, 1}, _} = Call({append_if_owner_and_lease, 1, Proof, Source}),
    Request = #{kind => revoke, target => <<"source">>, request_id => <<"revoke-1">>, content => <<>>},
    {ok, #{event_id := Id, partition_key := ActionP, payload := Payload} = Event} =
        imboy_journal_c2c_mutation:event(1, Request, Proof),
    Command = {append_c2c_mutation, 1, Request, Proof, Event},
    {ok, {ok, committed, Id, ActionP, 1}, _} = Call(Command),
    {ok, {ok, duplicate, Id, ActionP, 1}, _} = Call(Command),
    {ok, {ok, [#{event_id := Id, partition_seq := 1, payload := Payload, accepted_at_ms := Accepted}]}, _} =
        read_partition_page(ServerId, ActionP, 1, 1, 5000),
    ?assert(Accepted >= Now),
    Restart(),
    {ok, {ok, [{Accepted, Id, Tenant, {c2c_mutation, 11, 12}}]}, _} = Call({due_recipient_hints, 64}),
    {ok, ok, _} = Call({complete_recipient_hint, Accepted, Id}),
    {ok, {ok, []}, _} = Call({due_recipient_hints, 64}),
    {ok, {ok, checkpointed, 1}, _} = Call({checkpoint, <<"pg_projector">>, ActionP, 1}),
    assert_direct_mutation_devices(Call, Tenant, Id, ActionP, Now),
    Reader = #{tenant => Tenant, actor => 12, subject => 11, device => <<"read-phone">>, session => <<"read-session">>},
    {ok, {ok, ReaderVersions}, _} = Call({ensure_lease_versions, c2c_send, Reader}),
    ReadProof = Reader#{aud => c2c_send, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => ReaderVersions},
    Read = #{kind => read, target => [<<"source">>], request_id => <<"read-1">>, content => <<>>},
    {ok, #{event_id := ReadId, partition_key := ReadP, payload := ReadBody} = ReadEvent} =
        imboy_journal_c2c_mutation:event(1, Read, ReadProof),
    {ok, {ok, committed, ReadId, ReadP, 1}, _} = Call({append_c2c_mutation, 1, Read, ReadProof, ReadEvent}),
    {ok, {ok, [#{payload := ReadBody, accepted_at_ms := ReadAt}]}, _} =
        read_partition_page(ServerId, ReadP, 1, 1, 5000),
    ?assertMatch({{Tenant, 1, 12, 11, read, [<<"source">>], <<"read-1">>}, <<"read-phone">>},
                 binary_to_term(ReadBody, [safe])),
    ?assert(ReadAt >= Now).

assert_direct_mutation_devices(Call, Tenant, Id, Partition, Now) ->
    Session = fun(User, Device) ->
        Identity = #{tenant => Tenant, actor => User, device => Device, session => Device},
        {ok, {ok, Versions}, _} = Call({ensure_lease_versions, session, Identity}),
        Identity#{aud => session, issued_at_ms => Now, expires_at_ms => Now + 60000, versions => Versions}
    end,
    First = Session(12, <<"d-first">>),
    Second = Session(12, <<"d-second">>),
    Other = Session(13, <<"unrelated">>),
    Replay = fun(Proof) -> Call({c2c_mutation_replay_refs, Proof, 0, 64}) end,
    {ok, {ok, [#{event_id := Id, partition_key := Partition, acknowledged := false}], _, false}, _} =
        Replay(First),
    {ok, {ok, [], _, false}, _} = Replay(Other),
    {ok, {ok, [], _, false}, _} = Call({s2c_replay_refs, First, 0, 64}),
    {ok, #{event_id := AckId} = Ack} = imboy_journal_s2c_delete:receipt_event(Id, First),
    {ok, {ok, committed, AckId, AckP, 1}, _} = Call({append_s2c_device_ack, Id, First, Ack}),
    {ok, {ok, duplicate, AckId, AckP, 1}, _} = Call({append_s2c_device_ack, Id, First, Ack}),
    {ok, {ok, [#{event_id := Id, acknowledged := true}], _, false}, _} = Replay(First),
    {ok, {ok, [#{event_id := Id, acknowledged := false}], _, false}, _} = Replay(Second),
    {ok, OtherAck} = imboy_journal_s2c_delete:receipt_event(Id, Other),
    {ok, {error, s2c_delivery_denied}, _} = Call({append_s2c_device_ack, Id, Other, OtherAck}),
    {ok, ok, _} = Call({set_lease_fence, {device, Tenant, 12, <<"d-second">>}, 2, revoked}),
    {ok, {error, lease_fence_mismatch}, _} = Replay(Second).

read_partition_page(ServerId, Partition, FromSeq, Limit, Timeout) ->
    Ref = make_ref(),
    Command = {read_partition_page, Partition, FromSeq, Limit, self(), Ref},
    case ra:process_command(ServerId, Command, Timeout) of
        {ok, {ok, read_accepted}, _Leader} ->
            receive
                {imboy_journal_wal_reply, Ref, {ok, Events}} ->
                    {ok, {ok, Events}, ServerId};
                {imboy_journal_wal_reply, Ref, Error} ->
                    {ok, Error, ServerId}
            after Timeout ->
                {timeout, ServerId}
            end;
        Other ->
            Other
    end.

wait_for_snapshot(ServerId, MinimumIndex, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_snapshot_until(ServerId, MinimumIndex, Deadline).

wait_for_snapshot_until(ServerId, MinimumIndex, Deadline) ->
    case ra:member_overview(ServerId, 5000) of
        {ok, #{log := #{snapshot_index := SnapshotIndex}} = Overview, _Leader}
            when is_integer(SnapshotIndex), SnapshotIndex >= MinimumIndex ->
            {ok, Overview};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(100),
                    wait_for_snapshot_until(ServerId, MinimumIndex, Deadline);
                false ->
                    error(release_cursor_snapshot_timeout)
            end
    end.

event(Id, Key, Partition, Payload) ->
    #{
        event_id => Id,
        idempotency_key => Key,
        partition_key => Partition,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => Payload
    }.
