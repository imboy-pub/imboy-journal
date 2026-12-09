-module(imboy_journal_group_auth_tests).
-include_lib("eunit/include/eunit.hrl").

group_commands_require_machine_version_eight_test() ->
    State = imboy_journal_wal_machine:init(#{name => group_auth}),
    Meta = #{machine_version => 7, index => 11, system_time => 1000},
    ?assertEqual(
        {State, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(Meta, {activate_group_cutover, 19, <<"test">>, 1, 42}, State)
    ),
    ?assertEqual(
        {State, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(Meta, {check_group_send, 19, 1, 1, #{}}, State)
    ).

group_authority_is_ordered_test() ->
    Tenant = <<"test-tenant">>,
    Partition = <<"c2g:19">>,
    Session = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    Empty = imboy_journal_wal_machine:init(#{name => group_auth}),
    {Owned, {ok, _}} = apply_at(1000, {activate_group_cutover, 19, Tenant, 1, 42}, Empty),
    {Fenced, {ok, Versions}} = apply_at(1000, {ensure_lease_versions, session, Session}, Owned),
    Proof = Session#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Active = #{version => 1, status => active, muted_until_ms => 0},
    Check = {check_group_send, 19, 1, 1, Proof},
    {Fenced, {error, group_member_version_mismatch}} = apply_at(1000, Check, Fenced),
    {Fenced, {error, invalid_group_member_update}} =
        apply_at(1000, {set_group_member, 19, <<"foreign">>, 1, 101, Active}, Fenced),
    {Members, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 101, Active}, Fenced),
    {Members, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 101, Active}, Members),
    {Members, ok} = apply_at(1000, Check, Members),
    {Members, {error, lease_expired}} = apply_at(2000, Check, Members),
    {Members, {error, group_owner_mismatch}} =
        apply_at(1000, {check_group_send, 19, 2, 1, Proof}, Members),
    {SessionRevoked, ok} = apply_at(1000, {set_lease_fence, {device, Tenant, 101, <<"d">>}, 2, revoked}, Members),
    {SessionRevoked, {error, lease_fence_mismatch}} = apply_at(1000, Check, SessionRevoked),
    Muted = Active#{version => 2, muted_until_ms => 1100},
    {MutedState, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 101, Muted}, Members),
    {MutedState, {error, stale_group_member_version}} =
        apply_at(1000, {set_group_member, 19, Tenant, 1, 101, Active}, MutedState),
    CheckMuted = {check_group_send, 19, 1, 2, Proof},
    {MutedState, {error, group_member_muted}} = apply_at(1099, CheckMuted, MutedState),
    {MutedState, ok} = apply_at(1100, CheckMuted, MutedState),
    {Revoked, ok} = apply_at(1100, {set_group_member, 19, Tenant, 1, 101, Muted#{version => 3, status => revoked}}, MutedState),
    {Revoked, {error, group_member_version_mismatch}} = apply_at(1100, CheckMuted, Revoked),
    {Revoked, {error, authorization_required}} = apply_at(1100, {append, #{partition_key => Partition}}, Revoked).

group_append_pins_recipients_and_retry_test() ->
    Tenant = <<"group-append">>,
    Partition = <<"c2g:19">>,
    Event = #{event_id => <<"group-message">>, idempotency_key => <<"group-request">>,
              partition_key => Partition, schema_version => 1,
              event_type => <<"message.c2g.accepted">>, producer_id => <<"101">>,
              payload => <<"hello">>, recipient_uids => [101, 102]},
    Empty = imboy_journal_wal_machine:init(#{name => group_append}),
    {Empty, {error, authorization_required}} = apply_at(1000, {append, Event}, Empty),
    Activate = {activate_group_cutover, 19, Tenant, 1, 42},
    {Owned, {ok, #{conv_start_seq := 43, journal_start_seq := 1} = Mapping}} =
        apply_at(1000, Activate, Empty),
    {Owned, {ok, Mapping}} = apply_at(1000, Activate, Owned),
    {Owned, {error, cutover_mapping_conflict}} =
        apply_at(1000, {activate_group_cutover, 19, Tenant, 1, 43}, Owned),
    Identity = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    {Sessions, {ok, Versions}} = apply_at(1000, {ensure_lease_versions, session, Identity}, Owned),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {Sender, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 101, Member}, Sessions),
    {Visible, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 102, Member}, Sender),
    Snapshot = {group_send_context, 19, 1, Proof},
    {Visible, {ok, #{member_version := 1, recipient_uids := [101, 102]}}} =
        apply_at(1000, Snapshot, Visible),
    {Visible, {error, lease_expired}} = apply_at(2000, Snapshot, Visible),
    {AfterLeave, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 102,
        Member#{version => 2, status => revoked}}, Visible),
    {AfterLeave, {ok, #{member_version := 1, recipient_uids := [101]}}} =
        apply_at(1000, Snapshot, AfterLeave),
    {AfterLeave, {error, group_recipient_snapshot_mismatch}} =
        apply_at(1000, {append_group, 19, 1, 1, Proof, Event}, AfterLeave),
    ReservedEvent = Event#{idempotency_key => <<"group-leave:forged">>},
    {Visible, {error, authorization_required}} =
        apply_at(1000, {append_group, 19, 1, 1, Proof, ReservedEvent}, Visible),
    Command = {append_group, 19, 1, 1, Proof, Event},
    {Sender, {error, group_recipient_snapshot_mismatch}} = apply_at(1000, Command, Sender),
    {Committed, {ok, committed, <<"group-message">>, Partition, 1}} =
        apply_at(1000, Command, Visible),
    {Changed, ok} = apply_at(1100, {set_group_member, 19, Tenant, 1, 102,
        Member#{version => 2, status => revoked}}, Committed),
    {Changed, {ok, duplicate, <<"group-message">>, Partition, 1}} =
        apply_at(1100, Command, Changed),
    {Changed, {error, idempotency_conflict}} =
        apply_at(1100, {append_group, 19, 1, 1, Proof, Event#{recipient_uids => [101]}}, Changed),
    Ref = make_ref(),
    {Changed, {ok, read_accepted}, [{log, [11], Read}]} =
        apply_at(1100, {read_event, <<"group-message">>, self(), Ref}, Changed),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, ReadEvent}}}] = Read([Command]),
    ?assertEqual(Event#{partition_seq => 1}, ReadEvent),
    Expired = Proof#{expires_at_ms => 1100},
    Delivery = {check_group_delivery_batch, 19, 1, ReadEvent, [Expired, Proof]},
    {Changed, {ok, 43, [{error, lease_expired}, ok]}} = apply_at(1100, Delivery, Changed),
    {Changed, {error, group_delivery_denied}} =
        apply_at(1100, setelement(4, Delivery, ReadEvent#{partition_seq => 2}), Changed),
    ?assertEqual({error, invalid_group_delivery_batch},
        imboy_journal:check_group_delivery_batch(19, 1, ReadEvent, [], 5000)),
    ?assertEqual({error, invalid_group_delivery_batch},
        imboy_journal:check_group_delivery_batch(19, 1, ReadEvent, lists:duplicate(257, Proof), 5000)),
    {Revoked, ok} = apply_at(1100, {set_group_member, 19, Tenant, 1, 101,
        Member#{version => 2, status => revoked}}, Changed),
    {Revoked, {error, group_member_version_mismatch}} = apply_at(1100, Command, Revoked).

baseline_and_owner_install_atomically_test() ->
    Empty = imboy_journal_wal_machine:init(#{name => group_baseline}),
    Tenant = <<"baseline-tenant">>,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Members = #{101 => Member, 102 => Member},
    Cmd = {activate_group_baseline, 19, Tenant, 1, 42, Members},
    {Empty, {error, invalid_group_baseline}} = apply_at(
        1000, {activate_group_baseline, 19, Tenant, 1, 42, #{101 => #{}}}, Empty
    ),
    {Empty, {error, invalid_cutover_mapping}} = apply_at(
        1000, {activate_group_baseline, 19, <<>>, 1, 42, Members}, Empty
    ),
    {Ready, {ok, #{conv_start_seq := 43} = Mapping}} = apply_at(1000, Cmd, Empty),
    {Ready, {ok, Mapping}} = apply_at(1000, Cmd, Ready),
    {Ready, {error, group_baseline_conflict}} = apply_at(
        1000, {activate_group_baseline, 19, Tenant, 1, 42, #{101 => Member}}, Ready
    ),
    {Revoked, ok} = apply_at(1100, {set_group_member, 19, Tenant, 1, 102,
        Member#{version => 2, status => revoked}}, Ready),
    {Revoked, {ok, Mapping}} = apply_at(1100, Cmd, Revoked),
    Identity = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    {Sessions, {ok, Versions}} = apply_at(1100, {ensure_lease_versions, session, Identity}, Revoked),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    {Sessions, {ok, #{member_version := 1, recipient_uids := [101]}}} =
        apply_at(1100, {group_send_context, 19, 1, Proof}, Sessions).

self_leave_is_fenced_by_session_and_member_version_test() ->
    Tenant = <<"group-leave">>,
    Member = #{version => 1, status => active, muted_until_ms => 9000},
    Empty = imboy_journal_wal_machine:init(#{name => group_leave}),
    {Active, {ok, _}} = apply_at(1000,
        {activate_group_baseline, 19, Tenant, 1, 42, #{101 => Member, 102 => Member}}, Empty),
    Identity = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    {Sessions, {ok, Versions}} = apply_at(1000, {ensure_lease_versions, session, Identity}, Active),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    {ok, Event} = imboy_journal_group_auth:leave_event(19, 1, 1, Proof),
    Leave = {leave_group_and_append, 19, 1, 1, Proof, Event},
    Full = Sessions#{max_events => 0},
    {Full, {error, {capacity_exceeded, event_count}}} = apply_at(1000, Leave, Full),
    {Sessions, {error, authorization_required}} = apply_at(1000, {append, Event}, Sessions),
    {Sessions, {error, lease_expired}} = apply_at(2000, Leave, Sessions),
    {Left, {ok, revoked, 2}} = apply_at(1000, Leave, Sessions),
    {Left, {ok, already_revoked, 2}} = apply_at(1000, Leave, Left),
    ?assertEqual(#{<<"c2gctl:19">> => 1}, maps:get(partition_seq, Left)),
    EventId = maps:get(event_id, Event),
    Ref = make_ref(),
    {Left, {ok, read_accepted}, [{log, [11], Decode}]} =
        apply_at(1000, {read_event, EventId, self(), Ref}, Left),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, Replayed}}}] = Decode([Leave]),
    ?assertEqual(Event#{partition_seq => 1}, Replayed),
    {Left, {error, group_member_version_mismatch}} =
        apply_at(1000, {group_send_context, 19, 1, Proof}, Left),
    {Rejoined, ok} = apply_at(1000, {set_group_member, 19, Tenant, 1, 101,
        Member#{version => 3, muted_until_ms => 0}}, Left),
    {Rejoined, {error, group_member_version_mismatch}} = apply_at(1000, Leave, Rejoined),
    {Rejoined, {ok, #{member_version := 3, recipient_uids := [101,102]}}} =
        apply_at(1000, {group_send_context, 19, 1, Proof}, Rejoined).

apply_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(#{machine_version => 9, index => 11, system_time => Time}, Command, State).

group_device_ack_is_bound_to_committed_delivery_and_current_member_test() ->
    Tenant = <<"receipt-tenant">>,
    Group = 23,
    Epoch = 1,
    Original = #{event_id => <<"group-original">>, idempotency_key => <<"group-original">>,
        partition_key => <<"c2g:23">>, schema_version => 1, event_type => <<"message.c2g.accepted">>,
        producer_id => <<"101">>, payload => <<"opaque group message">>, recipient_uids => [101, 102]},
    Empty = imboy_journal_wal_machine:init(#{name => device_group_receipt,
        required_consumers => [<<"test-projector">>]}),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {Owned, {ok, _}} = apply_receipt_at(1000,
        {activate_group_baseline, Group, Tenant, Epoch, 0, #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {ReceiverReady, Receiver} = receipt_proof(Tenant, 102, <<"recipient-a">>, SenderReady),
    {Ready, ReceiverB} = receipt_proof(Tenant, 102, <<"recipient-b">>, ReceiverReady),
    Target = Original#{partition_seq => 1},
    {ok, Receipt} = imboy_journal_group_auth:receipt_event(Group, Epoch, Target, Receiver),
    Command = {append_group_device_ack, Group, Epoch, Target, Receiver, Receipt},
    {Ready, {error, authorization_required}} = apply_receipt_at(1000, {append, Receipt}, Ready),
    {Ready, {error, group_delivery_denied}} = apply_receipt_at(1000, Command, Ready),

    {Sent, {ok, committed, _, <<"c2g:23">>, 1}} = apply_receipt_at(1000,
        {append_group, Group, Epoch, 1, Sender, Original}, Ready),
    {Sent, {error, group_delivery_denied}} = apply_receipt_at(1000,
        {append_group_device_ack, Group, Epoch, Target#{payload => <<"forged">>}, Receiver, Receipt}, Sent),
    {Sent, {error, invalid_group_device_ack}} = apply_receipt_at(1000,
        {append_group_device_ack, Group, Epoch, Target, Receiver, Receipt#{payload => <<"other">>}}, Sent),
    {Sent, {error, lease_expired}} = apply_receipt_at(2000, Command, Sent),
    ReceiptId = maps:get(event_id, Receipt),
    {Acked, {ok, committed, ReceiptId, <<"c2gack:23">>, 1}} = apply_receipt_at(1000, Command, Sent),
    {Acked, {ok, duplicate, ReceiptId, <<"c2gack:23">>, 1}} = apply_receipt_at(1000, Command, Acked),
    {Acked, {ok, acknowledged, 1}} = apply_receipt_at(1000,
        {check_group_replay, Group, Epoch, Target, Receiver}, Acked),
    {Acked, {ok, pending, 1}} = apply_receipt_at(1000,
        {check_group_replay, Group, Epoch, Target, ReceiverB}, Acked),
    Ref = make_ref(),
    {Acked, {ok, read_accepted}, [{log, [23], Read}]} =
        apply_receipt_at(1000, {read_event, ReceiptId, self(), Ref}, Acked),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, Stored}}}] = Read([Command]),
    ?assertEqual(Receipt#{partition_seq => 1}, Stored),

    {ok, ReceiptB} = imboy_journal_group_auth:receipt_event(Group, Epoch, Target, ReceiverB),
    ReceiptIdB = maps:get(event_id, ReceiptB),
    ?assertNotEqual(ReceiptId, ReceiptIdB),
    {Both, {ok, committed, ReceiptIdB, <<"c2gack:23">>, 2}} = apply_receipt_at(1000,
        {append_group_device_ack, Group, Epoch, Target, ReceiverB, ReceiptB}, Acked),
    {Projected, {ok, checkpointed, 2}, _} = apply_receipt_at(1040,
        {checkpoint, <<"test-projector">>, <<"c2gack:23">>, 2}, Both),
    {Projected, {ok, acknowledged, 1}} = apply_receipt_at(1040,
        {check_group_replay, Group, Epoch, Target, Receiver}, Projected),
    {Revoked, ok} = apply_receipt_at(1050,
        {set_group_member, Group, Tenant, Epoch, 102, Member#{version => 2, status => revoked}}, Projected),
    {Revoked, {error, group_delivery_denied}} = apply_receipt_at(1050, Command, Revoked),
    {Rejoined, ok} = apply_receipt_at(1060,
        {set_group_member, Group, Tenant, Epoch, 102, Member#{version => 3}}, Revoked),
    {Both, {ok, [{23, 1, 1, 1}]}} = apply_receipt_at(1040,
        {group_replay_ranges, Receiver}, Both),
    {Revoked, {ok, []}} = apply_receipt_at(1050, {group_replay_ranges, Receiver}, Revoked),
    {Rejoined, {ok, []}} = apply_receipt_at(1060, {group_replay_ranges, Receiver}, Rejoined),
    {Rejoined, {error, group_delivery_denied}} = apply_receipt_at(1060, Command, Rejoined),
    {Rejoined, {error, group_delivery_denied}} = apply_receipt_at(1060,
        {check_group_delivery, Group, Epoch, Target, Receiver}, Rejoined),
    {Rejoined, {error, group_delivery_denied}} = apply_receipt_at(1060,
        {check_group_replay, Group, Epoch, Target, Receiver}, Rejoined),
    New = Original#{event_id => <<"group-new">>, idempotency_key => <<"group-new">>},
    {NewSent, {ok, committed, _, <<"c2g:23">>, 2}} = apply_receipt_at(1070,
        {append_group, Group, Epoch, 1, Sender, New}, Rejoined),
    {NewSent, {ok, [{23, 1, 2, 2}]}} = apply_receipt_at(1070,
        {group_replay_ranges, Receiver}, NewSent),
    {NewSent, ok} = apply_receipt_at(1071,
        {set_group_member, Group, Tenant, Epoch, 102, Member#{version => 3}}, NewSent),
    NewTarget = New#{partition_seq => 2},
    {ok, NewReceipt} = imboy_journal_group_auth:receipt_event(Group, Epoch, NewTarget, Receiver),
    {NewAcked, {ok, committed, _, <<"c2gack:23">>, 3}} = apply_receipt_at(1072,
        {append_group_device_ack, Group, Epoch, NewTarget, Receiver, NewReceipt}, NewSent),
    Cp = {checkpoint, <<"test-projector">>, <<"c2g:23">>, 2},
    {Held, {ok, checkpointed, 2}, []} = apply_receipt_at(1073, Cp, NewAcked),
    ?assertEqual(2, imboy_journal_wal_machine:query_checkpoint(<<"test-projector">>, <<"c2g:23">>, Held)),
    ?assertMatch([_, _], imboy_journal_wal_machine:query_partition_metadata(<<"c2g:23">>, 1, 2, Held)),
    %% The projector checkpoint must not free occupied replay capacity early.
    AtCap = Held#{max_events => maps:get(pending_count, Held)},
    Extra = Original#{event_id => <<"group-extra">>, idempotency_key => <<"group-extra">>},
    {AtCap, {error, {capacity_exceeded, event_count}}} = apply_receipt_at(1074,
        {append_group, Group, Epoch, 1, Sender, Extra}, AtCap),
    Sweep = {reclaim_expired_group, <<"c2g:23">>},
    ?assertEqual([], imboy_journal_wal_machine:tick(3600999, Held)),
    ?assertEqual([{append, Sweep, noreply}], imboy_journal_wal_machine:tick(3601000, Held)),
    {Held, ok} = apply_receipt_at(3600999, Sweep, Held),
    {Half, ok, _} = apply_receipt_at(3601000, Sweep, Held),
    ?assertMatch([#{partition_seq := 2}], imboy_journal_wal_machine:query_partition_metadata(<<"c2g:23">>, 2, 1, Half)),
    ?assertEqual([], imboy_journal_wal_machine:tick(3601069, Half)),
    {Expired, ok, _} = apply_receipt_at(3601070, Sweep, Half),
    ?assertEqual([], imboy_journal_wal_machine:tick(3601071, Expired)),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(<<"group-new">>, Expired)).

receipt_proof(Tenant, Actor, Did, State) ->
    Identity = #{tenant => Tenant, actor => Actor, device => Did, session => Did},
    {Next, {ok, Versions}} = apply_receipt_at(1000, {ensure_lease_versions, session, Identity}, State),
    {Next, Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions}}.

apply_receipt_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(#{machine_version => 23, index => 23, system_time => Time}, Command, State).

group_action_authority_survives_body_reclamation_test() ->
    Group = 49,
    Epoch = 1,
    Tenant = <<"action-tenant">>,
    Partition = <<"c2g:49">>,
    Target = <<"original">>,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => action_group, required_consumers => [<<"pg">>]}),
    {Owned, {ok, _}} = action_at(1000,
        {activate_group_baseline, Group, Tenant, Epoch, 0, #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Receiver} = receipt_proof(Tenant, 102, <<"recipient">>, SenderReady),
    Original = #{event_id => Target, idempotency_key => Target, partition_key => Partition,
        schema_version => 1, event_type => <<"message.c2g.accepted">>,
        producer_id => <<"101">>, payload => <<"body">>, recipient_uids => [101, 102]},
    {Sent, {ok, committed, Target, Partition, 1}} = action_at(1000,
        {append_group, Group, Epoch, 1, Sender, Original}, Ready),
    Read = #{kind => read, target => Target, id => <<"read">>, window_ms => 0, content => <<>>,
             target_msg_id => <<"m-1">>},
    {ok, ReadEvent} = imboy_journal_group_auth:action_event(Group, Epoch, Read, Receiver),
    {Sent, {error, authorization_required}} = action_at(1001, {append, ReadEvent}, Sent),
    {Seen, {ok, committed, _, <<"c2gact:49">>, 1}} = send_action(1001, Group, Read, Receiver, Sent),
    {Seen, {ok, duplicate, _, <<"c2gact:49">>, 1}} = send_action(1002, Group, Read, Receiver, Seen),
    Edit = #{kind => edit, target => Target, id => <<"edit">>, window_ms => 86400000, content => <<"new">>,
              target_msg_id => <<"m-1">>},
    {Seen, {error, group_action_denied}} = send_action(1003, Group, Edit, Receiver, Seen),
    Revoke = #{kind => revoke, target => Target, id => <<"revoke">>, window_ms => 120000, content => <<>>,
                target_msg_id => <<"m-1">>},
    {Revoked, {ok, committed, _, _, 2}} = send_action(1003, Group, Revoke, Sender, Seen),
    {Revoked, {error, group_action_target_unavailable}} = send_action(1004, Group, Edit, Sender, Revoked),
    {Projected, {ok, checkpointed, 1}, []} = action_at(1004, {checkpoint, <<"pg">>, Partition, 1}, Seen),
    {Reclaimed, ok, _} = action_at(3601000, {reclaim_expired_group, Partition}, Projected),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(Target, Reclaimed)),
    Fresh = Sender#{issued_at_ms => 3601000, expires_at_ms => 3603000},
    {Reclaimed, {error, group_action_window_expired}} = send_action(3601001, Group, Revoke, Fresh, Reclaimed),
    {Edited, {ok, committed, _, <<"c2gact:49">>, 2}} = send_action(3601001, Group, Edit, Fresh, Reclaimed),
    {Edited, {error, idempotency_conflict}} =
        send_action(3601002, Group, Edit#{content => <<"other">>}, Fresh, Edited),
    NextDay = Fresh#{issued_at_ms => 86401000, expires_at_ms => 86403000},
    {Edited, {error, group_action_window_expired}} =
        send_action(86401001, Group, Edit#{id => <<"next-day">>}, NextDay, Edited),
    {Removed, ok} = action_at(3601002,
        {set_group_member, Group, Tenant, Epoch, 101, Member#{version => 2, status => revoked}}, Edited),
    {Rejoined, ok} = action_at(3601003,
        {set_group_member, Group, Tenant, Epoch, 101, Member#{version => 3}}, Removed),
    {Rejoined, {error, group_action_target_unavailable}} =
        send_action(3601004, Group, Edit#{id => <<"rejoined">>}, Fresh, Rejoined).

send_action(Time, Group, Request, Proof, State) ->
    {ok, Event} = imboy_journal_group_auth:action_event(Group, 1, Request, Proof),
    action_at(Time, {append_group_action, Group, 1, Request, Proof, Event}, State).

action_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(#{machine_version => 24, index => 24, system_time => Time}, Command, State).

group_action_recipients_are_generation_scoped_test() ->
    Tenant = <<"action-fanout">>,
    Session = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    Empty = imboy_journal_wal_machine:init(#{name => action_fanout}),
    {Owned, {ok, _}} = action_at(1000, {activate_group_cutover, 31, Tenant, 1, 42}, Empty),
    {Fenced, {ok, Versions}} = action_at(1000, {ensure_lease_versions, session, Session}, Owned),
    Proof = Session#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Active = #{version => 1, status => active, muted_until_ms => 0},
    {M1, ok} = action_at(1000, {set_group_member, 31, Tenant, 1, 101, Active}, Fenced),
    {M2, ok} = action_at(1000, {set_group_member, 31, Tenant, 1, 102, Active}, M1),
    {M3, ok} = action_at(1000, {set_group_member, 31, Tenant, 1, 103, Active}, M2),
    Query = {group_action_recipients, 31, 1, Proof},
    {M3, {ok, [101, 102, 103]}} = v25_at(1000, Query, M3),
    %% A member of the same generation that is already revoked cannot enumerate
    %% the group, even with a lease issued while it was still active.
    RevokedSession = Session#{actor => 103},
    {M3b, {ok, RevokedVersions}} =
        v25_at(1000, {ensure_lease_versions, session, RevokedSession}, M3),
    RevokedProof = RevokedSession#{
        aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => RevokedVersions
    },
    {M4, ok} =
        v25_at(1000, {set_group_member, 31, Tenant, 1, 103, Active#{status => revoked, version => 2}}, M3b),
    {M4, {ok, [101, 102]}} = v25_at(1000, Query, M4),
    {M4, {error, group_action_denied}} =
        v25_at(1000, {group_action_recipients, 31, 1, RevokedProof}, M4),
    %% Another generation of the same group is not readable.
    {M4, {error, group_owner_mismatch}} =
        v25_at(1000, {group_action_recipients, 31, 2, Proof}, M4),
    AskerM4 = M4,
    %% The command did not exist before machine version 25.
    V24 = #{machine_version => 24, index => 24, system_time => 1000},
    ?assertEqual(
        {AskerM4, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(V24, Query, AskerM4)
    ).

v25_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(#{machine_version => 25, index => 25, system_time => Time}, Command, State).

v26_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(#{machine_version => 26, index => 26, system_time => Time}, Command, State).

%% The action lane owns its own sequence, so it needs its own replay ranges and
%% its own replay gate. Reusing the message lane would compare a `c2gact:` position
%% against a `c2g:` generation floor, which denies fresh actions as soon as the
%% message log has moved on.
c2g_action_replay_is_generation_scoped_test() ->
    Group = 61,
    Epoch = 1,
    Tenant = <<"action-replay">>,
    Partition = <<"c2gact:61">>,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => action_replay, required_consumers => [<<"pg">>]}),
    {Owned, {ok, _}} = action_at(1000,
        {activate_group_baseline, Group, Tenant, Epoch, 0, #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Receiver} = receipt_proof(Tenant, 102, <<"receiver">>, SenderReady),
    Original = #{event_id => <<"original">>, idempotency_key => <<"original">>,
        partition_key => <<"c2g:61">>, schema_version => 1,
        event_type => <<"message.c2g.accepted">>, producer_id => <<"101">>,
        payload => <<"body">>, recipient_uids => [101, 102]},
    {Sent, {ok, committed, _, <<"c2g:61">>, 1}} = action_at(1000,
        {append_group, Group, Epoch, 1, Sender, Original}, Ready),
    Read = #{kind => read, target => <<"original">>, id => <<"read">>, window_ms => 0,
             content => <<>>, target_msg_id => <<"m-1">>},
    %% Appended at v26 so the retention stamp applies: without it the body is
    %% reclaimable as soon as the projector checkpoints, and the offline page can
    %% never return the action.
    {Seen, {ok, committed, ActionId, Partition, 1}} =
        send_action_v26(1000, Group, Epoch, Read, Receiver, Sent),
    {ok, Stored} = imboy_journal_wal_machine:query_event_metadata(ActionId, Seen),
    ?assertEqual(1000 + 3600000, maps:get(group_replay_until_ms, Stored)),
    Ranges = {group_action_replay_ranges, Receiver},
    {Seen, {ok, [{Group, Epoch, 1, 1}]}} = v26_at(1001, Ranges, Seen),
    Check = {check_group_action_replay, Group, Epoch, Stored, Receiver},
    {Seen, {ok, pending, 1}} = v26_at(1001, Check, Seen),
    %% Confirm the action from the replaying device, exactly like a message.
    {ok, Receipt} = imboy_journal_group_auth:receipt_event(Group, Epoch, Stored, Receiver),
    {Acked, {ok, committed, _, <<"c2gack:61">>, 1}} =
        v26_at(1002, {append_group_device_ack, Group, Epoch, Stored, Receiver, Receipt}, Seen),
    {Acked, {ok, acknowledged, 1}} = v26_at(1002, Check, Acked),
    %% A non-member sees no action page, and its own replay of somebody else's
    %% action is denied rather than silently empty.
    {OutsiderReady, Outsider} = receipt_proof(Tenant, 103, <<"outsider">>, Acked),
    {OutsiderReady, {ok, []}} = v26_at(1003, {group_action_replay_ranges, Outsider}, OutsiderReady),
    {OutsiderReady, {error, group_action_denied}} =
        v26_at(1003, {check_group_action_replay, Group, Epoch, Stored, Outsider}, OutsiderReady),
    %% The generation is part of the gate: another epoch is not the same log.
    {Acked, {error, group_owner_mismatch}} =
        v26_at(1003, {check_group_action_replay, Group, 2, Stored, Receiver}, Acked),
    %% A message event is not an action event.
    {ok, MessageStored} = imboy_journal_wal_machine:query_event_metadata(<<"original">>, Acked),
    {Acked, {error, group_delivery_denied}} =
        v26_at(1003, {check_group_action_replay, Group, Epoch, MessageStored, Receiver}, Acked),
    %% The commands did not exist before machine version 26.
    V25 = #{machine_version => 25, index => 25, system_time => 1004},
    ?assertEqual(
        {Acked, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(V25, Ranges, Acked)
    ).

send_action_v26(Time, Group, Epoch, Request, Proof, State) ->
    {ok, Event} = imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof),
    v26_at(Time, {append_group_action, Group, Epoch, Request, Proof, Event}, State).

%% Bounded retention is what makes the offline action page non-empty: a projected
%% but unexpired action must survive reclamation, and be released afterwards.
c2g_action_replay_survives_projection_checkpoint_test() ->
    Group = 62,
    Epoch = 1,
    Tenant = <<"action-retention">>,
    Partition = <<"c2gact:62">>,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => action_retention, required_consumers => [<<"pg">>]}),
    {Owned, {ok, _}} = action_at(1000,
        {activate_group_baseline, Group, Tenant, Epoch, 0, #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Receiver} = receipt_proof(Tenant, 102, <<"receiver">>, SenderReady),
    Original = #{event_id => <<"original">>, idempotency_key => <<"original">>,
        partition_key => <<"c2g:62">>, schema_version => 1,
        event_type => <<"message.c2g.accepted">>, producer_id => <<"101">>,
        payload => <<"body">>, recipient_uids => [101, 102]},
    {Sent, {ok, committed, _, _, 1}} =
        action_at(1000, {append_group, Group, Epoch, 1, Sender, Original}, Ready),
    Read = #{kind => read, target => <<"original">>, id => <<"read">>, window_ms => 0,
             content => <<>>, target_msg_id => <<"m-1">>},
    {Seen, {ok, committed, ActionId, Partition, 1}} =
        send_action_v26(1000, Group, Epoch, Read, Receiver, Sent),
    %% The projector acknowledges the action: reclamation is now driven by the
    %% retention stamp instead of the checkpoint alone.
    {Projected, {ok, checkpointed, 1}, []} =
        v26_at(1001, {checkpoint, <<"pg">>, Partition, 1}, Seen),
    ?assertMatch({ok, _}, imboy_journal_wal_machine:query_event_metadata(ActionId, Projected)),
    ?assertEqual([], imboy_journal_wal_machine:tick(1800000, Projected)),
    {Held, ok} = v26_at(1800000, {reclaim_expired_group, Partition}, Projected),
    ?assertMatch({ok, _}, imboy_journal_wal_machine:query_event_metadata(ActionId, Held)),
    %% Past the window the body is released and the range collapses.
    ?assertEqual(
        [{append, {reclaim_expired_group, Partition}, noreply}],
        imboy_journal_wal_machine:tick(1000 + 3600000, Held)
    ),
    {Expired, ok, _} = v26_at(1000 + 3600000, {reclaim_expired_group, Partition}, Held),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(ActionId, Expired)),
    LiveReceiver = Receiver#{issued_at_ms => 1000 + 3600000, expires_at_ms => 1000 + 3603000},
    {Expired, {ok, []}} = v26_at(1000 + 3600001, {group_action_replay_ranges, LiveReceiver}, Expired).

v27_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(
        #{machine_version => 27, index => 27, system_time => Time}, Command, State
    ).

v28_at(Time, Command, State) ->
    imboy_journal_wal_machine:apply(
        #{machine_version => 28, index => 28, system_time => Time}, Command, State
    ).

send_action_v28(Time, Group, Epoch, Request, Proof, State) ->
    {ok, Event} = imboy_journal_group_auth:action_event(Group, Epoch, Request, Proof),
    v28_at(Time, {append_group_action, Group, Epoch, Request, Proof, Event}, State).

event_conv_seq(Id, State) ->
    {ok, Stored} = imboy_journal_wal_machine:query_event_metadata(Id, State),
    maps:get(conv_seq, Stored).

conv_seq_message(Id) ->
    #{
        event_id => Id,
        idempotency_key => Id,
        partition_key => <<"c2g:71">>,
        schema_version => 1,
        event_type => <<"message.c2g.accepted">>,
        producer_id => <<"101">>,
        payload => <<"body">>,
        recipient_uids => [101, 102]
    }.

%% PG30-C2G-CONV-SEQ: one conversation counter per group is consumed by both the
%% message lane and the action lane. Two allocators over the same conversation
%% collide as soon as an action lands between two messages, which is exactly the
%% position the client needs in order to apply the edit/revoke it replays.
c2g_action_shares_the_conversation_sequence_test() ->
    Group = 71,
    Epoch = 1,
    Tenant = <<"conv-seq">>,
    HighWater = 42,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => conv_seq}),
    {Owned, {ok, _}} = v28_at(
        1000, {activate_group_baseline, Group, Tenant, Epoch, HighWater,
            #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Receiver} = receipt_proof(Tenant, 102, <<"receiver">>, SenderReady),
    {M1, {ok, committed, _, _, 1}} =
        v28_at(1000, {append_group, Group, Epoch, 1, Sender, conv_seq_message(<<"m1">>)}, Ready),
    {M2, {ok, committed, _, _, 2}} =
        v28_at(1000, {append_group, Group, Epoch, 1, Sender, conv_seq_message(<<"m2">>)}, M1),
    ?assertEqual(HighWater + 1, event_conv_seq(<<"m1">>, M1)),
    ?assertEqual(HighWater + 2, event_conv_seq(<<"m2">>, M2)),
    Read =
        #{kind => read, target => <<"m2">>, id => <<"read">>, window_ms => 0,
            content => <<>>, target_msg_id => <<"m-2">>},
    {A1, {ok, committed, ActionId, <<"c2gact:71">>, 1}} =
        send_action_v28(1001, Group, Epoch, Read, Receiver, M2),
    ?assertEqual(HighWater + 3, event_conv_seq(ActionId, A1)),
    %% The message appended after the action must not reuse its position.
    {M3, {ok, committed, _, _, 3}} =
        v28_at(1002, {append_group, Group, Epoch, 1, Sender, conv_seq_message(<<"m3">>)}, A1),
    ?assertEqual(HighWater + 4, event_conv_seq(<<"m3">>, M3)),
    %% And the counter keeps moving for a second action.
    Revoke =
        #{kind => revoke, target => <<"m3">>, id => <<"revoke">>, window_ms => 120000,
            content => <<>>, target_msg_id => <<"m-3">>},
    {A2, {ok, committed, Action2, <<"c2gact:71">>, 2}} =
        send_action_v28(1003, Group, Epoch, Revoke, Sender, M3),
    ?assertEqual(HighWater + 5, event_conv_seq(Action2, A2)).

%% An upgraded snapshot carries no counter. Rebuilding it from what the message
%% lane already consumed is what stops the first post-upgrade action from
%% reusing a position that a projected message already owns.
c2g_conversation_counter_backfills_on_upgrade_test() ->
    Group = 71,
    Epoch = 1,
    Tenant = <<"conv-seq-upgrade">>,
    HighWater = 42,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => conv_seq_upgrade}),
    {Owned, {ok, _}} = v27_at(
        1000, {activate_group_baseline, Group, Tenant, Epoch, HighWater,
            #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Receiver} = receipt_proof(Tenant, 102, <<"receiver">>, SenderReady),
    {M1, {ok, committed, _, _, 1}} =
        v27_at(1000, {append_group, Group, Epoch, 1, Sender, conv_seq_message(<<"m1">>)}, Ready),
    {M2, {ok, committed, _, _, 2}} =
        v27_at(1000, {append_group, Group, Epoch, 1, Sender, conv_seq_message(<<"m2">>)}, M1),
    %% v27 knew nothing about the counter, so the messages carry no position.
    {ok, PreUpgrade} = imboy_journal_wal_machine:query_event_metadata(<<"m1">>, M2),
    ?assertEqual(false, maps:is_key(conv_seq, PreUpgrade)),
    {Upgraded, ok} = v28_at(1001, {machine_version, 27, 28}, M2),
    Read =
        #{kind => read, target => <<"m2">>, id => <<"read">>, window_ms => 0,
            content => <<>>, target_msg_id => <<"m-2">>},
    {A1, {ok, committed, ActionId, <<"c2gact:71">>, 1}} =
        send_action_v28(1001, Group, Epoch, Read, Receiver, Upgraded),
    ?assertEqual(HighWater + 3, event_conv_seq(ActionId, A1)).
