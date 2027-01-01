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
    {ok, ReadEvent} = imboy_journal_group_auth:action_event(Group, Epoch, Read, Receiver),
    Ref = make_ref(),
    {A1, {ok, read_accepted}, [{log, [28], ReadPage}]} =
        v28_at(1002, {read_partition_page, <<"c2gact:71">>, 1, 1, self(), Ref}, A1),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [Projected]}}}] =
        ReadPage([{append_group_action, Group, Epoch, Read, Receiver, ReadEvent}]),
    ?assertEqual(
        ReadEvent#{partition_seq => 1, conv_seq => HighWater + 3, accepted_at_ms => 1001},
        Projected
    ),
    %% The message appended after the action must not reuse its position.
    SequencedAppend = {append_group_with_sequence, Group, Epoch, 1, Sender, conv_seq_message(<<"m3">>)},
    V42 = #{machine_version => 42, index => 29, system_time => 1002},
    {M3, {ok, committed, _, _, 3, SentSeq}} = imboy_journal_wal_machine:apply(V42, SequencedAppend, A1),
    ?assertEqual(HighWater + 4, SentSeq),
    {M3, {ok, duplicate, _, _, 3, SentSeq}} = imboy_journal_wal_machine:apply(V42, SequencedAppend, M3),
    ?assertEqual(HighWater + 4, event_conv_seq(<<"m3">>, M3)),
    MessageRef = make_ref(),
    {M3, {ok, read_accepted}, [{log, [29], ReadMessage}]} =
        imboy_journal_wal_machine:apply(V42, {read_partition_page, <<"c2g:71">>, 3, 1, self(), MessageRef}, M3),
    [{send_msg, _, {imboy_journal_wal_reply, MessageRef, {ok, [Delivery]}}}] = ReadMessage([SequencedAppend]),
    ?assertEqual(SentSeq, maps:get(conv_seq, Delivery)),
    {M3, {ok, DeliverySeq}} = imboy_journal_wal_machine:apply(
        V42, {check_group_delivery, Group, Epoch, Delivery#{conv_seq := 999}, Receiver}, M3),
    ?assertEqual(HighWater + 4, DeliverySeq),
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

group_dissolution_commits_retirement_and_notice_together_test() ->
    Tenant = <<"dissolve-tenant">>,
    Group = 99, Epoch = 3, Actor = 101,
    Partition = <<"c2g:99">>,
    Control = <<"c2gctl:99">>,
    Meta = #{machine_version => 33, index => 11, system_time => 1000},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Empty = imboy_journal_wal_machine:init(#{name => dissolve_qa, max_events => 1}),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Activate = {activate_group_baseline, Group, Tenant, Epoch, 0, #{Actor => Member}},
    {Active, {ok, _}} = Apply(Activate, Empty),
    {ok, #{event_id := Id} = Event} = imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor),
    Command = {dissolve_group, Tenant, Group, Epoch, Actor, Event},
    {Active, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version => 32}, Command, Active),
    {Active, {error, authorization_required}} = Apply({append, Event}, Active),
    {ok, Foreign} = imboy_journal_group_auth:dissolve_event(<<"foreign">>, Group, Epoch, Actor),
    {Active, {error, group_owner_mismatch}} =
        Apply({dissolve_group, <<"foreign">>, Group, Epoch, Actor, Foreign}, Active),
    {Retired, {ok, committed, Id, Control, 1}} = Apply(Command, Active),
    {Retired, {ok, {retired, Epoch}}} = Apply({partition_owner, Partition}, Retired),
    {Retired, {ok, duplicate, Id, Control, 1}} = Apply(Command, Retired),
    {ok, Other} = imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor + 1),
    {Retired, {error, idempotency_conflict}} =
        Apply({dissolve_group, Tenant, Group, Epoch, Actor + 1, Other}, Retired),
    Ordinary = Event#{event_id => <<"capacity">>, idempotency_key => <<"capacity">>,
        event_type => <<"ordinary">>, partition_key => <<"ordinary">>},
    {Full, {ok, committed, _, _, _}} = Apply({append, Ordinary}, Active),
    {Full, {error, {capacity_exceeded, event_count}}} = Apply(Command, Full),
    {Full, {ok, {active, Epoch}}} = Apply({partition_owner, Partition}, Full).


group_dissolution_batch_rolls_back_on_notice_capacity_test() ->
    Tenant = <<"dissolve-tenant">>, Group = 99, Epoch = 3, Actor = 101,
    Partition = <<"c2g:99">>,
    Meta = #{machine_version => 36, index => 11, system_time => 1000},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Empty = imboy_journal_wal_machine:init(#{name => dissolve_qa, max_events => 2}),
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {Active, {ok, _}} = Apply(
        {activate_group_baseline, Group, Tenant, Epoch, 0, #{Actor => Member, 102 => Member}}, Empty),
    {ok, #{event_id := Id} = OldEvent} = imboy_journal_group_auth:dissolve_event(Tenant, Group, Epoch, Actor),
    Event = OldEvent#{schema_version := 2},
    Notices = imboy_journal_group_auth:dissolve_notices(Tenant, Group, Epoch, Actor, Id, [101, 102]),
    Index = imboy_journal_group_auth:group_notice_index(Notices),
    Batch = {dissolve_group_with_notices, Tenant, Group, Epoch, Actor, Event, Index},
    {Active, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version => 35}, Batch, Active),
    {Active, {error, {capacity_exceeded, event_count}}} = Apply(Batch, Active),
    {Active, {ok, {active, Epoch}}} = Apply({partition_owner, Partition}, Active),
    {Retired, {ok, committed, Id, _, 1}} = imboy_journal_wal_machine:apply(
        Meta#{machine_version => 35}, {dissolve_group, Tenant, Group, Epoch, Actor, OldEvent}, Active),
    {Retired, {ok, duplicate, Id, _, 1}} = Apply(
        {dissolve_group_with_notices, Tenant, Group, Epoch, Actor, Event, #{}}, Retired).


group_control_preflight_uses_effective_machine_version_test() ->
    State = imboy_journal_wal_machine:init(#{name => group_control_preflight}),
    Meta = #{machine_version => 35, index => 11, system_time => 1000},
    {State, {error, unsupported_command}} = imboy_journal_wal_machine:apply(Meta, group_control_ready, State),
    {State, {ok, 36}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 36}, group_control_ready, State).

c2g_read_batch_preserves_exact_targets_and_member_version_test() ->
    Group = 71,
    Epoch = 1,
    Tenant = <<"batch-read">>,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    At = fun(V, Cmd, State) ->
        imboy_journal_wal_machine:apply(#{machine_version => V, index => 40, system_time => 1001},
            Cmd, State)
    end,
    Empty = imboy_journal_wal_machine:init(#{name => batch_read}),
    {Owned, {ok, _}} = At(40, {activate_group_baseline, Group, Tenant, Epoch, 0,
        #{101 => Member, 102 => Member}}, Empty),
    {SenderReady, Sender} = receipt_proof(Tenant, 101, <<"sender">>, Owned),
    {Ready, Reader} = receipt_proof(Tenant, 102, <<"reader">>, SenderReady),
    Target = fun(Id) -> <<"c2g:", (binary:encode_hex(crypto:hash(sha256, Id)))/binary>> end,
    {M1, {ok, committed, _, _, 1}} = At(40, {append_group, Group, Epoch, 1, Sender,
        conv_seq_message(Target(<<"first">>))}, Ready),
    {M2, {ok, committed, _, _, 2}} = At(40, {append_group, Group, Epoch, 1, Sender,
        conv_seq_message(Target(<<"last">>))}, M1),
    Read = #{id => <<"request">>, kind => read, target => Target(<<"last">>),
        target_msg_id => <<"last">>, content => <<>>, window_ms => 0,
        read_msg_ids => [<<"first">>, <<"last">>], member_version => 1},
    Build = fun(Request) ->
        {ok, Event} = imboy_journal_group_auth:action_event(Group, Epoch, Request, Reader),
        {append_group_action, Group, Epoch, Request, Reader, Event}
    end,
    Cmd = Build(Read),
    {M2, {error, unsupported_machine_version}} = At(39, Cmd, M2),
    {M2, {error, group_action_denied}} = At(40, Build(Read#{member_version => 3}), M2),
    {M2, {error, group_action_denied}} =
        At(40, Build(Read#{read_msg_ids => [<<"missing">>, <<"last">>]}), M2),
    {Accepted, {ok, committed, EventId, <<"c2gact:71">>, 1}} = At(40, Cmd, M2),
    {Accepted, {ok, duplicate, EventId, <<"c2gact:71">>, 1}} = At(40, Cmd, Accepted),
    Ref = make_ref(),
    {Accepted, {ok, read_accepted}, [{log, [40], Replay}]} =
        At(40, {read_partition_page, <<"c2gact:71">>, 1, 1, self(), Ref}, Accepted),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [Stored]}}}] = Replay([Cmd]),
    ?assertEqual(2, maps:get(schema_version, Stored)),
    ?assertEqual({Group, Epoch, 102, Read}, binary_to_term(maps:get(payload, Stored), [safe])),
    {Accepted, {ok, pending, 1}} =
        At(40, {check_group_action_replay, Group, Epoch, Stored, Reader}, Accepted),
    {Accepted, {error, group_delivery_denied}} =
        At(40, {check_group_action_replay, Group, Epoch, Stored, Sender}, Accepted),
    {ok, Ack} = imboy_journal_group_auth:receipt_event(Group, Epoch, Stored, Reader),
    Token = <<"archive-read-batch-0001">>,
    {Held, ok} = At(42, {hold_group_parent_authority, Tenant, Group, Epoch, 1, Token}, Accepted),
    Grants = #{101 => {1, 5000, read_only}, 102 => {1, 5000, read_only}},
    {Archived, ok} = At(42, {publish_group_parent_authority, Tenant, Group, Epoch, 1, Token, Grants}, Held),
    {Archived, {ok, [{Group, Epoch, 1, 2}]}} = At(42, {group_replay_ranges, Reader}, Archived),
    {Archived, {ok, [{Group, Epoch, 1, 1}]}} = At(42, {group_action_replay_ranges, Reader}, Archived),
    {Archived, {error, group_parent_read_only}} = At(42, Build(Read#{id => <<"new-read">>}), Archived),
    lists:foreach(fun({Kind, Content, Window}) ->
        Req = #{id => atom_to_binary(Kind), kind => Kind, target => Target(<<"last">>),
            target_msg_id => <<"last">>, content => Content, window_ms => Window},
        {ok, Event} = imboy_journal_group_auth:action_event(Group, Epoch, Req, Sender),
        {Archived, {error, group_parent_read_only}} =
            At(42, {append_group_action, Group, Epoch, Req, Sender, Event}, Archived)
    end, [{edit, <<"edited">>, 86400000}, {revoke, <<>>, 120000}]),
    {Archived, {error, lease_expired}} =
        At(42, {append_group_device_ack, Group, Epoch, Stored, Reader#{expires_at_ms := 1001}, Ack}, Archived),
    {Acked, {ok, committed, _, _, 1}} =
        At(42, {append_group_device_ack, Group, Epoch, Stored, Reader, Ack}, Archived),
    {Acked, {ok, acknowledged, 1}} =
        At(42, {check_group_action_replay, Group, Epoch, Stored, Reader}, Acked),
    RevokeToken = <<"archive-read-batch-0002">>,
    {RevokeHeld, ok} = At(42, {hold_group_parent_authority, Tenant, Group, Epoch, 2, RevokeToken}, Acked),
    {Revoked, ok} = At(42, {publish_group_parent_authority, Tenant, Group, Epoch, 2, RevokeToken,
        maps:remove(102, Grants)}, RevokeHeld),
    {Revoked, {ok, []}} = At(42, {group_replay_ranges, Reader}, Revoked),
    {Revoked, {ok, []}} = At(42, {group_action_replay_ranges, Reader}, Revoked),
    {Revoked, {error, group_parent_denied}} =
        At(42, {check_group_action_replay, Group, Epoch, Stored, Reader}, Revoked),
    {Revoked, {error, group_parent_denied}} =
        At(42, {append_group_device_ack, Group, Epoch, Stored, Reader, Ack}, Revoked).

group_mute_preserves_generation_and_retry_order_test() ->
    Tenant = <<"mute-tenant">>,
    Group = 72,
    Epoch = 1,
    Partition = <<"c2gctl:72">>,
    Meta = #{machine_version => 41, index => 40, system_time => 1001},
    Apply = fun(Cmd, State) -> imboy_journal_wal_machine:apply(Meta, Cmd, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => group_mute}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0,
        #{101 => Member, 102 => Member}}, Empty),
    {Ready, Target} = receipt_proof(Tenant, 102, <<"device">>, Owned),
    Request = #{actor => 101, actor_version => 1, target => 102, target_version => 1,
        until_ms => 5000, request_id => <<"mute">>},
    Build = fun(E, R, Revision) ->
        {ok, Event} = imboy_journal_group_auth:mute_event(Tenant, Group, E, R),
        Index = imboy_journal_group_auth:alias_index(Tenant, Event, [{101,1},{102,1}]),
        {append_group_mute, Tenant, Group, E, R, Event, Revision, Index}
    end,
    Mute = Build(Epoch, Request, 1),
    {Ready, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 40}, Mute, Ready),
    {Ready, {error, group_mute_authority_changed}} = Apply(Build(Epoch, Request#{actor_version => 2}, 1), Ready),
    {Ready, {error, group_mute_authority_changed}} = Apply(Build(Epoch, Request#{target_version => 2}, 1), Ready),
    {Ready, {error, group_mute_authority_changed}} = Apply(Build(Epoch + 1, Request, 1), Ready),
    {Ready, {ok, 1, Audience}} = Apply({group_mute_context, Tenant, Group, Epoch}, Ready),
    ?assertEqual([{101,1},{102,1}], lists:sort(Audience)),
    {Ready, {error, group_mute_context_changed}} = Apply(setelement(8, Mute, #{}), Ready),
    {Ready, {error, group_mute_deadline_elapsed}} = Apply(Build(Epoch, Request#{until_ms => 1000}, 1), Ready),
    {Muted, {ok, committed, Id, Partition, 1}} = Apply(Mute, Ready),
    {Muted, {ok, duplicate, Id, Partition, 1}} = Apply(Mute, Muted),
    {Muted, {ok, true}} = Apply({check_group_mute_notice, Tenant, Group, Epoch, 102, 1, 101, 1}, Muted),
    {Muted, {ok, false}} = Apply({check_group_mute_notice, Tenant, Group, Epoch, 102, 2, 101, 1}, Muted),
    {Muted, {ok, false}} = Apply({check_group_mute_notice, Tenant, Group, Epoch, 102, 1, 101, 2}, Muted),
    Ref = make_ref(),
    {Muted, {ok, read_accepted}, [{log, [40], Replay}]} =
        Apply({read_partition_page, Partition, 1, 1, self(), Ref}, Muted),
    {append_group_mute, _, _, _, _, Event, _, _} = Mute,
    Expected = Event#{partition_seq => 1},
    {ok, Tenant, Group, Epoch, Request} = imboy_journal_group_auth:decode_mute_event(Expected),
    {error, invalid_group_mute} =
        imboy_journal_group_auth:decode_mute_event(Expected#{producer_id := <<"102">>}),
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [Expected]}}}] = Replay([Mute]),
    #{partition_key := RecipientPartition} = Notice =
        imboy_journal_group_auth:mute_notice(Tenant, Event, 102, 1, 1),
    {Muted, {ok, read_accepted}, [{log, [40], ReplayNotice}]} =
        Apply({read_partition_page, RecipientPartition, 1, 1, self(), Ref}, Muted),
    ExpectedNotice = Notice#{partition_seq => 1},
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [ExpectedNotice]}}}] = ReplayNotice([Mute]),
    ?assertMatch({Muted, {error, _}}, Apply(Build(Epoch, Request#{until_ms => 6000}, 1), Muted)),
    MessageId = <<"c2g:", (binary:encode_hex(crypto:hash(sha256, <<"mute-send">>)))/binary>>,
    Message = (conv_seq_message(MessageId))#{partition_key := <<"c2g:72">>, producer_id := <<"102">>},
    Send = {append_group, Group, Epoch, 1, Target, Message},
    {Muted, {error, group_member_muted}} = Apply(Send, Muted),
    Unmute = Build(Epoch, Request#{until_ms => 0, request_id => <<"unmute">>}, 2),
    {Unmuted, {ok, committed, _, Partition, 2}} =
        imboy_journal_wal_machine:apply(Meta#{index := 41}, Unmute, Muted),
    {Unmuted, {ok, duplicate, Id, Partition, 1}} = Apply(Mute, Unmuted),
    {_, {ok, committed, _, _, 1}} = Apply(Send, Unmuted).

moderation_roles_require_fenced_scope_and_exact_active_roster_test() ->
    Group = 73,
    Tenant = <<"moderation">>,
    Epoch = 1,
    Meta = #{machine_version => 41, index => 25, system_time => 1001},
    Apply = fun(Cmd, State) -> imboy_journal_wal_machine:apply(Meta, Cmd, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => moderation_roles}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0,
        #{101 => Member, 102 => Member}}, Empty),
    Bind = fun(Roles) -> {bind_group_moderation_roles, Tenant, Group, Epoch, Roles} end,
    Check = fun(Actor, Target, State) ->
        imboy_journal_group_auth:check_moderation_roles(Group, Tenant, Epoch, Actor, Target, State)
    end,
    Roles = #{101 => {1, 5}, 102 => {1, 1}},
    {Owned, {error, group_moderation_authority_changed}} = Apply(Bind(Roles), Owned),
    {Scoped, ok} = Apply({record_personal_group_scope, Tenant, Group, Epoch}, Owned),
    {Scoped, {error, group_moderation_authority_changed}} = Apply(Bind(#{101 => {1, 5}}), Scoped),
    {Scoped, {error, group_moderation_authority_changed}} = Apply(Bind(Roles#{102 := {2, 1}}), Scoped),
    {Bound, ok} = Apply(Bind(Roles), Scoped),
    {Bound, ok} = Apply(Bind(Roles), Bound),
    {Bound, {error, group_moderation_authority_changed}} = Apply(Bind(Roles#{102 := {1, 3}}), Bound),
    %% The cutover bootstrap cannot be used to transfer ownership or to
    %% replace a rank inside the same member generation.
    SwappedOwner = #{101 => {1, 1}, 102 => {1, 5}},
    {Bound, {error, group_moderation_authority_changed}} = Apply(Bind(SwappedOwner), Bound),

    ?assertEqual({ok, 1, 1}, Check(101, 102, Bound)),
    ?assertEqual({error, group_moderation_denied}, Check(102, 101, Bound)),
    Revoked = Bound#{group_members := #{{Group, Epoch} =>
        #{101 => Member#{version := 2, status := revoked}, 102 => Member}}},
    ?assertEqual({error, group_moderation_authority_changed}, Check(101, 102, Revoked)),
    Rejoined = Revoked#{group_members := #{{Group, Epoch} =>
        #{101 => Member#{version := 3}, 102 => Member}}},
    ?assertEqual({error, group_moderation_authority_changed}, Check(101, 102, Rejoined)),
    {ok, RejoinEvent} = imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, 101, 2, 0),
    RejoinCmd = {rejoin_group, Tenant, Group, Epoch, 101, 2, 0, 2, public_self_join, RejoinEvent},
    {Refreshed, {ok, committed, _, _, 1}} = Apply(RejoinCmd, Revoked),
    ?assertEqual({error, group_moderation_denied}, Check(101, 102, Refreshed)),
    {Refreshed, {error, group_moderation_authority_changed}} = Apply(Bind(Roles#{101 := {3, 5}}), Refreshed),
    {Refreshed, ok} = Apply(Bind(Roles#{101 := {3, 1}}), Refreshed),
    {Ready, Proof} = receipt_proof(Tenant, 101, <<"moderator-device">>, Bound),
    {Ready, {ok, Epoch, 1, 1, 1, Audience}} =
        Apply({authorized_group_mute_context, Group, 102, Proof}, Ready),
    Request = #{actor => 101, actor_version => 1, target => 102, target_version => 1,
        until_ms => 5000, request_id => <<"approved-mute">>},
    {ok, Event} = imboy_journal_group_auth:mute_event(Tenant, Group, Epoch, Request),
    Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
    Inner = {append_group_mute, Tenant, Group, Epoch, Request, Event, 1, Index},
    Command = {authorized_group_mute, Proof, Inner},
    {Ready, {error, lease_expired}} = imboy_journal_wal_machine:apply(Meta#{system_time := 2001}, Command, Ready),
    {DeviceRevoked, ok} = Apply({set_lease_fence, {device, Tenant, 101, <<"moderator-device">>}, 2, revoked}, Ready),
    {DeviceRevoked, {error, lease_fence_mismatch}} = Apply(Command, DeviceRevoked),
    {Ready, {error, unsupported_command}} = Apply({authorized_group_mute, Proof#{actor := 102}, Inner}, Ready),
    {Committed, {ok, committed, _, Partition, 1}} = Apply(Command, Ready),
    Ref = make_ref(),
    {Committed, {ok, read_accepted}, [{log, [25], Replay}]} =
        Apply({read_partition_page, Partition, 1, 1, self(), Ref}, Committed),
    Expected = Event#{partition_seq => 1},
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [Expected]}}}] = Replay([Command]).

archived_parent_blocks_send_and_preserves_read_grant_test() ->
    Group = 74, Epoch = 1, Tenant = <<"parent">>, User = 101,
    Meta = #{machine_version => 42, index => 35, system_time => 1001},
    Apply = fun(Cmd, State) -> imboy_journal_wal_machine:apply(Meta, Cmd, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => archived_parent}),
    Token = <<"parent-request-0001">>,
    Activate = {activate_parent_group_baseline, Group, Tenant, Epoch, 0, #{User => Member}, Token},
    {Empty, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 41}, Activate, Empty),
    {Empty, {error, group_parent_revision_mismatch}} = Apply(setelement(7, Activate, <<"short">>), Empty),
    {Owned, {ok, Mapping}} = Apply(Activate, Empty),
    {Owned, {ok, Mapping}} = Apply(Activate, Owned),
    Identity = #{tenant => Tenant, actor => User, device => <<"d">>, session => <<"s">>},
    {Held, {ok, Versions}} = Apply({ensure_lease_versions, session, Identity}, Owned),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Send = {group_send_context, Group, Epoch, Proof},
    {Held, {error, group_parent_authority_unavailable}} = Apply(Send, Held),
    Archive = {publish_group_parent_authority, Tenant, Group, Epoch, 1, Token, #{User => {1, 5000, read_only}}},
    {Held, {error, invalid_group_parent_grants}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 41}, Archive, Held),
    {Archived, ok} = Apply(Archive, Held),
    {Archived, {ok, Mapping}} = Apply(Activate, Archived),
    {Archived, {ok, 1, 1}} = Apply({check_group_parent_authority, Tenant, Group, Epoch, User}, Archived),
    {Archived, {error, group_parent_read_only}} = Apply(Send, Archived),
    Refresh = {publish_group_parent_authority, Tenant, Group, Epoch, 2,
        <<"workspace-refresh:read-only">>, #{User => {1, 6000, read_only}}},
    {Archived, {error, group_parent_revision_mismatch}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 41}, Refresh, Archived),
    {Refreshed, ok} = Apply(Refresh, Archived),
    {Refreshed, ok} = Apply(Refresh, Refreshed),
    {Refreshed, {ok, 2, 1}} =
        Apply({check_group_parent_authority, Tenant, Group, Epoch, User}, Refreshed),
    {Refreshed, {error, group_parent_read_only}} = Apply(Send, Refreshed),
    Next = <<"parent-request-0002">>,
    {Restoring, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 3, Next}, Refreshed),
    {Restored, ok} = Apply({publish_group_parent_authority, Tenant, Group, Epoch, 3, Next, #{User => {1, 7000}}}, Restoring),
    {Restored, {ok, #{member_version := 1}}} = Apply(Send, Restored).

parent_authority_hold_blocks_stale_grants_and_expiry_test() ->
    Group = 74, Epoch = 1, Tenant = <<"parent">>, User = 101,
    Meta = #{machine_version => 41, index => 35, system_time => 1001},
    Apply = fun(Cmd, State) -> imboy_journal_wal_machine:apply(Meta, Cmd, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => parent_grants}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0, #{User => Member}}, Empty),
    Check = {check_group_parent_authority, Tenant, Group, Epoch, User},
    Token1 = <<"parent-request-0001">>, Token2 = <<"parent-request-0002">>,
    Hold = fun(Revision, Token) -> {hold_group_parent_authority, Tenant, Group, Epoch, Revision, Token} end,
    Publish = fun(Revision, Token, Grants) ->
        {publish_group_parent_authority, Tenant, Group, Epoch, Revision, Token, Grants}
    end,
    Grant = #{User => {1, 5000}},
    {Owned, {error, group_parent_authority_unavailable}} = Apply(Check, Owned),
    {Owned, {error, group_parent_revision_mismatch}} = Apply(Publish(1, Token1, Grant), Owned),
    {Held, ok} = Apply(Hold(1, Token1), Owned),
    {Held, ok} = Apply(Hold(1, Token1), Held),
    {Held, {error, group_parent_revision_mismatch}} = Apply(Hold(1, Token2), Held),
    {Held, {error, group_parent_revision_mismatch}} = Apply(Publish(1, Token2, Grant), Held),
    {Held, {error, invalid_group_parent_grants}} = Apply(Publish(1, Token1, #{User => {3, 5000}}), Held),
    {Active, ok} = Apply(Publish(1, Token1, Grant), Held),
    {Active, ok} = imboy_journal_wal_machine:apply(Meta#{system_time := 6000},
        Publish(1, Token1, Grant), Held),
    {Active, ok} = Apply(Publish(1, Token1, Grant), Active),
    {Active, {ok, 1, 1}} = Apply(Check, Active),
    {Active, {error, group_parent_denied}} =
        imboy_journal_wal_machine:apply(Meta#{system_time := 5000}, Check, Active),
    {NextHold, ok} = Apply(Hold(2, Token2), Active),
    {NextHold, {error, group_parent_authority_unavailable}} = Apply(Check, NextHold),
    RevokedDuringHold = NextHold#{group_members := #{{Group, Epoch} =>
        #{User => Member#{version := 2, status := revoked}}}},
    {ok, RejoinEvent} = imboy_journal_group_auth:rejoin_event(Tenant, Group, Epoch, User, 2, 0),
    Rejoin = {rejoin_group, Tenant, Group, Epoch, User, 2, 0, 2, public_self_join, RejoinEvent},
    {RevokedDuringHold, {error, group_parent_authority_unavailable}} = Apply(Rejoin, RevokedDuringHold),
    RevokedWithParent = Active#{group_members := maps:get(group_members, RevokedDuringHold)},
    {RejoinedWithParent, {ok, committed, _, _, 1}} = Apply(Rejoin, RevokedWithParent),
    {RejoinedWithParent, {ok, 1, 3}} = Apply(Check, RejoinedWithParent),
    {RejoinedWithParent, ok} = Apply(Publish(1, Token1, Grant), RejoinedWithParent),
    {NextHold, {error, group_parent_revision_mismatch}} = Apply(Publish(1, Token1, Grant), NextHold),
    {Revoked, ok} = Apply(Publish(2, Token2, #{}), NextHold),
    {Revoked, {error, group_parent_denied}} = Apply(Check, Revoked),
    {ReleasedWithoutGrant, ok} = Apply(Publish(2, Token2, #{}), RevokedDuringHold),
    {ReleasedWithoutGrant, {error, group_parent_denied}} = Apply(Rejoin, ReleasedWithoutGrant).

parent_revocation_requires_exact_hold_and_replays_once_test() ->
    Group = 75, Epoch = 1, Tenant = <<"parent-revoke">>, User = 101, Other = 102,
    Meta = #{machine_version => 41, index => 36, system_time => 1001},
    Apply = fun(Cmd, State) -> imboy_journal_wal_machine:apply(Meta, Cmd, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => parent_revoke}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0, #{User => Member, Other => Member}}, Empty),
    Seed = <<"parent-seed-token-1">>,
    Token = <<"parent-revoke-token-2">>,
    {SeedHeld, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 1, Seed}, Owned),
    {Seeded, ok} = Apply({publish_group_parent_authority, Tenant, Group, Epoch, 1, Seed,
        #{User => {1, 5000}, Other => {1, 6000}}}, SeedHeld),
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_parent_auth:revocation_event(Group, Epoch, User, 1),
    Cmd = {revoke_group_parent_member, Tenant, Group, Epoch, User, 1, 2, Token, Event},
    {Owned, {error, authorization_required}} = Apply({append, Event}, Owned),
    {Owned, {error, group_parent_revocation_unauthorized}} = Apply(Cmd, Owned),
    {Held, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 2, Token}, Seeded),
    Scope = {group_parent_departure_snapshot, Tenant, Group, Epoch, 2, Token, User},
    {Held, {error, group_parent_departure_snapshot_unavailable}} = Apply(Scope, Held),
    {Held, {error, group_parent_revocation_unauthorized}} =
        Apply(setelement(8, Cmd, <<"competing-revoke-token">>), Held),
    {Revoked, {ok, committed, Id, Partition, 1}} = Apply(Cmd, Held),
    {Revoked, {ok, duplicate, Id, Partition, 1}} = Apply(Cmd, Revoked),
    {Revoked, {ok, #{Other := {1, 6000}}}} = Apply(Scope, Revoked),
    {Revoked, {error, group_parent_departure_snapshot_unavailable}} = Apply(
        setelement(6, Scope, Seed), Revoked),
    {Revoked, {ok, revoked, 2}} = Apply({group_member_status, Group, Tenant, Epoch, User}, Revoked),
    Ref = make_ref(),
    {Revoked, {ok, read_accepted}, [{log, [36], Replay}]} =
        Apply({read_partition_page, Partition, 1, 1, self(), Ref}, Revoked),
    Expected = Event#{partition_seq => 1},
    [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, [Expected]}}}] = Replay([Cmd]).

channel_first_admission_requires_hold_and_commits_once_test() ->
    Tenant = <<"channel-first-join">>,
    Group = 79,
    Epoch = 1,
    Token = <<"channel-admit:synthetic">>,
    Meta = #{machine_version => 43, index => 1, system_time => 1000},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Empty = imboy_journal_wal_machine:init(#{name => channel_first_admission}),
    Owner = #{version => 1, status => active, muted_until_ms => 0},
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0, #{101 => Owner}}, Empty),
    Command = fun(Capacity) -> {admit_channel_group_member, Tenant, Group, Epoch, 102, Capacity, 1, Token} end,
    {Owned, {error, group_parent_authority_unavailable}} = Apply(Command(2), Owned),
    {Held, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 1, Token}, Owned),
    {Held, {error, group_member_capacity_exceeded}} = Apply(Command(1), Held),
    {Joined, {ok, committed, Id, Partition, 1}} = Apply(Command(2), Held),
    {Joined, {ok, duplicate, Id, Partition, 1}} = Apply(Command(2), Joined),
    {Joined, {error, group_parent_authority_unavailable}} =
        Apply({check_group_parent_authority, Tenant, Group, Epoch, 102}, Joined),
    {Published, ok} = Apply({publish_group_parent_authority, Tenant, Group, Epoch, 1, Token,
        #{101 => {1, 5000}, 102 => {1, 5000}}}, Joined),
    {Published, {ok, 1, 1}} = Apply({check_group_parent_authority, Tenant, Group, Epoch, 102}, Published),
    Current = fun(Cmd, State) ->
        imboy_journal_wal_machine:apply(Meta#{machine_version := 46, index := 2}, Cmd, State)
    end,
    {Bound, ok} = Current({bind_channel_group_moderation_roles, Tenant, Group, Epoch,
        #{101 => {1, 5}, 102 => {1, 1}}}, Published),
    SecondToken = <<"channel-admit:second-member">>,
    {SecondHold, ok} = Current({hold_group_parent_authority, Tenant, Group, Epoch, 2, SecondToken}, Bound),
    {SecondJoin, {ok, committed, _, Partition, 2}} = Current(
        {admit_channel_group_member, Tenant, Group, Epoch, 103, 3, 2, SecondToken}, SecondHold),
    ?assertEqual({ok, 1, 1},
        imboy_journal_group_auth:check_moderation_roles(Group, Tenant, Epoch, 101, 103, SecondJoin)).

role_transfer_changes_authority_and_replays_both_notices_test() ->
    Group = 74,
    Tenant = <<"roles">>,
    Epoch = 1,
    Meta = #{machine_version => 47, index => 25, system_time => 1001},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => role_transfer}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0,
        #{101 => Member, 102 => Member, 103 => Member}}, Empty),
    {Scoped, ok} = Apply({record_personal_group_scope, Tenant, Group, Epoch}, Owned),
    {Bound, ok} = Apply({bind_group_moderation_roles, Tenant, Group, Epoch,
        #{101 => {1, 5}, 102 => {1, 1}, 103 => {1, 1}}}, Scoped),
    {WithOwner, OwnerProof} = receipt_proof(Tenant, 101, <<"owner-device">>, Bound),
    {Ready, NextProof} = receipt_proof(Tenant, 102, <<"next-device">>, WithOwner),
    MakeCommand = fun(Kind, Rank, RequestId, Target, #{actor := Actor} = Proof, State) ->
        {State, {ok, Epoch, AV, TV, Revision, Audience}} =
            Apply({group_role_change_context, Group, Target, Proof}, State),
        Request = #{actor => Actor, actor_version => AV, target => Target, target_version => TV,
            kind => Kind, rank => Rank, request_id => RequestId},
        {ok, Event} = imboy_journal_group_auth:role_change_event(Tenant, Group, Epoch, Request),
        Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
        {{append_group_role_change, Group, Epoch, Request, Proof, Event, Revision, Index}, Event}
    end,
    {Denied, _} = MakeCommand(transfer, 1, <<"non-owner">>, 101, NextProof, Ready),
    ?assertEqual({Ready, {error, group_role_change_denied}}, Apply(Denied, Ready)),
    {Transfer, #{event_id := Id, partition_key := Partition} = Event} =
        MakeCommand(transfer, 1, <<"transfer">>, 102, OwnerProof, Ready),
    {Ready, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 45}, Transfer, Ready),
    {Ready, {error, authorization_required}} = Apply({append, Event}, Ready),
    #{payload := NoticePayload} = imboy_journal_group_auth:role_change_notice(Event, 102, 1, 1),
    {ok, ForgedNotice} = imboy_journal_recipient:event(Tenant, 102, <<"other-source">>, NoticePayload),
    {Ready, {error, authorization_required}} =
        Apply({append_recipient, Tenant, 102, <<"other-source">>, ForgedNotice}, Ready),
    {Revoked, ok} =
        Apply({set_lease_fence, {device, Tenant, 101, <<"owner-device">>}, 2, revoked}, Ready),
    {Revoked, {error, lease_fence_mismatch}} = Apply(Transfer, Revoked),
    {Committed, {ok, committed, Id, Partition, 1}} = Apply(Transfer, Ready),
    {Committed, {ok, duplicate, Id, Partition, 1}} = Apply(Transfer, Committed),
    assert_transfer_fences_pending_leave(Meta, NextProof, Ready, Committed),
    {NewTransfer, _} = MakeCommand(transfer, 1, <<"new-transfer">>, 103, NextProof, Committed),
    {Committed, {error, group_role_rate_limited}} = Apply(NewTransfer, Committed),
    ReplayCheck = {check_group_role_notice, Tenant, Group, Epoch, [{102, 1}, {101, 1}, {102, 1}]},
    ?assertEqual({Committed, {ok, [true, true, true]}}, Apply(ReplayCheck, Committed)),
    lists:foreach(fun({Members, Expected}) ->
        ?assertEqual({Committed, {ok, Expected}},
            Apply({check_group_role_notice, Tenant, Group, Epoch, Members}, Committed))
    end, [{[{102, 2}, {101, 1}], [false, true]},
          {[{102, 1}, {102, 1}, {101, 2}], [true, true, false]},
          {[{102, 1}, {104, 1}], [true, false]}]),
    {Conflict, _} = MakeCommand(transfer, 4, <<"transfer">>, 102, OwnerProof, Committed),
    ?assertEqual({Committed, {error, idempotency_conflict}}, Apply(Conflict, Committed)),
    {FormerOwner, _} = MakeCommand(set_role, 3, <<"former-owner">>, 102, OwnerProof, Committed),
    ?assertEqual({Committed, {error, group_role_change_denied}}, Apply(FormerOwner, Committed)),
    lists:foreach(fun(Uid) ->
        #{event_id := NoticeId} = Notice =
            imboy_journal_group_auth:role_change_notice(Event, Uid, 1, 1),
        Ref = make_ref(),
        {Committed, {ok, read_accepted}, [{log, [25], Replay}]} =
            Apply({read_event, NoticeId, self(), Ref}, Committed),
        Expected = Notice#{partition_seq => 1},
        [{send_msg, _, {imboy_journal_wal_reply, Ref, {ok, Expected}}}] = Replay([Transfer])
    end, [101, 102, 103]),
    {SetRole, _} = MakeCommand(set_role, 3, <<"new-owner">>, 101, NextProof, Committed),
    {Changed, {ok, committed, _, Partition, 2}} =
        imboy_journal_wal_machine:apply(Meta#{index := 26}, SetRole, Committed),
    {Changed, {ok, duplicate, _, Partition, 2}} = Apply(SetRole, Changed),
    {NextRole, _} = MakeCommand(set_role, 2, <<"second-role">>, 103, NextProof, Changed),
    {Changed, {error, group_role_rate_limited}} = Apply(NextRole, Changed),
    ?assertEqual({ok, 1, 1},
        imboy_journal_group_auth:check_moderation_roles(Group, Tenant, Epoch, 102, 101, Changed)),
    {ok, OldLeaveEvent} = imboy_journal_group_auth:leave_event(Group, Epoch, 1, OwnerProof),
    LeaveEvent = OldLeaveEvent#{schema_version := 2},
    {Changed, {ok, LeaveAudience}} = Apply({group_leave_audience, Group, Epoch, 1, OwnerProof}, Changed),
    LeaveIndex = imboy_journal_group_auth:group_notice_index(
        imboy_journal_group_auth:leave_notices(Tenant, LeaveEvent, LeaveAudience)),
    {Left, {ok, revoked, 2}} = imboy_journal_wal_machine:apply(Meta#{index := 27},
        {leave_group_with_notices, Group, Epoch, 1, OwnerProof, LeaveEvent, LeaveIndex}, Changed),
    ?assertEqual({Left, {ok, [true, true, false]}},
        Apply({check_group_role_notice, Tenant, Group, Epoch, [{103, 1}, {102, 1}, {101, 1}]}, Left)),
    {append_group_role_change, _, _, Original, _, _, _, _} = Transfer,
    Lookup = {group_role_request_context, Group, Original, OwnerProof},
    {Left, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 46}, Lookup, Left),
    {Left, {ok, duplicate, Id, Partition, 1}} =
        Apply({group_role_receipt, Group, Original, OwnerProof}, Left),
    {Left, {ok, duplicate, Id, Partition, 1}} = Apply(Lookup, Left),
    {Left, {ok, duplicate, Id, Partition, 1}} = Apply(Transfer, Left),
    {Left, {error, idempotency_conflict}} =
        Apply({group_role_request_context, Group, Original#{rank := 4}, OwnerProof}, Left),
    {DeviceRevoked, ok} =
        Apply({set_lease_fence, {device, Tenant, 101, <<"owner-device">>}, 2, revoked}, Left),
    {DeviceRevoked, {error, lease_fence_mismatch}} = Apply(Lookup, DeviceRevoked).

workspace_activation_capability_version_boundary_test() ->
    State = imboy_journal_wal_machine:init(#{name => workspace_activation_capability}),
    Meta = #{machine_version => 45, index => 27, system_time => 1001},
    ?assertEqual({State,{error,unsupported_command}},
        imboy_journal_wal_machine:apply(Meta,supports_workspace_group_activation,State)),
    ?assertEqual({State,ok},
        imboy_journal_wal_machine:apply(Meta#{machine_version:=46},supports_workspace_group_activation,State)),
    ?assertEqual({State,ok},
        imboy_journal_wal_machine:apply(Meta#{machine_version:=67},supports_workspace_group_activation,State)).

parent_role_scope_requires_writable_grants_and_defers_replay_during_hold_test() ->
    Group = 75, Tenant = <<"workspace-roles">>, Epoch = 1,
    Meta = #{machine_version => 46, index => 27, system_time => 1001},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => workspace_roles}),
    {Owned, {ok, _}} = Apply({activate_group_baseline, Group, Tenant, Epoch, 0,
        #{101 => Member, 102 => Member}}, Empty),
    Roles = {bind_parent_group_moderation_roles, Tenant, Group, Epoch,
        #{101 => {1, 5}, 102 => {1, 1}}},
    {Owned, {error, group_parent_authority_unavailable}} = Apply(Roles, Owned),
    {Session, Proof} = receipt_proof(Tenant, 101, <<"role-device">>, Owned),
    Context = {group_role_change_context, Group, 102, Proof},
    {Session, {error, group_role_scope_unavailable}} = Apply(Context, Session),
    {Held, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 1, <<"workspace-first-token">>}, Session),
    {Held, {error, group_parent_authority_unavailable}} = Apply(Context, Held),
    {Published, ok} = Apply({publish_group_parent_authority, Tenant, Group, Epoch, 1, <<"workspace-first-token">>,
        #{101 => {1, 5000}, 102 => {1, 5000}}}, Held),
    Ready = {parent_group_moderation_roles_ready, Tenant, Group, Epoch, workspace},
    {Published, {ok, false}} = Apply(Ready, Published),
    {Bound, ok} = Apply(Roles, Published),
    {Bound, {ok, true}} = Apply(Ready, Bound),
    {Bound, {ok, Epoch, 1, 1, 1, Audience}} = Apply(Context, Bound),
    Req = #{actor => 101, actor_version => 1, target => 102, target_version => 1,
        kind => set_role, rank => 3, request_id => <<"workspace-promote">>},
    {ok, Event} = imboy_journal_group_auth:role_change_event(Tenant, Group, Epoch, Req),
    Index = imboy_journal_group_auth:alias_index(Tenant, Event, Audience),
    ChannelReady = {parent_group_moderation_roles_ready, Tenant, Group, Epoch, channel},
    {Bound, {ok, false}} = Apply(ChannelReady, Bound),
    {Channel, ok} = Apply({bind_channel_group_moderation_roles, Tenant, Group, Epoch,
        #{101 => {1, 5}, 102 => {1, 1}}}, Bound),
    {Channel, {ok, true}} = Apply(ChannelReady, Channel),
    TransferReq = Req#{kind => transfer, rank => 1, request_id => <<"channel-transfer">>},
    {ok, Transfer} = imboy_journal_group_auth:role_change_event(Tenant, Group, Epoch, TransferReq),
    TransferIndex = imboy_journal_group_auth:alias_index(Tenant, Transfer, Audience),
    {Channel, {error, channel_discussion_owner_transfer_denied}} = Apply(
        {append_group_role_change, Group, Epoch, TransferReq, Proof, Transfer, 1, TransferIndex}, Channel),
    {_, {ok, committed, _, _, 1}} = Apply(
        {append_group_role_change, Group, Epoch, Req, Proof, Event, 1, Index}, Channel),

    {Changed, {ok, committed, _, _, 1}} = Apply(
        {append_group_role_change, Group, Epoch, Req, Proof, Event, 1, Index}, Bound),
    {Changed, ok} = Apply(Roles, Changed),
    {NextHold, ok} = Apply({hold_group_parent_authority, Tenant, Group, Epoch, 2, <<"workspace-next-token">>}, Changed),
    Replay = {check_group_role_notice, Tenant, Group, Epoch, [{101,1}, {102,1}]},
    {NextHold, {error, group_parent_authority_unavailable}} = Apply(Replay, NextHold),
    {Archived, ok} = Apply({publish_group_parent_authority, Tenant, Group, Epoch, 2, <<"workspace-next-token">>,
        #{101 => {1, 5000, read_only}, 102 => {1, 5000, read_only}}}, NextHold),
    {Archived, {error, group_role_change_denied}} = Apply(Context, Archived),
    {Archived, {ok, [true,true]}} = Apply(Replay, Archived),
    {Archived, {error, group_parent_authority_unavailable}} =
        imboy_journal_wal_machine:apply(Meta#{system_time := 5000}, Replay, Archived).

%% The audience and member generation survive transfer. A previously prepared
%% leave must still be rejected by the Ra apply that would revoke the new owner.
assert_transfer_fences_pending_leave(Meta, Proof, Ready, Committed) ->
    Apply = fun(Cmd, State) ->
        imboy_journal_wal_machine:apply(Meta#{machine_version := 48, index := 26}, Cmd, State)
    end,
    Query = {group_self_leave_audience, 74, 1, 1, Proof},
    {Ready, {error, unsupported_command}} = imboy_journal_wal_machine:apply(Meta, Query, Ready),
    {Ready, {ok, Audience}} = Apply(Query, Ready),
    {ok, Old} = imboy_journal_group_auth:leave_event(74, 1, 1, Proof),
    Event = Old#{schema_version := 2},
    Notices = imboy_journal_group_auth:leave_notices(<<"roles">>, Event, Audience),
    Index = imboy_journal_group_auth:group_notice_index(Notices),
    Leave = {leave_group_with_notices, 74, 1, 1, Proof, Event, Index},
    {Committed, {error, owner_must_transfer_or_disband}} = Apply(Query, Committed),
    {Committed, {error, owner_must_transfer_or_disband}} = Apply(Leave, Committed),
    Unbound = maps:remove(group_moderation_roles, Ready),
    {Unbound, {error, group_role_authority_unavailable}} = Apply(Leave, Unbound),
    {_, {ok, revoked, 2}} = imboy_journal_wal_machine:apply(Meta#{index := 26}, Leave, Committed),
    ok.

enterprise_group_uses_shared_sequence_and_receipt_test() ->
    Tenant = <<"enterprise-group">>,
    Partition = <<"c2g:19">>,
    Now = 3001000,
    Meta = #{machine_version => 51, index => 11, system_time => Now},
    Apply = fun(Command, State) -> imboy_journal_wal_machine:apply(Meta, Command, State) end,
    Initial = imboy_journal_wal_machine:init(#{name => enterprise_group, required_consumers => [<<"pg">>]}),
    {Owned, {ok, _}} = Apply({activate_group_cutover, 19, Tenant, 1, 42}, Initial),
    Identity = #{tenant => Tenant, actor => 101, device => <<"enterprise-http:v1">>, session => <<"s">>},
    {Sessions, {ok, Versions}} = Apply({ensure_lease_versions, session, Identity}, Owned),
    Proof = Identity#{aud => session, issued_at_ms => 1000, expires_at_ms => 3601000, versions => Versions},
    Member = #{version => 1, status => active, muted_until_ms => 0},
    {Members, ok} = Apply({set_group_member, 19, Tenant, 1, 101, Member}, Sessions),
    {NonceImport, ok} = Apply({enterprise_nonce_cutover, Tenant, {begin_import, 1, 0}}, Members),
    {NonceReady, ok} = Apply({enterprise_nonce_cutover, Tenant, {ready, 1}}, NonceImport),
    {ReceiptImport, ok} = Apply({enterprise_receipt_cutover, Tenant, {begin_import, 7, 0, <<0:256>>}}, NonceReady),
    {Ready, ok} = Apply({enterprise_receipt_cutover, Tenant, {ready, 7}}, ReceiptImport),
    Key = <<"enterprise-test-credential">>,
    Value = <<"fixture-grant">>,
    {WithCredential, ok} = Apply({expiring_grant, Tenant, {put, Key, missing, Now + 900, Value}}, Ready),
    Org = <<"organization-lifecycle:3">>,
    IdentityRules = [{<<"enterprise-source-authority:application:1">>, 1, <<1>>},
        {<<"enterprise-credential-authority:application:2">>, 1, <<1>>},
        {<<"enterprise-application-directory:1">>, 1, <<"mapping-v1">>},
        {Org, 1, <<"active">>}],
    WithRules = lists:foldl(fun({Fence, 1, Fact}, State) ->
        {Pending, ok} = Apply({revision_fence, Tenant, {prepare, Fence, 1, <<>>}}, State),
        {Resolved, ok} = Apply({revision_fence, Tenant, {resolve, Fence, 1, Fact}}, Pending),
        Resolved
    end, WithCredential, IdentityRules),
    Response = #{resource_id => 77, response_code => 200, response_body => <<"receipt">>},
    Receipt = #{key => <<"enterprise-message-idempotency:v1:", 6:256>>, digest => <<7:256>>,
        ttl_ms => 86400000, response => Response},
    Authority = #{organization_id => 3, credential_domain => application, organization_selection => explicit,
        grant_key => Key, grant_digest => crypto:hash(sha256, Value), authority_revisions => IdentityRules,
        receipt => Receipt, receipt_epoch => 7, nonce_epoch => 1, signed_at_ms => Now,
        nonce_key => <<"enterprise-nonce:v1:", 1:256>>, resource_revisions => [{Org, 1, <<"active">>}],
        message_fingerprint => <<2:256>>},
    MsgId = <<"enterprise-group-1">>,
    EventId = <<"c2g:", (binary:encode_hex(crypto:hash(sha256, MsgId)))/binary>>,
    Body = #{<<"group_id">> => 19, <<"from_id">> => 101, <<"sender_did">> => <<"enterprise-http:v1">>,
        <<"msg_id">> => MsgId, <<"created_at">> => Now, <<"text">> => <<"group text">>,
        <<"enterprise_attribution">> => #{<<"organization_id">> => 3, <<"source_id">> => 1, <<"row_id">> => 77,
            <<"source_kind">> => <<"application">>, <<"sender_kind">> => <<"human">>}},
    Event = #{event_id => EventId, idempotency_key => EventId, partition_key => Partition, accepted_at_ms => Now,
        schema_version => 1, event_type => <<"message.c2g.accepted">>, producer_id => <<"101">>,
        recipient_uids => [101], payload => iolist_to_binary(json:encode(Body))},
    {ok, ResourceKey, ResourceDigest} = imboy_journal_expiring_grant:enterprise_resource_binding(Authority, Event),
    {WithResource, ok} = Apply({expiring_grant, Tenant, {put, ResourceKey, missing, Now + 800, ResourceDigest}}, WithRules),
    Bound = Authority#{resource_grant_key => ResourceKey},
    Command = {append_enterprise_group, 19, 1, 1, Proof, Bound, Event},
    {WithResource, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 50}, Command, WithResource),
    {WithResource, {error, invalid_lease_proof}} =
        Apply({append_group_with_sequence, 19, 1, 1, Proof, Event}, WithResource),
    ?assertEqual({error, lease_expired}, imboy_journal_group_auth:check_send(19, 1, 1, Proof,
        Meta#{enterprise_bound_group_lease => true, system_time := 3601000}, WithResource)),
    {_, {ok, #{member_version := 1, recipient_uids := [101]}}} =
        Apply({enterprise_group_send_context, 19, 1, Proof}, WithResource),
    {_, {error, invalid_lease_proof}} =
        Apply({group_send_context, 19, 1, Proof}, WithResource),
    {Committed, {ok, committed, Response, {EventId, Partition, 1, 43}}} = Apply(Command, WithResource),
    {_, {ok, [{Now, EventId, Tenant, {wal_group, [101]}}]}} =
        Apply({due_recipient_hints, 8}, Committed),
    {HintConsumed, ok} = Apply({complete_recipient_hint, Now, EventId}, Committed),
    ReadEvent = Event#{enterprise_admitted => true, partition_seq => 1, conv_seq => 43},
    Phone = Identity#{device := <<"phone">>, session := <<"phone-session">>},
    {WithPhone, {ok, PhoneVersions}} = Apply({ensure_lease_versions, session, Phone}, Committed),
    PhoneProof = Phone#{aud => session, issued_at_ms => Now - 100, expires_at_ms => Now + 100,
        versions => PhoneVersions},
    {_, {ok, pending, 43, 1}} = Apply({check_group_replay_tenure, 19, 1, ReadEvent, PhoneProof}, WithPhone),
    {_, {error, group_delivery_denied}} =
        Apply({check_group_replay_tenure, 19, 1, maps:remove(enterprise_admitted, ReadEvent), PhoneProof}, WithPhone),
    {ok, Ack} = imboy_journal_group_auth:receipt_event(19, 1, ReadEvent, PhoneProof),
    {Acked, {ok, committed, _, _, _}} =
        Apply({append_group_device_ack, 19, 1, ReadEvent, PhoneProof, Ack}, WithPhone),
    {_, {ok, acknowledged, 43}} = Apply({check_group_replay_tenure, 19, 1, ReadEvent, PhoneProof}, Acked),
    {Projected, {ok, checkpointed, 1}, _} = Apply({checkpoint, <<"pg">>, Partition, 1}, Acked),
    Until = Now + 3600000,
    Later = fun(LaterCommand, State) ->
        imboy_journal_wal_machine:apply(Meta#{system_time := Until}, LaterCommand, State)
    end,
    {Reclaimed, ok, _} = Later({reclaim_expired_group, Partition}, Projected),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(EventId, Reclaimed)),
    FreshProof = PhoneProof#{issued_at_ms := Until - 1, expires_at_ms := Until + 100},
    {_, {ok, 43}} = Later({check_group_delivery, 19, 1, ReadEvent, FreshProof}, Reclaimed),
    {_, {error, group_delivery_denied}} =
        Later({check_group_delivery, 19, 1, maps:remove(enterprise_admitted, ReadEvent), FreshProof}, Reclaimed),
    Second = Bound#{nonce_key := <<"enterprise-nonce:v1:", 2:256>>},
    WrongEvent = Event#{producer_id := <<"102">>},
    {ok, WrongKey, WrongDigest} = imboy_journal_expiring_grant:enterprise_resource_binding(Second, WrongEvent),
    {WithWrongResource, ok} = Apply({expiring_grant, Tenant, {put, WrongKey, missing, Now + 800, WrongDigest}}, Committed),
    WrongCommand = setelement(7, setelement(6, Command, Second#{resource_grant_key := WrongKey}), WrongEvent),
    {_, {error, invalid_enterprise_source}} = Apply(WrongCommand, WithWrongResource),
    Attribution = maps:get(<<"enterprise_attribution">>, Body),
    lists:foreach(fun(EditedBody) ->
        ChangedEvent = Event#{payload := iolist_to_binary(json:encode(EditedBody))},
        {ok, ChangedKey, ChangedDigest} =
            imboy_journal_expiring_grant:enterprise_resource_binding(Second, ChangedEvent),
        {ChangedResource, ok} =
            Apply({expiring_grant, Tenant, {put, ChangedKey, missing, Now + 800, ChangedDigest}}, Committed),
        ChangedCommand = setelement(7, setelement(6, Command, Second#{resource_grant_key := ChangedKey}), ChangedEvent),
        {_, {error, invalid_enterprise_source}} = Apply(ChangedCommand, ChangedResource)
    end, [
        maps:remove(<<"text">>, Body),
        Body#{<<"enterprise_attribution">> := Attribution#{<<"source_id">> := 2}},
        Body#{<<"enterprise_attribution">> := Attribution#{<<"row_id">> := 78}}
    ]),
    {AfterReplay, {ok, duplicate, Response}} = Apply(setelement(6, Command, Second), HintConsumed),
    {_, {ok, []}} = Apply({due_recipient_hints, 8}, AfterReplay),
    {Revoked, ok} = Apply({set_group_member, 19, Tenant, 1, 101, Member#{version := 2, status := revoked}}, AfterReplay),
    Third = Bound#{nonce_key := <<"enterprise-nonce:v1:", 3:256>>},
    {_, {error, group_member_version_mismatch}} = Apply(setelement(6, Command, Third), Revoked),
    check_enterprise_channel_commit(Apply, WithRules, Tenant, Now, Proof, Authority, Response).

check_enterprise_channel_commit(Apply, Initial, Tenant, Now, Proof, Authority, Response) ->
    Audience = [#{<<"user_id">> => 101, <<"activation_version">> => 5, <<"valid_until_ms">> => null}],
    Hash = crypto:hash(sha256, term_to_binary([{101, 5, null}], [deterministic, {minor_version, 2}])),
    Fences = [{<<"channel-feed-owner:17">>, 1, <<"owned">>},
        {<<"channel-feed-status:17">>, 1, <<"active:workspace:organization:", 3:64, 21:64>>},
        {<<"channel-feed-audience:17">>, 1, Hash}],
    Ready = lists:foldl(fun({Fence, 1, Value}, State) ->
        {Pending, ok} = Apply({revision_fence, Tenant, {prepare, Fence, 1, <<>>}}, State),
        {Resolved, ok} = Apply({revision_fence, Tenant, {resolve, Fence, 1, Value}}, Pending),
        Resolved
    end, Initial, Fences),
    Payload = #{<<"domain">> => <<"channel_feed">>, <<"kind">> => <<"publish">>,
        <<"actor_id">> => 101, <<"channel_id">> => 17, <<"message_id">> => 77,
        <<"msg_type">> => <<"text">>, <<"content">> => <<"channel text">>, <<"recipients">> => Audience,
        <<"message_payload">> => #{}, <<"author_name">> => <<>>, <<"author_avatar">> => <<>>,
        <<"enterprise_attribution">> => #{<<"organization_id">> => 3, <<"source_kind">> => <<"application">>,
            <<"source_id">> => 1, <<"sender_kind">> => <<"human">>, <<"msg_id">> => <<"channel-request">>}},
    Request = #{scope => <<"channel:17">>, request_id => <<"channel-request">>, expected_head => 0,
        expected_revisions => Fences, payload => iolist_to_binary(json:encode(Payload))},
    {ok, #{event_id := Id, partition_key := Partition} = Event} = imboy_journal_fenced_append:event(Request, Proof),
    {ok, Key, Digest} = imboy_journal_expiring_grant:enterprise_resource_binding(Authority, Event),
    {WithResource, ok} = Apply({expiring_grant, Tenant, {put, Key, missing, Now + 500, Digest}}, Ready),
    Bound = Authority#{resource_grant_key => Key},
    {Committed, {ok, committed, Response, {Id, Partition, 1}}} =
        Apply({append_enterprise_channel, Request, Proof, Bound, Event}, WithResource),
    EventHash = crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])),
    {_, ok} = Apply({verify_enterprise_channel, Id, Partition, 1, Now, EventHash}, Committed),
    {_, {error, untrusted_fenced_event}} = Apply({verify_fenced_event, Id, Partition, 1, Now, EventHash}, Committed),
    {Retried, {ok, duplicate, Response}} =
        Apply({append_enterprise_channel, Request, Proof, Bound#{nonce_key := <<"enterprise-nonce:v1:", 8:256>>},
            Event}, Committed),
    {Projected, {ok, checkpointed, 1}, _} = Apply({checkpoint, <<"pg">>, Partition, 1}, Retried),
    {Reclaimed, ok, _} = imboy_journal_wal_machine:apply(
        #{machine_version => 51, index => 12, system_time => Now + 3600000},
        {reclaim_expired_group, Partition}, Projected),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(Id, Reclaimed)),
    {_, ok} = Apply({verify_enterprise_channel, Id, Partition, 1, Now, EventHash}, Reclaimed),
    {_, {error, untrusted_fenced_event}} = Apply({verify_fenced_event, Id, Partition, 1, Now, EventHash}, Reclaimed),
    {_, {error, untrusted_fenced_event}} = Apply({verify_enterprise_channel, Id, Partition, 1, Now, <<0:256>>}, Reclaimed),
    {Held, ok} = Apply({revision_fence, Tenant, {prepare, <<"channel-feed-owner:17">>, 2, <<>>}}, Retried),
    {_, {error, revision_precondition_failed}} =
        Apply({append_enterprise_channel, Request, Proof, Bound#{nonce_key := <<"enterprise-nonce:v1:", 9:256>>},
            Event}, Held).
