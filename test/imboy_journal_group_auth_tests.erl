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
