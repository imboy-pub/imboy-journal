-module(imboy_journal_recipient_tests).

-include_lib("eunit/include/eunit.hrl").

recipient_identity_test() ->
    {ok, Event} = imboy_journal_recipient:event(<<"tenant">>, 7, <<"source">>, <<"body">>),
    {ok, Retry} = imboy_journal_recipient:event(<<"tenant">>, 7, <<"source">>, <<"body">>),
    ?assertEqual(Event, Retry),
    {ok, Changed} = imboy_journal_recipient:event(<<"tenant">>, 7, <<"source">>, <<"changed">>),
    ?assertEqual(Event#{payload := <<"changed">>}, Changed),
    {ok, Next} = imboy_journal_recipient:event(<<"tenant">>, 7, <<"next">>, <<"body">>),
    ?assertNotEqual(maps:get(event_id, Event), maps:get(event_id, Next)),
    ?assertEqual(maps:get(partition_key, Event), maps:get(partition_key, Next)),
    {ok, OtherUser} = imboy_journal_recipient:event(<<"tenant">>, 8, <<"source">>, <<"body">>),
    {ok, OtherTenant} = imboy_journal_recipient:event(<<"other">>, 7, <<"source">>, <<"body">>),
    lists:foreach(fun(Other) ->
        ?assertNotEqual(maps:get(event_id, Event), maps:get(event_id, Other))
    end, [OtherUser, OtherTenant]).

invalid_recipient_identity_test() ->
    ?assertEqual({error, invalid_recipient_event},
        imboy_journal_recipient:event(<<"tenant">>, 0, <<"source">>, <<"body">>)),
    ?assertEqual({error, invalid_recipient_event},
        imboy_journal_recipient:event(<<"tenant">>, 7, <<>>, <<"body">>)).

guarded_admission_test() ->
    Tenant = <<"tenant">>,
    Source = <<"source">>,
    {ok, Event} = imboy_journal_recipient:event(Tenant, 7, Source, <<"body">>),
    #{event_id := Id, partition_key := Partition} = Event,
    State = imboy_journal_wal_machine:init(#{name => recipient_test}),
    Meta = #{machine_version => 31, index => 1, system_time => 1000},
    Apply = fun(Command, Current) -> imboy_journal_wal_machine:apply(Meta, Command, Current) end,
    ?assertEqual({State, {error, authorization_required}}, Apply({append, Event}, State)),
    ?assertEqual({State, {error, invalid_recipient_event}},
        Apply({append_recipient, Tenant, 8, Source, Event}, State)),
    Command = {append_recipient, Tenant, 7, Source, Event},
    {Next, {ok, committed, Id, Partition, 1}} = Apply(Command, State),
    ?assertEqual({Next, {ok, duplicate, Id, Partition, 1}}, Apply(Command, Next)),
    Hash = crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])),
    ?assertEqual({ok, {Tenant, 7}}, imboy_journal_recipient:verify(Id, Partition, 1, Hash, Next)),
    ?assertEqual({error, untrusted_recipient_event},
        imboy_journal_recipient:verify(Id, Partition, 1, <<0:256>>, Next)).

retention_test() ->
    Tenant = <<"tenant">>,
    Source = <<"source">>,
    {ok, Event} = imboy_journal_recipient:event(Tenant, 7, Source, <<"body">>),
    #{event_id := Id, partition_key := Partition} = Event,
    State = imboy_journal_wal_machine:init(#{name => recipient_test, required_consumers => [<<"pg">>]}),
    Apply = fun(Index, Time, Command, Current) ->
        Meta = #{machine_version => 31, index => Index, system_time => Time},
        imboy_journal_wal_machine:apply(Meta, Command, Current)
    end,
    Start = 1000,
    End = Start + 3600000,
    Reclaim = {reclaim_expired_group, Partition},
    {Committed, {ok, committed, Id, Partition, 1}} =
        Apply(1, Start, {append_recipient, Tenant, 7, Source, Event}, State),
    {_, ok} = Apply(2, End, Reclaim, Committed),
    {Held, {ok, checkpointed, 1}, []} =
        Apply(2, Start + 1, {checkpoint, <<"pg">>, Partition, 1}, Committed),
    {Held, ok} = Apply(3, End - 1, Reclaim, Held),
    ?assertEqual([], imboy_journal_wal_machine:tick(End - 1, Held)),
    ?assertEqual([{append, Reclaim, noreply}], imboy_journal_wal_machine:tick(End, Held)),
    {Reclaimed, ok, _} = Apply(4, End, Reclaim, Held),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(Id, Reclaimed)).

recipient_replay_test() ->
    Tenant = <<"tenant">>,
    Source = <<"source">>,
    {ok, Event} = imboy_journal_recipient:event(Tenant, 7, Source, <<"body">>),
    #{event_id := Id, partition_key := Partition} = Event,
    State = imboy_journal_wal_machine:init(#{name => recipient_test}),
    Apply = fun(Index, Command, Current) ->
        Meta = #{machine_version => 31, index => Index, system_time => 1000},
        imboy_journal_wal_machine:apply(Meta, Command, Current)
    end,
    {Committed, {ok, committed, Id, Partition, 1}} =
        Apply(1, {append_recipient, Tenant, 7, Source, Event}, State),
    Identity = #{tenant => Tenant, actor => 7, device => <<"d">>, session => <<"s">>},
    {Ready, {ok, Versions}} = Apply(2, {ensure_lease_versions, session, Identity}, Committed),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    {Ready, {ok, [#{event_id := Id, partition_seq := 1, acknowledged := false}], 1, false}} =
        Apply(3, {recipient_replay_refs, Proof, 0, 1}, Ready),
    {Ready, {ok, [], 1, false}} = Apply(4, {s2c_delete_replay_refs, Proof, 0, 1}, Ready),
    {Ready, {ok, [#{event_id := Id}], 1, false}} =
        Apply(4, {s2c_replay_refs, Proof, 0, 1}, Ready),
    {Ready, {ok, [], 1, false}} = Apply(5, {recipient_replay_refs, Proof, 1, 1}, Ready),
    Other = Identity#{actor := 8},
    {OtherReady, {ok, OtherVersions}} = Apply(6, {ensure_lease_versions, session, Other}, Ready),
    {OtherReady, {ok, [], 0, false}} =
        Apply(7, {recipient_replay_refs, Proof#{actor := 8, versions := OtherVersions}, 0, 1}, OtherReady),
    assert_recipient_receipt(Apply, OtherReady, Id, Proof, OtherVersions).

assert_recipient_receipt(Apply, State, Id, Proof, OtherVersions) ->
    OtherProof = Proof#{actor := 8, versions := OtherVersions},
    {ok, OtherReceipt} = imboy_journal_s2c_delete:receipt_event(Id, OtherProof),
    {State, {error, s2c_delivery_denied}} =
        Apply(8, {append_s2c_device_ack, Id, OtherProof, OtherReceipt}, State),
    {ok, Receipt} = imboy_journal_s2c_delete:receipt_event(Id, Proof),
    Command = {append_s2c_device_ack, Id, Proof, Receipt},
    {Confirmed, {ok, committed, AckId, AckPartition, AckSeq}} = Apply(9, Command, State),
    {Confirmed, {ok, duplicate, AckId, AckPartition, AckSeq}} = Apply(10, Command, Confirmed),
    {Confirmed, {ok, [#{event_id := Id, acknowledged := true}], 1, false}} =
        Apply(11, {recipient_replay_refs, Proof, 0, 1}, Confirmed),
    OtherDevice = maps:with([tenant, actor, device, session], Proof#{device := <<"other-device">>}),
    {Ready, {ok, Versions}} = Apply(12, {ensure_lease_versions, session, OtherDevice}, Confirmed),
    OtherDeviceProof = Proof#{device := <<"other-device">>, versions := Versions},
    {Ready, {ok, [#{event_id := Id, acknowledged := false}], 1, false}} =
        Apply(13, {recipient_replay_refs, OtherDeviceProof, 0, 1}, Ready).


bounded_partitions_test() ->
    Partitions = lists:usort(lists:map(fun(Recipient) ->
        {ok, #{partition_key := Partition}} =
            imboy_journal_recipient:event(<<"tenant">>, Recipient, <<"source">>, <<"payload">>),
        Partition
    end, lists:seq(1, 2048))),
    ?assert(length(Partitions) =< 256),
    ?assert(length(Partitions) > 1).

scheduled_recipient_is_hidden_until_due_test() ->
    Tenant = <<"tenant">>,
    Due = 1500,
    Source = <<"scheduled">>,
    {ok, Event} = imboy_journal_recipient:event_at(Tenant, 7, Source, <<"body">>, Due),
    #{event_id := Id, partition_key := Partition} = Event,
    State = imboy_journal_wal_machine:init(#{name => recipient_test}),
    Apply = fun(Index, Time, Command, Current) ->
        Meta = #{machine_version => 31, index => Index, system_time => Time},
        imboy_journal_wal_machine:apply(Meta, Command, Current)
    end,
    {Committed, {ok, committed, Id, Partition, 1}} =
        Apply(1, 1000, {append_recipient, Tenant, 7, Source, Event}, State),
    Identity = #{tenant => Tenant, actor => 7, device => <<"d">>, session => <<"s">>},
    {Ready, {ok, Versions}} = Apply(2, 1000, {ensure_lease_versions, session, Identity}, Committed),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    Replay = {s2c_replay_refs, Proof, 0, 64},
    {Ready, {ok, [], 1, false}} = Apply(3, Due - 1, Replay, Ready),
    {Ready, {ok, []}} = Apply(3, Due - 1, {due_recipient_hints, 64}, Ready),
    {Ready, {ok, [{Due, Id, Tenant, 7}]}} = Apply(3, Due, {due_recipient_hints, 64}, Ready),
    {Hinted, ok} = Apply(3, Due, {complete_recipient_hint, Due, Id}, Ready),
    {Hinted, {ok, []}} = Apply(3, Due, {due_recipient_hints, 64}, Hinted),
    {Hinted, {ok, [#{event_id := Id}], 1, false}} = Apply(3, Due, Replay, Hinted),
    {ok, Receipt} = imboy_journal_s2c_delete:receipt_event(Id, Proof),
    Ack = {append_s2c_device_ack, Id, Proof, Receipt},
    {Ready, {error, s2c_delivery_denied}} = Apply(4, Due - 1, Ack, Ready),
    {Ready, {ok, [#{event_id := Id, acknowledged := false}], 1, false}} =
        Apply(5, Due, Replay, Ready),
    {_, {ok, committed, _, _, 1}} = Apply(6, Due, Ack, Ready),
    Cancel = {cancel_scheduled_recipient, Tenant, 7, Id},
    Mutation = fun(Action, Token) -> {scheduled_recipient_mutation, Tenant, 7, Id, Action, Token} end,
    HeldAt = Due - 1,
    {Held, ok} = Apply(6, HeldAt, Mutation(hold, <<"x">>), Ready),
    ?assertEqual({ok, [{Id, {7, Source, <<"x">>, HeldAt}}], Id},
        imboy_journal_wal_machine:query_scheduled_recipient_holds(Tenant, <<>>, 1, Held)),
    ?assertEqual({ok, [], Id},
        imboy_journal_wal_machine:query_scheduled_recipient_holds(Tenant, Id, 1, Held)),
    ?assertEqual({ok, [], <<>>},
        imboy_journal_wal_machine:query_scheduled_recipient_holds(<<"other">>, <<>>, 1, Held)),
    {Held, {ok, [], 0, false}} = Apply(7, Due, Replay, Held),
    {Held, {ok, []}} = Apply(7, Due, {due_recipient_hints, 64}, Held),
    {Held, {error, scheduled_recipient_hold_conflict}} = Apply(8, Due, Mutation(release, <<"y">>), Held),
    {Held, {error, s2c_delivery_denied}} = Apply(8, Due, Ack, Held),
    {Released, ok} = Apply(9, Due, Mutation(release, <<"x">>), Held),
    {Released, ok} = Apply(10, Due, Mutation(release, <<"x">>), Released),
    ?assertEqual({ok, [], <<>>},
        imboy_journal_wal_machine:query_scheduled_recipient_holds(Tenant, <<>>, 1, Released)),
    {Released, {ok, [#{event_id := Id}], 1, false}} = Apply(11, Due, Replay, Released),
    {Resolved, ok} = Apply(9, Due, Mutation(cancel, <<"x">>), Held),
    {Resolved, {ok, [], 0, false}} = Apply(10, Due, Replay, Resolved),
    {Ready, {error, scheduled_recipient_already_due}} = Apply(6, Due, Cancel, Ready),
    {Ready, {error, scheduled_recipient_not_found}} =
        Apply(6, Due - 1, {cancel_scheduled_recipient, Tenant, 8, Id}, Ready),
    {Cancelled, ok} = Apply(6, Due - 1, Cancel, Ready),
    {Cancelled, ok} = Apply(7, Due, Cancel, Cancelled),
    {Cancelled, {ok, [], 0, false}} = Apply(8, Due, Replay, Cancelled),
    {Cancelled, {ok, []}} = Apply(8, Due, {due_recipient_hints, 64}, Cancelled),
    {Cancelled, {error, s2c_delivery_denied}} = Apply(9, Due, Ack, Cancelled),
    {Cancelled, {ok, duplicate, Id, Partition, 1}} =
        Apply(10, Due, {append_recipient, Tenant, 7, Source, Event}, Cancelled).


immediate_recipient_hint_v37_retries_without_duplicate_test() ->
    Tenant = <<"notice-wake">>, Source = <<"source">>, Uid = 13,
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_recipient:event(Tenant, Uid, Source, <<"body">>),
    State = imboy_journal_wal_machine:init(#{name => recipient_wake_test}),
    Meta = #{machine_version => 37, index => 2, system_time => 1000},
    Append = {append_recipient, Tenant, Uid, Source, Event},
    Due = {due_recipient_hints, 64},
    Apply = fun(Command, Current) -> imboy_journal_wal_machine:apply(Meta, Command, Current) end,
    {Old, {ok, committed, Id, Partition, 1}} =
        imboy_journal_wal_machine:apply(Meta#{machine_version := 36}, Append, State),
    {Old, {ok, []}} = Apply(Due, Old),
    {Committed, {ok, committed, Id, Partition, 1}} = Apply(Append, State),
    {Committed, {ok, [{1000, Id, Tenant, {wal_recipient, Uid}}]}} = Apply(Due, Committed),
    {Committed, {ok, duplicate, Id, Partition, 1}} = Apply(Append, Committed),
    {Committed, {ok, [{1000, Id, Tenant, {wal_recipient, Uid}}]}} = Apply(Due, Committed),
    {Routed, ok} = Apply({complete_recipient_hint, 1000, Id}, Committed),
    {Routed, {ok, []}} = Apply(Due, Routed),
    {Routed, {ok, duplicate, Id, Partition, 1}} = Apply(Append, Routed),
    {Routed, {ok, []}} = Apply(Due, Routed).
