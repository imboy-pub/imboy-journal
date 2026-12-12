-module(imboy_journal_fenced_append_tests).
-include_lib("eunit/include/eunit.hrl").

ordered_preconditions_test() ->
    Now = 100000,
    Tenant = <<"channel-test">>,
    S0 = imboy_journal_wal_machine:init(#{name => fenced_append}),
    Identity = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"session">>},
    {Bound, {ok, Versions}} = run(44, Now, {ensure_lease_versions, session, Identity}, S0),
    Proof = Identity#{aud => session, versions => Versions, issued_at_ms => Now - 1,
        expires_at_ms => Now + 30000},
    Policy = <<"channel-feed-policy:17">>,
    Role = <<"channel-admin:17:11">>,
    S1 = resolve(Bound, Tenant, Role, <<1>>, Now),
    S = resolve(S1, Tenant, Policy, <<"ready">>, Now),
    Request = #{scope => <<"channel:17">>, request_id => <<"req1">>, payload => <<"opaque">>,
        expected_head => 0, expected_revisions => [{Role, 1, <<1>>}, {Policy, 1, <<"ready">>}]},
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_fenced_append:event(Request, Proof),
    Cmd = {append_fenced_event, Request, Proof, Event},
    ?assertEqual({S, {error, unsupported_command}}, run(43, Now, Cmd, S)),
    ?assertEqual({S, {error, authorization_required}}, run(44, Now, {append, Event}, S)),
    ?assertEqual({S1, {error, revision_precondition_failed}}, run(44, Now, Cmd, S1)),
    {Published, {ok, committed, Id, Partition, 1}} = run(44, Now, Cmd, S),
    {ok, #{accepted_at_ms := Now}} =
        imboy_journal_wal_machine:query_event_metadata(Id, Published),
    {Published, {ok, duplicate, Id, Partition, 1}} = run(44, Now + 1, Cmd, Published),
    ?assertEqual({Published, {error, idempotency_conflict}},
        request_at(Now + 1, Request#{payload => <<"different">>}, Proof, Published)),
    Next = Request#{request_id => <<"req2">>, payload => <<"second">>},
    ?assertEqual({Published, {error, partition_sequence_mismatch}},
        request_at(Now + 2, Next, Proof, Published)),
    {After, {ok, committed, _, Partition, 2}} =
        request_at(Now + 2, Next#{expected_head => 1}, Proof, Published),

    Hash = crypto:hash(sha256, term_to_binary(Event, [deterministic, {minor_version, 2}])),
    ?assertEqual({After, ok}, run(44, Now, {verify_fenced_event, Id, Partition, 1, Now, Hash}, After)),
    ?assertEqual({After, {error, untrusted_fenced_event}},
        run(44, Now, {verify_fenced_event, Id, <<"other">>, 1, Now, Hash}, After)),
    ?assertEqual({After, {error, lease_expired}}, run(44, Now + 30000, Cmd, After)),
    {Revoked, ok} = run(44, Now + 2, {set_lease_fence, {device, Tenant, 11, <<"d">>}, 2, revoked}, After),
    ?assertEqual({Revoked, {error, lease_fence_mismatch}}, run(44, Now + 3, Cmd, Revoked)),
    {Held, ok} = run(44, Now + 3, {revision_fence, Tenant, {prepare, Policy, 2, <<>>}}, After),
    ?assertEqual({Held, {error, revision_precondition_failed}}, run(44, Now + 4, Cmd, Held)).

request_at(Now, Request, Proof, State) ->
    {ok, Event} = imboy_journal_fenced_append:event(Request, Proof),
    run(44, Now, {append_fenced_event, Request, Proof, Event}, State).

resolve(State, Tenant, Key, Value, Now) ->
    {Pending, ok} = run(44, Now, {revision_fence, Tenant, {prepare, Key, 1, <<>>}}, State),
    {Resolved, ok} = run(44, Now, {revision_fence, Tenant, {resolve, Key, 1, Value}}, Pending),
    Resolved.

run(Version, Now, Command, State) ->
    case imboy_journal_wal_machine:apply(#{machine_version => Version, index => Now,
        system_time => Now}, Command, State) of
        {Next, Reply, _} -> {Next, Reply};
        Pair -> Pair
    end.

fenced_projection_retention_test_() ->
    [?_test(check_retention(Version)) || Version <- [44, 45]].

check_retention(AppendVersion) ->
    Now = 100000,
    Tenant = <<"retention-test">>,
    Consumer = <<"pg">>,
    S0 = imboy_journal_wal_machine:init(#{name => fenced_retention, required_consumers => [Consumer]}),
    Identity = #{tenant => Tenant, actor => 11, device => <<"d">>, session => <<"session">>},
    {Bound, {ok, Versions}} = run(AppendVersion, Now, {ensure_lease_versions, session, Identity}, S0),
    Proof = Identity#{aud => session, versions => Versions, issued_at_ms => Now - 1,
        expires_at_ms => Now + 30000},
    Policy = <<"feed-policy">>,
    Ready = resolve(Bound, Tenant, Policy, <<"ready">>, Now),
    Request = #{scope => <<"channel:17">>, request_id => <<"retention">>, payload => <<"opaque">>,
        expected_head => 0, expected_revisions => [{Policy, 1, <<"ready">>}]},
    {ok, #{event_id := Id, partition_key := Partition} = Event} =
        imboy_journal_fenced_append:event(Request, Proof),
    {Published, {ok, committed, Id, Partition, 1}} =
        run(AppendVersion, Now, {append_fenced_event, Request, Proof, Event}, Ready),
    Reclaim = {reclaim_expired_group, Partition},
    Until = Now + 3600000,
    {BeforeProjection, ok} = run(45, Until, Reclaim, Published),
    ?assertMatch({ok, _}, imboy_journal_wal_machine:query_event_metadata(Id, BeforeProjection)),
    {Projected, {ok, checkpointed, 1}} =
        run(45, Now + 1, {checkpoint, Consumer, Partition, 1}, Published),
    {Early, ok} = run(45, Until - 1, Reclaim, Projected),
    ?assertMatch({ok, _}, imboy_journal_wal_machine:query_event_metadata(Id, Early)),
    ?assertEqual([], imboy_journal_wal_machine:tick(Until - 1, Early)),
    ?assertEqual([{append, Reclaim, noreply}], imboy_journal_wal_machine:tick(Until, Early)),
    {Expired, ok} = run(45, Until, Reclaim, Early),
    ?assertEqual(error, imboy_journal_wal_machine:query_event_metadata(Id, Expired)),
    ?assertEqual([], imboy_journal_wal_machine:tick(Until, Expired)).
