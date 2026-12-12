-module(imboy_journal_peer_leave_tests).
-include_lib("eunit/include/eunit.hrl").

peer_leave_binding_test() ->
    {Id, State} = committed_leave(),
    ?assertEqual({ok, 1}, status(Id, State)),
    ?assertMatch({error, _}, status(<<"wrong">>, State)),
    ?assertMatch({error, _}, imboy_journal_recipient:peer_leave_status(
        Id, <<"other">>, 102, 19, 1, 101, 2, State)),
    ?assertMatch({error, _}, imboy_journal_recipient:peer_leave_status(
        Id, <<"tenant">>, 103, 19, 1, 101, 2, State)),
    ?assertMatch({error, _}, imboy_journal_recipient:peer_leave_status(
        Id, <<"tenant">>, 102, 19, 1, 101, 4, State)),
    Events = maps:get(events, State),
    Stored = maps:get(Id, Events),
    WrongIndex = State#{events := Events#{Id := Stored#{raft_index := 88}}},
    ?assertMatch({error, _}, status(Id, WrongIndex)).

peer_leave_tenure_test() ->
    {Id, State} = committed_leave(),
    ?assertEqual({ok, 1}, status(Id, State#{delete_member_since => #{{19, 1, 102} => 3}})),
    ?assertEqual({ok, false}, status(Id, State#{delete_member_since => #{{19, 1, 102} => 4}})),
    Members = maps:get({19, 1}, maps:get(group_members, State)),
    lists:foreach(fun({Uid, Status, Version}) ->
        Changed = Members#{Uid := #{version => Version, status => Status, muted_until_ms => 0}},
        ?assertEqual({ok, false}, status(Id, State#{group_members := #{{19, 1} => Changed}}))
    end, [{102, revoked, 2}, {101, active, 3}, {101, revoked, 4}]).

peer_leave_retirement_test() ->
    {Id, State} = committed_leave(),
    Partition = <<"c2g:19">>,
    lists:foreach(fun(Owner) ->
        ?assertEqual({ok, false}, status(Id, State#{partition_owners := #{Partition => Owner}}))
    end, [{{active, 1}, {retired, 1}}, {{retired, 1}, {active, 2}}, {{active, 2}, {retired, 2}}]),
    lists:foreach(fun(Uncertain) ->
        ?assertEqual({error, group_owner_mismatch}, status(Id, Uncertain))
    end, [State#{partition_owners := #{}}, State#{partition_cutovers := #{}},
          State#{partition_owners := #{Partition => {{active, 1}, {retired, unknown}}}}]).

status(Id, State) ->
    imboy_journal_recipient:peer_leave_status(Id, <<"tenant">>, 102, 19, 1, 101, 2, State).

committed_leave() ->
    Tenant = <<"tenant">>,
    Meta = #{machine_version => 47, index => 1, system_time => 1000},
    Member = #{version => 1, status => active, muted_until_ms => 0},
    Empty = imboy_journal_wal_machine:init(#{name => peer_leave}),
    {Active, {ok, _}} = imboy_journal_wal_machine:apply(Meta,
        {activate_group_baseline, 19, Tenant, 1, 0, #{101 => Member, 102 => Member}}, Empty),
    Identity = #{tenant => Tenant, actor => 101, device => <<"d">>, session => <<"s">>},
    {Ready, {ok, Versions}} = imboy_journal_wal_machine:apply(Meta#{index := 2},
        {ensure_lease_versions, session, Identity}, Active),
    Proof = Identity#{aud => session, issued_at_ms => 900, expires_at_ms => 2000, versions => Versions},
    {ok, Source} = imboy_journal_group_auth:leave_event(19, 1, 1, Proof),
    Event = Source#{schema_version := 2},
    Notices = imboy_journal_group_auth:leave_notices(Tenant, Event, [101, 102]),
    Index = imboy_journal_group_auth:group_notice_index(Notices),
    {Left, {ok, revoked, 2}} = imboy_journal_wal_machine:apply(Meta#{index := 3},
        {leave_group_with_notices, 19, 1, 1, Proof, Event, Index}, Ready),
    {maps:get(event_id, proplists:get_value(102, Notices)), Left}.
