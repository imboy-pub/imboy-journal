-module(imboy_journal_owner_tests).
-include_lib("eunit/include/eunit.hrl").

-define(P, <<"partition-x">>).
-define(E, #{event_id => <<"one">>, idempotency_key => <<"key">>, partition_key => ?P,
              event_type => <<"accepted">>, schema_version => 1, payload => <<"opaque">>}).

old_snapshot_and_machine_version_test() ->
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    false = maps:is_key(partition_owners, S0),
    M0 = #{index => 1, machine_version => 0},
    {S0, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(M0, transition(unowned, {active, 11}), S0),
    {S0, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(M0, {append_if_owner, 11, ?E}, S0),
    {S1, {ok, committed, _, ?P, 1}} =
        imboy_journal_wal_machine:apply(M0, {append, ?E}, S0),
    {S2, {ok, {active, 11}}} = advance(transition(unowned, {active, 11}), S1),
    {S2, {error, partition_owner_mismatch}} = advance({append, ?E}, S2),
    {S2, {ok, duplicate, _, ?P, 1}} = advance({append_if_owner, 11, ?E}, S2).

owner_lifecycle_is_a_compare_and_swap_test() ->
    Event = ?E,
    S0 = imboy_journal_wal_machine:init(#{name => test}),
    Claim = transition(unowned, {active, 11}),
    Retire = transition({active, 11}, {retired, 11}),
    Next = transition({retired, 11}, {active, 17}),
    {S0, {error, partition_owner_mismatch}} = advance({append_if_owner, 11, ?E}, S0),
    {S1, {ok, {active, 11}}} = advance(Claim, S0),
    {S1, {ok, {active, 11}}} = advance(Claim, S1),
    {S1, {error, invalid_owner_transition}} =
        advance(transition({active, 11}, {active, 17}), S1),
    {S1, {error, partition_owner_mismatch}} = advance({append, ?E}, S1),
    {S1, {error, partition_owner_mismatch}} = advance({append_if_owner, 12, ?E}, S1),
    {S2, {ok, committed, _, ?P, 1}} = advance({append_if_owner, 11, ?E}, S1),
    {S2, {error, idempotency_conflict}} =
        advance({append_if_owner, 11, Event#{payload => <<"changed">>}}, S2),
    {S3, {ok, {retired, 11}}} = advance(Retire, S2),
    {S3, {ok, {retired, 11}}} = advance(Retire, S3),
    {S3, {error, partition_owner_mismatch}} = advance(Claim, S3),
    {S3, {error, partition_owner_mismatch}} = advance({append_if_owner, 11, ?E}, S3),
    {S3, {error, invalid_owner_transition}} =
        advance(transition({retired, 11}, {active, 11}), S3),
    {S4, {ok, {active, 17}}} = advance(Next, S3),
    {S4, {ok, {active, 17}}} = advance(Next, S4),
    {S4, {error, partition_owner_mismatch}} = advance(Retire, S4),
    {S4, {error, partition_owner_mismatch}} =
        advance(transition({retired, 14}, {active, 17}), S4),
    {S4, {error, partition_owner_mismatch}} = advance({append_if_owner, 11, ?E}, S4),
    {S4, {ok, duplicate, _, ?P, 1}} = advance({append_if_owner, 17, ?E}, S4),
    Other = Event#{partition_key => <<"other">>, event_id => <<"other">>, idempotency_key => <<"other">>},
    {_, {ok, committed, _, <<"other">>, 1}} = advance({append, Other}, S4).

existing_long_partition_key_can_be_protected_test() ->
    State = imboy_journal_wal_machine:init(#{name => test}),
    Long = binary:copy(<<"p">>, 1024),
    E = ?E,
    Event = E#{partition_key => Long},
    {Unowned, {ok, committed, _, Long, 1}} = advance({append, Event}, State),
    {Owned, {ok, {active, 3}}} =
        advance({transition_partition_owner, Long, unowned, {active, 3}}, Unowned),
    {Owned, {error, partition_owner_mismatch}} = advance({append, Event}, Owned).

reject_invalid_transitions_test() ->
    State = imboy_journal_wal_machine:init(#{name => test}),
    lists:foreach(fun(Command) ->
        ?assertEqual({State, {error, invalid_owner_transition}}, advance(Command, State))
    end, [{transition_partition_owner, P, unowned, {active, 1}} || P <- [<<>>, bad]] ++
         [transition(unowned, {active, Bad}) || Bad <- [0, -1, 1.5, infinity, 1 bsl 63]] ++
         [transition(unowned, unowned), transition({retired, 11}, {active, 10})]).

advance(Command, State) ->
    imboy_journal_wal_machine:apply(#{index => 5, machine_version => 1}, Command, State).

transition(From, To) -> {transition_partition_owner, ?P, From, To}.
