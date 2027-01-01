-module(imboy_journal_enterprise_group_member_event_tests).
-include_lib("eunit/include/eunit.hrl").

-define(MOD, imboy_journal_enterprise_group_member_event).
-define(MAX, 16#7fffffffffffffff).

identity() -> #{tenant => <<"t1">>, organization_id => 701, source_id => 702,
    group_id => 88, epoch => 1, operation_id => <<0:128>>, request_digest => <<1:256>>,
    parent_revision => 5, parent_token_digest => <<2:256>>, operation => add,
    credential_epoch => 1, credential_id => 703, workspace_id => 704,
    binding_revision_key => <<"enterprise-organization-binding:702:fixture">>,
    entitlement_digest => <<4:256>>}.
effect(Uid, Ordinal, Kind, Before, After) ->
    #{uid => Uid, ordinal => Ordinal, kind => Kind, before => Before, 'after' => After,
        changed => Before =/= After}.
effects() -> [effect(2, 1, admit, absent, {active, 1, 1}),
    effect(2, 2, already_member, {active, 1, 1}, {active, 1, 1}),
    effect(3, 3, rejoin, {revoked, 2}, {active, 3, 1})].

unique_coordinates_and_canonical_receipt_test() ->
    I = identity(), E = effects(),
    {ok, Receipt, [{11, First}, {12, Second}]} = ?MOD:build(I, E, 11, 77),
    #{coordinates := [C1, C2], effects := E, group_position := 77} = Receipt,
    ?assertMatch(#{ordinal := 1, seq := 11}, C1),
    ?assertMatch(#{ordinal := 3, seq := 12}, C2),
    ?assertNotEqual(maps:get(event_id, First), maps:get(event_id, Second)),
    ?assertEqual({ok, Receipt}, ?MOD:decode_first(<<"c2gctl:88">>, 11, First#{partition_seq => 11})),
    ?assertEqual(ok, ?MOD:verify_followup(<<"c2gctl:88">>, 12, Second#{partition_seq => 12}, Receipt)),
    ?assertEqual({ok, Receipt, [{11, First}, {12, Second}]}, ?MOD:build(I, E, 11, 77)),
    ?assert(?MOD:reserved(First)),
    ?assert(?MOD:reserved(Second)),
    ?assertEqual(<<"integration-system:702">>, maps:get(producer_id, First)).

wrong_sequence_partition_producer_receipt_rejected_test() ->
    {ok, Receipt, [{11, First}, {12, Second}]} = ?MOD:build(identity(), effects(), 11, 77),
    Err = {error, invalid_system_member_batch_event},
    ?assertEqual(Err, ?MOD:decode_first(<<"c2gctl:89">>, 11, First)),
    ?assertEqual(Err, ?MOD:decode_first(<<"c2gctl:88">>, 12, First)),
    ?assertEqual(Err, ?MOD:decode_first(<<"c2gctl:88">>, 11, First#{partition_seq => 12})),
    ?assertEqual(Err, ?MOD:decode_first(<<"c2gctl:88">>, 11, First#{producer_id := <<"1">>})),
    ?assertEqual(Err, ?MOD:verify_followup(<<"c2gctl:88">>, 12, Second, Receipt#{receipt_digest := <<0:256>>})),
    ?assertEqual(Err, ?MOD:verify_followup(<<"c2gctl:88">>, 11, Second, Receipt)),
    ?assertEqual(Err, ?MOD:verify_followup(<<"c2gctl:88">>, 12, Second#{payload := <<>>}, Receipt)).

same_operation_conflicting_digest_identity_stable_test() ->
    I = identity(), E = effects(),
    {ok, R1, [{11, F1}, _]} = ?MOD:build(I, E, 11, 77),
    {ok, R2, [{11, F2}, _]} = ?MOD:build(I#{request_digest := <<3:256>>}, E, 11, 77),
    ?assertEqual(maps:get(event_id, F1), maps:get(event_id, F2)),
    ?assertNotEqual(maps:get(receipt_digest, R1), maps:get(receipt_digest, R2)),
    ?assertNotEqual(maps:get(payload, F1), maps:get(payload, F2)).

no_change_receipt_no_control_event_test() ->
    E = [effect(2, 1, already_member, {active, 1, 1}, {active, 1, 1})],
    {ok, Receipt, []} = ?MOD:build(identity(), E, 11, 77),
    ?assertMatch(#{coordinates := [], effects := E, receipt_digest := <<_:256>>}, Receipt).

invalid_effect_or_overflow_rejected_test() ->
    Err = {error, invalid_system_member_batch_event},
    ?assertEqual(Err, ?MOD:build(identity(), effects(), ?MAX, 77)),
    ?assertEqual(Err, ?MOD:build(identity(), [effect(1, 1, revoke, {active, 1, 5}, {revoked, 2})], 1, 0)),
    ?assertEqual(Err, ?MOD:build(identity(), [effect(2, 2, admit, absent, {active, 1, 1})], 1, 0)),
    ?assertEqual(Err, ?MOD:build((identity())#{source_id := 0}, effects(), 1, 0)),
    ?assertEqual(Err, ?MOD:build(identity(),
        [effect(2, 1, revoke, {active, 1, 1}, {revoked, 2})], 1, 0)),
    ?assertEqual(Err, ?MOD:build(identity(),
        [effect(2, 1, admit, absent, {active, 1, 1}),
         effect(2, 2, already_member, {active, 2, 1}, {active, 2, 1})], 1, 0)).
