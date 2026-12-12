-module(imboy_journal_revision_fence_tests).
-include_lib("eunit/include/eunit.hrl").

transition_test() ->
    Key = <<"resource:42">>,
    Meta = #{machine_version => 32, index => 1},
    Run = fun(Tenant, Op, State) ->
        imboy_journal_wal_machine:apply(Meta, {revision_fence, Tenant, Op}, State)
    end,
    A = <<"a">>,
    {#{}, missing} = Run(A, {read, Key}, #{}),
    {S1, ok} = Run(A, {prepare, Key, 10, <<>>}, #{}),
    {S1, ok} = Run(A, {prepare, Key, 10, <<>>}, S1),
    {S1, {pending, 10}} = Run(A, {read, Key}, S1),
    {S1, missing} = Run(<<"b">>, {read, Key}, S1),
    {S1, {error, revision_fence_conflict}} = Run(A, {prepare, Key, 11, <<>>}, S1),
    {S2, ok} = Run(A, {resolve, Key, 10, <<"allowed">>}, S1),
    {S3, ok} = Run(A, {prepare, Key, 11, <<>>}, S2),
    {S3, {pending, 11}} = Run(A, {read, Key}, S3),
    Other = <<"other">>,
    {S3, {ok, #{Key := {pending, 11}, Other := missing}}} = Run(A, {read_many, [Key, Other]}, S3),
    {S3, {ok, #{Key := missing}}} = Run(<<"b">>, {read_many, [Key]}, S3),
    {S3, {error, invalid_revision_fence}} = Run(A, {read_many, [Key, not_binary]}, S3),
    {S3, {error, invalid_revision_fence}} = Run(A, {read_many, lists:duplicate(17, Key)}, S3),
    {S3, {error, revision_fence_conflict}} = Run(A, {resolve, Key, 10, <<"allowed">>}, S3),
    {S4, ok} = Run(A, {resolve, Key, 11, <<"denied">>}, S3),
    {S4, ok} = Run(A, {resolve, Key, 11, <<"denied">>}, S4),
    {S4, {error, revision_fence_conflict}} = Run(A, {resolve, Key, 11, <<"allowed">>}, S4),
    {S4, {resolved, 11, <<"denied">>}} = Run(A, {read, Key}, S4),
    ?assertEqual({S4, {error, unsupported_command}},
        imboy_journal_wal_machine:apply(Meta#{machine_version => 31},
            {revision_fence, A, {read, Key}}, S4)).
