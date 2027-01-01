-module(imboy_journal_enterprise_system_group_tests).
-include_lib("eunit/include/eunit.hrl").

identity_binding_test() ->
    M = imboy_journal_enterprise_system_group,
    Org = 11, Source = 21, Group = 31, Shadow = 41, Display = <<"OA">>,
    Target = {M:target_key(Org, Source, Group), 2, M:target_value(Shadow, Display)},
    Account = {<<"enterprise-account:41">>, 3, <<"active:3">>},
    SourceRule = {<<"enterprise-source-authority:integration_system:21">>, 4, <<1>>},
    Auth = #{organization_id => Org, credential_domain => integration_system,
        authority_revisions => [SourceRule], resource_revisions => [Account, Target]},
    ?assert(M:identity_bound(Org, Source, Group, Shadow, Display, Auth)),
    ?assertNot(M:identity_bound(Org, Source, Group + 1, Shadow, Display, Auth)),
    ?assertNot(M:identity_bound(Org, Source + 1, Group, Shadow, Display, Auth)),
    ?assertNot(M:identity_bound(Org + 1, Source, Group, Shadow, Display, Auth)),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow + 1, Display, Auth)),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, <<"fake">>, Auth)),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display, Auth#{credential_domain => application})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display, Auth#{authority_revisions => []})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display,
        Auth#{authority_revisions => [SourceRule, {<<"enterprise-source-authority:integration_system:22">>, 1, <<1>>}]})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display, Auth#{resource_revisions => [Account]})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display,
        Auth#{resource_revisions => [Account, setelement(3, Target, <<0>>)]})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display,
        Auth#{resource_revisions => [Account, Target, setelement(3, Target, <<0>>)]})),
    ?assertNot(M:identity_bound(Org, Source, Group, Shadow, Display,
        Auth#{resource_revisions => [setelement(3, Account, <<"active:0">>), Target]})).
