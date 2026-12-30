-module(imboy_journal_local_signer_tests).
-include_lib("eunit/include/eunit.hrl").
-define(S,imboy_journal_local_signer).

domain_separation_test() ->
    Member = <<"imboy_member_boot_v1",0:256>>,
    Authority = <<"imboy_projection_boot_v1",0:256>>,
    ?assertError(invalid_member_statement,?S:sign_member(Authority)),
    ?assertError(invalid_projection_statement,?S:sign_projection(Member)),
    ?assertError(invalid_member_statement,?S:sign_member(<<0:512>>)).

protected_seed_test() ->
    undefined=application:get_env(imboy_journal,member_seed_file),
    Dir=filename:join(os:getenv("TMPDIR","/tmp"),binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(16)))),
    ok=file:make_dir(Dir),
    ok=file:change_mode(Dir,8#700),
    File=filename:join(Dir,"synthetic"),
    Link=filename:join(Dir,"link"),
    B = <<"imboy_member_boot_v1",0:256>>,
    try
        ok=file:write_file(File,<<0:256>>,[exclusive]),
        ok=application:set_env(imboy_journal,member_seed_file,File),
        ok=file:change_mode(File,8#640),
        ?assertError(projection_signer_unavailable,?S:sign_member(B)),
        ok=file:change_mode(File,8#400),
        ?assertEqual(64,byte_size(?S:sign_member(B))),
        ok=file:make_symlink(File,Link),
        ok=application:set_env(imboy_journal,member_seed_file,Link),
        ?assertError(projection_signer_unavailable,?S:sign_member(B))
    after
        application:unset_env(imboy_journal,member_seed_file),
        file:delete(Link),file:delete(File),file:del_dir(Dir)
    end.
