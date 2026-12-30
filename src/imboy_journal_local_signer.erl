%% Runtime-only, local Ed25519 seeds. Never sign inventory approvals.
-module(imboy_journal_local_signer).
-include_lib("kernel/include/file.hrl").
-export([sign_member/1,sign_projection/1]).

sign_member(<<"imboy_member_boot_v1",_:256>>=B) -> sign(member_seed_file,B);
sign_member(<<"imboy-terminal-v1",_:256,_/binary>>=B) when byte_size(B)=<4096 ->
    sign(member_seed_file,B);
sign_member(_) -> error(invalid_member_statement).

sign_projection(<<"imboy_projection_boot_v1",_:256>>=B) -> sign(authority_seed_file,B);
sign_projection(<<131,104,_,_/binary>>=B) when byte_size(B)=<16384 ->
    %% Only the trusted local coordinator can request runtime commands.
    true=self()=:=whereis(msg_journal_grant_coordinator),
    {ok,{Domain,Pub}}=application:get_env(imboy_journal,projection_authority),
    case binary_to_term(B,[safe]) of
        {imboy_projection_v1,Domain,_,_,_} -> ok;
        {imboy_projection_v2,Domain,_,_,_,_} -> ok;
        {imboy_publish_v1,Domain,_,_,_,_} -> ok;
        {imboy_settle_v1,Pub,_,_,_,_} -> ok;
        {imboy_release_v1,Pub,_,_,_,_} -> ok;
        _ -> error(invalid_projection_statement)
    end,
    sign(authority_seed_file,B);
sign_projection(_) -> error(invalid_projection_statement).

sign(Key,B) ->
    try
        {ok,Path}=application:get_env(imboy_journal,Key),
        absolute=filename:pathtype(Path),
        {ok,#file_info{type=regular,inode=Id}}=file:read_link_info(Path),
        {ok,F}=file:open(Path,[raw,binary,read]),
        try
            {ok,#file_info{type=regular,inode=Id,size=32,mode=Mode,links=1}}=
                file:read_file_info(F),
            0=Mode band 8#177,
            {ok,<<Seed:32/binary>>}=file:read(F,33),
            crypto:sign(eddsa,none,B,[Seed,ed25519])
        after file:close(F) end
    catch _:_ -> error(projection_signer_unavailable) end.
