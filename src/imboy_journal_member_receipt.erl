%% Trusted Erlang distribution only. Never sign a caller-provided message.
-module(imboy_journal_member_receipt).
-export([capability/1, receipt/3, preflight/1]).
-define(M,imboy_journal_decision_machine).

%% Authenticate the node-to-key mapping with the same authority as Ra.
provider(Server) ->
    {ok,#{member_pins:=Pins,recovery_keys:=Keys,inventory_signature:=Sig,sign:=Source}} =
        application:get_env(imboy_journal,member_receipt),
    {ok,{{D,T,L},<<Authority:32/binary>>}=Root}=application:get_env(imboy_journal,projection_authority),
    true=element(2,Server)=:=node(),
    Sign=case Source of
        {module,M} when is_atom(M) -> fun M:sign_member/1;
        F when is_function(F,1) -> F
    end,
    true=lists:all(fun(B)->field(B) andalso byte_size(B)=<128 end,[D,T,L]),
    true=is_list(Keys) andalso Keys=/=[] andalso length(Keys)=:=length(lists:usort(Keys)),
    true=lists:all(fun({C,P})->field(C) andalso field(P);(_)->false end,Keys),
    3=map_size(Pins),
    3=length(lists:usort([N||{S,N}<-maps:keys(Pins),is_atom(S),is_atom(N)])),
    4=length(lists:usort([Authority|[Key||<<_:256>>=Key<-maps:values(Pins)]])),
    Bytes=term_to_binary({imboy_inventory_v1,Root,Pins,Keys},[deterministic]),
    true=crypto:verify(eddsa,none,Bytes,Sig,[Authority,ed25519]),
    {Root,maps:get(Server,Pins),Keys,Sign,crypto:hash(sha256,Bytes),lists:sort(maps:keys(Pins))}.

field(B) -> is_binary(B) andalso byte_size(B)>0 andalso byte_size(B)=<256
            andalso binary:match(B,<<0>>)=:=nomatch.

preflight(Server) ->
    try
        {_,Pub,_,Sign,Inventory,_}=provider(Server),
        ok=challenge(Pub,Sign),
        {ok,Inventory}
    catch _:_ -> {error,unconfirmed_supply} end.

challenge(Pub,Sign) ->
    Challenge = <<"imboy_member_boot_v1",(crypto:strong_rand_bytes(32))/binary>>,
    true=crypto:verify(eddsa,none,Challenge,Sign(Challenge),[Pub,ed25519]),
    ok.

capability(Server) ->
    try
        {Root,Pub,[_|_],Sign,Inventory,Members}=provider(Server),
        Version = ?M:version(),
        true = (Version =:= 66 orelse Version =:= 67 orelse Version =:= 68),
        imboy_journal_decision_v66=?M:which_module(66),
        Digests = case ra:aux_command(Server,{member_statement,Server,Root,Members,capability},750) of
            ready ->
                {?M:module_info(md5),imboy_journal_decision_v66:module_info(md5),
                 imboy_journal_projection_decision:module_info(md5)};
            {ready,67} when Version =:= 67 ->
                imboy_journal_decision_v67 = ?M:which_module(67),
                {?M:module_info(md5),imboy_journal_decision_v66:module_info(md5),
                 imboy_journal_projection_decision:module_info(md5),
                 imboy_journal_decision_v67:module_info(md5),imboy_journal_reader_floor:module_info(md5),
                 imboy_journal_wal_machine:module_info(md5)};
            {ready,68} when Version =:= 68 ->
                imboy_journal_decision_v67 = ?M:which_module(67),
                imboy_journal_decision_v68 = ?M:which_module(68),
                {?M:module_info(md5),imboy_journal_decision_v66:module_info(md5),
                 imboy_journal_projection_decision:module_info(md5),
                 imboy_journal_decision_v67:module_info(md5),imboy_journal_reader_floor:module_info(md5),
                 imboy_journal_wal_machine:module_info(md5),imboy_journal_decision_v68:module_info(md5),
                 imboy_journal_enterprise_system_group:module_info(md5),imboy_journal_group_auth:module_info(md5),
                 imboy_journal_enterprise_group_member_batch:module_info(md5),
                 imboy_journal_enterprise_group_member_event:module_info(md5),
                 imboy_journal_enterprise_group_member_authority:module_info(md5)};
            _ -> error(unconfirmed_machine_version)
        end,
        ok=challenge(Pub,Sign),
        {v2,Pub,Inventory,Digests}
    catch _:_ -> unknown end.

receipt(Server,{C,P}=K,Stage)
  when is_binary(C), is_binary(P), byte_size(C)=<256, byte_size(P)=<256,
       (Stage=:=pending orelse Stage=:=terminal) ->
    try
        {v2,Pub,Inventory,_}=capability(Server),
        {Root,Pub,Keys,Sign,Inventory,Members}=provider(Server),
        true=lists:member(K,Keys),
        Msg=ra:aux_command(Server,{member_statement,Server,Root,Members,{K,Stage}},750),
        true=is_binary(Msg),
        <<_:512>>=Sig=Sign(Msg),
        true=crypto:verify(eddsa,none,Msg,Sig,[Pub,ed25519]),
        {ok,Inventory,crypto:hash(sha256,Msg),Sig}
    catch _:_ -> unknown end;
receipt(_,_,_) -> unknown.
