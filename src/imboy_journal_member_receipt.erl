%% Trusted Erlang distribution only. Never sign a caller-provided message.
-module(imboy_journal_member_receipt).
-export([capability/1, receipt/3, preflight/1]).
-export([workspace_ready/2, workspace_capability/2, workspace_bundle/0]).
-ifdef(TEST).
-export([workspace_replies_match/4]).
-endif.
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
                 imboy_journal_enterprise_group_member_authority:module_info(md5),
                 imboy_journal_group_removal:module_info(md5),imboy_journal:module_info(md5)};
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


%% Exact loaded executable inventory, not a string version. The previously
%% unpublished V68 binary cannot pass because this explicit capability and
%% the new module digests differ. Never add a generic remote-code operation.
workspace_bundle() ->
    try
        Modules=[imboy_journal,imboy_journal_wal_machine,imboy_journal_decision_machine,
            imboy_journal_decision_v68,imboy_journal_group_auth,imboy_journal_group_removal,
            imboy_journal_parent_auth,imboy_journal_member_receipt,imboy_journal_retention],
        Loaded=[begin
            {module,M}=code:ensure_loaded(M),
            Md5=M:module_info(md5),
            {M,Bytes,_}=code:get_object_code(M),
            {ok,{M,Md5}}=beam_lib:md5(Bytes),
            {M,Md5}
        end||M<-Modules],
        {ok,crypto:hash(sha256,term_to_binary({workspace_human_v68,Loaded},[deterministic]))}
    catch _:_ -> unknown end.

%% Standalone uses its true local sole voter; the clustered path uses the
%% existing signed provider inventory and explicit current per-voter statement.
workspace_ready(Server,Timeout) when Timeout=:=infinity; is_integer(Timeout),Timeout>0 ->
    End=erlang:monotonic_time(millisecond)+min(2000,Timeout),
    try
        {ok,Digest}=workspace_bundle(),
        {ok,Members0,_}=ra:members(Server,workspace_remaining(End)),
        Members=lists:sort(Members0),
        case {application:get_env(imboy_journal,mode,single),Members} of
            {single,[Server]} when element(2,Server)=:=node() ->
                {ready,68,Digest}=ra:aux_command(Server,{workspace_human_capability,Server},workspace_remaining(End)),
                true;
            {cluster,[_,_,_]} ->
                {_,_,_,_,Inventory,Members}=provider(Server),
                {ok,#{member_pins:=Pins}}=application:get_env(imboy_journal,member_receipt),
                Requests=[{V,erpc:send_request(N,?MODULE,workspace_capability,
                    [V,workspace_remaining(End)])}||V={_,N}<-Members],
                Replies=[{V,try erpc:receive_response(R,workspace_remaining(End))
                    catch _:_ -> unknown end}||{V,R}<-Requests],
                workspace_replies_match(Replies,Members,Pins,{Inventory,Digest});
            _ -> false
        end
    catch _:_ -> false end;
workspace_ready(_,_) -> false.

workspace_remaining(End) -> max(0,End-erlang:monotonic_time(millisecond)).

workspace_capability(Server,Timeout) when is_integer(Timeout),Timeout>0 ->
    try
        {Root,Pub,_,Sign,Inventory,Members}=provider(Server),
        {ok,Digest}=workspace_bundle(),
        {ready,68,Digest}=ra:aux_command(Server,{member_statement,Server,Root,Members,workspace_human_capability},min(750,Timeout)),
        ok=challenge(Pub,Sign),
        {workspace_human_v68,Pub,Inventory,Digest}
    catch _:_ -> unknown end;
workspace_capability(_,_) -> unknown.

workspace_replies_match(Replies,Members,Pins,{Inventory,Digest}) ->
    length(Replies)=:=length(Members) andalso
    lists:sort([V||{V,_}<-Replies])=:=Members andalso
    lists:all(fun({V,{workspace_human_v68,Pub,Inv,D}})->
        Pub=:=maps:get(V,Pins,undefined) andalso Inv=:=Inventory andalso D=:=Digest;
        (_)->false
    end,Replies).
