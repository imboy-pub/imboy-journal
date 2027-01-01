-module(imboy_journal_embedded_v68_reader_tests).
-include_lib("eunit/include/eunit.hrl").

restricted_family_test() ->
    M=imboy_journal_embedded_reader,
    System=#{schema_version=>5,event_type=><<"message.c2g.accepted">>},
    Batch=#{schema_version=>1,event_type=><<"group.member.system.batch.v1">>},
    Item=#{schema_version=>1,event_type=><<"group.member.system.item.v1">>},
    Old=#{schema_version=>4,event_type=><<"message.c2g.accepted">>},
    ?assert(M:restricted_result({ok,System})),
    ?assert(M:restricted_result({ok,[Old,Batch]})),
    ?assert(M:restricted_result({ok,#{events=>[Item]}})),
    ?assertNot(M:restricted_result({ok,[Old]})),
    ?assertNot(M:restricted_result({error,not_found})).

manifest_identity_requires_loaded_exact_bundle_test() ->
    M=imboy_journal_embedded_reader,
    {ok,Fp,Digest}=M:identity([?MODULE]),
    ?assertEqual(64,byte_size(Fp)),
    ?assertEqual(32,byte_size(Digest)),
    ?assertEqual({error,reader_bundle_unverified},M:identity([?MODULE,?MODULE])),
    ?assertEqual({error,reader_bundle_unverified},M:identity([])),
    ?assertEqual({error,reader_bundle_unverified},M:identity([nonexistent_test_reader_module])),
    ok=M:clear(),
    try
        ?assertEqual({error,reader_admission_required},M:registered()),
        ?assertEqual({error,reader_bundle_unverified},M:register([?MODULE],binary:copy(<<"a">>,64),2)),
        ok=M:register([?MODULE],Fp,2),
        ?assertEqual({ok,Fp,2},M:registered())
    after ok=M:clear() end.

%% Actual fresh owned peer store. Fixture module represents a synthetic reader
%% bundle for testing the admission mechanism, NOT a production B proof.
%% Complete actual schema5 system append/read and old executable downgrade
%% are separately required on the integrated B/J candidate.
embedded_shared_floor_restart_test_() ->
    {timeout,45,fun() ->
        Dir=filename:join("/tmp","journal-embedded-v68-"++os:getpid()++"-"++
            integer_to_list(erlang:unique_integer([positive]))),
        ok=file:make_dir(Dir),
        Modules=[?MODULE],
        try
            with_store(Dir,fun(Peer) ->
                await_v4(Peer,20),
                ?assertMatch({error,_},peer:call(Peer,imboy_journal,register_embedded_system_reader,[Modules,5000])),
                {ok,ok,_}=peer:call(Peer,imboy_journal,install_embedded_system_reader_floor,
                    [2,Modules,[],crypto:hash(sha256,<<"synthetic v5 reader receipt">>),5000]),
                {ok,Fp,2}=peer:call(Peer,imboy_journal,embedded_system_reader_epoch,[5000]),
                ?assertEqual(64,byte_size(Fp)),
                ?assertEqual(true,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000]))
            end),
            with_store(Dir,fun(Peer) ->
                %% Floor is durable; process-local attestation is not.
                ?assertMatch({error,_},peer:call(Peer,imboy_journal,embedded_system_reader_epoch,[5000])),
                ?assertMatch({error,_},peer:call(Peer,imboy_journal,register_embedded_system_reader,[[imboy_journal],5000])),
                ?assertEqual(false,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000])),
                ok=peer:call(Peer,imboy_journal,register_embedded_system_reader,[Modules,5000]),
                ?assertMatch({ok,_,2},peer:call(Peer,imboy_journal,embedded_system_reader_epoch,[5000])),
                ?assertEqual(true,peer:call(Peer,imboy_journal,c2g_attachment_write_ready,[5000]))
            end)
        after file:del_dir_r(Dir) end
    end}.

await_v4(_,0)->error(reader_floor_not_ready);
await_v4(Peer,N)->
    case peer:call(Peer,imboy_journal,ensure_embedded_reader_floor,[crypto:hash(sha256,<<"v4 fixture">>),1000],2000) of
        true->ok;
        false->timer:sleep(100),await_v4(Peer,N-1)
    end.

with_store(Dir,Fun)->
    Paths=[filename:absname(P)||P<-code:get_path(),filelib:is_dir(P)],
    {ok,Peer,_}=peer:start(#{connection=>standard_io,peer_down=>continue,
        args=>["+S","2","-pa"|lists:reverse(Paths)]}),
    try
        {ok,_}=peer:call(Peer,imboy_journal_single_recovery_tests,open_store,
            [Dir,[{required_consumers,[<<"pg">>]}]],20000),
        Fun(Peer),
        ok=peer:call(Peer,application,stop,[imboy_journal],15000)
    after peer:stop(Peer) end.
