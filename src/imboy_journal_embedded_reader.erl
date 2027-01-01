-module(imboy_journal_embedded_reader).
-moduledoc "Runtime registration bound to actual loaded reader bundle and explicit schema-5 floor.".
-export([identity/1, register/3, registered/0, clear/0, restricted_result/1]).
-define(KEY, {?MODULE, registered}).

%% Journal remains product-independent. The trusted deployment controller
%% chooses the exact reader bundle; Ra's authorized fingerprint binds it.
-spec identity([atom()]) -> {ok, binary(), binary()} | {error, reader_bundle_unverified}.
identity(Modules) when is_list(Modules), length(Modules) > 0, length(Modules) =< 32 ->
    try
        true = length(lists:usort(Modules)) =:= length(Modules),
        Digests = [loaded_reader(M) || M <- Modules],
        Digest = crypto:hash(sha256,term_to_binary({c2g_reader_v5,Digests},[deterministic])),
        Fp = binary:encode_hex(crypto:hash(sha256,<<"imboy-embedded-reader-v5:",Digest/binary>>),lowercase),
        {ok,Fp,Digest}
    catch _:_ -> {error,reader_bundle_unverified} end;
identity(_) -> {error,reader_bundle_unverified}.

loaded_reader(M) when is_atom(M) ->
    {module,M}=code:ensure_loaded(M),
    Loaded=M:module_info(md5),
    {M,Bytes,_}=code:get_object_code(M),
    {ok,{M,Loaded}}=beam_lib:md5(Bytes),
    {M,Loaded}.

%% Only called by facade after committed schema-5 cohort equality check.
register(Modules,Fp,Epoch) ->
    case identity(Modules) of
        {ok,Fp,Digest} -> persistent_term:put(?KEY,{Modules,Fp,Digest,Epoch}), ok;
        _ -> {error,reader_bundle_unverified}
    end.

%% Revalidate loaded objects on every new-format read/append, so stale
%% process-local registration is not valid after a hot-code change.
registered() ->
    case persistent_term:get(?KEY,undefined) of
        {Modules,Fp,Digest,Epoch} ->
            case identity(Modules) of
                {ok,Fp,Digest} -> {ok,Fp,Epoch};
                _ -> {error,reader_bundle_unverified}
            end;
        _ -> {error,reader_admission_required}
    end.

clear() -> persistent_term:erase(?KEY), ok.

%% Exact new V68 event families only. Do not change old body/read semantics.
restricted_result({ok,Rows}) when is_list(Rows) -> lists:any(fun restricted_event/1,Rows);
restricted_result({ok,#{events := Rows}}) when is_list(Rows) -> lists:any(fun restricted_event/1,Rows);
restricted_result({ok,Event}) -> restricted_event(Event);
restricted_result(_) -> false.

restricted_event(#{schema_version := 5,event_type := <<"message.c2g.accepted">>}) -> true;
restricted_event(#{event_type := <<"group.member.system.batch.v1">>}) -> true;
restricted_event(#{event_type := <<"group.member.system.item.v1">>}) -> true;
restricted_event(_) -> false.
