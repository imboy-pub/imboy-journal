%% Explicitly granted mTLS operation. Member identities come from Ra, never the peer.
-module(imboy_journal_witness_wire).
-export([decode/2,run/3]).

decode(K,#{<<"op">>:=<<"publish">>}=Args) ->
    {ok,{projection_decision,{imboy_projection_v2,D,K,A,Op,U},Sig}} =
        imboy_journal_projection_wire:decode(<<"projection_submit">>,maps:remove(<<"op">>,Args)),
    {projection_publish,{imboy_publish_v1,D,K,A,Op,U},Sig};
decode(K,#{<<"op">>:=<<"release">>,<<"signature">>:=Sig}=M) when map_size(M)=:=3 ->
    {projection_release,K,signature(Sig)};
decode(K,#{<<"op">>:=<<"settle">>,<<"stamp">>:=U,<<"signature">>:=Sig}=M)
  when map_size(M)=:=4,is_integer(U),U<1 bsl 63,(U=:= -1 orelse U>0) ->
    {projection_settle,K,U,signature(Sig)};
decode(K,#{<<"op">>:=Op}=M) when map_size(M)=:=2 ->
    case Op of
        <<"state">> -> {state,K};
        <<"ready">> -> ready;
        <<"pending">> -> {votes,K,pending};
        <<"terminal">> -> {votes,K,terminal}
    end.

signature(Sig) when byte_size(Sig)=:=88 ->
    <<_:512>>=B=base64:decode(Sig),B.

run(S,{state,K},T) ->
    {ok,State,_}=ra:consistent_query(S,{imboy_journal_decision_machine,publication,[K]},T),
    case State of
        unknown -> <<"empty">>;
        {pending,_} -> <<"pending">>;
        {Stage,{A,E,Tag},{Id,D,I,Term,H},U} ->
            [atom_to_binary(Stage),enc(A),E,enc(Tag),enc(Id),D,I,Term,enc(H),U]
    end;
run(S,ready,T) ->
    Replies=members(S,capability,[],T),
    3=length(Replies),
    [{v2,_,Inventory,Digest}|_]=Replies,
    [enc(Inventory),[begin {v2,Key,Inventory,Digest}=R,enc(Key) end||R<-Replies]];
run(S,{votes,K,Stage},T) ->
    Votes=members(S,receipt,[K,Stage],T),
    [[enc(H),enc(D),enc(Sig)]||{ok,H,D,Sig}<-Votes];
run(S,Cmd,T) ->
    case ra:process_command(S,Cmd,T) of
        {ok,{published,I,Term,H},_} -> [<<"published">>,I,Term,enc(H)];
        {ok,ok,_} -> <<"ok">>;
        {ok,{ok,checkpointed,N},_} -> [<<"checkpointed">>,N];
        {ok,{error,fenced},_} -> <<"fenced">>;
        _ -> <<"unknown">>
    end.

members(S,F,Args,T) ->
    {ok,Vs,_}=ra:members(S,T),
    3=length(lists:usort([N||{_,N}<-Vs])),
    Rs=[erpc:send_request(N,imboy_journal_member_receipt,F,[V|Args])||V={_,N}<-Vs],
    End=erlang:monotonic_time(millisecond)+min(2000,T),
    [try erpc:receive_response(R,max(0,End-erlang:monotonic_time(millisecond)))
     catch _:_ -> unknown end||R<-Rs].

enc(B) -> base64:encode(B).
