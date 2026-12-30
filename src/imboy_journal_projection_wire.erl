%% Explicit mTLS role only. No arbitrary Ra commands, terms or private keys.
-module(imboy_journal_projection_wire).
-export([decode/2, execute/2]).

decode(Name, Args) ->
    try
        #{<<"key">> := [C,P]} = Args,
        K = {field(C,256),field(P,256)},
        case Name of
            <<"projection_witness">> -> {ok,{witness,imboy_journal_witness_wire:decode(K,Args)}};
            <<"projection_binding">> when map_size(Args) =:= 1 ->
                {ok,{binding,K}};
            <<"projection_progress">> when map_size(Args) =:= 1 ->
                {ok,{progress,K}};
            <<"projection_submit">> ->
                #{<<"domain">> := [D,T,L], <<"actor">> := Actor,
                  <<"action">> := Action, <<"signature">> := Sig} = Args,
                Domain = {field(D,256),field(T,256),field(L,256)},
                Payload = case Args of
                    #{<<"lease_until_ms">> := Until} when map_size(Args) =:= 6, Until > 0 ->
                        {imboy_projection_v2,Domain,K,actor(Actor),action(Action),seq(Until)};
                    _ when map_size(Args) =:= 5 ->
                        {imboy_projection_v1,Domain,K,actor(Actor),action(Action)}
                end,
                <<_:512>> = Signature = field(Sig,64),
                {ok,{projection_decision,Payload,Signature}}
        end
    catch _:_ -> {error,<<"bad_request">>} end.

field(B,Max) when is_binary(B), byte_size(B) =< 4*((Max+2) div 3) ->
    V = base64:decode(B),
    true = byte_size(V) > 0 andalso byte_size(V) =< Max,
    V.

seq(N) when is_integer(N), N >= 0, N < 1 bsl 63 -> N.

actor([I,E,H]) when E > 0 -> {field(I,128),seq(E),field(H,128)}.

action([<<"install">>,P]) -> {install,seq(P)};
action([<<"activate">>,P]) -> {activate,seq(P)};
action([<<"freeze">>,P]) -> {freeze,seq(P)};
action([M,A,D,F,T,E,P]) ->
    Mode = case M of <<"commit">> -> commit; <<"recover">> -> recover end,
    {Mode,actor(A),field(D,256),seq(F),seq(T),field(E,1024),seq(P)}.

execute(Call, Timeout) ->
    try
        {ok,S} = imboy_journal_cluster:server_id(),
        run(S,Call,Timeout)
    catch _:_ -> <<"unknown">> end.

run(S,{witness,Cmd},Timeout) -> imboy_journal_witness_wire:run(S,Cmd,Timeout);
run(S,{binding,K},Timeout) ->
    case ra:consistent_query(S,{imboy_journal_decision_machine,binding,[K]},Timeout) of
        {ok,{{{{D,T,L},Key},Owner,J,R,Head},{Id,Until,I,Term,H}},_} ->
            [[[base64:encode(X) || X <- [D,T,L,Key]],owner(Owner),J,R,Head],
             base64:encode(Id),Until,I,Term,base64:encode(H)];
        _ -> <<"unknown">>
    end;
run(S,{progress,K},Timeout) ->
    Query = {imboy_journal_decision_machine,progress,[K]},
    case ra:consistent_query(S,Query,Timeout) of
        {ok,{{{D,T,L},Key},Owner,J,R,Head},_} ->
            [[base64:encode(X) || X <- [D,T,L,Key]],owner(Owner),J,R,Head];
        _ -> <<"unknown">>
    end;
run(S,{projection_decision,_,_}=Cmd,Timeout) ->
    case ra:process_command(S,Cmd,Timeout) of
        {ok,ok,_} -> <<"accepted">>;
        {ok,{ok,checkpointed,N},_} -> [<<"checkpointed">>,N];
        {ok,{error,_},_} -> <<"rejected">>;
        _ -> <<"unknown">>
    end.

owner(none) -> <<"none">>;
owner({Phase,{I,E,H},Floor}) ->
    [atom_to_binary(Phase),base64:encode(I),E,base64:encode(H),Floor].
