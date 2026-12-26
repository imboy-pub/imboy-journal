%% Fresh stores only. Never substitute this module for the configured v62
%% machine of an existing Ra member. Its trust root is part of Ra's init data.
-module(imboy_journal_decision_machine).
-behaviour(ra_machine).
-export([init/1, init_aux/1, handle_aux/5, tick/2, version/0, apply/3, overview/1, progress/2]).
-define(W, imboy_journal_wal_machine).

version() -> 63.

init(#{projection_authority := {{D,T,L},Key}=Authority, required_consumers := [_|_]}=Conf)
  when is_binary(D), byte_size(D)>0, is_binary(T), byte_size(T)>0,
       is_binary(L), byte_size(L)>0, is_binary(Key), byte_size(Key)=:=32 ->
    State = (?W:init(Conf))#{projection_authority => Authority},
    case maps:find(projection_deadline, Conf) of
        error -> State;
        {ok,true} -> State#{projection_deadline => true}
    end.

init_aux(N) -> ?W:init_aux(N).
handle_aux(R,T,C,A,I) -> ?W:handle_aux(R,T,C,A,I).
tick(N,S) -> ?W:tick(N,S).
overview(S) -> ?W:overview(S).

progress({C,P}=K, S=#{projection_authority := Authority}) ->
    {Authority, maps:get(K,maps:get(checkpoint_owners,S,#{}),none),
     ?W:query_checkpoint(C,P,S), maps:get(P,maps:get(reclaimed_through,S),0),
     ?W:query_partition_head(P,S)};
progress(_,_) -> {error, unsupported_machine}.

apply(#{machine_version := 63}, {machine_version,0,63}, #{projection_authority := _}=S) ->
    {S,ok};
apply(_, {checkpoint,_,_,_}, S) -> {S,{error,owner_required}};
apply(#{machine_version := 63}=Meta, {projection_decision,_,_}=Cmd, S) ->
    case imboy_journal_projection_decision:apply(Meta,Cmd,S) of
        {ok,Next} -> {Next,ok};
        {advance,Next,C,P,Seq} -> advance(Meta,Next,C,P,Seq,S);
        {duplicate,Seq} -> {S,{ok,checkpointed,Seq}};
        {error,_}=Error -> {S,Error}
    end;
apply(Meta,Cmd,#{projection_authority := _}=S) ->
    ?W:apply(Meta,Cmd,S);
apply(_,_,S) -> {S,{error,missing_projection_authority}}.

advance(#{index := Index}=Meta,Next,C,P,Seq,S) ->
    K={C,P},
    {active,Id,Prefix}=maps:get(K,maps:get(checkpoint_owners,Next)),
    Evidence={verified,Index,K,Id,active,Prefix,{checkpoint,Seq}},
    case ?W:apply_verified_checkpoint(Meta,{K,Id,Seq},Evidence,Next) of
        {_,{ok,checkpointed,Seq},_}=Success -> Success;
        {_,{error,_}=Error} -> {S,Error}
    end.
