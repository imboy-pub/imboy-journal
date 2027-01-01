%% Fresh stores only. Never substitute this module for the configured v62
%% machine of an existing Ra member. Its trust root is part of Ra's init data.
-module(imboy_journal_decision_machine).
-behaviour(ra_machine).
-export([init/1, init_aux/1, handle_aux/5, tick/2, version/0, which_module/1, apply/3, overview/1, progress/2, binding/2, publication/2, attestation/3]).
-define(W, imboy_journal_wal_machine).

version() -> 68.

%% Ra pins this module at the replicated version boundary. An older facade
%% loaded after admission must never handle a version 66 log entry.
which_module(68) -> imboy_journal_decision_v68;
which_module(67) -> imboy_journal_decision_v67;
which_module(66) -> imboy_journal_decision_v66;
which_module(V) when V < 66 -> ?MODULE.

-define(V66,imboy_journal_decision_v66).
init(C) -> ?V66:init(C).
init_aux(N) -> ?V66:init_aux(N).
handle_aux(R,T,C,A,I) ->
    case ra_aux:effective_machine_version(I) of
        68 -> imboy_journal_decision_v68:handle_aux(R,T,C,A,I);
        _ -> ?V66:handle_aux(R,T,C,A,I)
    end.
tick(N,S) -> ?V66:tick(N,S).
overview(S) -> ?V66:overview(S).
progress(K,S) -> ?V66:progress(K,S).
binding(K,S) -> ?V66:binding(K,S).
publication(K,S) -> ?V66:publication(K,S).
attestation(K,Stage,S) -> ?V66:attestation(K,Stage,S).

apply(#{machine_version := 68}=M,C,S) -> imboy_journal_decision_v68:apply(M,C,S);
apply(#{machine_version := 67}=M,C,S) -> imboy_journal_decision_v67:apply(M,C,S);
apply(#{machine_version := 66}=M,C,S) -> ?V66:apply(M,C,S);
apply(_, {projection_publish,_,_}, S) -> {S,{error,version_required}};
apply(_, {projection_settle,_,_,_}, S) -> {S,{error,version_required}};
apply(_, {projection_release,_,_}, S) -> {S,{error,version_required}};
apply(_, {checkpoint,_,_,_}, S) -> {S,{error,owner_required}};
apply(#{machine_version := V}=Meta, {projection_decision,_,_}=Cmd, S)
  when V =:= 63; V =:= 65 ->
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
