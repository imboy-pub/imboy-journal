%% v66 immutable projection contract plus explicitly versioned reader floor.
-module(imboy_journal_decision_v67).
-behaviour(ra_machine).
-export([init/1, init_aux/1, handle_aux/5, tick/2, version/0, apply/3, overview/1]).
-define(V66, imboy_journal_decision_v66).
-define(W, imboy_journal_wal_machine).

version() -> 67.
init(C) -> ?V66:init(C).
init_aux(N) -> ?V66:init_aux(N).
handle_aux(R,T,C,A,I) -> ?V66:handle_aux(R,T,C,A,I).
tick(N,S) -> ?V66:tick(N,S).
overview(S) -> ?V66:overview(S).

apply(#{machine_version := 67}=M, {install_c2g_reader_floor,_,_,_}=C, S) ->
    ?W:apply(M,C,S);
apply(#{machine_version := 67}=M, {install_c2g_reader_floor,_,_,_,_}=C, S) ->
    ?W:apply(M,C,S);
apply(#{machine_version := 67}=M, {append_if_owner_and_revisions,_,_,_,_}=C, S) ->
    ?W:apply(M,C,S);
apply(#{machine_version := 67}=M, {append_group_with_reader_epoch,_,_,_,_,_,_,_}=C, S) ->
    ?W:apply(M,C,S);
apply(#{machine_version := 67}, {machine_version,Old,67}, S) when Old < 67 ->
    {S,ok};
apply(#{machine_version := 67}=M,C,S) ->
    ?V66:apply(M#{machine_version := 66},C,S).
