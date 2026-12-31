%% Fresh stores only. Never substitute this module for the configured v62
%% machine of an existing Ra member. Its trust root is part of Ra's init data.
-module(imboy_journal_decision_v66).
-behaviour(ra_machine).
-export([init/1, init_aux/1, handle_aux/5, tick/2, version/0, apply/3, overview/1, progress/2, binding/2, publication/2, attestation/3]).
-define(W, imboy_journal_wal_machine).

version() -> 66.

init(#{projection_authority := {{D,T,L},Key}=Authority, required_consumers := [_|_]}=Conf)
  when is_binary(D), byte_size(D)>0, is_binary(T), byte_size(T)>0,
       is_binary(L), byte_size(L)>0, is_binary(Key), byte_size(Key)=:=32 ->
    State = (?W:init(Conf))#{projection_authority => Authority},
    case maps:find(projection_deadline, Conf) of
        error -> State;
        {ok,true} -> State#{projection_deadline => true}
    end.

init_aux(N) -> ?W:init_aux(N).
%% Check the effective Ra version, voter and applied statement together.
%% Never derive authority from the version of a newly loaded BEAM alone.
handle_aux(Role,{call,_},{member_statement,Server,Root,Members,Request},A,I)
  when Role=:=leader; Role=:=follower ->
    Info=ra_aux:members_info(I),
    Result=case {ra_aux:effective_machine_version(I),ra_aux:machine_state(I),
                 lists:sort(maps:keys(Info)),maps:get(Server,Info,undefined)} of
        {V,#{projection_authority:=Root,projection_deadline:=true}=State,
         Members,#{voter_status:=#{membership:=voter}}} when V =:= 66; V =:= 67 ->
            case Request of
                capability when V =:= 66 -> ready;
                capability when V =:= 67 -> {ready,67};
                {K,Stage} when Stage=:=pending; Stage=:=terminal -> attestation(K,Stage,State);
                _ -> unknown
            end;
        _ -> unknown
    end,
    {reply,Result,A,I};
%% A restarted follower can retain the log but lose the last advertised
%% commit index. Request a fresh AppendEntries only after two stable ticks.
handle_aux(follower,cast,tick,A,I) ->
    {Last,_}=ra_aux:log_last_index_term(I),
    Applied=ra_aux:last_applied(I),
    Gap={ra_aux:leader_id(I),ra_aux:current_term(I),Applied,Last},
    case Gap of
        {{_,_}=Leader,Term,_,_} when Last>Applied ->
            case maps:get(sync_gap,A,none) of
                Gap ->
                    ra:cast_aux_command(Leader,{sync_committed_tail,Term,Last}),
                    {no_reply,maps:remove(sync_gap,A),I};
                _ -> {no_reply,A#{sync_gap=>Gap},I}
            end;
        _ -> {no_reply,maps:remove(sync_gap,A),I}
    end;
handle_aux(leader,cast,{sync_committed_tail,Term,Last},A,I) ->
    %% Never certify an outstanding entry. A barrier is useful only on an
    %% idle, fully applied leader in this term. Normal Ra quorum rules apply.
    case {ra_aux:effective_machine_version(I),ra_aux:current_term(I),
          ra_aux:last_applied(I),ra_aux:log_last_index_term(I)} of
        {V,Term,Last,{Last,_}} when V =:= 66; V =:= 67 ->
            %% Ra 3.3.0 dispatches external aux effects from handle_aux_command,
            %% where a leader-only append effect is ignored. Role checked above.
            {no_reply,A,I,[{try_append,projection_sync_barrier,noreply}]};
        _ -> {no_reply,A,I}
    end;
handle_aux(R,T,C,A,I) -> ?W:handle_aux(R,T,C,A,I).
tick(N,S) -> ?W:tick(N,S).
overview(S) -> ?W:overview(S).

progress({C,P}=K, S=#{projection_authority := Authority}) ->
    {Authority, maps:get(K,maps:get(checkpoint_owners,S,#{}),none),
     ?W:query_checkpoint(C,P,S), maps:get(P,maps:get(reclaimed_through,S),0),
     ?W:query_partition_head(P,S)};
progress(_,_) -> {error, unsupported_machine}.

%% Versioned, optional read model. Legacy snapshots have no publication.
binding(K, #{projection_bindings_v1 := Bindings, projection_deadline := true}=S)
  when is_map(Bindings) ->
    case {maps:get(K,Bindings,none),progress(K,S)} of
        {{Actor,Id,Deadline,Index,Term,Hash}, {_,{active,Actor,_},_,_,_}=Progress}
          when is_binary(Id), byte_size(Id)>0, byte_size(Id)=<256,
               is_integer(Deadline), Deadline>0, Deadline<1 bsl 63,
               is_integer(Index), Index>0, Index<1 bsl 63,
               is_integer(Term), Term>0, Term<1 bsl 63, is_binary(Hash), byte_size(Hash)=:=32 ->
            {Progress,{Id,Deadline,Index,Term,Hash}};
        _ -> unknown
    end;
binding(_,_) -> unknown.

publication(K,S) ->
    case maps:find(K,maps:get(projection_pending_v1,S,#{})) of
        {ok,P} -> {pending,P};
        error -> maps:get(K,maps:get(projection_terminal_v1,S,#{}),unknown)
    end.

%% Each member derives its own statement from locally applied state.
attestation(K,Stage,S=#{projection_authority := {_,Pub}}) ->
    case {Stage,publication(K,S),binding(K,S)} of
        {pending,{pending,_},{{_,{active,A,_},_,_,_},Slot}} -> statement(Pub,K,A,Slot,0);
        {terminal,{terminal,A,Slot,U},_} -> statement(Pub,K,A,Slot,U);
        _ -> unknown
    end.

statement(Pub,{C,P},{Actor,G,Tag},{D,Lim,I,T,H},U) ->
    <<"imboy-terminal-v1",Pub/binary,C/binary,0,P/binary,0,Actor/binary,0,G:64,
      Tag/binary,0,D/binary,0,Lim:64,H/binary,I:64,T:64,U:64/signed>>.

apply(#{machine_version := 66},projection_sync_barrier,S) -> {S,ok};
%% An old acknowledgement cannot unlock a subsequent slot.
apply(#{machine_version := 66},{machine_version,Old,66},S) when Old < 66 ->
    {S,ok};
apply(#{machine_version := 66},{projection_release,K,Sig},
      #{projection_authority := {_,Pub},projection_terminal_v1 := Done}=S)
  when is_binary(Sig), byte_size(Sig)=:=64 ->
    case publication(K,S) of
        {terminal,A,Slot,U} ->
            Bytes=term_to_binary({imboy_release_v1,Pub,K,A,Slot,U},[deterministic]),
            case crypto:verify(eddsa,none,Bytes,Sig,[Pub,ed25519]) of
                true -> {S#{projection_terminal_v1 := Done#{K => {released,A,Slot,U}}},ok};
                false -> {S,{error,invalid_release}}
            end;
        _ -> {S,{error,no_matching_publication}}
    end;
apply(_, {projection_release,_,_}, S) -> {S,{error,invalid_release}};
apply(#{machine_version := 66}=M,{projection_settle,K,U,Sig},S)
  when is_integer(U), (U =:= -1 orelse U>0), is_binary(Sig), byte_size(Sig)=:=64 ->
    resolve(M,K,U,Sig,S);
apply(_, {projection_settle,_,_,_}, S) -> {S,{error,invalid_settlement}};
%% Replicate a reference only. Publication never acknowledges a checkpoint.
apply(#{machine_version := 66,index := I,term := T}=Meta,
      {projection_publish,{imboy_publish_v1,_,K,A,{_,_,Id,_,_,_,_},Until}=Payload,Sig},S)
  when is_integer(I), I>0, I<1 bsl 63, is_integer(T), T>0, T<1 bsl 63 ->
    case imboy_journal_projection_decision:validate_publication(Meta,Payload,{Sig,S}) of
        ok -> publish(K,A,Id,Until,I,T,Payload,S);
        error -> {S,{error,invalid_publication}}
    end;
apply(_, {projection_publish,_,_}, S) -> {S,{error,invalid_publication}};
apply(_, {checkpoint,_,_,_}, S) -> {S,{error,owner_required}};
%% A legacy checkpoint or handoff cannot resolve a pending publication.
apply(_, {projection_decision,Payload,_}, #{projection_bindings_v1 := Slots}=S)
  when is_map_key(element(3,Payload),Slots) ->
    {S,{error,unresolved_publication}};
apply(_, {projection_decision,Payload,_}, #{projection_terminal_v1 := Done}=S)
  when element(1,map_get(element(3,Payload),Done)) =:= terminal ->
    {S,{error,unreleased_publication}};
apply(_, {projection_decision,{imboy_projection_v2,_,_,_,{_,_,_,_,_,_,_},_},_},
      #{projection_deadline := true}=S) ->
    {S,{error,publication_required}};
apply(#{machine_version := V}=Meta, {projection_decision,_,_}=Cmd, S)
  when V =:= 66 ->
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

publish(K,A,Id,Until,I,T,Payload,S) ->
    H=crypto:hash(sha256,term_to_binary(Payload,[deterministic])),
    Pending=maps:get(projection_pending_v1,S,#{}),
    case maps:get(projection_bindings_v1,S,#{}) of
        #{K := {A,Id,Until,First,Term,H}} -> {S,{published,First,Term,H}};
        #{K := _} -> {S,{error,unresolved_publication}};
        Map when is_map(Map) ->
            case publication(K,S) of
                {terminal,A,{_,Old,_,_,_},-1} when Until =< Old -> {S,{error,closed}};
                {terminal,_,_,_} -> {S,{error,unreleased_publication}};
                {released,A,{_,Old,_,_,_},-1} when Until =< Old -> {S,{error,closed}};
                _ -> {S#{projection_bindings_v1 => Map#{K => {A,Id,Until,I,T,H}},
                          projection_pending_v1 => Pending#{K => Payload}},{published,I,T,H}}
            end;
        _ -> {S,{error,invalid_bindings}}
    end.

resolve(M,K,U,Sig,#{projection_authority := {_,Pub}}=S) ->
    case {publication(K,S),binding(K,S)} of
        {{pending,P},{{_,{active,A,_},_,_,_},Slot={_,Limit,_,_,H}}} when U<Limit ->
            Msg=term_to_binary({imboy_settle_v1,Pub,K,A,Slot,U},[deterministic]),
            case crypto:hash(sha256,term_to_binary(P,[deterministic])) =:= H andalso
                 crypto:verify(eddsa,none,Msg,Sig,[Pub,ed25519]) of
                true -> finish(M,K,A,P,Slot,U,S);
                false -> {S,{error,invalid_settlement}}
            end;
        _ -> {S,{error,no_matching_publication}}
    end.

finish(M,K,A,P,Slot,U,S) ->
    Done=maps:get(projection_terminal_v1,S,#{}),
    Next=S#{projection_terminal_v1 => Done#{K => {terminal,A,Slot,U}},
            projection_pending_v1 := maps:remove(K,maps:get(projection_pending_v1,S)),
            projection_bindings_v1 := maps:remove(K,maps:get(projection_bindings_v1,S))},
    case U of
        -1 -> {Next,{error,fenced}};
        _ ->
            case imboy_journal_projection_decision:settle(M,P,Next) of
                {advance,N,C,Part,Seq} -> advance(M,N,C,Part,Seq,S);
                _ -> {S,{error,invalid_settlement}}
            end
    end.
