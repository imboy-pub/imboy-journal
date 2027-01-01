%% v67 projection/reader contract unchanged for old entries; v68 adds
%% explicit system-origin command and irreversible compatible reader floor.
-module(imboy_journal_decision_v68).
-behaviour(ra_machine).
-export([init/1, init_aux/1, handle_aux/5, tick/2, version/0, apply/3, overview/1]).
-define(V67, imboy_journal_decision_v67).
-define(V66, imboy_journal_decision_v66).
-define(W, imboy_journal_wal_machine).

version() -> 68.
init(C) -> ?V67:init(C).
init_aux(N) -> ?V67:init_aux(N).
tick(N,S) -> ?V67:tick(N,S).
overview(S) -> ?V67:overview(S).

%% Identical member authorization and effective-version checks to v66,
%% moved to a separate versioned wrapper rather than weakening old replay.
handle_aux(Role,{call,_},{member_statement,Server,Root,Members,Request},A,I)
  when Role=:=leader; Role=:=follower ->
    Info=ra_aux:members_info(I),
    Result=case {ra_aux:effective_machine_version(I),ra_aux:machine_state(I),
                 lists:sort(maps:keys(Info)),maps:get(Server,Info,undefined)} of
        {68,#{projection_authority:=Root,projection_deadline:=true}=State,
         Members,#{voter_status:=#{membership:=voter}}} ->
            case Request of
                capability -> {ready,68};
                workspace_human_capability ->
                    case imboy_journal_member_receipt:workspace_bundle() of {ok,D}->{ready,68,D}; _->unknown end;
                {K,Stage} when Stage=:=pending; Stage=:=terminal -> ?V66:attestation(K,Stage,State);
                _ -> unknown
            end;
        _ -> unknown
    end,
    {reply,Result,A,I};
handle_aux(leader,cast,{sync_committed_tail,Term,Last},A,I) ->
    case {ra_aux:effective_machine_version(I),ra_aux:current_term(I),
          ra_aux:last_applied(I),ra_aux:log_last_index_term(I)} of
        {68,Term,Last,{Last,_}} ->
            {no_reply,A,I,[{try_append,projection_sync_barrier,noreply}]};
        _ -> {no_reply,A,I}
    end;
handle_aux(R,T,C,A,I) -> ?V67:handle_aux(R,T,C,A,I).

apply(#{machine_version := 68}=M, {ensure_enterprise_lease_versions_at,_,_}=C, S) -> ?W:apply(M,C,S);
apply(#{machine_version := 68}=M, {install_c2g_system_reader_floor,_,_,_,_}=C, S) -> ?W:apply(M,C,S);
apply(#{machine_version := 68}=M, {enterprise_system_group_send_context,_,_,_,_,_,_}=C, S) -> ?W:apply(M,C,S);
apply(#{machine_version := 68}=M, {append_enterprise_system_group,_,_,_,_,_,_,_}=C, S) -> ?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{enterprise_system_group_member_context,_,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{mutate_enterprise_system_group_members,_,_,_,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{enterprise_system_group_member_receipt,_,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{enterprise_system_group_member_publication,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{settle_enterprise_system_group_member_receipt,_,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{install_enterprise_group_member_control_floor,_,_}=C,S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{workspace_group_batch_audience,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{remove_workspace_group_batch,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{workspace_group_removal_audience,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{remove_workspace_group_with_notices,_,_,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{rejoin_workspace_group,_,_,_,_,_,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}=M,{publish_workspace_rejoin_parent,_,_,_,_,_,_}=C,#{projection_authority:=_}=S)->?W:apply(M,C,S);
apply(#{machine_version := 68}, {machine_version,Old,68}, S) when Old < 68 -> {S,ok};
apply(#{machine_version := 68}=M,C,S) ->
    %% Historical V67 behavior remains unchanged for old entries; new V68
    %% generic callers cannot forge typed member control event identities.
    case reserved_system_member_command(C) of
        true->{S,{error,authorization_required}};
        false->?V67:apply(enterprise_binding_meta(C,M#{machine_version := 67}),C,S)
    end.

reserved_system_member_command(C) when is_tuple(C)->
    lists:any(fun(X)->is_map(X) andalso imboy_journal_enterprise_group_member_event:reserved(X) end,tuple_to_list(C));
reserved_system_member_command(_)->false.

%% This marker is generated from the replicated Ra version, not supplied by
%% a business command. Only the three previously supported delegated append
%% operations receive the new binding namespace; all other decisions keep
%% the historical V67/V66 delegation and machine_version unchanged.
enterprise_binding_meta({append_enterprise_group,_,_,_,_,_,_},M) ->
    M#{enterprise_binding_key_version => 68};
enterprise_binding_meta({append_enterprise_c2c_bound,_,_,_,_},M) ->
    M#{enterprise_binding_key_version => 68};
enterprise_binding_meta({append_enterprise_channel,_,_,_,_},M) ->
    M#{enterprise_binding_key_version => 68};
enterprise_binding_meta(_,M) -> M.
