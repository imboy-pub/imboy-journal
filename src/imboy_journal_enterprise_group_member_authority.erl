-module(imboy_journal_enterprise_group_member_authority).
-moduledoc "Typed enterprise system member operation, current revision binding and bounded pending receipt.".

-export([capability_binding/1, authorize_plan/3, replay/2, record/3, receipt/4, published/3, settle/4, admitted_reader/3, install_reader_control/3]).

-define(MEMBER, imboy_journal_enterprise_group_member_batch).
-define(EVENT, imboy_journal_enterprise_group_member_event).
-define(MAX_REVISION, 16#7fffffffffffffff).
-define(MAX_REVISIONS, 610).
-define(MAX_BATCH, 200).
-define(MAX_GROUPS, 100000).

%% Called by the trusted Backend after it has committed the durable
%% HMAC-authenticated intent. Publish only from that committed row under the
%% existing Journal revision guard, never from an uncommitted PG transaction.
%% Reusable group/epoch key (not one permanent revision key per HTTP request).
-spec capability_binding(map()) -> {ok, binary(), binary()} | {error, atom()}.
capability_binding(#{identity := I, owner_uid := Owner, targets := Targets,
        expected := Expected, max_active := Max, deadline_ms := Deadline,
        parent_token := Token, revisions := Revisions} = Req)
    when is_map(I), is_map(Expected), is_list(Targets), length(Targets)>0,
         length(Targets)=< ?MAX_BATCH, is_integer(Owner), Owner>0,
         is_integer(Max), Max>0, Max=<5000, is_integer(Deadline), Deadline>0,
         Deadline=< ?MAX_REVISION, is_binary(Token), byte_size(Token)>0, byte_size(Token)=<128,
         is_list(Revisions), length(Revisions)>0, length(Revisions)=< ?MAX_REVISIONS ->
    case map_size(Req)=:=8 andalso ?EVENT:valid_identity(I) andalso
        crypto:hash(sha256,Token)=:=maps:get(parent_token_digest,I,undefined) of
        false -> {error,invalid_system_member_authority};
        true ->
            case revisions(I,Targets,Revisions) of
                {ok,Ordered} ->
                    Key = capability_key(I),
                    Digest = hash({I,Owner,Targets,Expected,Max,Deadline,Ordered}),
                    {ok,Key,Digest};
                {error,_}=Error -> Error
            end
    end;
capability_binding(_) -> {error,invalid_system_member_authority}.

capability_key(#{group_id:=Group,epoch:=Epoch}) ->
    <<"enterprise-group-system-member:",(integer_to_binary(Group))/binary,$:,
        (integer_to_binary(Epoch))/binary>>.

%% Request digest binds the ordered API targets and exact initial statuses.
%% Capability revision must match the current published digest. Only after
%% verifying the capability AND exact held scope may an operation be given
%% an authoritative terminal rejection; arbitrary invalid input has no receipt.
-spec authorize_plan(map(), map(), map()) -> {ok, map()} | {rejected, atom()} | {error, atom()}.
authorize_plan(#{system_time:=Now}, #{capability_revision:=Rev, intent:=Intent}=Command, State)
    when is_integer(Now), Now>0, is_integer(Rev), Rev>0, is_map(Intent),
         map_size(Command)=:=2 ->
    case capability_binding(Intent) of
        {ok,Key,Digest} ->
            I=maps:get(identity,Intent),
            Tenant=maps:get(tenant,I),
            case current(Tenant,[{Key,Rev,Digest}],State) andalso parent_scope(I,Intent,State) of
                true -> authorize_current(max(Now,maps:get(expiring_grant_time,State,0)),I,Intent,State);
                false -> {error,invalid_system_member_authority}
            end;
        {error,_}=Error -> Error
    end;
authorize_plan(_,_,_) -> {error,invalid_system_member_authority}.

authorize_current(Now,I,Intent,State) ->
    Tenant=maps:get(tenant,I),
    case Now<maps:get(deadline_ms,Intent)
        andalso current(Tenant,maps:get(revisions,Intent),State) of
        false -> {rejected,system_member_entitlement_stale};
        true ->
            Key={maps:get(group_id,I),maps:get(epoch,I)},
            Members=maps:get(Key,maps:get(group_members,State,#{}),#{}),
            Roles=maps:get(Key,maps:get(group_moderation_roles,State,#{}),#{}),
            Limits=#{max_active=>maps:get(max_active,Intent),max_retained=>5000,
                max_global_retained=>100000,global_retained=>maps:get(group_member_count,State,0)},
            case ?MEMBER:plan(maps:get(owner_uid,Intent),maps:get(operation,I),
                    maps:get(targets,Intent),maps:get(expected,Intent),Members,Roles,Limits) of
                {ok,_}=Ok -> Ok;
                {error,Reason} -> {rejected,Reason}
            end
    end.

parent_scope(#{tenant:=Tenant,group_id:=Group,epoch:=Epoch,parent_revision:=Revision},
        #{parent_token:=Token},State) ->
    Key={Group,Epoch}, Partition = <<"c2g:",(integer_to_binary(Group))/binary>>,
    case {maps:get(Partition,maps:get(partition_owners,State,#{}),undefined),
            maps:get(Partition,maps:get(partition_cutovers,State,#{}),undefined),
            maps:get(Key,maps:get(group_parent_authority,State,#{}),undefined),
            maps:is_key(Key,maps:get(channel_discussion_role_scopes,State,#{})),
            maps:is_key(Group,maps:get(personal_group_scopes,State,#{}))} of
        {{_,{active,Epoch}},#{tenant:=Tenant,cutover_epoch:=Epoch},
            {Tenant,Revision,{held,Token,Grants}},false,false} when is_map(Grants) ->
            %% Workspace archived snapshot has read_only grants. Its group
            %% must not admit a new enterprise membership mutation.
            map_size(Grants)>0 andalso
                maps:fold(fun(_,G,Acc)->Acc andalso is_tuple(G) andalso tuple_size(G)=:=2 end,true,Grants);
        _ -> false
    end.

%% Exact required source, binding, lifecycle, external mapping, and target
%% account/organization/workspace revisions. No announcement whitelist reuse;
%% no fake user proof, no duplicate/extraneous key.
revisions(#{organization_id:=Org,source_id:=Source,credential_id:=Credential,
        credential_epoch:=CredentialRevision,binding_revision_key:=Binding,
        workspace_id:=Workspace,operation:=Op,entitlement_digest:=Digest},Targets,Revs) ->
    case valid_vector(Revs) andalso valid_targets(Op,Targets) of
        false -> {error,invalid_system_member_revisions};
        true ->
            Ordered=lists:sort(Revs),
            Rules=maps:from_list([{K,{V,Value}} || {K,V,Value} <- Ordered]),
            Uids=lists:usort([target_uid(Op,T)||T<-Targets]),
            Base=[credential_key(Credential),source_key(Source),Binding,org_key(Org),mapping_key(Org,Source)],
            Keys=Base++lists:append([[account_key(U),org_user_key(Org,U),workspace_user_key(Workspace,U)]||U<-Uids]),
            case maps:size(Rules)=:=length(Revs) andalso lists:sort(Keys)=:=lists:sort(maps:keys(Rules))
                andalso hash(Ordered)=:=Digest
                andalso base_rules(Org,Source,Credential,CredentialRevision,Binding,Rules)
                andalso lists:all(fun(U)->target_rules(Op,Org,Workspace,U,Rules) end,Uids) of
                true -> {ok,Ordered};
                false -> {error,invalid_system_member_revisions}
            end
    end.

valid_vector(R) -> lists:all(fun
    ({K,V,Value})->is_binary(K) andalso byte_size(K)>0 andalso byte_size(K)=<256
        andalso is_integer(V) andalso V>0 andalso V=< ?MAX_REVISION
        andalso is_binary(Value) andalso byte_size(Value)=<256;
    (_)->false
end,R).

valid_targets(roles,T)->lists:all(fun({U,R})->positive(U) andalso is_integer(R) andalso R>=1 andalso R=<4;(_)->false end,T);
valid_targets(Op,T) when Op=:=add; Op=:=remove->lists:all(fun positive/1,T);
valid_targets(_,_) -> false.
target_uid(roles,{U,_})->U;
target_uid(_,U)->U.

base_rules(Org,Source,Credential,CredentialRevision,Binding,Rules)->
    maps:get(credential_key(Credential),Rules,undefined)=:={CredentialRevision,<<1>>}
        andalso value(source_key(Source),Rules)=:=<<1>>
        andalso binding_key(Source,Binding)
        andalso value(Binding,Rules)=:=<<1,Org:64,0:64>>
        andalso value(org_key(Org),Rules)=:=<<"active">>
        andalso value(mapping_key(Org,Source),Rules)=:=<<"external-identity-bindings-v1">>.

target_rules(Op,Org,Workspace,U,Rules)->
    Account=value(account_key(U),Rules),
    OrgRole=value(org_user_key(Org,U),Rules),
    WorkspaceState=value(workspace_user_key(Workspace,U),Rules),
    ActiveOrg=lists:member(OrgRole,[<<"owner">>,<<"admin">>,<<"member">>]),
    WorkspaceValid=WorkspaceState=:=<<0>> orelse WorkspaceState=:=<<1>>,
    case Op of
        add -> Account=:=<<"active:0">> andalso ActiveOrg andalso WorkspaceValid;
        roles -> Account=:=<<"active:0">> andalso ActiveOrg andalso WorkspaceValid
            andalso (OrgRole=/=<<"member">> orelse WorkspaceState=:=<<1>>);
        remove -> lists:member(Account,[<<"active:0">>,<<"inactive">>])
            andalso (ActiveOrg orelse OrgRole=:=<<"inactive">>) andalso WorkspaceValid
    end.

value(K,R)->case maps:get(K,R,undefined) of {_,V}->V;_->undefined end.
credential_key(C)-><<"enterprise-credential-authority:integration_system:",(integer_to_binary(C))/binary>>.
source_key(S)-><<"enterprise-source-authority:integration_system:",(integer_to_binary(S))/binary>>.
org_key(O)-><<"organization-lifecycle:",(integer_to_binary(O))/binary>>.
mapping_key(O,S)-><<"enterprise-external-identities:",(integer_to_binary(O))/binary,
    ":integration_system:",(integer_to_binary(S))/binary>>.
account_key(U)-><<"enterprise-account:",(integer_to_binary(U))/binary>>.
org_user_key(O,U)-><<"organization-member:",(integer_to_binary(O))/binary,$:,(integer_to_binary(U))/binary>>.
workspace_user_key(W,U)-><<"workspace-member:",(integer_to_binary(W))/binary,$:,(integer_to_binary(U))/binary>>.
binding_key(Source,K)->
    Prefix = <<"enterprise-organization-binding:",(integer_to_binary(Source))/binary,$:>>,
    N=byte_size(Prefix),
    case K of <<Prefix:N/binary,Hex:64/binary>> -> lists:all(fun(C)->(C>=$0 andalso C=<$9) orelse (C>=$a andalso C=<$f) end,binary_to_list(Hex)); _->false end.

%% Each read_many has existing limit16; all chunks read the SAME immutable
%% Ra apply State, no asynchronous gaps or independent state mutations.
current(_,[],_)->true;
current(Tenant,Revs,State)->
    {Batch,Rest}=take(16,Revs,[]),
    Expected=maps:from_list([{K,{resolved,R,V}}||{K,R,V}<-Batch]),
    case imboy_journal_revision_fence:apply(Tenant,{read_many,maps:keys(Expected)},State) of
        {_,{ok,Expected}}->current(Tenant,Rest,State);
        _->false
    end.
take(0,Rest,Acc)->{lists:reverse(Acc),Rest};
take(_,[],Acc)->{lists:reverse(Acc),[]};
take(N,[H|T],Acc)->take(N-1,T,[H|Acc]).

%% One latest live decision per group/epoch; no per-HTTP permanent map.
%% New operation can replace only a settled decision; matching exact operation
%% replay works even after current credential revoked. Read API is trusted only.
-spec replay(map(), map()) -> missing | {ok,map()} | {error,atom()}.
replay(#{identity:=I}=Intent,State)->
    case ?EVENT:valid_identity(I) of
        false->{error,invalid_system_member_authority};
        true->
            K={maps:get(group_id,I),maps:get(epoch,I)},
            case maps:get(K,maps:get(enterprise_group_member_receipts,State,#{}),undefined) of
                #{identity:=I,receipt:=R,intent_digest:=Stored}->
                    case capability_binding(Intent) of
                        {ok,_,Stored}->{ok,R};
                        _->{error,system_member_receipt_conflict}
                    end;
                #{identity:=#{operation_id:=Id}} when Id=:=map_get(operation_id,I)->
                    {error,system_member_receipt_conflict};
                #{settled:=false}->{error,system_member_receipt_pending};
                _->missing
            end
    end;
replay(_,_) -> {error,invalid_system_member_authority}.

-spec record(map(),map(),map()) -> {ok,map()} | {error,atom()}.
record(#{identity:=I}=Intent,Receipt,State) ->
    K={maps:get(group_id,I),maps:get(epoch,I)},
    Receipts=maps:get(enterprise_group_member_receipts,State,#{}),
    case replay(Intent,State) of
        missing when map_size(Receipts)< ?MAX_GROUPS; is_map_key(K,Receipts) ->
            {ok,_,IntentDigest}=capability_binding(Intent),
            {ok,State#{enterprise_group_member_receipts=>Receipts#{K=>#{identity=>I,
                intent_digest=>IntentDigest,receipt=>Receipt,settled=>false}}}};
        missing->{error,system_member_receipt_capacity};
        {error,_}=Error->Error;
        _->{error,system_member_receipt_conflict}
    end.

-spec receipt(pos_integer(),pos_integer(),map(),map()) -> missing | {ok,map()} | {error,atom()}.
receipt(Group,Epoch,#{identity:=#{group_id:=Group,epoch:=Epoch}=I},State)->
    case maps:get({Group,Epoch},maps:get(enterprise_group_member_receipts,State,#{}),undefined) of
        #{identity:=I,receipt:=Receipt}->{ok,Receipt};
        #{identity:=#{operation_id:=Id}} when Id=:=map_get(operation_id,I)->
            {error,system_member_receipt_conflict};
        _->missing
    end;
receipt(_,_,_,_) -> {error,invalid_system_member_authority}.

%% Read-only exact publication acknowledgement: departure_ready/5 is not
%% evidence because it accepts any active revision and the held token.
published(#{identity:=#{tenant:=Tenant,group_id:=Group,epoch:=Epoch,parent_revision:=Revision,
        parent_token_digest:=TokenDigest}=I},Digest,State) ->
    K={Group,Epoch},
    case {maps:get(K,maps:get(enterprise_group_member_receipts,State,#{}),undefined),
          maps:get(K,maps:get(group_parent_authority,State,#{}),undefined)} of
        %% Durable settled witness includes exact original successful
        %% publication, so later legitimate R+1 refresh cannot erase it.
        {#{identity:=I,receipt:=#{receipt_digest:=Digest},settled:=true},_}->true;
        {#{identity:=I,receipt:=#{receipt_digest:=Digest}},{Tenant,Revision,{active,Token,_,_}}} ->
            crypto:hash(sha256,Token)=:=TokenDigest;
        _ -> false
    end;
published(_,_,_) -> false.

%% Called only after exact PG completion + parent publication, no new business
%% effect. Parent active revision/token must match this receipt; then future
%% operation can replace previous receipt. Idempotent repeat returns ok.
-spec settle(map(),binary(),binary(),map()) -> {map(),ok | {error,atom()}}.
settle(#{identity:=#{tenant:=Tenant,group_id:=Group,epoch:=Epoch,parent_revision:=Revision,
        parent_token_digest:=TokenDigest}=I},Digest,Token,State)
    when is_binary(Token),is_binary(Digest),byte_size(Digest)=:=32 ->
    K={Group,Epoch}, Receipts=maps:get(enterprise_group_member_receipts,State,#{}),
    case {maps:get(K,Receipts,undefined),maps:get(K,maps:get(group_parent_authority,State,#{}),undefined),
            crypto:hash(sha256,Token)=:=TokenDigest} of
        %% PG may crash after Ra settle and before marking settled_at. This
        %% exact replay is idempotent regardless of later parent advancement.
        {#{identity:=I,receipt:=#{receipt_digest:=Digest},settled:=true},_,true}->{State,ok};
        {#{identity:=I,receipt:=#{receipt_digest:=Digest}}=Stored,{Tenant,Revision,{active,Token,_,_}},true}->
            {State#{enterprise_group_member_receipts=>Receipts#{K:=Stored#{settled:=true}}},ok};
        _->{State,{error,system_member_receipt_settlement_unavailable}}
    end;
settle(_,_,_,State)->{State,{error,system_member_receipt_settlement_unavailable}}.

%% Separate capability marker for the same shared schema-5 reader cohort,
%% not a second competing floor. Only trusted deployment admin may install
%% after manifest attests the new control codec; any cohort change invalidates
%% this marker until re-attested.
admitted_reader(Fingerprint,Epoch,State)->
    case {imboy_journal_reader_floor:status(State),
            maps:get(enterprise_group_member_control_floor,State,undefined)} of
        {#{schema:=5,epoch:=Epoch,receipt:=Digest},{Epoch,Digest}}->
            imboy_journal_reader_floor:admitted_system(Fingerprint,Epoch,State);
        _->false
    end.

install_reader_control(Epoch,Digest,State)->
    case imboy_journal_reader_floor:status(State) of
        #{schema:=5,epoch:=Epoch,receipt:=Digest}->
            {State#{enterprise_group_member_control_floor=>{Epoch,Digest}},ok};
        _->{State,{error,reader_admission_required}}
    end.

hash(Term)->crypto:hash(sha256,term_to_binary(Term,[deterministic,{minor_version,2}])).
positive(V)->is_integer(V) andalso V>0 andalso V=< ?MAX_REVISION.
