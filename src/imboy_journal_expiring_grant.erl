-module(imboy_journal_expiring_grant).
-moduledoc "Bounded, short-lived admission grants. Business authorization remains in the caller.".
-export([apply/4, reserve_enterprise_nonce/5, nonce_cutover/4, authorize_enterprise/4, stage_enterprise_receipt/4, import_enterprise_receipts/4, claim_external_receipt/5, settle_external_receipt/4, reclaim/2, due/2, empty/1]).
-export([enterprise_resource_binding/2, authorize_enterprise_resource/5, publish_reusable_resource/4]).
-export_type([operation/0, reply/0]).

-define(MAX_GRANTS, 100000).
-define(MAX_LIFETIME_MS, 36000000).
-define(RECLAIM_LIMIT, 128).
-define(NONCE_WINDOW_MS, 300000).
-define(NONCE_RETENTION_MS, 301000).
-define(MAX_TIME, 16#7fffffffffffffff).

-type grant() :: {grant, pos_integer(), binary()}.
-type expected() :: missing | grant().
-type operation() :: {read, binary()} | {put, binary(), expected(), pos_integer(), binary()}.
-type reply() :: expected() | ok | {error, atom()}.

-spec apply(term(), term(), pos_integer(), map()) -> {map(), reply()}.
apply(Tenant, {read, Key}, Now, State) ->
    case valid_id(Tenant, Key) of
        true ->
            {Time, Current} = observe_time(Now, State),
            {Current, live_grant(entry({Tenant, Key}, Current), Time)};
        false ->
            {State, {error, invalid_expiring_grant}}
    end;
apply(Tenant, {put, Key, Expected, Expires, Value}, Now, State) ->
    put(Tenant, Key, Expected, Expires, Value, 256, Now, State);
apply(_, _, _, State) ->
    {State, {error, invalid_expiring_grant}}.

put(Tenant, Key, Expected, Expires, Value, Limit, Now, State) ->
    case valid_id(Tenant, Key) andalso valid_expected(Expected, Limit) andalso valid_grant(Expires, Value, Limit) of
        true ->
            {Time, Current} = observe_time(Now, State),
            case Expires > Time andalso Expires - Time =< ?MAX_LIFETIME_MS of
                true -> put_grant({Tenant, Key}, Expected, {grant, Expires, Value}, Time, Current);
                false -> {Current, {error, invalid_expiring_grant}}
            end;
        false -> {State, {error, invalid_expiring_grant}}
    end.

publish_reusable_resource(Tenant,
        #{key := <<"enterprise-direct-reuse:v1:", _:32/binary>> = Key, expected := Expected,
            expires_at_ms := Expiry, value := Value, resource_revisions := Rules, authority := Authority},
        Now, State) when is_integer(Expiry), is_list(Rules), Rules =/= [], length(Rules) =< 16 ->
    case authorize_enterprise(Tenant, Authority, Now, State) of
        {Observed, ok} ->
            Credential = entry({Tenant, maps:get(grant_key, Authority)}, Observed),
            case Credential of
                {grant, CredentialExpiry, _} when Expiry =< CredentialExpiry ->
                    case current_revisions(Tenant, Rules, Observed) of
                        true -> put(Tenant, Key, Expected, Expiry, Value, 1024, Now, Observed);
                        false -> {Observed, {error, enterprise_resource_stale}}
                    end;
                _ -> {Observed, {error, enterprise_resource_stale}}
            end;
        Error -> Error
    end;
publish_reusable_resource(_, _, _, State) -> {State, {error, invalid_enterprise_resource}}.

%% Nonces have their own capacity and expiry index. A retry of the exact
%% command is a replay too, including after an uncertain commit response.
-spec reserve_enterprise_nonce(term(), term(), term(), pos_integer(), map()) ->
    {map(), ok | {error, atom()}}.
reserve_enterprise_nonce(Tenant, <<"enterprise-nonce:v1:", _:32/binary>> = Key, SignedAt, Now, State)
  when is_integer(SignedAt), SignedAt > 0, SignedAt =< ?MAX_TIME - ?NONCE_RETENTION_MS ->
    case valid_id(Tenant, Key) of
        true ->
            case cutover_status(Tenant, State) of
                {ready, _} -> reserve_nonce({Tenant, Key}, SignedAt, Now, State);
                _ -> {State, {error, enterprise_nonce_not_ready}}
            end;
        false -> {State, {error, invalid_credential}}
    end;
reserve_enterprise_nonce(_, _, _, _, State) ->
    {State, {error, invalid_credential}}.

-spec nonce_cutover(term(), term(), pos_integer(), map()) -> {map(), term()}.
nonce_cutover(Tenant, Operation, Now, State) ->
    case valid_id(Tenant, <<"cutover">>) of
        true -> cutover(Operation, Tenant, Now, State, cutover_status(Tenant, State));
        false -> {State, {error, invalid_nonce_cutover}}
    end.

%% Called inside the state machine before committing a business event.
%% Recheck the live grant itself as well as all authority revisions on the
%% same state that will be used for the append.
-spec authorize_enterprise(binary(), map(), pos_integer(), map()) ->
    {map(), ok | {error, enterprise_authority_stale | invalid_enterprise_authority}}.
authorize_enterprise(Tenant, #{nonce_epoch := Epoch, grant_key := Key,
        grant_digest := Digest, authority_revisions := Revisions}, Now, State)
  when is_integer(Epoch), Epoch > 0, is_binary(Digest), byte_size(Digest) =:= 32,
       is_integer(Now), Now > 0, Now =< ?MAX_TIME,
       is_list(Revisions), Revisions =/= [], length(Revisions) =< 16 ->
    {Observed, Grant} = apply(Tenant, {read, Key}, Now, State),
    case {cutover_status(Tenant, Observed), Grant} of
        {{ready, Epoch}, {grant, _, Value}} ->
            case crypto:hash(sha256, Value) =:= Digest andalso
                    current_revisions(Tenant, Revisions, Observed) of
                true -> {Observed, ok};
                false -> {Observed, {error, enterprise_authority_stale}}
            end;
        _ -> {Observed, {error, enterprise_authority_stale}}
    end;
authorize_enterprise(_, _, _, State) ->
    {State, {error, invalid_enterprise_authority}}.

%% Both the trusted producer and the machine hash the exact immutable event.
%% Exclude nonce and signed_at so an idempotent retry can use a fresh signature.
-spec enterprise_resource_binding(map(), map()) -> {ok, binary(), binary()} | {error, invalid_enterprise_resource}.
enterprise_resource_binding(#{organization_id := Org, grant_key := Credential,
        message_fingerprint := <<_:32/binary>> = Fingerprint, resource_revisions := Rules,
        receipt := Receipt, receipt_epoch := Epoch}, Event)
    when is_integer(Org), Org > 0, is_binary(Credential), is_list(Rules),
         Rules =/= [], length(Rules) =< 16, is_map(Receipt), is_integer(Epoch), Epoch > 0, is_map(Event) ->
    Binding = {enterprise_c2c_resource_v1, Org, Credential, Fingerprint, Epoch, Receipt, lists:sort(Rules), Event},
    Digest = crypto:hash(sha256, term_to_binary(Binding, [deterministic, {minor_version, 2}])),
    {ok, <<"enterprise-c2c-resource:v1:", Digest/binary>>, Digest};
enterprise_resource_binding(_, _) ->
    {error, invalid_enterprise_resource}.

-spec authorize_enterprise_resource(binary(), map(), map(), pos_integer(), map()) ->
    {map(), ok | {error, invalid_enterprise_resource | enterprise_resource_stale}}.
authorize_enterprise_resource(Tenant, #{resource_grant_key := Key, resource_revisions := Rules} = Authority,
        Event, Now, State) ->
    case enterprise_resource_binding(Authority, Event) of
        {ok, Key, Digest} ->
            {Observed, Grant} = apply(Tenant, {read, Key}, Now, State),
            case Grant of
                {grant, _, Digest} ->
                    case current_revisions(Tenant, Rules, Observed) of
                        true -> {Observed, ok};
                        false -> {Observed, {error, enterprise_resource_stale}}
                    end;
                _ -> {Observed, {error, enterprise_resource_stale}}
            end;
        _ -> {State, {error, invalid_enterprise_resource}}
    end;
authorize_enterprise_resource(_, _, _, _, State) ->
    {State, {error, invalid_enterprise_resource}}.

current_revisions(Tenant, Revisions, State) ->
    Expected = maps:from_list([{Key, {resolved, Version, Value}} ||
        {Key, Version, Value} <- Revisions, is_integer(Version), Version > 0, is_binary(Value)]),
    map_size(Expected) =:= length(Revisions) andalso
        case imboy_journal_revision_fence:apply(Tenant, {read_many, maps:keys(Expected)}, State) of
            {_, {ok, Expected}} -> true;
            _ -> false
        end.

%% Tentative storage. The surrounding command publishes this state only
%% alongside a successful business append.
-spec stage_enterprise_receipt(binary(), map(), pos_integer(), map()) ->
    {new | replay | rejected, map(), term()}.
stage_enterprise_receipt(Tenant, #{key := <<"enterprise-message-idempotency:v1:", _:32/binary>> = Key,
        digest := <<_:32/binary>> = Digest, ttl_ms := Ttl, response := Response,
        conversation := Conversation}, Now, State)
  when is_integer(Now), Now > 0, Now < ?MAX_TIME, is_integer(Ttl), Ttl > 0, Ttl < ?MAX_TIME - Now ->
    {Time, Receipts} = observe_time(max(Now, maps:get(expiring_grant_time, State, 0)), receipt_state(State)),
    Id = {Tenant, Key},
    case live_grant(entry(Id, Receipts), Time) of
        {grant, _, {Digest, Conversation, Original}} -> {replay, State, Original};
        {grant, _, _} -> {rejected, State, {error, idempotency_conflict}};
        missing ->
            case valid_receipt_response(Response) andalso Ttl < ?MAX_TIME - Time of
                true ->
                    case insert_grant(Id, {grant, Time + Ttl + 1, {Digest, Conversation, Response}}, Time, Receipts) of
                        {Next, ok} -> {new, State#{enterprise_message_receipts => Next}, Response};
                        {_, {error, _} = Error} -> {rejected, State, Error}
                    end;
                false -> {rejected, State, {error, invalid_enterprise_receipt}}
            end
    end;
stage_enterprise_receipt(_, _, _, State) ->
    {rejected, State, {error, invalid_enterprise_receipt}}.

%% Reserve an external route in the same namespace and clock as WAL
%% messaging receipts. PG remains the external response authority.
-spec claim_external_receipt(binary(), map(), pos_integer(), pos_integer(), map()) ->
    {map(), {ok, pending, pos_integer(), pos_integer(), binary()} | {ok, existing, pos_integer()} | {error, atom()}}.
claim_external_receipt(Tenant, #{key := <<"enterprise-message-idempotency:v1:", _:32/binary>> = Key,
        digest := <<_:32/binary>> = Digest, ttl_ms := Ttl, transaction_id := TxId,
        primary := Primary}, Generation, Now, State)
    when is_binary(Primary), byte_size(Primary) > 0, byte_size(Primary) =< 128,
         is_integer(Generation), Generation > 0, is_integer(TxId), TxId > 0, TxId =< ?MAX_TIME,
         is_integer(Now), Now > 0, Now < ?MAX_TIME, is_integer(Ttl), Ttl > 0, Ttl < ?MAX_TIME - Now ->
    {Time, Receipts} = observe_time(max(Now, maps:get(expiring_grant_time, State, 0)), receipt_state(State)),
    Id = {Tenant, Key},
    {Next, Reply} = claim_external(Id, Digest, {Generation, TxId, Primary}, Ttl, Time, Receipts),
    {State#{enterprise_message_receipts => Next}, Reply};
claim_external_receipt(_, _, _, _, State) ->
    {State, {error, invalid_enterprise_receipt}}.

claim_external(Id, Digest, {Generation, TxId, Primary} = Claim, Ttl, Time, Receipts) ->
    case live_grant(entry(Id, Receipts), Time) of
        {grant, Expires, {Digest, external_route}} ->
            {Receipts, {ok, existing, Expires - 1}};
        {grant, Expires, {Digest, external_route, _}} ->
            {Receipts, {ok, existing, Expires - 1}};
        {grant, _, {Digest, external_pending, {Owner, OwnerTx, OwnerPrimary}, _}} ->
            {Receipts, {ok, pending, Owner, OwnerTx, OwnerPrimary}};
        {grant, _, _} ->
            {Receipts, {error, idempotency_conflict}};
        missing ->
            %% Pending admissions never expire while PG can still commit.
            Pending = {grant, ?MAX_TIME, {Digest, external_pending, Claim, Ttl}},
            case insert_grant(Id, Pending, Time, Receipts) of
                {Next, ok} -> {Next, {ok, pending, Generation, TxId, Primary}};
                Error -> Error
            end
    end.

%% Settlement must come from a trusted resolver that observed the
%% authoritative PG transaction outcome. Match the exact pending generation.
-spec settle_external_receipt(binary(), map(), pos_integer(), map()) ->
    {map(), ok | {error, atom()}}.
settle_external_receipt(Tenant, #{key := <<"enterprise-message-idempotency:v1:", _:32/binary>> = Key,
        digest := <<_:32/binary>> = Digest, generation := Generation, transaction_id := TxId,
        primary := Primary, outcome := Outcome}, Now, State)
    when is_binary(Primary), byte_size(Primary) > 0, byte_size(Primary) =< 128,
         is_integer(Generation), Generation > 0, is_integer(TxId), TxId > 0, TxId =< ?MAX_TIME,
         is_integer(Now), Now > 0, Now < ?MAX_TIME ->
    {Time, Receipts} = observe_time(max(Now, maps:get(expiring_grant_time, State, 0)), receipt_state(State)),
    Id = {Tenant, Key},
    {Next, Reply} = settle_external(Id, Digest, {Generation, TxId, Primary}, Outcome, Time, Receipts),
    {State#{enterprise_message_receipts => Next}, Reply};
settle_external_receipt(_, _, _, State) ->
    {State, {error, invalid_enterprise_receipt}}.

settle_external(Id, Digest, Claim, Outcome, Time, Receipts) ->
    case live_grant(entry(Id, Receipts), Time) of
        {grant, _, {Digest, external_pending, Claim, Ttl}} ->
            settle_pending(Id, Digest, Claim, Outcome, Ttl, Time, Receipts);
        {grant, Stored, {Digest, external_route, Claim}}
            when Outcome =:= {committed, Stored - 1} -> {Receipts, ok};
        missing when Outcome =:= rolled_back -> {Receipts, ok};
        missing ->
            case Outcome of
                {committed, Expires} when is_integer(Expires), Expires > 0, Expires < Time -> {Receipts, ok};
                _ -> {Receipts, {error, receipt_generation_conflict}}
            end;
        _ -> {Receipts, {error, receipt_generation_conflict}}
    end.

settle_pending(Id, _, _, rolled_back, _, _, Receipts) ->
    {delete_grant(Id, Receipts), ok};
settle_pending(Id, Digest, Claim, {committed, Expires}, Ttl, Time, Receipts)
    when is_integer(Expires), Expires > 0, Expires < ?MAX_TIME, Expires - Time =< Ttl ->
    case Expires < Time of
        true -> {delete_grant(Id, Receipts), ok};
        false ->
            Grant = {grant, Expires + 1, {Digest, external_route, Claim}},
            {replace_grant(Id, Grant, Receipts), ok}
    end;
settle_pending(_, _, _, _, _, _, Receipts) ->
    {Receipts, {error, invalid_enterprise_receipt}}.

delete_grant(Id, Receipts) ->
    Grants = maps:get(expiring_grants, Receipts),
    {{grant, Expires, _}, Next} = maps:take(Id, Grants),
    Receipts#{expiring_grants := Next,
        expiring_grant_expiry := gb_sets:delete({Expires, Id}, expiry_queue(Receipts))}.

%% Internal batch transition. The cutover command must establish database
%% fencing and validate snapshot completeness before exposing this store.
-spec import_enterprise_receipts(binary(), [map()], pos_integer(), map()) ->
    {map(), ok | {error, atom()}}.
import_enterprise_receipts(Tenant, Rows, Now, State)
    when is_list(Rows), length(Rows) =< ?RECLAIM_LIMIT, is_integer(Now), Now > 0, Now =< ?MAX_TIME ->
    case valid_id(Tenant, <<"receipt-import">>) of
        true ->
            {Time, Receipts} = observe_time(max(Now, maps:get(expiring_grant_time, State, 0)), receipt_state(State)),
            case import_receipts(Rows, Tenant, Time, Receipts) of
                {ok, Next} -> {State#{enterprise_message_receipts => Next}, ok};
                {error, _} = Error -> {State, Error}
            end;
        false -> {State, {error, invalid_enterprise_receipt}}
    end;
import_enterprise_receipts(_, _, _, State) ->
    {State, {error, invalid_enterprise_receipt}}.

import_receipts([], _, _, Receipts) ->
    {ok, Receipts};
import_receipts([#{key := <<"enterprise-message-idempotency:v1:", _:32/binary>> = Key,
        digest := <<_:32/binary>> = Digest, expires_at_ms := Expires} = Row | Rest], Tenant, Time, Receipts)
    when is_integer(Expires), Expires > 0, Expires < ?MAX_TIME ->
    case imported_receipt_value(Row, Digest) of
        {ok, _} when Expires < Time -> import_receipts(Rest, Tenant, Time, Receipts);
        {ok, Value} ->
            Id = {Tenant, Key},
            Grant = {grant, Expires + 1, Value},
            case put_grant(Id, missing, Grant, Time, Receipts) of
                {Next, ok} -> import_receipts(Rest, Tenant, Time, Next);
                {_, {error, _} = Error} -> Error
            end;
        {error, _} = Error -> Error
    end;
import_receipts(_, _, _, _) ->
    {error, invalid_enterprise_receipt}.

imported_receipt_value(#{occupancy := external_route} = Row, Digest) when map_size(Row) =:= 4 ->
    {ok, {Digest, external_route}};
imported_receipt_value(#{occupancy := _}, _) ->
    {error, invalid_enterprise_receipt};
imported_receipt_value(#{response := Response, conversation := {Partition, Actor, Subject} = Conversation} = Row,
        Digest) when map_size(Row) =:= 5, is_binary(Partition), byte_size(Partition) > 0, byte_size(Partition) =< 128,
                     is_integer(Actor), Actor > 0, Actor =< ?MAX_TIME,
                     is_integer(Subject), Subject > 0, Subject =< ?MAX_TIME ->
    case valid_receipt_response(Response) of
        true -> {ok, {Digest, Conversation, Response}};
        false -> {error, invalid_enterprise_receipt}
    end;
imported_receipt_value(_, _) ->
    {error, invalid_enterprise_receipt}.

valid_receipt_response(#{resource_id := Id, response_code := Code, response_body := Body} = Response) ->
    (Id =:= null orelse (is_integer(Id) andalso Id > 0 andalso Id =< ?MAX_TIME)) andalso
        is_integer(Code) andalso Code >= 200 andalso Code < 300 andalso is_binary(Body) andalso
        byte_size(Body) > 0 andalso byte_size(Body) =< 4096 andalso map_size(Response) =:= 3;
valid_receipt_response(_) ->
    false.

receipt_state(State) ->
    maps:get(enterprise_message_receipts, State, #{}).

cutover_status(Tenant, State) ->
    maps:get(Tenant, maps:get(enterprise_nonce_cutovers, State, #{}), missing).

cutover(status, _, _, State, Status) ->
    Public = case Status of
        {importing, Epoch, Total, Next, _} -> {importing, Epoch, Total, Next};
        _ -> Status
    end,
    {State, Public};
cutover({begin_import, Epoch, Total}, Tenant, _, State, missing)
  when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_TIME,
       is_integer(Total), Total >= 0, Total =< ?MAX_GRANTS ->
    case map_size(maps:get(enterprise_nonce_cutovers, State, #{})) < 128 of
        true -> cutover_update(Tenant, {importing, Epoch, Total, 0, none}, State);
        false -> {State, {error, nonce_cutover_capacity_exceeded}}
    end;
cutover({begin_import, Epoch, Total}, _, _, State, {importing, Epoch, Total, _, _}) ->
    {State, ok};
cutover({import, Epoch, Offset, Batch}, Tenant, Now, State,
        {importing, Epoch, Total, Next, Last})
  when is_integer(Offset), Offset >= 0, is_list(Batch), Batch =/= [], length(Batch) =< 128 ->
    Count = length(Batch),
    Digest = crypto:hash(sha256, term_to_binary(Batch, [deterministic])),
    case {Offset =:= Next andalso Next + Count =< Total, Last} of
        {true, _} ->
            {Time, Nonces} = observe_time(Now, nonce_state(State)),
            case import_batch(Batch, Tenant, Time, Now, Nonces) of
                {ok, Updated} ->
                    cutover_update(Tenant, {importing, Epoch, Total, Next + Count, {Offset, Digest}},
                        State#{enterprise_nonces => Updated});
                {error, _} = Error -> {State, Error}
            end;
        {false, {Offset, Digest}} -> {State, ok};
        _ -> {State, {error, nonce_cutover_conflict}}
    end;
cutover({ready, Epoch}, Tenant, _, State, {importing, Epoch, Total, Total, _}) ->
    cutover_update(Tenant, {ready, Epoch}, State);
cutover({ready, Epoch}, _, _, State, {ready, Epoch}) ->
    {State, ok};
cutover(_, _, _, State, _) ->
    {State, {error, nonce_cutover_conflict}}.

cutover_update(Tenant, Status, State) ->
    Markers = maps:get(enterprise_nonce_cutovers, State, #{}),
    {State#{enterprise_nonce_cutovers => Markers#{Tenant => Status}}, ok}.

import_batch([], _, _, _, Nonces) ->
    {ok, Nonces};
import_batch([{<<"enterprise-nonce:v1:", _:32/binary>> = Key, Expires} | Tail], Tenant, Time, Now, Nonces)
  when is_integer(Expires), Expires > 0, Expires =< Now + 601000 ->
    Id = {Tenant, Key},
    case {Expires > Time, live_grant(entry(Id, Nonces), Time)} of
        {false, _} -> import_batch(Tail, Tenant, Time, Now, Nonces);
        {true, missing} ->
            case insert_grant(Id, {grant, Expires, <<1>>}, Time, Nonces) of
                {Next, ok} -> import_batch(Tail, Tenant, Time, Now, Next);
                {_, {error, _} = Error} -> Error
            end;
        {true, _} -> {error, nonce_cutover_conflict}
    end;
import_batch(_, _, _, _, _) ->
    {error, invalid_nonce_cutover}.

reserve_nonce(Id, SignedAt, Now, State) ->
    {Time, Nonces} = observe_time(Now, nonce_state(State)),
    {Next, Result} =
        case SignedAt >= Time - ?NONCE_WINDOW_MS andalso SignedAt =< Now + ?NONCE_WINDOW_MS of
            true ->
                case live_grant(entry(Id, Nonces), Time) of
                    missing -> insert_grant(Id, {grant, SignedAt + ?NONCE_RETENTION_MS, <<1>>}, Time, Nonces);
                    _ -> {Nonces, {error, nonce_replayed}}
                end;
            false ->
                {Nonces, {error, invalid_credential}}
        end,
    {State#{enterprise_nonces => Next}, Result}.

nonce_state(State) ->
    maps:get(enterprise_nonces, State, #{}).

valid_id(Tenant, Key) ->
    is_binary(Tenant) andalso byte_size(Tenant) > 0 andalso byte_size(Tenant) =< 128 andalso
        is_binary(Key) andalso byte_size(Key) > 0 andalso byte_size(Key) =< 256.

valid_expected(missing, _) -> true;
valid_expected({grant, Expires, Value}, Limit) -> valid_grant(Expires, Value, Limit);
valid_expected(_, _) -> false.

valid_grant(Expires, Value, Limit) ->
    is_integer(Expires) andalso Expires > 0 andalso Expires =< ?MAX_TIME andalso
        is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< Limit.

%% Keep expiration monotonic across leadership changes and backward clock steps.
observe_time(Now, State) ->
    Time = max(Now, maps:get(expiring_grant_time, State, 0)),
    {Time, State#{expiring_grant_time => Time}}.

entry(Id, State) ->
    maps:get(Id, maps:get(expiring_grants, State, #{}), missing).

live_grant({grant, Expires, _} = Grant, Time) when Expires > Time ->
    Grant;
live_grant(_, _) ->
    missing.

put_grant(Id, Expected, New, Time, State) ->
    case live_grant(entry(Id, State), Time) of
        New -> {State, ok};
        Expected -> insert_grant(Id, New, Time, State);
        _ -> {State, {error, expiring_grant_conflict}}
    end.

insert_grant(Id, New, Time, State) ->
    Grants = maps:get(expiring_grants, State, #{}),
    case maps:is_key(Id, Grants) orelse map_size(Grants) < ?MAX_GRANTS of
        true -> {replace_grant(Id, New, State), ok};
        false ->
            {Pruned, Count} = reclaim_store(Time, State),
            case Count of
                0 -> {Pruned, {error, expiring_grant_capacity_exceeded}};
                _ -> {replace_grant(Id, New, Pruned), ok}
            end
    end.

replace_grant(Id, {grant, Expires, _} = New, State) ->
    Grants = maps:get(expiring_grants, State, #{}),
    Queue = expiry_queue(State),
    WithoutOld = case maps:find(Id, Grants) of
        {ok, {grant, OldExpires, _}} -> gb_sets:delete({OldExpires, Id}, Queue);
        error -> Queue
    end,
    State#{expiring_grants => Grants#{Id => New},
           expiring_grant_expiry => gb_sets:add({Expires, Id}, WithoutOld)}.

-spec due(non_neg_integer(), map()) -> boolean().
due(Now, State) ->
    store_due(Now, State) orelse store_due(Now, nonce_state(State)) orelse
        store_due(Now, receipt_state(State)).

store_due(Now, State) ->
    Time = max(Now, maps:get(expiring_grant_time, State, 0)),
    next_expired(Time, expiry_queue(State)) =/= none.

-spec reclaim(pos_integer(), map()) -> {map(), non_neg_integer()}.
reclaim(Now, State) ->
    {Grants, GrantCount} = reclaim_store(Now, State),
    {WithNonces, NonceCount} = reclaim_nested(Now, enterprise_nonces, Grants),
    {WithReceipts, ReceiptCount} = reclaim_nested(Now, enterprise_message_receipts, WithNonces),
    {WithReceipts, GrantCount + NonceCount + ReceiptCount}.

reclaim_nested(Now, Store, State) ->
    case maps:find(Store, State) of
        {ok, Entries} ->
            {Next, Count} = reclaim_store(Now, Entries),
            {State#{Store := Next}, Count};
        error -> {State, 0}
    end.

-spec empty(map()) -> boolean().
empty(State) ->
    store_empty(State) andalso store_empty(nonce_state(State)) andalso store_empty(receipt_state(State)).

store_empty(State) ->
    map_size(maps:get(expiring_grants, State, #{})) =:= 0.

reclaim_store(Now, State) ->
    {Time, Current} = observe_time(Now, State),
    Grants = maps:get(expiring_grants, Current, #{}),
    {Live, Queue, Count} = prune(Time, Grants, expiry_queue(Current), 0),
    case Count of
        0 -> {Current, 0};
        _ -> {Current#{expiring_grants := Live, expiring_grant_expiry := Queue}, Count}
    end.

prune(_, Grants, Queue, ?RECLAIM_LIMIT) ->
    {Grants, Queue, ?RECLAIM_LIMIT};
prune(Time, Grants, Queue, Count) ->
    case next_expired(Time, Queue) of
        none -> {Grants, Queue, Count};
        {_Expires, Id} = Key ->
            prune(Time, maps:remove(Id, Grants), gb_sets:delete(Key, Queue), Count + 1)
    end.

expiry_queue(State) ->
    maps:get(expiring_grant_expiry, State, gb_sets:empty()).

next_expired(Time, Queue) ->
    case gb_sets:is_empty(Queue) of
        true -> none;
        false ->
            case gb_sets:smallest(Queue) of
                {Expires, _} = Key when Expires =< Time -> Key;
                _ -> none
            end
    end.
