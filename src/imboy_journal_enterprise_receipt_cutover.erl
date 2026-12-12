-module(imboy_journal_enterprise_receipt_cutover).
-moduledoc "Track ordered import of an operator-fenced enterprise receipt snapshot.".

-export([apply/4, ready/3, digest_rows/1]).

-define(MAX_ENTRIES, 100000).
-define(MAX_BATCH, 128).
-define(MAX_EPOCH, 16#7fffffffffffffff).

-spec ready(binary(), pos_integer(), map()) -> boolean().
ready(Tenant, Epoch, State) ->
    case status(Tenant, State) of
        {ready, Epoch, _, _} -> true;
        _ -> false
    end.

-spec apply(binary(), term(), pos_integer(), map()) -> {map(), term()}.
apply(Tenant, Command, Now, State)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128 ->
    transition(Command, Tenant, Now, status(Tenant, State), State);
apply(_, _, _, State) ->
    {State, {error, invalid_receipt_cutover}}.

transition(status, _, _, {importing, Epoch, Total, Next, LastKey, Expected, _, _}, State) ->
    {State, {importing, Epoch, Total, Next, LastKey, Expected}};
transition(status, _, _, Status, State) ->
    {State, Status};
transition({begin_import, Epoch, Total, <<_:32/binary>> = Expected}, Tenant, _, missing, State)
    when is_integer(Epoch), Epoch > 0, Epoch =< ?MAX_EPOCH,
         is_integer(Total), Total >= 0, Total =< ?MAX_ENTRIES ->
    case map_size(markers(State)) < 128 of
        true -> put_status(Tenant, {importing, Epoch, Total, 0, <<>>, Expected, <<0:256>>, none}, State);
        false -> {State, {error, receipt_cutover_capacity_exceeded}}
    end;
transition({begin_import, Epoch, Total, Expected}, _, _, {importing, Epoch, Total, _, _, Expected, _, _}, State) ->
    {State, ok};
transition({import, Epoch, Offset, Rows}, Tenant, Now,
    {importing, Epoch, Total, Next, LastKey, Expected, Running, LastBatch}, State)
    when is_integer(Offset), Offset >= 0, is_list(Rows), Rows =/= [], length(Rows) =< ?MAX_BATCH ->
    Digest = crypto:hash(sha256, term_to_binary(Rows, [deterministic])),
    Count = length(Rows),
    case {LastBatch, Offset =:= Next andalso Next + Count =< Total} of
        {{Offset, Digest}, _} -> {State, ok};
        {_, true} -> import(Tenant, Now, Offset, Rows, Digest,
            {importing, Epoch, Total, Next, LastKey, Expected, Running, LastBatch}, State);
        _ -> {State, {error, receipt_cutover_conflict}}
    end;
transition({ready, Epoch}, Tenant, _, {importing, Epoch, Total, Total, _, Expected, Expected, _}, State) ->
    put_status(Tenant, {ready, Epoch, Total, Expected}, State);
transition({ready, Epoch}, _, _, {ready, Epoch, _, _}, State) ->
    {State, ok};
transition(_, _, _, _, State) ->
    {State, {error, receipt_cutover_conflict}}.

import(Tenant, Now, Offset, Rows, Digest,
    {importing, Epoch, Total, Offset, LastKey, Expected, Running, _}, State) ->
    case ordered_keys(Rows, LastKey) of
        {ok, Through} ->
            case imboy_journal_expiring_grant:import_enterprise_receipts(Tenant, Rows, Now, State) of
                {Next, ok} ->
                    put_status(Tenant, {importing, Epoch, Total, Offset + length(Rows),
                        Through, Expected, extend_digest(Rows, Running), {Offset, Digest}}, Next);
                {_, {error, _} = Error} -> {State, Error}
            end;
        error -> {State, {error, invalid_receipt_snapshot_order}}
    end.

-spec digest_rows([map()]) -> <<_:256>>.
digest_rows(Rows) ->
    extend_digest(Rows, <<0:256>>).

extend_digest(Rows, Previous) ->
    lists:foldl(fun(Row, Acc) ->
        RowDigest = crypto:hash(sha256, term_to_binary(Row, [deterministic, {minor_version, 2}])),
        crypto:hash(sha256, <<Acc/binary, RowDigest/binary>>)
    end, Previous, Rows).

ordered_keys([], Last) -> {ok, Last};
ordered_keys([#{key := Key} | Rest], Last) when is_binary(Key), Key > Last ->
    ordered_keys(Rest, Key);
ordered_keys(_, _) -> error.

status(Tenant, State) ->
    maps:get(Tenant, markers(State), missing).

markers(State) ->
    maps:get(enterprise_receipt_cutovers, State, #{}).

put_status(Tenant, Status, State) ->
    Markers = markers(State),
    {State#{enterprise_receipt_cutovers => Markers#{Tenant => Status}}, ok}.
