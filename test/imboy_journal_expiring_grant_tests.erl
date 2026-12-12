-module(imboy_journal_expiring_grant_tests).
-include_lib("eunit/include/eunit.hrl").

cas_and_monotonic_expiry_test() ->
    {S0, missing} = command(1000, <<"a">>, {read, <<"peer">>}, #{}),
    First = {grant, 2000, <<"first">>},
    Write = {put, <<"peer">>, missing, 2000, <<"first">>},
    {S1, ok} = command(1000, <<"a">>, Write, S0),
    {S1, ok} = command(1000, <<"a">>, Write, S1),
    {S1, missing} = command(1000, <<"b">>, {read, <<"peer">>}, S1),
    {S1, {error, expiring_grant_conflict}} =
        command(1000, <<"a">>, {put, <<"peer">>, missing, 2001, <<"wrong">>}, S1),
    {S1, First} = command(1000, <<"a">>, {read, <<"peer">>}, S1),
    Second = {grant, 3000, <<"renewal">>},
    {S2, ok} = command(1000, <<"a">>, {put, <<"peer">>, First, 3000, <<"renewal">>}, S1),
    {S2, {error, expiring_grant_conflict}} = command(1000, <<"a">>, Write, S2),
    ?assertEqual([], imboy_journal_wal_machine:tick(2000, S2)),
    {S3, Second} = command(2999, <<"a">>, {read, <<"peer">>}, S2),
    {S4, missing} = command(3000, <<"a">>, {read, <<"peer">>}, S3),
    {S4, missing} = command(2999, <<"a">>, {read, <<"peer">>}, S4),
    {S4, {error, invalid_expiring_grant}} =
        command(2999, <<"a">>, {put, <<"peer">>, missing, 3000, <<"renewal">>}, S4),
    {S4, {error, expiring_grant_conflict}} =
        command(3000, <<"a">>, {put, <<"peer">>, Second, 4000, <<"late">>}, S4),
    ?assertEqual([{append, reclaim_expired_grants, noreply}], imboy_journal_wal_machine:tick(2999, S4)),
    {S5, {ok, 1}, [{release_cursor, 2, S5}]} =
        imboy_journal_wal_machine:apply(meta(2999), reclaim_expired_grants, S4),
    ?assertEqual([], imboy_journal_wal_machine:tick(3000, S5)),
    {S5, missing} = command(3000, <<"a">>, {read, <<"peer">>}, S5),
    {_, ok} = command(3000, <<"a">>, {put, <<"peer">>, missing, 4000, <<"fresh">>}, S5).

version_boundary_test() ->
    OldMeta = (meta(1000))#{machine_version := 48},
    Fence = {revision_fence, <<"a">>, {prepare, <<"channel">>, 10, <<>>}},
    {Old, ok} = imboy_journal_wal_machine:apply(OldMeta, Fence, #{}),
    Write = {put, <<"peer">>, missing, 2000, <<"value">>},
    {Old, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(OldMeta, {expiring_grant, <<"a">>, Write}, Old),
    {Old, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(OldMeta, reclaim_expired_grants, Old),
    {Old, {error, unsupported_command}} =
        imboy_journal_wal_machine:apply(OldMeta, {reserve_enterprise_nonce, <<"a">>, nonce_key(1), 1000}, Old),
    {Old, ok} = imboy_journal_wal_machine:apply(meta(1000), {machine_version, 48, 49}, Old),
    {New, ok} = command(1000, <<"a">>, Write, Old),
    {New, {pending, 10}} = imboy_journal_wal_machine:apply(
        meta(1000), {revision_fence, <<"a">>, {read, <<"channel">>}}, New),
    {Pruned, {ok, 1}, _} = imboy_journal_wal_machine:apply(meta(2000), reclaim_expired_grants, New),
    ?assertEqual(maps:get(revision_fences, Old), maps:get(revision_fences, Pruned)).

capacity_and_bounded_reclaim_test() ->
    Tenant = <<"a">>,
    AllKeys = [{Tenant, integer_to_binary(N)} || N <- lists:seq(1, 100000)],
    {Expired, Active} = lists:split(130, AllKeys),
    ExpiryIndex = gb_sets:from_list([{1100, Id} || Id <- Expired] ++ [{2000, Id} || Id <- Active]),
    Values = maps:from_list([{Id, {grant, Expiry, <<"small">>}} ||
        {Expiry, Id} <- gb_sets:to_list(ExpiryIndex)]),
    Full = #{expiring_grants => Values, expiring_grant_expiry => ExpiryIndex,
        expiring_grant_time => 1000},
    Add = {put, <<"new">>, missing, 4000, <<"small">>},
    {Full, {error, expiring_grant_capacity_exceeded}} = command(1000, Tenant, Add, Full),
    {Pruned, {ok, 128}} = imboy_journal_wal_machine:apply(meta(1100), reclaim_expired_grants, Full),
    ?assertEqual(99872, map_size(maps:get(expiring_grants, Pruned))),
    {Less, {ok, 2}} = imboy_journal_wal_machine:apply(meta(1100), reclaim_expired_grants, Pruned),
    {Reused, ok} = command(1100, Tenant, Add, Less),
    ?assertEqual(99871, map_size(maps:get(expiring_grants, Reused))),
    {UnderPressure, ok} = command(1100, Tenant, Add, Full),
    ?assertEqual(99873, map_size(maps:get(expiring_grants, UnderPressure))).

bounds_test() ->
    Big = binary:copy(<<"x">>, 257),
    ?assertEqual({#{}, {error, invalid_expiring_grant}},
        command(1000, <<"a">>, {read, Big}, #{})),
    ?assertEqual({#{}, {error, invalid_expiring_grant}},
        command(1000, <<"a">>, {put, <<"key">>, missing, 2000, Big}, #{})),
    {_, {error, invalid_expiring_grant}} =
        command(1000, <<"a">>, {put, <<"key">>, missing, 36001001, <<"x">>}, #{}).

nonce_raft_window_and_replay_test() ->
    Tenant = <<"tenant">>,
    Now = 1000000,
    Key = nonce_key(1),
    Reserve = fun(Clock, Timestamp, State) -> nonce(Clock, Tenant, Key, Timestamp, State) end,
    {OldTime, {error, invalid_credential}} = Reserve(Now, Now - 300001, ready_state(Tenant)),
    {OldTime, {error, invalid_credential}} = Reserve(Now, Now + 300001, OldTime),
    {_, {error, invalid_credential}} = nonce(Now, Tenant, <<"wrong-shape">>, Now, #{}),
    {A, ok} = Reserve(Now, Now - 300000, OldTime),
    {A, {error, nonce_replayed}} = Reserve(Now, Now - 300000, A),
    {B, {error, nonce_replayed}} = Reserve(Now + 999, Now + 999, A),
    {C, ok} = Reserve(Now + 1000, Now + 1000, B),
    {C, {error, invalid_credential}} = Reserve(Now - 1, Now - 300000, C),
    ?assertEqual([{append, reclaim_expired_grants, noreply}],
        imboy_journal_wal_machine:tick(Now + 302000, C)),
    {D, {ok, 1}, [{release_cursor, 2, D}]} =
        imboy_journal_wal_machine:apply(meta(Now + 302000), reclaim_expired_grants, C),
    ?assert(imboy_journal_expiring_grant:empty(D)).

nonce_capacity_does_not_share_grant_slots_test() ->
    Tenant = <<"tenant">>,
    Now = 1000000,
    FullGrants = maps:from_list([{I, {grant, Now + 1000, <<1>>}} || I <- lists:seq(1, 100000)]),
    FullNonce = #{expiring_grants => FullGrants},
    Write = {put, <<"bot-grant">>, missing, Now + 1000, <<1>>},
    {_, ok} = nonce(Now, Tenant, nonce_key(0), Now, maps:merge(FullNonce, ready_state(Tenant))),
    {_, {error, expiring_grant_capacity_exceeded}} = command(Now, Tenant, Write, FullNonce),
    NonceOnly = #{enterprise_nonces => FullNonce},
    {_, {error, expiring_grant_capacity_exceeded}} =
        nonce(Now, Tenant, nonce_key(0), Now, maps:merge(NonceOnly, ready_state(Tenant))),
    {_, ok} = command(Now, Tenant, Write, NonceOnly).

ready_state(Tenant) ->
    #{enterprise_nonce_cutovers => #{Tenant => {ready, 1}}}.

nonce_cutover_requires_complete_fenced_snapshot_test() ->
    T = <<"tenant">>,
    Now = 1000000,
    C = fun(Op, S) -> imboy_journal_wal_machine:apply(meta(Now),
        {enterprise_nonce_cutover, T, Op}, S) end,
    Key = nonce_key(1),
    {#{}, {error, enterprise_nonce_not_ready}} = nonce(Now, T, Key, Now, #{}),
    {A, ok} = C({begin_import, 1, 2}, #{}),
    {A, {error, nonce_cutover_conflict}} = C({ready, 1}, A),
    Batch = {import, 1, 0, [{Key, Now + 60000}]},
    {B, ok} = C(Batch, A),
    {B, ok} = C(Batch, B),
    {B, {error, nonce_cutover_conflict}} = C({import, 1, 0, [{Key, Now}]}, B),
    {B, {error, nonce_cutover_conflict}} = C({ready, 1}, B),
    {C1, ok} = C({import, 1, 1, [{nonce_key(2), Now}]}, B),
    {C1, {importing, 1, 2, 2}} = C(status, C1),
    {D, ok} = C({ready, 1}, C1),
    {D, ok} = C({ready, 1}, D),
    {D, {error, nonce_cutover_conflict}} = C(Batch, D),
    {D, {error, nonce_replayed}} = nonce(Now, T, Key, Now, D),
    {_, ok} = nonce(Now, T, nonce_key(2), Now, D).

nonce_key(N) -> <<"enterprise-nonce:v1:", N:256>>.

nonce(Now, Tenant, Key, SignedAt, State) ->
    imboy_journal_wal_machine:apply(meta(Now), {reserve_enterprise_nonce, Tenant, Key, SignedAt}, State).

public_api_survives_abrupt_restart_test_() ->
    {timeout, 60, fun() ->
        Dir = filename:join("/tmp", "journal-grant-" ++ os:getpid() ++ "-" ++
            integer_to_list(erlang:unique_integer([positive]))),
        ok = file:make_dir(Dir),
        try exercise_restart(Dir) after file:del_dir_r(Dir) end
    end}.

exercise_restart(Dir) ->
    Tenant = <<"tenant">>,
    Key = <<"opaque-key">>,
    Expires = erlang:system_time(millisecond) + 60000,
    Read = {read, Key},
    SignedAt = erlang:system_time(millisecond),
    NonceArgs = [Tenant, nonce_key(1), SignedAt, 5000],
    Grant = {grant, Expires, <<"grant-proof">>},
    with_peer(fun(Peer) ->
        {ok, _} = peer:call(Peer, imboy_journal_single_recovery_tests, open_store, [Dir]),
        {ok, missing, _} = peer:call(Peer, imboy_journal, expiring_grant, [Tenant, Read, 5000]),
        Write = {put, Key, missing, Expires, <<"grant-proof">>},
        ok = peer:call(Peer, application, set_env, [imboy_journal, disk_guard_enabled, true]),
        {error, disk_guard_unavailable} =
            peer:call(Peer, imboy_journal, expiring_grant, [Tenant, Write, 5000]),
        {error, disk_guard_unavailable} =
            peer:call(Peer, imboy_journal, reserve_enterprise_nonce, NonceArgs),
        {ok, missing, _} = peer:call(Peer, imboy_journal, expiring_grant, [Tenant, Read, 5000]),
        ok = peer:call(Peer, application, set_env, [imboy_journal, disk_guard_enabled, false]),
        {ok, ok, _} = peer:call(Peer, imboy_journal, expiring_grant, [Tenant, Write, 5000]),
        {ok, {error, enterprise_nonce_not_ready}, _} =
            peer:call(Peer, imboy_journal, reserve_enterprise_nonce, NonceArgs),
        {ok, ok, _} = peer:call(Peer, imboy_journal, enterprise_nonce_cutover,
            [Tenant, {begin_import, 1, 1}, 5000]),
        {ok, ok, _} = peer:call(Peer, imboy_journal, enterprise_nonce_cutover,
            [Tenant, {import, 1, 0, [{nonce_key(2), SignedAt + 301000}]}, 5000]),
        {ok, ok, _} = peer:call(Peer, imboy_journal, enterprise_nonce_cutover,
            [Tenant, {ready, 1}, 5000]),
        {ok, {error, nonce_replayed}, _} = peer:call(Peer, imboy_journal, reserve_enterprise_nonce,
            [Tenant, nonce_key(2), SignedAt, 5000]),
        {ok, {error, invalid_credential}, _} = peer:call(
            Peer, imboy_journal, reserve_enterprise_nonce, [Tenant, nonce_key(1), SignedAt + 900000, 5000]),
        {ok, ok, _} = peer:call(Peer, imboy_journal, reserve_enterprise_nonce, NonceArgs),
        ok = peer:call(Peer, imboy_journal, snapshot, [5000]),
        Ref = erlang:monitor(process, Peer),
        ok = peer:cast(Peer, erlang, halt, [77]),
        receive {'DOWN', Ref, process, Peer, _} -> ok after 5000 -> error(peer_still_up) end
    end),
    with_peer(fun(Peer) ->
        {ok, _} = peer:call(Peer, imboy_journal_single_recovery_tests, open_store, [Dir]),
        {ok, {error, nonce_replayed}, _} = peer:call(Peer, imboy_journal, reserve_enterprise_nonce, NonceArgs),
        {ok, Grant, _} = peer:call(Peer, imboy_journal, expiring_grant, [Tenant, Read, 5000]),
        {ok, missing, _} = peer:call(Peer, imboy_journal, expiring_grant, [<<"other">>, Read, 5000]),
        ok = peer:call(Peer, application, stop, [imboy_journal])
    end).

with_peer(Run) ->
    Paths = [filename:absname(P) || P <- code:get_path(), filelib:is_dir(P)],
    {ok, Peer, _} = peer:start(#{connection => standard_io,
        args => ["+S", "2", "-pa" | lists:reverse(Paths)]}),
    try Run(Peer) after
        case is_process_alive(Peer) of
            true -> peer:stop(Peer);
            false -> ok
        end
    end.

enterprise_authority_commit_guard_test() ->
    Tenant = <<"enterprise">>,
    Key = <<"signed-grant">>,
    CredentialKey = <<"credential">>,
    SourceKey = <<"source">>,
    Value = <<"encrypted-value">>,
    State = #{},
    {S1, ok} = imboy_journal_expiring_grant:nonce_cutover(Tenant, {begin_import, 1, 0}, 1000, State),
    {S2, ok} = imboy_journal_expiring_grant:nonce_cutover(Tenant, {ready, 1}, 1000, S1),
    {S3, ok} = command(1000, Tenant, {put, Key, missing, 2000, Value}, S2),
    Resolved = lists:foldl(fun(Fence, Acc) ->
        {Pending, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, Fence, 5, <<>>}, Acc),
        {Next, ok} = imboy_journal_revision_fence:apply(Tenant, {resolve, Fence, 5, <<1>>}, Pending),
        Next
    end, S3, [CredentialKey, SourceKey]),
    Proof = #{nonce_epoch => 1, grant_key => Key, grant_digest => crypto:hash(sha256, Value),
        authority_revisions => [{CredentialKey, 5, <<1>>}, {SourceKey, 5, <<1>>}]},
    {Current, ok} = imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof, 1999, Resolved),
    {_, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof#{nonce_epoch := 2}, 1999, Current),
    {_, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(<<"other">>, Proof, 1999, Current),
    {_, {error, enterprise_authority_stale}} = imboy_journal_expiring_grant:authorize_enterprise(
        Tenant, Proof#{authority_revisions := [{SourceKey, 5, <<1>>}, {SourceKey, 5, <<1>>}]},
        1999, Current),
    {Replacement, ok} = command(1999, Tenant,
        {put, Key, {grant, 2000, Value}, 3000, <<"renewed-value">>}, Current),
    {_, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof, 1999, Replacement),
    {Pending, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, SourceKey, 6, <<>>}, Current),
    {_, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof, 1999, Pending),
    {Expired, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof, 2000, Current),
    {Expired, {error, enterprise_authority_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise(Tenant, Proof, 1000, Expired).

enterprise_receipt_is_bound_to_conversation_test() ->
    Tenant = <<"tenant">>,
    Response = #{resource_id => null, response_code => 200, response_body => <<"receipt">>},
    Request = #{key => <<"enterprise-message-idempotency:v1:", 1:256>>,
        digest => <<2:256>>, ttl_ms => 100, response => Response,
        conversation => {<<"c2c:10:20">>, 10, 20}},
    {new, Committed, Response} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Request, 1000, #{}),
    {replay, Committed, Response} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Request, 1100, Committed),
    Changed = Request#{conversation := {<<"c2c:10:20">>, 20, 10}},
    {rejected, Committed, {error, idempotency_conflict}} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Changed, 1100, Committed),
    {new, _, Response} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Changed, 1101, Committed).

enterprise_receipt_snapshot_preserves_original_expiry_test() ->
    T = <<"tenant">>,
    K = <<"enterprise-message-idempotency:v1:", 1:256>>,
    O = <<"enterprise-message-idempotency:v1:", 2:256>>,
    Response = #{resource_id => 5, response_code => 200, response_body => <<"receipt">>},
    Message = #{key => K, digest => <<2:256>>, expires_at_ms => 2000, response => Response,
        conversation => {<<"c2c:10:20">>, 10, 20}},
    External = #{key => O, digest => <<3:256>>, expires_at_ms => 2000, occupancy => external_route},
    {#{}, {error, invalid_enterprise_receipt}} =
        imboy_journal_expiring_grant:import_enterprise_receipts(
            T, [Message, External#{response => Response, conversation => {<<"c2c:10:20">>, 10, 20}}], 1000, #{}),
    {Imported, ok} = imboy_journal_expiring_grant:import_enterprise_receipts(T, [Message, External], 1000, #{}),
    {Imported, ok} = imboy_journal_expiring_grant:import_enterprise_receipts(T, [Message, External], 1000, Imported),
    {Imported, {error, expiring_grant_conflict}} =
        imboy_journal_expiring_grant:import_enterprise_receipts(
            T, [External#{digest := <<4:256>>}], 1000, Imported),
    Retry = (maps:remove(expires_at_ms, Message))#{ttl_ms => 86400000},
    {replay, Imported, Response} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(T, Retry, 2000, Imported),
    {rejected, Imported, {error, idempotency_conflict}} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(
            T, Retry#{key := O, digest := <<3:256>>}, 2000, Imported),
    {new, Next, Response} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(
            T, Retry#{key := O, digest := <<3:256>>}, 2001, Imported),
    true = imboy_journal_expiring_grant:due(2001, Next),
    {_, 1} = imboy_journal_expiring_grant:reclaim(2001, Next).

enterprise_receipt_cutover_progress_and_completeness_test() ->
    T = <<"tenant">>,
    A = <<"enterprise-message-idempotency:v1:", 1:256>>,
    B = <<"enterprise-message-idempotency:v1:", 2:256>>,
    First = #{key => A, digest => <<0:256>>, expires_at_ms => 3000, occupancy => external_route},
    Second = First#{key := B},
    Step = fun(Op, S) -> imboy_journal_wal_machine:apply(
        #{machine_version => 50, index => 2, system_time => 1000}, {enterprise_receipt_cutover, T, Op}, S)
    end,
    Digest = imboy_journal_enterprise_receipt_cutover:digest_rows([First, Second]),
    {S1, ok} = Step({begin_import, 9, 2, Digest}, #{}),
    {S1, {error, receipt_cutover_conflict}} = Step({ready, 9}, S1),
    {S1, {error, receipt_cutover_conflict}} = Step({import, 9, 1, [Second]}, S1),
    {S1, {error, invalid_receipt_snapshot_order}} = Step({import, 9, 0, [Second, First]}, S1),
    {S2, ok} = Step({import, 9, 0, [First]}, S1),
    {S2, ok} = Step({import, 9, 0, [First]}, S2),
    {S2, {importing, 9, 2, 1, A, Digest}} = Step(status, S2),
    {S2, {error, invalid_receipt_snapshot_order}} = Step({import, 9, 1, [First]}, S2),
    {Wrong, ok} = Step({import, 9, 1, [Second#{digest := <<1:256>>}]}, S2),
    {Wrong, {error, receipt_cutover_conflict}} = Step({ready, 9}, Wrong),
    {S3, ok} = Step({import, 9, 1, [Second]}, S2),
    {Ready, ok} = Step({ready, 9}, S3),
    {Ready, {ready, 9, 2, Digest}} = Step(status, Ready),
    {Ready, {error, receipt_cutover_conflict}} = Step({begin_import, 10, 0, <<0:256>>}, Ready).

external_receipt_claim_shares_wal_namespace_test() ->
    Tenant = <<"tenant">>,
    Request = #{key => <<"enterprise-message-idempotency:v1:", 7:256>>, digest => <<8:256>>, ttl_ms => 10, transaction_id => 71, primary => <<"pg-origin">>},
    Claim = fun(Now, S) -> imboy_journal_expiring_grant:claim_external_receipt(Tenant, Request, 9, Now, S) end,
    {Claimed, {ok, pending, 9, 71, <<"pg-origin">>}} = Claim(1000, #{}),
    {Existing, {ok, pending, 9, 71, <<"pg-origin">>}} = Claim(2000, Claimed),
    Message = Request#{response => #{resource_id => null, response_code => 200, response_body => <<"body">>},
        conversation => {<<"c2c:10:20">>, 10, 20}},
    {rejected, Existing, {error, idempotency_conflict}} =
        imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Message, 2001, Existing),
    {new, NewMessage, _} = imboy_journal_expiring_grant:stage_enterprise_receipt(Tenant, Message, 1011, #{}),
    {_, {error, idempotency_conflict}} = Claim(1011, NewMessage),
    {_, {error, idempotency_conflict}} = Claim(1000, NewMessage).

external_receipt_settlement_is_fenced_by_generation_and_tx_test() ->
    T = <<"tenant">>,
    Request = #{key => <<"enterprise-message-idempotency:v1:", 1:256>>, digest => <<2:256>>,
        ttl_ms => 100, transaction_id => 71, primary => <<"pg-origin">>},
    {Pending, {ok, pending, 9, 71, <<"pg-origin">>}} =
        imboy_journal_expiring_grant:claim_external_receipt(T, Request, 9, 1000, #{}),
    Settle = fun(Payload, Now, State) ->
        imboy_journal_expiring_grant:settle_external_receipt(T, Payload, Now, State)
    end,
    Rollback = Request#{generation => 9, outcome => rolled_back},
    {Pending, {error, receipt_generation_conflict}} = Settle(Rollback#{transaction_id := 72}, 1000, Pending),
    {Pending, {error, receipt_generation_conflict}} = Settle(Rollback#{primary := <<"other-pg">>}, 1000, Pending),
    {Released, ok} = Settle(Rollback, 1000, Pending),
    {New, {ok, pending, 10, 72, <<"pg-origin">>}} =
        imboy_journal_expiring_grant:claim_external_receipt(T, Request#{transaction_id := 72}, 10, 1000, Released),
    {New, {error, receipt_generation_conflict}} = Settle(Rollback, 1000, New),
    Commit = Request#{generation => 10, transaction_id := 72, outcome => {committed, 1100}},
    {Committed, ok} = Settle(Commit, 1000, New),
    {Committed, ok} = Settle(Commit, 1000, Committed),
    {_, {ok, existing, 1100}} = imboy_journal_expiring_grant:claim_external_receipt(T, Request, 11, 1100, Committed),
    {_, ok} = Settle(Commit, 1101, Committed),
    {_, {ok, pending, 11, 71, <<"pg-origin">>}} = imboy_journal_expiring_grant:claim_external_receipt(T, Request, 11, 1101, Committed).

meta(Now) ->
    #{machine_version => 49, index => 2, system_time => Now}.

command(Now, Tenant, Operation, State) ->
    imboy_journal_wal_machine:apply(meta(Now), {expiring_grant, Tenant, Operation}, State).

enterprise_resource_binds_event_receipt_and_live_revision_test() ->
    Tenant = <<"tenant">>,
    AccountKey = <<"enterprise-account:19">>,
    Rule = {AccountKey, 1, <<"active:0">>},
    Event = #{payload => <<"original">>},
    Authority = #{organization_id => 1, grant_key => <<"credential">>, message_fingerprint => <<3:256>>,
        receipt_epoch => 7, receipt => #{response => <<"original">>}, resource_revisions => [Rule]},
    {ok, Key, Digest} = imboy_journal_expiring_grant:enterprise_resource_binding(Authority, Event),
    Proof = Authority#{resource_grant_key => Key},
    {Pending, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, AccountKey, 1, <<>>}, #{}),
    {Resolved, ok} = imboy_journal_revision_fence:apply(Tenant, {resolve, AccountKey, 1, <<"active:0">>}, Pending),
    {Ready, ok} = imboy_journal_expiring_grant:apply(Tenant, {put, Key, missing, 2000, Digest}, 1000, Resolved),
    {_, ok} = imboy_journal_expiring_grant:authorize_enterprise_resource(Tenant,
        Proof#{nonce_key => <<"fresh-nonce">>}, Event, 1001, Ready),
    {_, {error, invalid_enterprise_resource}} = imboy_journal_expiring_grant:authorize_enterprise_resource(
        Tenant, Proof, Event#{payload := <<"swapped">>}, 1001, Ready),
    {_, {error, invalid_enterprise_resource}} = imboy_journal_expiring_grant:authorize_enterprise_resource(
        Tenant, Proof#{receipt := #{response => <<"swapped">>}}, Event, 1001, Ready),
    {_, {error, enterprise_resource_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise_resource(Tenant, Proof, Event, 2000, Ready),
    {Revoked, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, AccountKey, 2, <<>>}, Ready),
    {_, {error, enterprise_resource_stale}} =
        imboy_journal_expiring_grant:authorize_enterprise_resource(Tenant, Proof, Event, 1001, Revoked).

enterprise_reusable_blob_has_scoped_bound_test() ->
    Tenant = <<"tenant">>,
    Key = <<"enterprise-direct-reuse:v1:", 1:256>>,
    Blob = binary:copy(<<"a">>, 1024),
    CredentialKey = <<"credential">>,
    CredentialFence = <<"credential-revision">>,
    ResourceFence = <<"resource-revision">>,
    {Ready1, ok} = imboy_journal_expiring_grant:nonce_cutover(Tenant, {begin_import, 1, 0}, 1000, #{}),
    {Ready, ok} = imboy_journal_expiring_grant:nonce_cutover(Tenant, {ready, 1}, 1000, Ready1),
    {Credential, ok} = imboy_journal_expiring_grant:apply(Tenant, {put, CredentialKey, missing, 3000, <<"grant">>}, 1000, Ready),
    Current = lists:foldl(fun(Fence, State) ->
        {Pending, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, Fence, 1, <<>>}, State),
        {Next, ok} = imboy_journal_revision_fence:apply(Tenant, {resolve, Fence, 1, <<1>>}, Pending),
        Next
    end, Credential, [CredentialFence, ResourceFence]),
    Authority = #{nonce_epoch => 1, grant_key => CredentialKey, grant_digest => crypto:hash(sha256, <<"grant">>),
        authority_revisions => [{CredentialFence, 1, <<1>>}]},
    Request = #{key => Key, expected => missing, expires_at_ms => 2000, value => Blob,
        authority => Authority, resource_revisions => [{ResourceFence, 1, <<1>>}]},
    {S, ok} = imboy_journal_expiring_grant:publish_reusable_resource(Tenant, Request, 1000, Current),
    {_, {grant, 2000, Blob}} = imboy_journal_expiring_grant:apply(Tenant, {read, Key}, 1100, S),
    {_, {error, invalid_expiring_grant}} =
        imboy_journal_expiring_grant:apply(Tenant, {put, Key, missing, 2000, Blob}, 1000, Current),
    {_, {error, invalid_expiring_grant}} =
        imboy_journal_expiring_grant:publish_reusable_resource(Tenant, Request#{value := <<Blob/binary,0>>}, 1000, Current),
    {Changed, ok} = imboy_journal_revision_fence:apply(Tenant, {prepare, ResourceFence, 2, <<>>}, S),
    {_, {error, enterprise_resource_stale}} = imboy_journal_expiring_grant:publish_reusable_resource(
        Tenant, Request#{expected := {grant, 2000, Blob}}, 1000, Changed).
