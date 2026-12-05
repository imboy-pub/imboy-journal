-module(imboy_journal_member_config_tests).
-include_lib("eunit/include/eunit.hrl").

-define(KEYS, [mode, ra_system, cluster_name, data_dir, required_consumers,
               max_pending_payload_bytes, snapshot_interval, max_events,
               max_payload_bytes, max_read_page_size, default_timeout, disk_guard_enabled]).

%%% Ra restores machine state from snapshots. A retention policy edited while the
%%% node is down would be ignored silently, so an existing store refuses to open.
restart_rejects_changed_retention_policy_test_() ->
    {timeout, 60, fun restart_rejects_changed_retention_policy/0}.

restart_rejects_changed_retention_policy() ->
    ok = imboy_journal_test_lifecycle:stop_journal(),
    Old = snapshot_env(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("journal_member_config_system_" ++ Suffix),
    Cluster = list_to_atom("journal_member_config_cluster_" ++ Suffix),
    Dir = filename:join("/tmp", "journal-member-config-" ++ Suffix),
    Event = event(<<"member-config-event">>, <<"member-config-key">>),
    Stored = Event#{partition_seq => 1},
    ServerId = {Cluster, node()},
    set_envs(node(), single_env(System, Cluster, Dir)),
    try
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, {ok, committed, <<"member-config-event">>, <<"conversation-1">>, 1}, _} =
            imboy_journal:append(Event, 5000),
        ok = application:stop(imboy_journal),
        ok = ra_system:stop(System),

        %% A fresh VM resolves the member identity from names.dets.
        ok = application:set_env(imboy_journal, required_consumers, [<<"other_consumer">>]),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 {ra_member_config_mismatch, ServerId}}}, _}}},
            application:ensure_all_started(imboy_journal)),
        ?assertEqual(undefined, ra_system:fetch(System)),

        %% The order of the required consumers carries no meaning.
        ok = application:set_env(imboy_journal, required_consumers,
                                 [<<"consumer_b">>, <<"consumer_a">>]),
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, {ok, Stored}, _} = imboy_journal:get_event(<<"member-config-event">>, 5000),
        ok = application:stop(imboy_journal),

        %% With the Ra system still running the identity comes from its directory.
        ok = application:set_env(imboy_journal, max_pending_payload_bytes, 32768),
        ?assertMatch(
            {error, {imboy_journal, {{shutdown, {failed_to_start_child, imboy_journal_cluster,
                 {ra_member_config_mismatch, ServerId}}}, _}}},
            application:ensure_all_started(imboy_journal)),

        %% The unchanged policy opens the same store.
        ok = application:set_env(imboy_journal, max_pending_payload_bytes, 65536),
        {ok, _} = application:ensure_all_started(imboy_journal),
        {ok, {ok, Stored}, _} = imboy_journal:get_event(<<"member-config-event">>, 5000)
    after
        _ = try application:stop(imboy_journal) catch _:_ -> ok end,
        _ = try ra_system:stop(System) catch _:_ -> ok end,
        _ = file:del_dir_r(Dir),
        restore_env(Old)
    end.

%% ---------- helpers ----------

single_env(System, Cluster, Dir) ->
    [{mode, single}, {ra_system, System}, {cluster_name, Cluster}, {data_dir, Dir},
     {required_consumers, [<<"consumer_a">>, <<"consumer_b">>]},
     {max_pending_payload_bytes, 65536}, {snapshot_interval, 1000},
     {max_events, 100}, {max_payload_bytes, 4096}, {max_read_page_size, 100},
     {default_timeout, 5000}, {disk_guard_enabled, false}].

set_envs(Node, Env) ->
    lists:foreach(
        fun({Key, Value}) ->
            ok = rpc:call(Node, application, set_env, [imboy_journal, Key, Value])
        end, Env).

snapshot_env() ->
    [{Key, application:get_env(imboy_journal, Key)} || Key <- ?KEYS].

restore_env(Old) ->
    lists:foreach(
        fun({Key, undefined}) -> application:unset_env(imboy_journal, Key);
           ({Key, {ok, Value}}) -> application:set_env(imboy_journal, Key, Value)
        end, Old).

event(EventId, IdempotencyKey) ->
    #{event_id => EventId, idempotency_key => IdempotencyKey,
      partition_key => <<"conversation-1">>, schema_version => 1,
      event_type => <<"message.created">>, payload => <<"ciphertext">>}.
