#!/usr/bin/env escript
%% ADR-0006 capacity soak for imboy_journal. Not part of the EUnit suite.
%%
%% One single-member Journal stands in for the production cluster, and one
%% checkpointing consumer stands in for the PostgreSQL projector:
%%   1. NORMAL seconds of ordinary traffic with the consumer running,
%%   2. OUTAGE seconds without any checkpoint (the PostgreSQL outage),
%%   3. catch-up, then RECOVERY seconds of ordinary traffic.
%% Producers append unique timed requests at a fixed rate. A sampling process
%% re-sends committed requests: they must be answered duplicate or
%% request_expired, never committed twice. The consumer checks that every
%% partition delivers a contiguous sequence with no gap and no repeat.
%%
%% Usage:
%%   rebar3 compile && escript test/soak/retention_soak.escript _build/default/lib <data dir> <report file>
%%     <max_dedup_entries> <rate per second> <normal s> <outage s> <recovery s>
%%     <time scale> [off]
%% A trailing "off" leaves the retention policy disabled (the v58 baseline).
%% The time scale divides the class horizons, so a short smoke run can watch
%% tombstones retire; use 1 for production-like horizons (3 minutes).
-mode(compile).

main([LibDir, DataDir, Report, MaxDedupArg, RateArg, NormalArg, OutageArg, RecoveryArg, ScaleArg | Mode]) ->
    MaxDedup = list_to_integer(MaxDedupArg),
    Rate = list_to_integer(RateArg),
    Normal = list_to_integer(NormalArg),
    Outage = list_to_integer(OutageArg),
    Recovery = list_to_integer(RecoveryArg),
    Scale = list_to_integer(ScaleArg),
    Retention = Mode =/= ["off"],
    [code:add_path(P) || P <- filelib:wildcard(filename:join([LibDir, "*", "ebin"]))],
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    ok = file:set_cwd(DataDir),
    ok = application:load(imboy_journal),
    [application:set_env(imboy_journal, K, V) || {K, V} <- [
        {data_dir, DataDir}, {required_consumers, [<<"pg">>]},
        {max_dedup_entries, MaxDedup}, {max_events, 400000}, {default_timeout, 5000}]],
    {ok, _} = application:ensure_all_started(imboy_journal),
    Policy = policy(Scale),
    case Retention of
        true ->
            case imboy_journal:set_retention_policy(Policy, 20000) of
                {ok, ok, _} -> ok;
                Other -> io:format("set_retention_policy failed: ~p~n", [Other]), erlang:halt(3)
            end;
        false -> ok
    end,
    [ets:new(Name, [public, named_table | Opts])
     || {Name, Opts} <- [{soak, []}, {history, []}, {rejected, []}, {lat, [ordered_set]}]],
    Ids = atomics:new(1, [{signed, false}]),
    persistent_term:put(soak_phase, normal),
    Workers = 10,
    Partitions = [<<"soak-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 4)],
    Consumer = spawn_link(fun() -> consumer(#{P => 0 || P <- Partitions}, true, normal) end),
    Log = fun(Fmt, Args) ->
                 Line = io_lib:format(Fmt, Args),
                 io:format("~s", [Line]),
                 ok = file:write_file(Report, [Line, "\n"], [append])
          end,
    Horizon = maps:get(message, maps:get(horizons_ms, Policy)),
    Margin = maps:get(margin_ms, Policy),
    Steady = Rate * (Horizon + Margin) div 1000,
    Log("soak retention=~p max_dedup=~p rate=~p normal=~ps outage=~ps recovery=~ps scale=~p~n"
        "policy ~p~nsteady_state_estimate=~p entries~n",
        [Retention, MaxDedup, Rate, Normal, Outage, Recovery, Scale, Policy, Steady]),
    {ok, Server} = imboy_journal:server_id(),
    End = Normal + Outage + Recovery,
    Start = erlang:monotonic_time(millisecond),
    Loop = fun Loop(State) ->
        Sec = (erlang:monotonic_time(millisecond) - Start) div 1000,
        case Sec >= End of
            true -> State;
            false ->
                Phase = phase(Sec, Normal, Outage),
                case Phase =:= maps:get(phase, State) of
                    true -> ok;
                    false -> persistent_term:put(soak_phase, Phase), Log("t=~ps phase -> ~p~n", [Sec, Phase])
                end,
                spawn(fun() ->
                          [spawn(fun() -> produce(Ids, Rate div Workers) end)
                           || _ <- lists:seq(1, Workers)],
                          retry(Ids, Rate div Workers, Log)
                      end),
                State1 = State#{phase => Phase, sec => Sec},
                State2 = catch_up(State1, Server, Log),
                State3 = recovery(State2, Server, Steady, Log),
                State4 = case Sec rem 10 =:= 0 of
                             true -> sample(State3, Server, Log);
                             false -> State3
                         end,
                Next = Start + (Sec + 1) * 1000 - erlang:monotonic_time(millisecond),
                case Next > 0 of
                    true -> timer:sleep(Next);
                    false -> ok
                end,
                Loop(State4)
        end
    end,
    Initial = #{phase => normal, caught_up => false, ok => 0, rejected => 0, stalled => false,
                first_rejection => undefined, last_rejection => undefined, recovered => undefined,
                steady => undefined, max_entries => 0, min_headroom => MaxDedup, peak_p99 => 0,
                peak_max => 0},
    Final = try Loop(Initial) catch Class:Reason:Stack -> {'RUN_FAILED', Class, Reason, Stack} end,
    MRef = erlang:monitor(process, Consumer),
    Consumer ! stop,
    receive {'DOWN', MRef, process, Consumer, _} -> ok after 20000 -> ok end,
    _ = drain(#{P => 0 || P <- Partitions}),
    _ = sample(#{}, Server, Log),
    {ok, Overview, _} = query(Server),
    {ok, Seqs, _} = ra:consistent_query(Server, {maps, get, [partition_seq]}, 20000),
    {ok, Counters, _} = ra:consistent_query(Server, {maps, get, [capacity_counters]}, 20000),
    Delivered = [#{partition => P, head => maps:get(P, Seqs, 0), consumed => count({consumed, P})}
                 || P <- Partitions],
    Errors = lists:sort([E || {{error, _}, _} = E <- ets:tab2list(soak)]),
    Log("FINAL run ~p~nFINAL outcomes ~p~nFINAL delivered ~p~nFINAL errors ~p~n"
        "FINAL capacity_counters ~p~nFINAL overview ~p~n",
        [Final,
         [{committed, count(ok)}, {duplicate_retries, count(dup)}, {expired_retries, count(expired)},
          {retries_reexecuted, count(retry_reexecuted)}, {retry_mismatch, count(retry_mismatch)},
          {retry_other, count(retry_other)}, {append_throws, count(throw)},
          {consumer_gaps, count(consumer_gap)}, {consumer_repeats, count(consumer_repeat)},
          {rejected_retry_committed, count(rejected_retry_committed)},
          {rejected_retry_expired, count(rejected_retry_expired)},
          {rejected_retry_refused, count(rejected_retry_refused)},
          {rejected_retry_anomaly, count(rejected_retry_anomaly)}],
         Delivered, Errors ++ [A || {anomaly, _, _} = A <- ets:tab2list(soak)], Counters,
         maps:with([idempotency_entries, max_dedup_entries, idempotency_watermark,
                    reclaimable_idempotency, reclaimable_count_capped, pending_count,
                    idempotency_index_entries], Overview)]),
    erlang:halt(0);
main(_) ->
    io:format("usage: retention_soak.escript <lib dir> <data dir> <report file> <max_dedup_entries> "
              "<rate per second> <normal s> <outage s> <recovery s> <time scale> [off]~n"),
    erlang:halt(2).

phase(Sec, Normal, _Outage) when Sec < Normal -> normal;
phase(Sec, Normal, Outage) when Sec < Normal + Outage -> outage;
phase(_, _, _) -> recovery.

policy(Scale) ->
    #{enabled => true,
      horizons_ms => maps:from_list([{C, 180000 div Scale}
                                     || C <- [ack, action, cs, delete, enterprise, fenced, legacy,
                                              message, mutation, notice]]),
      margin_ms => 30000 div Scale, future_skew_ms => 5000 div Scale,
      clock_tolerance_ms => 30000 div Scale, untimed => allow, reserve_entries => 0,
      reserve_classes => [], witness_retention_ms => 210000 div Scale,
      recheck_interval_ms => max(1000, 60000 div Scale)}.

count(Key) ->
    case ets:lookup(soak, Key) of
        [{_, V}] -> V;
        [] -> 0
    end.

%%--------------------------------------------------------------------
%% Producers and the retry sampler
%%--------------------------------------------------------------------

produce(_Ids, 0) ->
    ok;
produce(Ids, Count) ->
    N = atomics:add_get(Ids, 1, 1),
    Event = event(N),
    T0 = erlang:monotonic_time(microsecond),
    Result = try imboy_journal:append(Event, 5000) catch Class:Reason -> {'CRASH', Class, Reason} end,
    ets:insert(lat, {erlang:monotonic_time(microsecond) - T0, N}),
    bump(Result, Event),
    produce(Ids, Count - 1).

event(N) ->
    Id = integer_to_binary(N),
    #{event_id => Id, idempotency_key => Id, schema_version => 1,
      partition_key => <<"soak-", (integer_to_binary(1 + N rem 4))/binary>>,
      event_type => <<"soak.message">>, payload => binary:copy(<<"x">>, 120),
      request_time_ms => erlang:system_time(millisecond)}.

bump({ok, {ok, committed, Id, _Partition, _Seq}, _}, Event) ->
    ets:update_counter(soak, ok, {2, 1}, {ok, 0}),
    ets:insert(history, {Id, Event});
bump({ok, {ok, duplicate, _, _, _}, _}, _) ->
    ets:update_counter(soak, dup_unexpected, {2, 1}, {dup_unexpected, 0});
bump({ok, {error, dedup_capacity_exceeded = Reason}, _}, Event) ->
    ets:update_counter(soak, {error, Reason}, {2, 1}, {{error, Reason}, 0}),
    ets:insert(rejected, {maps:get(event_id, Event), Event});
bump({ok, {error, Reason}, _}, _) ->
    ets:update_counter(soak, {error, Reason}, {2, 1}, {{error, Reason}, 0});
bump(Other, _) ->
    ets:update_counter(soak, throw, {2, 1}, {throw, 0}),
    io:format("append returned ~p~n", [Other]).

%% A committed request is re-sent verbatim. It must be answered from its
%% tombstone, or refused as expired once the tombstone has been retired.
retry(_Ids, 0, _Log) ->
    ok;
retry(Ids, Count, Log) ->
    Last = atomics:get(Ids, 1),
    case Last > 0 andalso ets:lookup(history, integer_to_binary(rand:uniform(Last))) of
        [{_Id, Event}] ->
            Id = maps:get(event_id, Event),
            case try imboy_journal:append(Event, 5000) catch _:_ -> crashed end of
                {ok, {ok, duplicate, Id, _, _}, _} ->
                    ets:update_counter(soak, dup, {2, 1}, {dup, 0});
                {ok, {error, request_expired}, _} ->
                    ets:update_counter(soak, expired, {2, 1}, {expired, 0});
                {ok, {ok, committed, _, _, _}, _} = Reexecuted ->
                    ets:update_counter(soak, retry_reexecuted, {2, 1}, {retry_reexecuted, 0}),
                    Log("REEXECUTED ~p -> ~p~n", [Id, Reexecuted]);
                Other ->
                    ets:update_counter(soak, retry_other, {2, 1}, {retry_other, 0}),
                    Log("RETRY_OTHER ~p -> ~p~n", [Id, Other])
            end;
        _ ->
            ok
    end,
    retry(Ids, Count - 1, Log).

%%--------------------------------------------------------------------
%% Consumer: the PostgreSQL projector stand-in
%%--------------------------------------------------------------------

consumer(Position, WasCaughtUp, LastPhase) ->
    Phase = persistent_term:get(soak_phase, normal),
    %% The consumer was current before the outage; afterwards it must catch up first.
    CaughtUp = case {Phase, LastPhase} of
                   {recovery, outage} -> false;
                   _ -> WasCaughtUp
               end,
    receive
        stop -> ok
    after 0 ->
        case Phase of
            outage ->
                timer:sleep(100),
                consumer(Position, CaughtUp, Phase);
            _ ->
                {Next, AnyFull} = drain(Position),
                Done = CaughtUp orelse not AnyFull,
                case Done andalso not CaughtUp of
                    true -> persistent_term:put(soak_caught_up, true);
                    false -> ok
                end,
                %% Ordinary cadence once caught up; no pause while catching up.
                case Done of
                    true -> timer:sleep(500);
                    false -> ok
                end,
                consumer(Next, Done, Phase)
        end
    end.

%% Reads one page per partition and checkpoints what was read.
drain(Position) ->
    maps:fold(fun(P, Last, {Acc, AnyFull}) ->
                      {Last1, Full} = read_page(P, Last),
                      {Acc#{P => Last1}, AnyFull orelse Full}
              end, {#{}, false}, Position).

read_page(P, Last) ->
    Limit = 1000,
    case imboy_journal:read_partition_page(P, Last + 1, Limit, 20000) of
        {ok, {ok, Page}, _} when Page =/= [] ->
            {Last1, _} = lists:foldl(
                           fun(#{partition_seq := Seq}, {_, Expected}) ->
                                   if
                                       Seq =:= Expected -> ok;
                                       Seq > Expected ->
                                           ets:update_counter(soak, consumer_gap, {2, 1}, {consumer_gap, 0});
                                       true ->
                                           ets:update_counter(soak, consumer_repeat, {2, 1},
                                                              {consumer_repeat, 0})
                                   end,
                                   ets:update_counter(soak, {consumed, P}, {2, 1}, {{consumed, P}, 0}),
                                   {Seq, Seq + 1}
                           end, {Last, Last + 1}, Page),
            {ok, {ok, checkpointed, _}, _} = imboy_journal:checkpoint(<<"pg">>, P, Last1, 20000),
            {Last1, length(Page) =:= Limit};
        _ ->
            {Last, false}
    end.

%%--------------------------------------------------------------------
%% Recovery observations
%%--------------------------------------------------------------------

catch_up(State, Server, Log) ->
    Rejected = count({error, dedup_capacity_exceeded}),
    Ok = count(ok),
    Sec = maps:get(sec, State),
    Grew = Rejected > maps:get(rejected, State, 0),
    Walls = State#{ok => Ok, rejected => Rejected, prev_ok => maps:get(ok, State, 0),
                   first_rejection => case maps:get(first_rejection, State, undefined) of
                                         undefined when Grew -> Sec;
                                         Keep -> Keep
                                     end,
                   last_rejection => case Grew of
                                        true -> Sec;
                                        false -> maps:get(last_rejection, State, undefined)
                                    end},
    Caught = maps:get(caught_up, State),
    case not Caught andalso persistent_term:get(soak_caught_up, false) of
        true ->
            Sampled = sample_rejected(min(300, ets:info(rejected, size))),
            Log("caught_up t=~ps rejected_total=~p rejected_retry_sample=~p~n", [Sec, Rejected, Sampled]),
            _ = sample(Walls, Server, Log),
            Walls#{caught_up => true, caught_up_sec => Sec, stalled => Rejected > 0};
        false ->
            Walls
    end.

%% Requests that the capacity wall refused are re-sent once, in the second the
%% consumer caught up. None of them was ever stored, so the answer must be one of:
%% expired (older than its horizon), refused again (the table is still full at
%% this instant) or committed (young, with capacity already back). A duplicate or
%% any other answer means the wall reported a refusal for a request it had stored.
%% The sample is taken at one instant, so it does not show the later fate of the
%% young requests: that path is covered at machine level by
%% refused_request_commits_once_when_capacity_returns_test.
sample_rejected(0) ->
    #{};
sample_rejected(Samples) ->
    All = ets:tab2list(rejected),
    %% Without replacement: a request committed by this sample must not be re-sent
    %% as if the wall had refused a request that was in fact stored.
    Size = length(All),
    Chosen = unique_indices(Samples, Size, #{}),
    lists:foldl(fun(Index, Acc) ->
                        {_, Event} = lists:nth(Index, All),
                        Key = case try imboy_journal:append(Event, 5000) catch _:_ -> crashed end of
                                  {ok, {error, request_expired}, _} -> rejected_retry_expired;
                                  {ok, {ok, committed, _, _, _}, _} -> rejected_retry_committed;
                                  {ok, {error, dedup_capacity_exceeded}, _} -> rejected_retry_refused;
                                  Other -> ets:insert(soak, {anomaly, Index, Other}),
                                           rejected_retry_anomaly
                              end,
                        ets:update_counter(soak, Key, {2, 1}, {Key, 0}),
                        Acc
                end, #{}, maps:keys(Chosen)).

unique_indices(0, _Size, Acc) ->
    Acc;
unique_indices(Left, Size, Acc) ->
    case map_size(Acc) of
        Size -> Acc;
        _ -> unique_indices(Left - 1, Size, Acc#{rand:uniform(Size) => true})
    end.

%% After the consumer has caught up, tombstones become reclaimable again. The
%% run records when appends are accepted again and when the table is back at
%% its steady size.
recovery(#{caught_up := true, phase := recovery} = State, Server, Steady, Log) ->
    {ok, Overview, _} = query(Server),
    Ok = count(ok),
    Rejected = count({error, dedup_capacity_exceeded}),
    Entries = maps:get(idempotency_entries, Overview),
    PrevOk = maps:get(prev_ok, State, 0),
    Stalled = maps:get(stalled, State),
    Recovered = case maps:get(recovered, State) of
                    undefined when Stalled, Ok > PrevOk -> maps:get(sec, State);
                    Other -> Other
                end,
    SteadySec = case maps:get(steady, State) of
                    undefined when Entries =< Steady * 12 div 10 + 100 -> maps:get(sec, State);
                    Other2 -> Other2
                end,
    case maps:get(recovered, State) =:= undefined orelse maps:get(steady, State) =:= undefined of
        true ->
            Log("recovery t=~ps entries=~p watermark=~p reclaimable=~p ok=~p rejected=~p~n",
                [maps:get(sec, State), Entries, maps:get(idempotency_watermark, Overview),
                 maps:get(reclaimable_idempotency, Overview), Ok, Rejected]);
        false -> ok
    end,
    State#{ok => Ok, rejected => Rejected, recovered => Recovered, steady => SteadySec};
recovery(State, _Server, _Steady, _Log) ->
    State#{ok => count(ok), rejected => count({error, dedup_capacity_exceeded})}.

%%--------------------------------------------------------------------
%% Sampling
%%--------------------------------------------------------------------

query(Server) ->
    ra:consistent_query(Server, {imboy_journal_wal_machine, overview, []}, 20000).

sample(State, Server, Log) ->
    {ok, Overview, _} = query(Server),
    {Lat, State1} = latencies(State),
    Entries = maps:get(idempotency_entries, Overview),
    Max = maps:get(max_dedup_entries, Overview),
    Counters = maps:get(capacity_counters, Overview),
    Sec = maps:get(sec, State, -1),
    Log("t=~ps ~p entries=~p/~p watermark=~p reclaimable=~p index=~p pending=~p ok=~p rejected=~p "
        "dup=~p expired=~p lat_ms=~p reclaim_counters=~p~n",
        [Sec, maps:get(phase, State, undefined), Entries, Max,
         maps:get(idempotency_watermark, Overview), maps:get(reclaimable_idempotency, Overview),
         maps:get(idempotency_index_entries, Overview), maps:get(pending_count, Overview, 0),
         count(ok), count({error, dedup_capacity_exceeded}), count(dup), count(expired), Lat,
         maps:with([idempotency_reclaimed, reclaim_skipped_body_live, untimed_appends,
                    clock_regression], Counters)]),
    State1#{max_entries => max(maps:get(max_entries, State1, 0), Entries),
            min_headroom => min(maps:get(min_headroom, State1, Max), Max - Entries)}.

latencies(State) ->
    Lat = [K || {K, _} <- ets:tab2list(lat)],
    ets:delete_all_objects(lat),
    case Lat of
        [] ->
            {#{n => 0}, State};
        _ ->
            N = length(Lat),
            Pick = fun(P) -> lists:nth(max(1, min(N, round(P * N) + 1)), Lat) / 1000 end,
            #{n := _, p99 := P99, max := MaxLat} = Summary =
                #{n => N, p50 => Pick(0.5), p99 => Pick(0.99), max => lists:last(Lat) / 1000},
            {Summary, State#{peak_p99 => max(maps:get(peak_p99, State, 0), P99),
                             peak_max => max(maps:get(peak_max, State, 0), MaxLat)}}
    end.
