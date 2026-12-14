#!/usr/bin/env escript
%% Writes a single-member store with whichever imboy_journal build is on the
%% given lib directory, so that the tests of the current build can reopen a store
%% written by an older release. A store is bound to the consumer list and the
%% snapshot interval it was written with: reopen it with the same values.
%%
%% usage: previous_store.escript <lib dir> <data dir> <events> <snapshot interval> <after>
%%   lib dir            a _build/<profile>/lib directory of the release to write with
%%   data dir           created when missing
%%   events             generic events to append and checkpoint
%%   snapshot interval  the store's snapshot_interval
%%   after              with 0 the store holds only a log. Otherwise a snapshot is
%%                      taken, this many more events are appended, and the log
%%                      before the snapshot is compacted away: the store then holds
%%                      a snapshot followed by log entries.
%%                      Ra never compacts its newest segment, so the entries after
%%                      the snapshot are what let the earlier segment go.
-mode(compile).

main([LibDir, DataDir, EventsArg, IntervalArg, AfterArg]) ->
    Events = list_to_integer(EventsArg),
    Interval = list_to_integer(IntervalArg),
    After = list_to_integer(AfterArg),
    [code:add_path(P) || P <- filelib:wildcard(filename:join([LibDir, "*", "ebin"]))],
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    ok = file:set_cwd(DataDir),
    ok = application:load(imboy_journal),
    [application:set_env(imboy_journal, K, V)
     || {K, V} <- [{data_dir, DataDir}, {required_consumers, [<<"pg">>]}, {snapshot_interval, Interval}]],
    {ok, _} = application:ensure_all_started(imboy_journal),
    {ok, Server} = imboy_journal:server_id(),
    [append(N) || N <- lists:seq(1, Events)],
    checkpoint(Events),
    Snapshot = case After of
                   0 -> 0;
                   _ ->
                       %% Ra snapshots at a segment boundary: roll the WAL first.
                       roll(Server),
                       ok = imboy_journal:snapshot(5000),
                       Index = await(fun() -> log_field(Server, snapshot_index) end,
                                     fun(I) -> is_integer(I) andalso I > 0 end, 400),
                       [append(N) || N <- lists:seq(Events + 1, Events + After)],
                       %% No checkpoint here: with nothing pending the machine asks
                       %% for another snapshot, and Ra then folds these entries into it.
                       roll(Server),
                       ok = ra:trigger_compaction(Server),
                       await(fun() -> log_field(Server, range) end,
                             fun(Range) -> Range =/= undefined andalso element(1, Range) >= Index end,
                             400),
                       _ = Index,
                       await(fun() -> filelib:wildcard("ra/*/0000000000000001.segment") end,
                             fun([]) -> true; (_) -> false end, 400),
                       Index
               end,
    {ok, #{log := #{range := Range}}, _} = ra:member_overview(Server, 5000),
    io:format("machine ~p events ~p after ~p snapshot ~p log range ~p~n",
              [imboy_journal_wal_machine:version(), Events, After, Snapshot, Range]),
    ok = application:stop(imboy_journal);
main(_) ->
    io:format("usage: previous_store.escript <lib dir> <data dir> <events> "
              "<snapshot interval> <events after the snapshot>~n"),
    halt(2).

append(N) ->
    Id = iolist_to_binary(["store-", integer_to_binary(N)]),
    {ok, {ok, committed, Id, <<"p">>, N}, _} =
        imboy_journal:append(#{event_id => Id, idempotency_key => Id, partition_key => <<"p">>,
                               schema_version => 1, event_type => <<"message.created">>,
                               payload => <<"ciphertext">>},
                             5000).

checkpoint(Through) ->
    {ok, {ok, checkpointed, Through}, _} = imboy_journal:checkpoint(<<"pg">>, <<"p">>, Through, 5000),
    ok.

log_field(Server, Field) ->
    {ok, #{log := Log}, _} = ra:member_overview(Server, 5000),
    maps:get(Field, Log, undefined).

roll(Server) ->
    #{names := #{wal := Wal}} = ra_system:fetch(imboy_journal),
    %% Ra rolls the WAL by itself after a snapshot. Let the segment count settle
    %% before this roll, then wait for it: a snapshot or a compaction asked for
    %% earlier sees an unfinished roll.
    Before = settled_segments(Server),
    ok = ra_log_wal:force_roll_over(Wal),
    await(fun() -> log_field(Server, num_segments) end,
          fun(N) -> is_integer(N) andalso N >= Before + 1 end, 400).

settled_segments(Server) ->
    First = log_field(Server, num_segments),
    timer:sleep(250),
    case log_field(Server, num_segments) of
        First -> First;
        _ -> settled_segments(Server)
    end.

%% Polls until the condition holds and returns the value that satisfied it.
await(_Read, _Done, 0) ->
    error(condition_not_reached);
await(Read, Done, Attempts) ->
    Value = Read(),
    case Done(Value) of
        true -> Value;
        false -> timer:sleep(25), await(Read, Done, Attempts - 1)
    end.
