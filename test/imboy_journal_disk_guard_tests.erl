-module(imboy_journal_disk_guard_tests).
-include_lib("eunit/include/eunit.hrl").

fresh_sample_reserves_concurrent_budget_test() ->
    with_guard(#{probe_fun => fun() -> {ok, 10, 1000} end}, fun() ->
        ready(),
        ?assertEqual(ok, imboy_journal_disk_guard:admit(40)),
        ?assertEqual(ok, imboy_journal_disk_guard:admit(40)),
        ?assertEqual({error, disk_capacity_exceeded}, imboy_journal_disk_guard:admit(11)),
        #{reserved_bytes := 80} = imboy_journal_disk_guard:status()
    end).

minimum_free_space_is_preserved_test() ->
    with_guard(#{probe_fun => fun() -> {ok, 0, 100} end}, fun() ->
        ready(),
        ?assertEqual({error, disk_capacity_exceeded}, imboy_journal_disk_guard:admit(1))
    end).

stale_measurement_fails_closed_test() ->
    with_guard(#{max_age_ms => 20, probe_fun => fun() -> {ok, 0, 1000} end}, fun() ->
        ready(),
        timer:sleep(30),
        ?assertEqual({error, disk_measurement_stale}, imboy_journal_disk_guard:admit(1))
    end).

probe_timeout_terminates_worker_and_fails_closed_test() ->
    Owner = self(),
    Probe = fun() -> Owner ! {probe_pid, self()}, receive after 10000 -> {ok, 0, 1000} end end,
    with_guard(#{timeout_ms => 30, probe_fun => Probe}, fun() ->
        Pid = receive {probe_pid, Worker} -> Worker after 1000 -> error(no_worker) end,
        Ref = erlang:monitor(process, Pid),
        receive {'DOWN', Ref, process, Pid, killed} -> ok after 1000 -> error(worker_not_terminated) end,
        ?assertEqual({error, disk_measurement_unavailable}, imboy_journal_disk_guard:admit(1))
    end).

missing_enabled_guard_fails_closed_test() ->
    Original = application:get_env(imboy_journal, disk_guard_enabled),
    application:set_env(imboy_journal, disk_guard_enabled, true),
    try
        ?assertEqual({error, disk_guard_unavailable}, imboy_journal_disk_guard:admit(1))
    after restore(disk_guard_enabled, Original)
    end.

real_directory_usage_and_free_space_test() ->
    {ok, _} = application:ensure_all_started(os_mon),
    Dir = filename:join("/tmp", "journal-disk-probe-" ++ integer_to_list(erlang:unique_integer([positive]))),
    ok = filelib:ensure_dir(filename:join([Dir, "nested", "file"])),
    try
        ok = file:write_file(filename:join(Dir, "one"), binary:copy(<<"x">>, 128)),
        ok = file:write_file(filename:join([Dir, "nested", "two"]), binary:copy(<<"y">>, 256)),
        {ok, 384, FreeBytes} = imboy_journal_disk_guard:measure(Dir, 10, 3000),
        ?assert(FreeBytes > 0),
        ?assertEqual({error, probe_file_limit}, imboy_journal_disk_guard:measure(Dir, 1, 3000)),
        ok = file:make_symlink(filename:join(Dir, "one"), filename:join(Dir, "link")),
        ?assertEqual({error, unsupported_disk_entry}, imboy_journal_disk_guard:measure(Dir, 10, 3000))
    after _ = file:del_dir_r(Dir)
    end.

with_guard(Overrides, Fun) ->
    Original = application:get_env(imboy_journal, disk_guard_enabled),
    Options = maps:merge(#{data_dir => "/tmp", max_bytes => 100, min_free_bytes => 100,
                          interval_ms => 10000, timeout_ms => 500, max_age_ms => 5000,
                          max_files => 100}, Overrides),
    application:set_env(imboy_journal, disk_guard_enabled, true),
    {ok, Pid} = imboy_journal_disk_guard:start_link(Options),
    unlink(Pid),
    try Fun()
    after
        gen_server:stop(Pid),
        restore(disk_guard_enabled, Original)
    end.

ready() -> ready(erlang:monotonic_time(millisecond) + 1000).
ready(Deadline) ->
    case imboy_journal_disk_guard:status() of
        #{snapshot := #{used_bytes := _}} -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(5), ready(Deadline);
                false -> error(no_disk_sample)
            end
    end.

restore(Key, undefined) -> application:unset_env(imboy_journal, Key);
restore(Key, {ok, Value}) -> application:set_env(imboy_journal, Key, Value).
