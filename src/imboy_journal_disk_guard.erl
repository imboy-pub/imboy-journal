-module(imboy_journal_disk_guard).
-behaviour(gen_server).

-include_lib("kernel/include/file.hrl").

-export([start_link/0, start_link/1, admit/1, admit/2, status/0, measure/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-spec start_link() -> gen_server:start_ret().
start_link() ->
    Options = #{
        data_dir => filename:join(filename:absname(application:get_env(imboy_journal, data_dir,
                                                                      "data/imboy_journal")), "ra"),
        max_bytes => application:get_env(imboy_journal, disk_max_bytes, undefined),
        min_free_bytes => application:get_env(imboy_journal, disk_min_free_bytes, undefined),
        interval_ms => application:get_env(imboy_journal, disk_probe_interval_ms, 1000),
        timeout_ms => application:get_env(imboy_journal, disk_probe_timeout_ms, 500),
        max_age_ms => application:get_env(imboy_journal, disk_snapshot_max_age_ms, 3000),
        max_files => application:get_env(imboy_journal, disk_probe_max_files, 10000)
    },
    start_link(Options).

%% Explicit options also let focused tests supply a synthetic measurement source.
-spec start_link(map()) -> gen_server:start_ret().
start_link(Options) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, Options, []).

-spec admit(atom(), non_neg_integer()) -> ok | {error, term()}.
admit(ClusterName, Bytes) when is_integer(Bytes), Bytes >= 0 ->
    Overhead = application:get_env(imboy_journal, disk_append_overhead_bytes, 4096),
    case imboy_journal_cluster:admission_ready(ClusterName) of
        false -> {error, member_not_ready};
        true when is_integer(Overhead), Overhead >= 0 -> admit(Bytes + Overhead);
        true -> {error, invalid_disk_guard_configuration}
    end.

-spec admit(non_neg_integer()) -> ok | {error, term()}.
admit(Bytes) when is_integer(Bytes), Bytes >= 0 ->
    case application:get_env(imboy_journal, disk_guard_enabled, false) of
        false -> ok;
        true ->
            try gen_server:call(?MODULE, {admit, Bytes}, 100)
            catch exit:_ -> {error, disk_guard_unavailable}
            end;
        _ -> {error, disk_guard_unavailable}
    end;
admit(_Bytes) -> {error, invalid_reservation}.

-spec status() -> map() | {error, term()}.
status() ->
    try gen_server:call(?MODULE, status, 100)
    catch exit:_ -> {error, disk_guard_unavailable}
    end.

-spec init(map()) -> {ok, map()} | {stop, term()}.
init(Options) ->
    case valid_options(Options) of
        true ->
            self() ! probe,
            {ok, #{options => Options, snapshot => unavailable,
                   reserved_bytes => 0, worker => undefined, timer => undefined}};
        false -> {stop, invalid_disk_guard_configuration}
    end.

handle_call(status, _From, State) ->
    {reply, maps:with([snapshot, reserved_bytes], State), State};
handle_call({admit, Bytes}, _From, #{options := Options, snapshot := Snapshot,
                                  reserved_bytes := Reserved} = State)
    when is_integer(Bytes), Bytes >= 0 ->
    Now = erlang:monotonic_time(millisecond),
    case Snapshot of
        #{checked_at := Checked, used_bytes := Used, free_bytes := Free} ->
            Fresh = Now - Checked =< maps:get(max_age_ms, Options),
            Fits = Used + Reserved + Bytes =< maps:get(max_bytes, Options) andalso
                   Free - Reserved - Bytes >= maps:get(min_free_bytes, Options),
            case {Fresh, Fits} of
                {false, _} -> {reply, {error, disk_measurement_stale}, State};
                {true, false} -> {reply, {error, disk_capacity_exceeded}, State};
                {true, true} -> {reply, ok, State#{reserved_bytes => Reserved + Bytes}}
            end;
        _ -> {reply, {error, disk_measurement_unavailable}, State}
    end;
handle_call(_Request, _From, State) ->
    {reply, {error, unsupported_call}, State}.

handle_cast(_Request, State) -> {noreply, State}.

handle_info(probe, #{worker := undefined, options := Options} = State) ->
    Owner = self(),
    Started = erlang:monotonic_time(millisecond),
    Timeout = maps:get(timeout_ms, Options),
    {Pid, Ref} = spawn_monitor(fun() ->
        Result = try
            case maps:find(probe_fun, Options) of
                {ok, Fun} -> Fun();
                error -> measure(maps:get(data_dir, Options), maps:get(max_files, Options), Timeout)
            end
        catch _:_ -> {error, probe_failed}
        end,
        Owner ! {probe_result, self(), Result}
    end),
    Timer = erlang:send_after(Timeout, self(), {probe_timeout, Ref}),
    Worker = #{pid => Pid, ref => Ref, timer => Timer, started => Started,
               reserved_before => maps:get(reserved_bytes, State), timed_out => false},
    {noreply, State#{worker => Worker, timer => undefined}};
handle_info(probe, State) -> {noreply, State};
handle_info({probe_result, Pid, Result},
            #{worker := #{pid := Pid, timed_out := false} = Worker} = State) ->
    _ = erlang:cancel_timer(maps:get(timer, Worker)),
    erlang:demonitor(maps:get(ref, Worker), [flush]),
    NewState = case Result of
        {ok, Used, Free} when is_integer(Used), Used >= 0, is_integer(Free), Free >= 0 ->
            %% Preserve admissions made while the filesystem was being sampled.
            %% Earlier reservations are replaced by the new physical sample.
            %% This is a watermark, not an OS quota or an in-flight WAL lease.
            DuringProbe = maps:get(reserved_bytes, State) - maps:get(reserved_before, Worker),
            State#{snapshot => #{checked_at => maps:get(started, Worker),
                                 used_bytes => Used, free_bytes => Free},
                   reserved_bytes => erlang:max(0, DuringProbe)};
        _ -> State#{snapshot => unavailable}
    end,
    {noreply, schedule(NewState#{worker => undefined})};
handle_info({probe_result, _Pid, _Result}, State) -> {noreply, State};
handle_info({probe_timeout, Ref},
            #{worker := #{ref := Ref, pid := Pid} = Worker} = State) ->
    exit(Pid, kill),
    %% Wait for DOWN before starting another probe: only one worker may exist.
    {noreply, State#{snapshot => unavailable, worker => Worker#{timed_out => true}}};
handle_info({probe_timeout, _Ref}, State) -> {noreply, State};
handle_info({'DOWN', Ref, process, _Pid, _Reason},
            #{worker := #{ref := Ref} = Worker} = State) ->
    _ = erlang:cancel_timer(maps:get(timer, Worker)),
    {noreply, schedule(State#{snapshot => unavailable, worker => undefined})};
handle_info(_Message, State) -> {noreply, State}.

terminate(_Reason, State) ->
    case maps:get(worker, State, undefined) of
        #{pid := Pid, timer := Timer} -> _ = erlang:cancel_timer(Timer), exit(Pid, kill);
        _ -> ok
    end,
    case maps:get(timer, State, undefined) of
        undefined -> ok;
        TimerRef -> _ = erlang:cancel_timer(TimerRef), ok
    end.

code_change(_OldVersion, State, _Extra) -> {ok, State}.

schedule(#{options := Options} = State) ->
    Timer = erlang:send_after(maps:get(interval_ms, Options), self(), probe),
    State#{timer => Timer}.

valid_options(Options) ->
    Positive = [max_bytes, interval_ms, timeout_ms, max_age_ms, max_files],
    lists:all(fun(K) ->
        V = maps:get(K, Options, undefined), is_integer(V) andalso V > 0
    end, Positive) andalso
    is_integer(maps:get(min_free_bytes, Options, undefined)) andalso
    maps:get(min_free_bytes, Options) >= 0 andalso
    is_list(maps:get(data_dir, Options, undefined)) andalso
    maps:get(data_dir, Options) =/= [] andalso
    (not maps:is_key(probe_fun, Options) orelse is_function(maps:get(probe_fun, Options), 0)).

-spec measure(file:filename(), pos_integer(), pos_integer()) ->
    {ok, non_neg_integer(), non_neg_integer()} | {error, term()}.
measure(Dir, MaxFiles, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    try
        {Used, _Left} = directory_bytes([Dir], MaxFiles, Deadline, 0),
        check_deadline(Deadline),
        case disksup:get_disk_info(Dir) of
            [{_Mount, TotalKiB, AvailableKiB, _Capacity}]
                when TotalKiB > 0, AvailableKiB >= 0 ->
                check_deadline(Deadline),
                {ok, Used, AvailableKiB * 1024};
            _ -> {error, disk_space_unavailable}
        end
    catch throw:Reason -> {error, Reason}
    end.

directory_bytes([], Left, _Deadline, Bytes) -> {Bytes, Left};
directory_bytes(_Paths, 0, _Deadline, _Bytes) -> throw(probe_file_limit);
directory_bytes([Path | Rest], Left, Deadline, Bytes) ->
    check_deadline(Deadline),
    case file:read_link_info(Path, [raw]) of
        {ok, #file_info{type = directory}} ->
            case file:list_dir(Path) of
                {ok, Names} when length(Names) =< Left ->
                    Children = [filename:join(Path, N) || N <- Names],
                    directory_bytes(Children ++ Rest, Left - 1, Deadline, Bytes);
                {ok, _} -> throw(probe_file_limit);
                {error, _} -> throw(disk_usage_unavailable)
            end;
        {ok, #file_info{type = regular, size = Size}} ->
            directory_bytes(Rest, Left - 1, Deadline, Bytes + Size);
        {ok, _} -> throw(unsupported_disk_entry);
        {error, _} -> throw(disk_usage_unavailable)
    end.

check_deadline(Deadline) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        true -> ok;
        false -> throw(probe_timeout)
    end.
