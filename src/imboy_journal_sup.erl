-module(imboy_journal_sup).
-behaviour(supervisor).

-export([start_link/0, init/1, transport_children/0]).

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {{one_for_one, 5, 10}, [supervisor:child_spec()]}}.
init([]) ->
    JournalCluster = #{
        id => imboy_journal_cluster,
        start => {imboy_journal_cluster, start_link, []},
        restart => permanent,
        shutdown => 30000,
        type => worker,
        modules => [imboy_journal_cluster]
    },
    DiskGuard = #{id => imboy_journal_disk_guard,
                  start => {imboy_journal_disk_guard, start_link, []},
                  restart => permanent, shutdown => 5000,
                  type => worker, modules => [imboy_journal_disk_guard]},
    ActiveChildren = case application:get_env(imboy_journal, disk_guard_enabled, false) of
        true -> [DiskGuard, JournalCluster];
        false -> [JournalCluster]
    end,
    %% 窄传输 MVP（ADR-0001 §2.2 Dedicated transport adapter）：仅在配置
    %% transport => #{enabled => true, ...} 时装配；缺省/禁用不影响既有
    %% 嵌入式部署。/ Narrow transport MVP: mounted only when the `transport`
    %% app env enables it; disabled by default so embedded deployments and
    %% existing tests are unchanged.
    Children0 = ActiveChildren ++ transport_children(),
    Children = case application:get_env(imboy_journal, mode, single) of
        disabled -> [];
        _ -> Children0
    end,
    {ok, {{one_for_one, 5, 10}, Children}}.

-spec transport_children() -> [supervisor:child_spec()].
transport_children() ->
    %% OTP 28+：application:get_env/3 的缺省值直接返回（不包 {ok, _}）。
    Enabled =
        case application:get_env(imboy_journal, transport, undefined) of
            {ok, T} when is_map(T) -> maps:get(enabled, T, false) =:= true;
            T when is_map(T) -> maps:get(enabled, T, false) =:= true;
            _ -> false
        end,
    case Enabled of
        true ->
            [#{id => imboy_journal_transport,
               start => {imboy_journal_transport, start_link, []},
               restart => permanent, shutdown => 5000,
               type => worker, modules => [imboy_journal_transport]}];
        false ->
            []
    end.
