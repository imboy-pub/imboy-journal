-module(imboy_journal_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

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
    Children = case application:get_env(imboy_journal, mode, single) of
        disabled -> [];
        _ -> ActiveChildren
    end,
    {ok, {{one_for_one, 5, 10}, Children}}.
