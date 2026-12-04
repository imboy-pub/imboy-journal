-module(imboy_journal_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> supervisor:init().
init([]) ->
    JournalCluster = #{
        id => imboy_journal_cluster,
        start => {imboy_journal_cluster, start_link, []},
        restart => permanent,
        shutdown => 30000,
        type => worker,
        modules => [imboy_journal_cluster]
    },
    {ok, {{one_for_one, 5, 10}, [JournalCluster]}}.
