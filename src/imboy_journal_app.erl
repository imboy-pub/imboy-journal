-module(imboy_journal_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    imboy_journal_sup:start_link().

stop(_State) ->
    ok.
