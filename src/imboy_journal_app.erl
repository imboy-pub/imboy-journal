-module(imboy_journal_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    ok = imboy_journal_embedded_reader:clear(),
    imboy_journal_sup:start_link().

stop(_State) ->
    imboy_journal_embedded_reader:clear().
