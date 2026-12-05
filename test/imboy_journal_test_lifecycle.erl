-module(imboy_journal_test_lifecycle).
-export([stop_journal/0]).

%% EUnit modules share one VM. Never let a previous fixture's Journal
%% singleton select a different storage engine for the next fixture.
-spec stop_journal() -> ok.
stop_journal() ->
    case lists:keymember(imboy_journal, 1, application:which_applications()) of
        true ->
            ok = application:stop(imboy_journal);
        false ->
            case whereis(imboy_journal_sup) of
                undefined -> ok;
                Sup ->
                    Ref = erlang:monitor(process, Sup),
                    exit(Sup, shutdown),
                    receive
                        {'DOWN', Ref, process, Sup, _} -> ok
                    after 5000 ->
                        error(journal_supervisor_shutdown_timeout)
                    end
            end
    end,
    case whereis(imboy_journal_sup) of
        undefined -> ok;
        _ -> error(journal_supervisor_still_running)
    end.
