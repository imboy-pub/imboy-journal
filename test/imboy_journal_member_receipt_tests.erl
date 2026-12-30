-module(imboy_journal_member_receipt_tests).
-include_lib("eunit/include/eunit.hrl").

reject_unbound_input_test() ->
    Server={unconfigured,node()},
    ?assertEqual(unknown,imboy_journal_member_receipt:receipt(Server,<<"data">>,pending)),
    ?assertEqual(unknown,imboy_journal_member_receipt:receipt(Server,{<<"c">>,<<"p">>},release)),
    ?assertEqual(unknown,imboy_journal_member_receipt:receipt(Server,{<<0:2056>>,<<"p">>},terminal)).
