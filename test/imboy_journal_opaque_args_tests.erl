-module(imboy_journal_opaque_args_tests).
-include_lib("eunit/include/eunit.hrl").

grant_key_wire_test() ->
    T= <<"tn">>, Raw= <<159,0:248>>, Tag=#{<<"$et_b64">>=>base64:encode(Raw)},
    A=#{<<"tenant">>=>T,<<"timeout_ms">>=>100,<<"operation">>=>#{<<"op">>=><<"read">>,<<"key">>=>Tag}},
    ?assertEqual({ok,{expiring_grant,T,{read,Raw},100}},imboy_journal_transport:decode_op(<<"expiring_grant">>,A,5000)),
    Op=maps:get(<<"operation">>,A),
    ?assertEqual({ok,{expiring_grant,T,{read,<<"old">>},100}},imboy_journal_transport:decode_op(
        <<"expiring_grant">>,A#{<<"operation">>:=Op#{<<"key">>:=<<"old">>}},5000)),
    lists:foreach(fun(Bad)->
        ?assertEqual({error,<<"bad_request">>},imboy_journal_transport:decode_op(
            <<"expiring_grant">>,A#{<<"operation">>:=Op#{<<"key">>:=Bad}},5000))
    end,[Tag#{<<"extra">>=>1},#{<<"$et_b64">>=><<"nw== ">>},#{<<"$et_b64">>=><<"nw">>},
        #{<<"$et_b64">>=>base64:encode(binary:copy(<<159>>,257))},
        #{<<"$et_b64">>=>base64:encode(<<"legacy">>)},#{<<"$et_b64">>=><<>>}]).

opaque_session_identity_test() ->
    T= <<"tn">>, S= <<159,0:248>>, Tag=#{<<"$et_b64">>=>base64:encode(S)},
    Wire=#{<<"tenant">>=>T,<<"actor">>=>1,<<"device">>=><<"enterprise-http:v1">>,<<"session">>=>Tag},
    Args=#{<<"aud">>=><<"session">>,<<"identity">>=>Wire,<<"timeout_ms">>=>100},
    Expected=#{tenant=>T,actor=>1,device=><<"enterprise-http:v1">>,session=>S},
    ?assertEqual({ok,{ensure_lease_versions,session,Expected,100}},imboy_journal_transport:decode_op(
        <<"ensure_lease_versions">>,Args,5000)),
    ?assertEqual({error,<<"bad_request">>},imboy_journal_transport:decode_op(
        <<"ensure_lease_versions">>,Args#{<<"identity">>:=Wire#{<<"session">>:=Tag#{<<"extra">>=>1}}},5000)).
