-module(imboy_journal_cluster_quorum_tests).
-include_lib("eunit/include/eunit.hrl").
-export([init/1, version/0, apply/3, overview/1]).
-define(V63, imboy_journal_decision_machine).

init(Config) -> ?V63:init(Config).
version() -> ?V63:version().
overview(State) -> ?V63:overview(State).

%% Test-only delay after Ra has already persisted the command metadata.
apply(#{system_time := Ts}=Meta,
      {projection_decision,{imboy_projection_v2,_,_,_,{commit,_,<<"delayed">>,_,_,_,_},Until},_}=Cmd,
      State) when Ts < Until ->
    Delay = max(0, Until - erlang:system_time(millisecond) + 10),
    timer:sleep(Delay),
    true = erlang:system_time(millisecond) >= Until,
    ?V63:apply(Meta,Cmd,State);
apply(Meta, Cmd, State) -> ?V63:apply(Meta,Cmd,State).

deadline_crossing_counterexample_test_() ->
    [{"one consumer permits reclaim",
      {timeout, 30, fun() -> deadline_crossing([<<"pg">>], 1, delayed) end}},
     {"second consumer retains the event",
      {timeout, 30, fun() -> deadline_crossing([<<"pg">>,<<"hold">>], 0, delayed) end}},
     {"timely acceptance survives restart after cutoff",
      {timeout, 30, fun() -> deadline_crossing([<<"pg">>], 1, timely) end}}].

deadline_crossing(Consumers, Reclaimed, Delivery) ->
    ok = ensure_distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    System = list_to_atom("journal_crossing_system_" ++ Suffix),
    Name = list_to_atom("journal_crossing_" ++ Suffix),
    Dir = filename:join("/tmp", atom_to_list(Name)),
    Server = {Name,node()},
    try
        ok = ensure_ra_system_local(System,Dir),
        {Pub,Key} = crypto:generate_key(eddsa,ed25519),
        D = {<<"lab">>,<<"t">>,<<"line">>},
        K = {<<"pg">>,<<"conversation-1">>},
        A = {<<"blue">>,1,<<"first">>},
        Config = #{name => Name, required_consumers => Consumers,
                   projection_authority => {D,Pub}, projection_deadline => true},
        {ok,[Server],[]} = ra:start_cluster(System,Name,{module,?MODULE,Config},[Server]),
        Send = fun(Payload) ->
            Sig = crypto:sign(eddsa,none,term_to_binary(Payload,[deterministic]),[Key,ed25519]),
            ra:process_command(Server,{projection_decision,Payload,Sig},10000)
        end,
        Query = {?V63,progress,[K]},
        {ok,{ok,committed,_,_,1},_} = ra:process_command(Server,{append,event(<<"e">>,<<"key">>)},10000),
        {ok,ok,_} = Send({imboy_projection_v1,D,K,A,{install,0}}),
        {ok,ok,_} = Send({imboy_projection_v2,D,K,A,{activate,0},erlang:system_time(millisecond)+60000}),
        {ok,{_,{active,A,0},0,0,1},_} = ra:consistent_query(Server,Query,10000),
        Until = erlang:system_time(millisecond) + 500,
        Decision = atom_to_binary(Delivery),
        Op = {commit,A,Decision,0,1,<<"e">>,1},
        %% The delayed case characterizes a known contract failure.
        {ok,{ok,checkpointed,1},_} = Send({imboy_projection_v2,D,K,A,Op,Until}),
        case Delivery of
            timely ->
                ?assert(erlang:system_time(millisecond) < Until),
                timer:sleep(max(0, Until - erlang:system_time(millisecond) + 10));
            delayed ->
                ?assert(erlang:system_time(millisecond) >= Until)
        end,
        {ok,Progress,_} = ra:consistent_query(Server,Query,10000),
        ?assertMatch({_,{active,A,1},1,Reclaimed,1}, Progress),
        ok = ra:stop_server(System,Server),
        ok = ra:restart_server(System,Server),
        {ok,Progress,_} = ra:consistent_query(Server,Query,10000)
    after
        _ = ra_system:stop(System),
        _ = file:del_dir_r(Dir)
    end.

three_member_cluster_commits_with_one_follower_down_test_() ->
    {timeout, 120, fun three_member_cluster_commits_with_one_follower_down/0}.

three_member_cluster_commits_with_one_follower_down() ->
    ok = ensure_distribution(),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    SystemName = list_to_atom("journal_quorum_system_" ++ Suffix),
    ClusterName = list_to_atom("journal_quorum_cluster_" ++ Suffix),
    BaseDir = filename:join("/tmp", "imboy-journal-quorum-" ++ Suffix),
    LocalNode = node(),
    Peer1Name = list_to_atom("journal_peer_a_" ++ Suffix),
    Peer2Name = list_to_atom("journal_peer_b_" ++ Suffix),
    {ok, Peer1, Node1} = start_peer(Peer1Name),
    {ok, Peer2, Node2} = start_peer(Peer2Name),
    Members = [{ClusterName, LocalNode}, {ClusterName, Node1}, {ClusterName, Node2}],
    try
        ok = ensure_ra_system_local(SystemName, filename:join(BaseDir, "local")),
        ok = ensure_ra_system_remote(Node1, SystemName, filename:join(BaseDir, "peer-a")),
        ok = ensure_ra_system_remote(Node2, SystemName, filename:join(BaseDir, "peer-b")),
        ok = deadline_quorum(SystemName, Members),
        Machine = {module, imboy_journal_wal_machine,
                   #{name => ClusterName, max_events => 1000,
                     max_payload_bytes => 4096, max_read_page_size => 100,
                     required_consumers => [<<"pg">>],
                     max_pending_payload_bytes => 1048576,
                     snapshot_interval => 1000}},
        {ok, Started, []} = ra:start_cluster(SystemName, ClusterName, Machine, Members),
        ?assertEqual(3, length(Started)),
        LocalServer = {ClusterName, LocalNode},
        Event1 = event(<<"quorum-event-1">>, <<"quorum-key-1">>),
        {ok, {ok, committed, <<"quorum-event-1">>, <<"conversation-1">>, 1}, _Leader1} =
            ra:process_command(LocalServer, {append, Event1}, 15000),
        {ok, _RaMembers, Leader} = ra:members(LocalServer),
        FollowerPeer =
            case Leader of
                {ClusterName, Node1} -> Peer2;
                _ -> Peer1
            end,
        ok = peer:stop(FollowerPeer),
        timer:sleep(1000),
        Event2 = event(<<"quorum-event-2">>, <<"quorum-key-2">>),
        {ok, {ok, committed, <<"quorum-event-2">>, <<"conversation-1">>, 2}, _Leader2} =
            ra:process_command(LocalServer, {append, Event2}, 15000)
    after
        _ = try ra_system:stop(SystemName) catch _:_ -> ok end,
        _ = try peer:stop(Peer1) catch _:_ -> ok end,
        _ = try peer:stop(Peer2) catch _:_ -> ok end,
        _ = file:del_dir_r(BaseDir)
    end.

deadline_quorum(SystemName, Members) ->
    Name = journal_deadline_quorum,
    [Server|_] = Voters = [{Name,N} || {_,N} <- Members],
    {Public,Private} = crypto:generate_key(eddsa,ed25519),
    D = {<<"lab">>,<<"t">>,<<"line">>},
    K = {<<"pg">>,<<"conversation-1">>},
    A = {<<"blue">>,1,<<"first">>},
    Config = #{name => Name,required_consumers => [<<"pg">>,<<"hold">>],
               projection_authority => {D,Public},projection_deadline => true},
    {ok,Started,[]} = ra:start_cluster(SystemName,Name,{module,imboy_journal_decision_machine,Config},Voters),
    ?assertEqual(3,length(Started)),
    Event = event(<<"e">>,<<"key">>),
    {ok,{ok,committed,_,_,1},_} = ra:process_command(Server,{append,Event},15000),
    Send = fun(Payload) ->
        Sig = crypto:sign(eddsa,none,term_to_binary(Payload,[deterministic]),[Private,ed25519]),
        ra:process_command(Server,{projection_decision,Payload,Sig},15000)
    end,
    Future = erlang:system_time(millisecond) + 60000,
    {ok,ok,_} = Send({imboy_projection_v1,D,K,A,{install,0}}),
    {ok,ok,_} = Send({imboy_projection_v2,D,K,A,{activate,0},Future}),
    Op = {commit,A,<<"d">>,0,1,<<"e">>,1},
    {ok,{error,_},_} = Send({imboy_projection_v1,D,K,A,Op}),
    {ok,{error,_},_} = Send({imboy_projection_v2,D,K,A,Op,1}),
    Query = {imboy_journal_decision_machine,progress,[K]},
    {ok,{_,{active,A,0},0,0,1},_} = ra:consistent_query(Server,Query,10000),
    Until = erlang:system_time(millisecond) + 1500,
    Payload = {imboy_projection_v2,D,K,A,Op,Until},
    {ok,{ok,checkpointed,1},Leader} = Send(Payload),
    ?assert(erlang:system_time(millisecond) < Until),
    {ok,Progress,Leader} = ra:consistent_query(Leader,Query,10000),
    ?assertMatch({_,{active,A,1},1,0,1}, Progress),
    timer:sleep(max(0, Until - erlang:system_time(millisecond) + 10)),
    [Survivor|_] = Voters -- [Leader],
    ok = rpc:call(element(2,Leader),ra,stop_server,[SystemName,Leader]),
    {ok,Progress,NewLeader} = ra:consistent_query(Survivor,Query,10000),
    ?assertNotEqual(Leader,NewLeader),
    Sig = crypto:sign(eddsa,none,term_to_binary(Payload,[deterministic]),[Private,ed25519]),
    {ok,{error,invalid_projection_authority},NewLeader} =
        ra:process_command(NewLeader,{projection_decision,Payload,Sig},10000),
    {ok,Progress,_} = ra:consistent_query(NewLeader,Query,10000),
    ok = rpc:call(element(2,Leader),ra,restart_server,[SystemName,Leader]),
    {ok,Progress,_} = ra:consistent_query(Leader,Query,10000),
    ok.

ensure_distribution() ->
    case node() of
        nonode@nohost ->
            %% GitHub-hosted Erlang test VMs may not have EPMD started yet.
            _ = os:cmd("epmd -daemon"),
            timer:sleep(100),
            case net_kernel:start(['imboy_journal_quorum_test@127.0.0.1', longnames]) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} -> ok;
                {error, Reason} -> {error, {distribution_start_failed, Reason}}
            end;
        _ ->
            ok
    end.

start_peer(Name) ->
    Paths = code:get_path(),
    PathArgs = lists:append([["-pa", Path] || Path <- Paths]),
    Args = ["+S", "2:2", "+SDcpu", "1", "+SDio", "1",
            "-setcookie", atom_to_list(erlang:get_cookie())] ++ PathArgs,
    peer:start_link(#{name => Name, host => "127.0.0.1", longnames => true, connection => standard_io, args => Args, wait_boot => 15000}).

ensure_ra_system_local(SystemName, DataDir) ->
    {ok, _} = application:ensure_all_started(ra),
    ok = filelib:ensure_dir(filename:join(DataDir, ".keep")),
    Config = ra_system_config(SystemName, DataDir),
    case ra_system:start(Config) of
        {ok, _Pid} -> ok;
        {error, {already_started, _Pid}} -> ok;
        {error, Reason} -> error({local_ra_system_start_failed, Reason})
    end.

ensure_ra_system_remote(Node, SystemName, DataDir) ->
    {ok, _} = rpc:call(Node, application, ensure_all_started, [ra], 10000),
    ok = rpc:call(Node, filelib, ensure_dir, [filename:join(DataDir, ".keep")]),
    Config = ra_system_config(SystemName, DataDir),
    case rpc:call(Node, ra_system, start, [Config], 10000) of
        {ok, _Pid} -> ok;
        {error, {already_started, _Pid}} -> ok;
        Other -> error({remote_ra_system_start_failed, Node, Other})
    end.

ra_system_config(SystemName, DataDir) ->
    #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => filename:absname(DataDir),
        wal_data_dir => filename:join(filename:absname(DataDir), "wal"),
        wal_sync_method => datasync
    }.

event(EventId, IdempotencyKey) ->
    #{
        event_id => EventId,
        idempotency_key => IdempotencyKey,
        partition_key => <<"conversation-1">>,
        schema_version => 1,
        event_type => <<"message.created">>,
        payload => <<"ciphertext">>
    }.
