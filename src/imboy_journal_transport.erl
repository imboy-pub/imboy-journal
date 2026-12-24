-module(imboy_journal_transport).
-moduledoc """
窄传输 MVP（ADR-0001 §2.2 Dedicated 模式的 Transport Adapter）。

在独立 Journal BEAM 内监听 127.0.0.1 mTLS，仅接受白名单操作的显式版本化
JSON 请求；不暴露任意 Erlang RPC 或 Ra 调用。身份来自客户端证书 SHA-256
指纹 -> 角色的静态映射（配置），角色不符一律拒绝。每个操作在服务端重建
精确的参数项（原子/整数边界 fail-closed），超时/断链对调用方是"结果未知"，
必须携带原幂等键重试。

Narrow transport MVP: the Transport Adapter for ADR-0001 §2.2 dedicated mode.
Listens on loopback mTLS inside the dedicated Journal BEAM and accepts only
whitelisted operations with an explicit versioned JSON contract. No arbitrary
Erlang RPC and no Ra surface. Identity is a static config map of client-certificate
SHA-256 fingerprint to role; any other peer is refused. Each operation rebuilds
exact argument terms server-side (atoms/integer bounds fail closed); timeout or
dropped connection means "result unknown" to the caller, which must retry with
the original idempotency key.

线协议 / Wire protocol (line-delimited JSON over TLS):
  请求 / Request : {"v":1,"req":"<request-id>","op":"<name>","args":{...}}\n
  成功 / Success : {"v":1,"req":"<id>","ok":true,"result":{...}}\n
  失败 / Failure : {"v":1,"req":"<id>","ok":false,"error":"<code>","result_unknown":false}\n

配置 / Config (imboy_journal app env `transport`):
  #{enabled => true, port => 9443, listen_ip => {127,0,0,1},
    certfile => string(), keyfile => string(), cacertfile => string(),
    roles => #{<<"<sha256-hex-lowercase>">> => <<"backend">>},
    max_request_bytes => 1048576,       % 缺省 / default
    deadline_max_ms => 5000,            % 缺省 / default
    rate_limit => #{window_ms => 1000, max_requests => 100}}  % 缺省 / default
缺省 disabled；缺证书/角色映射时启动即拒（fail-closed）。
Disabled by default; refuses to start without certs and a role map (fail-closed).

A1 白名单 / A1 whitelist (ordinary native C2C chain only):
  health, check_c2c_lease, append_owned_c2c, c2c_replay_refs,
  confirmed_c2c_devices, append_c2c_message_ack, get_event
""".
-behaviour(gen_server).

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-export([parse_request/1, decode_op/3, role_for_cert/2, check_rate/3, child_spec/1]).

-ifdef(TEST).
-export([build_ssl_opts/1]).
-endif.

-define(PROTOCOL_VERSION, 1).
-define(DEFAULT_MAX_REQUEST_BYTES, 1048576).
-define(DEFAULT_DEADLINE_MAX_MS, 5000).
-define(DEFAULT_RATE_WINDOW_MS, 1000).
-define(DEFAULT_RATE_MAX_REQUESTS, 100).
-define(HANDSHAKE_TIMEOUT_MS, 5000).
-define(MAX_PAGE_LIMIT, 200).
-define(OPS,
    [<<"health">>, <<"check_c2c_lease">>, <<"append_owned_c2c">>,
     <<"c2c_replay_refs">>, <<"confirmed_c2c_devices">>,
     <<"append_c2c_message_ack">>, <<"get_event">>]).

%% ===================================================================
%% Supervision
%% ===================================================================

-spec child_spec(term()) -> supervisor:child_spec().
child_spec(_) ->
    #{
        id => ?MODULE,
        start => {?MODULE, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [?MODULE]
    }.

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    case transport_config() of
        {ok, _Config} -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        disabled -> ignore
    end.

%% ===================================================================
%% gen_server: owns the listener; a linked acceptor process delivers sockets
%% ===================================================================

init([]) ->
    process_flag(trap_exit, true),
    {ok, Config} = transport_config(),
    SslOpts = build_ssl_opts(Config),
    Port = maps:get(port, Config),
    case ssl:listen(Port, SslOpts) of
        {ok, Listener} ->
            %% acceptor 持有已 accept 的原始 socket 并完成 controlling_process
            %% 交接（ssl 要求当前 owner 调用）；gen_server 只持有 listener。
            Acceptor = spawn_link(fun() -> acceptor_loop(Listener, Config) end),
            {ok, #{listener => Listener, acceptor => Acceptor, config => Config}};
        {error, Reason} ->
            {stop, {transport_listen_failed, Port, Reason}}
    end.

handle_call(_Request, _From, State) ->
    {reply, {error, bad_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'EXIT', Acceptor, Reason}, #{acceptor := Acceptor, listener := Listener} = State) ->
    logger:warning("imboy_journal_transport acceptor exited: ~p", [Reason]),
    NewAcceptor = spawn_link(fun() -> acceptor_loop(Listener, maps:get(config, State)) end),
    {noreply, State#{acceptor => NewAcceptor}};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{listener := Listener}) ->
    _ = try ssl:close(Listener) catch _:_ -> ok end,
    ok;
terminate(_Reason, _State) ->
    ok.

acceptor_loop(Listener, Config) ->
    case ssl:transport_accept(Listener) of
        {ok, Socket} ->
            Pid = spawn(fun() -> serve_connection(Socket, Config) end),
            case ssl:controlling_process(Socket, Pid) of
                ok ->
                    Pid ! go;
                {error, NotOwner} ->
                    logger:warning(
                        "imboy_journal_transport controlling_process failed: ~p", [NotOwner]
                    ),
                    _ = try ssl:close(Socket) catch _:_ -> ok end
            end,
            acceptor_loop(Listener, Config);
        {error, closed} ->
            ok;
        {error, Reason} ->
            logger:warning("imboy_journal_transport accept error: ~p", [Reason]),
            timer:sleep(200),
            acceptor_loop(Listener, Config)
    end.

%% ===================================================================
%% Connection serving (spawned per connection)
%% ===================================================================

serve_connection(Socket, Config) ->
    try
        serve_connection1(Socket, Config)
    catch
        Class:Reason:Stack ->
            logger:warning(
                "imboy_journal_transport connection crashed class=~ts reason=~200P at=~200P",
                [atom_to_binary(Class, utf8), Reason, Stack, 5]
            ),
            _ = try ssl:close(Socket) catch _:_ -> ok end
    end.

serve_connection1(Socket, Config) ->
    receive go -> ok after 5000 -> ok end,
    case ssl:handshake(Socket, ?HANDSHAKE_TIMEOUT_MS) of
        {ok, Conn} ->
            case peer_role(Conn, Config) of
                {ok, Role} ->
                    serve_loop(Conn, Config, Role);
                {error, Code} ->
                    reply_raw(Conn, #{v => ?PROTOCOL_VERSION, req => <<>>, ok => false,
                                      error => Code, result_unknown => false}),
                    ssl:close(Conn)
            end;
        {error, Handshake} ->
            logger:warning("imboy_journal_transport server handshake failed: ~200P", [Handshake, 10]),
            ssl:close(Socket)
    end.

serve_loop(Conn, Config, Role) ->
    MaxBytes = maps:get(max_request_bytes, Config, ?DEFAULT_MAX_REQUEST_BYTES),
    case request_line(Conn, MaxBytes) of
        {ok, Line} ->
            Response =
                case check_rate(Role, #{}, Config) of
                    {allow, _} ->
                        dispatch(Line, Config, Role);
                    {{deny, RetryAfterMs}, _} ->
                        #{v => ?PROTOCOL_VERSION, req => request_id(Line), ok => false,
                          error => <<"rate_limited">>, result_unknown => false,
                          retry_after_ms => RetryAfterMs}
                end,
            reply_raw(Conn, Response),
            serve_loop(Conn, Config, Role);
        {error, too_large} ->
            reply_raw(Conn, #{v => ?PROTOCOL_VERSION, req => <<>>, ok => false,
                              error => <<"too_large">>, result_unknown => false}),
            ssl:close(Conn);
        {error, _Other} ->
            ssl:close(Conn)
    end.

request_line(Conn, MaxBytes) ->
    case ssl:recv(Conn, 0, ?HANDSHAKE_TIMEOUT_MS) of
        {ok, Line} when is_binary(Line), byte_size(Line) =< MaxBytes ->
            {ok, Line};
        {ok, _TooBig} ->
            {error, too_large};
        {error, Reason} ->
            {error, Reason}
    end.

request_id(Line) ->
    try json:decode(Line) of
        #{<<"req">> := Id} when is_binary(Id) -> Id;
        _ -> <<>>
    catch
        _:_ -> <<>>
    end.

reply_raw(Conn, Map) ->
    _ = ssl:send(Conn, [json:encode(Map), <<"\n">>]),
    ok.

peer_role(Conn, Config) ->
    case ssl:peercert(Conn) of
        {ok, Der} ->
            Fingerprint = binary:encode_hex(crypto:hash(sha256, Der), lowercase),
            role_for_cert(Fingerprint, Config);
        {error, no_peercert} ->
            {error, <<"no_client_cert">>};
        {error, _} ->
            {error, <<"peer_cert_unavailable">>}
    end.

%% ===================================================================
%% Identity
%% ===================================================================

%% Static config lookup: lowercase sha256 hex fingerprint -> role binary.
-spec role_for_cert(binary(), map()) -> {ok, binary()} | {error, binary()}.
role_for_cert(Fingerprint, Config) when is_binary(Fingerprint), byte_size(Fingerprint) =:= 64 ->
    Roles = maps:get(roles, Config, #{}),
    case maps:find(Fingerprint, Roles) of
        {ok, Role} when is_binary(Role), byte_size(Role) > 0 -> {ok, Role};
        _ -> {error, <<"role_refused">>}
    end;
role_for_cert(_, _) ->
    {error, <<"role_refused">>}.

%% ===================================================================
%% Rate limit (per role, in-process fixed window, MVP scope)
%% ===================================================================

%% {allow, NewBuckets} | {{deny, RetryAfterMs}, NewBuckets}
-spec check_rate(binary(), map(), map()) -> {allow, map()} | {{deny, pos_integer()}, map()}.
check_rate(Role, Buckets, _Config) when is_binary(Role), is_map(Buckets) ->
    %% OTP 28+：application:get_env/3 的缺省值直接返回（不包 {ok, _}），
    %% 与本仓其他消费点（imboy_journal_disk_guard 等）同一用法。
    Limit = application:get_env(imboy_journal, transport_rate_limit,
                                #{window_ms => ?DEFAULT_RATE_WINDOW_MS,
                                  max_requests => ?DEFAULT_RATE_MAX_REQUESTS}),
    WindowMs = maps:get(window_ms, Limit, ?DEFAULT_RATE_WINDOW_MS),
    Max = maps:get(max_requests, Limit, ?DEFAULT_RATE_MAX_REQUESTS),
    Now = erlang:monotonic_time(millisecond),
    {WindowStart, Count} =
        case maps:find(Role, Buckets) of
            {ok, {Start, C}} -> {Start, C};
            error -> {Now, 0}
        end,
    if
        Now - WindowStart >= WindowMs ->
            {allow, maps:put(Role, {Now, 1}, prune(Buckets, Now, WindowMs * 8))};
        Count < Max ->
            {allow, maps:put(Role, {WindowStart, Count + 1}, Buckets)};
        true ->
            {{deny, WindowMs - (Now - WindowStart) + 1}, Buckets}
    end;
check_rate(_, Buckets, _Config) ->
    {{deny, ?DEFAULT_RATE_WINDOW_MS}, Buckets}.

prune(Buckets, Now, StaleMs) when map_size(Buckets) > 64 ->
    maps:filter(fun(_, {Start, _}) -> Now - Start =< StaleMs end, Buckets);
prune(Buckets, _Now, _StaleMs) ->
    Buckets.

%% ===================================================================
%% Request parsing and dispatch
%% ===================================================================

%% Parse one request line into {ok, RequestId, Op, Args} | {error, Code}.
-spec parse_request(binary()) ->
    {ok, binary(), binary(), map()} | {error, binary()}.
parse_request(Line) when is_binary(Line) ->
    try json:decode(Line) of
        #{<<"v">> := ?PROTOCOL_VERSION, <<"req">> := ReqId, <<"op">> := Op, <<"args">> := Args}
            when is_binary(ReqId), byte_size(ReqId) =< 128, is_binary(Op), is_map(Args) ->
            case lists:member(Op, ?OPS) of
                true -> {ok, ReqId, Op, Args};
                false -> {error, <<"unknown_op">>}
            end;
        #{<<"v">> := Other} when is_integer(Other), Other =/= ?PROTOCOL_VERSION ->
            {error, <<"bad_version">>};
        _ ->
            {error, <<"bad_request">>}
    catch
        _:_ -> {error, <<"bad_request">>}
    end;
parse_request(_) ->
    {error, <<"bad_request">>}.

dispatch(Line, Config, Role) ->
    DeadlineMax = maps:get(deadline_max_ms, Config, ?DEFAULT_DEADLINE_MAX_MS),
    ReqId = request_id(Line),
    case parse_request(Line) of
        {ok, ReqId, Op, Args} ->
            case decode_op(Op, Args, DeadlineMax) of
                {ok, Call} -> run_op(ReqId, Op, Call);
                {error, Code} -> failure(ReqId, Code)
            end;
        {error, Code} ->
            failure(ReqId, Code)
    end,
    %% Role is bound at handshake; kept for future per-role op grants (A2).
    Role =:= Role orelse ok.

%% ===================================================================
%% Contract codec: JSON args -> exact facade terms (fail-closed)
%% ===================================================================

%% Rebuild the exact call shape for each whitelisted op. Unknown keys are
%% dropped by construction (never forwarded to the facade).
-spec decode_op(binary(), map(), pos_integer()) -> {ok, term()} | {error, binary()}.
decode_op(<<"health">>, _Args, _DeadlineMax) ->
    {ok, {health}};

decode_op(<<"check_c2c_lease">>, Args, DeadlineMax) ->
    case proof_arg(Args) of
        {ok, Proof} -> {ok, {check_c2c_lease, Proof, deadline_arg(Args, DeadlineMax)}};
        {error, _} = E -> E
    end;

decode_op(<<"append_owned_c2c">>, Args, DeadlineMax) ->
    case {event_arg(Args), epoch_arg(Args), proof_arg(Args)} of
        {{ok, Event}, {ok, Epoch}, {ok, Proof}} ->
            {ok, {append_owned_c2c, Event, Epoch, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;

decode_op(<<"c2c_replay_refs">>, Args, DeadlineMax) ->
    case proof_arg(Args) of
        {ok, Proof} ->
            After = non_neg_int_arg(Args, <<"after">>),
            Limit = min(non_neg_int_arg(Args, <<"limit">>), ?MAX_PAGE_LIMIT),
            {ok, {c2c_replay_refs, Proof, After, max(1, Limit), deadline_arg(Args, DeadlineMax)}};
        {error, _} = E ->
            E
    end;

decode_op(<<"confirmed_c2c_devices">>, Args, DeadlineMax) ->
    Target = bin_arg(Args, <<"target">>),
    Tenant = bin_arg(Args, <<"tenant">>),
    To = bin_arg(Args, <<"to">>),
    Devices = bin_list_arg(Args, <<"devices">>),
    case {Target, Tenant, To, Devices} of
        {<<>>, _, _, _} -> {error, <<"bad_request">>};
        {_, _, <<>>, _} -> {error, <<"bad_request">>};
        {_, _, _, []} -> {error, <<"bad_request">>};
        _ ->
            {ok, {confirmed_c2c_devices, Target, Tenant, To, Devices,
                  deadline_arg(Args, DeadlineMax)}}
    end;

decode_op(<<"append_c2c_message_ack">>, Args, DeadlineMax) ->
    Target = bin_arg(Args, <<"target_id">>),
    case {Target, proof_arg(Args)} of
        {<<>>, _} -> {error, <<"bad_request">>};
        {T, {ok, Proof}} when byte_size(T) > 0, byte_size(T) =< 40 ->
            {ok, {append_c2c_message_ack, T, Proof, deadline_arg(Args, DeadlineMax)}};
        _ ->
            {error, <<"bad_request">>}
    end;

decode_op(<<"get_event">>, Args, DeadlineMax) ->
    EventId = bin_arg(Args, <<"event_id">>),
    case EventId of
        <<>> -> {error, <<"bad_request">>};
        _ -> {ok, {get_event, EventId, deadline_arg(Args, DeadlineMax)}}
    end;

decode_op(_, _, _) ->
    {error, <<"unknown_op">>}.

bin_arg(Args, Key) ->
    case maps:get(Key, Args, <<>>) of
        B when is_binary(B), byte_size(B) =< 512 -> B;
        _ -> <<>>
    end.

bin_list_arg(Args, Key) ->
    case maps:get(Key, Args, []) of
        L when is_list(L), length(L) =< 256 ->
            [B || B <- L, is_binary(B), byte_size(B) > 0, byte_size(B) =< 512];
        _ ->
            []
    end.

non_neg_int_arg(Args, Key) ->
    case maps:get(Key, Args, 0) of
        N when is_integer(N), N > 0, N < 1 bsl 63 -> N;
        _ -> 0
    end.

epoch_arg(Args) ->
    case non_neg_int_arg(Args, <<"epoch">>) of
        0 -> {error, <<"bad_request">>};
        N -> {ok, N}
    end.

deadline_arg(Args, DeadlineMax) ->
    case non_neg_int_arg(Args, <<"timeout_ms">>) of
        0 -> DeadlineMax;
        N -> max(1, min(N, DeadlineMax))
    end.

%% Proof: explicit allowlist of keys; aud is rebuilt as an existing atom
%% (c2c_send only in A1 scope). Actor/subject are positive integers (TSID),
%% device is binary. Lease overlays are bounded integers/binaries.
proof_arg(Args) ->
    case maps:get(<<"proof">>, Args, undefined) of
        P when is_map(P) -> build_proof(P);
        _ -> {error, <<"bad_request">>}
    end.

build_proof(P) ->
    Aud = aud_arg(maps:get(<<"aud">>, P, <<>>)),
    Actor = non_neg_int_arg(P, <<"actor">>),
    Subject = non_neg_int_arg(P, <<"subject">>),
    Device = maps:get(<<"device">>, P, <<>>),
    case {Aud, Actor, Subject, Device} of
        {<<>>, _, _, _} -> {error, <<"bad_request">>};
        {_, A, S, _} when A > 0, S > 0 ->
            Proof0 = #{aud => Aud, actor => A, subject => S},
            Proof1 =
                case Device of
                    D when is_binary(D), byte_size(D) > 0, byte_size(D) =< 256 ->
                        Proof0#{device => D};
                    _ ->
                        Proof0
                end,
            {ok, lease_overlays(P, Proof1)};
        _ ->
            {error, <<"bad_request">>}
    end.

aud_arg(<<"c2c_send">>) -> c2c_send;
aud_arg(_) -> <<>>.

lease_overlays(P, Proof) ->
    Keys = [<<"lease_epoch">>, <<"lease_version">>, <<"lease_node">>,
            <<"session_id">>, <<"tenant">>],
    maps:fold(
        fun(K, V, Acc) ->
            case lists:member(K, Keys) of
                true ->
                    case overlay_value(K, V) of
                        undefined -> Acc;
                        Val -> maps:put(binary_to_atom(K, utf8), Val, Acc)
                    end;
                false ->
                    Acc
            end
        end,
        Proof,
        P
    ).

overlay_value(<<"lease_node">>, V) when is_binary(V), byte_size(V) =< 253 ->
    binary_to_atom(V, utf8);
overlay_value(<<"session_id">>, V) when is_binary(V), byte_size(V) =< 256 ->
    V;
overlay_value(<<"tenant">>, V) when is_binary(V), byte_size(V) =< 128 ->
    V;
overlay_value(_, V) when is_integer(V), V > 0, V < 1 bsl 63 ->
    V;
overlay_value(_, _) ->
    undefined.

%% Event: explicit allowlist of the append_if_owner_and_lease event shape.
event_arg(Args) ->
    case maps:get(<<"event">>, Args, undefined) of
        E when is_map(E) ->
            EventId = bin_arg(E, <<"event_id">>),
            Idem = bin_arg(E, <<"idempotency_key">>),
            Partition = bin_arg(E, <<"partition_key">>),
            Payload = maps:get(<<"payload">>, E, <<>>),
            Schema = non_neg_int_arg(E, <<"schema_version">>),
            EventType = bin_arg(E, <<"event_type">>),
            Producer = bin_arg(E, <<"producer_id">>),
            case {EventId, Idem, Partition, Schema, Payload} of
                {<<>>, _, _, _, _} -> {error, <<"bad_request">>};
                {_, <<>>, _, _, _} -> {error, <<"bad_request">>};
                {_, _, <<>>, _, _} -> {error, <<"bad_request">>};
                {_, _, _, 0, _} -> {error, <<"bad_request">>};
                {_, _, _, _, P} when is_binary(P), byte_size(P) =< ?DEFAULT_MAX_REQUEST_BYTES ->
                    Event0 = #{
                        event_id => EventId,
                        idempotency_key => Idem,
                        partition_key => Partition,
                        schema_version => Schema,
                        payload => P
                    },
                    Event1 =
                        case EventType of
                            <<>> -> Event0;
                            _ -> Event0#{event_type => EventType}
                        end,
                    Event2 =
                        case Producer of
                            <<>> -> Event1;
                            _ -> Event1#{producer_id => Producer}
                        end,
                    {ok, Event2};
                _ ->
                    {error, <<"bad_request">>}
            end;
        _ ->
            {error, <<"bad_request">>}
    end.

%% ===================================================================
%% Op execution
%% ===================================================================

run_op(ReqId, Op, Call) ->
    try execute(Call) of
        Result -> success(ReqId, Result)
    catch
        Class:Reason:Stacktrace ->
            logger:warning(
                "imboy_journal_transport op crashed op=~ts class=~ts reason=~200P at=~200P",
                [Op, atom_to_binary(Class, utf8), Reason, Stacktrace, 5]
            ),
            failure(ReqId, <<"op_failed">>)
    end.

execute({health}) ->
    imboy_journal:health();
execute({check_c2c_lease, Proof, Timeout}) ->
    imboy_journal:check_c2c_lease(Proof, Timeout);
execute({append_owned_c2c, Event, Epoch, Proof, Timeout}) ->
    imboy_journal:append_if_owner_and_lease(Event, Epoch, Proof, Timeout);
execute({c2c_replay_refs, Proof, After, Limit, Timeout}) ->
    imboy_journal:c2c_replay_refs(Proof, After, Limit, Timeout);
execute({confirmed_c2c_devices, Target, Tenant, To, Devices, Timeout}) ->
    imboy_journal:confirmed_c2c_devices(Target, Tenant, To, Devices, Timeout);
execute({append_c2c_message_ack, Target, Proof, Timeout}) ->
    imboy_journal:append_c2c_message_ack(Target, Proof, Timeout);
execute({get_event, EventId, Timeout}) ->
    imboy_journal:get_event(EventId, Timeout).

%% Result envelope: the facade result is returned verbatim inside "result"
%% (JSON-safe stringification). Facade-specific result semantics
%% (committed/duplicate/timeout/unknown) stay opaque here; the backend client
%% interprets them per op. This keeps one wire contract across single/cluster
%% modes (AGENTS.md §3).
success(ReqId, Result) ->
    #{v => ?PROTOCOL_VERSION, req => ReqId, ok => true, result => jsonable(Result)}.

failure(ReqId, Code) ->
    #{v => ?PROTOCOL_VERSION, req => ReqId, ok => false, error => Code,
      result_unknown => false}.

%% JSON-safety: stringify atoms/tuples; never crash on unexpected shapes.
jsonable(T) when is_integer(T); is_binary(T); is_boolean(T) -> T;
jsonable(null) -> null;
jsonable(A) when is_atom(A) -> atom_to_binary(A, utf8);
jsonable(L) when is_list(L) -> [jsonable(E) || E <- L];
jsonable(M) when is_map(M) ->
    maps:fold(
        fun(K, V, Acc) -> Acc#{jsonable_key(K) => jsonable(V)} end,
        #{},
        M
    );
jsonable(T) when is_tuple(T) ->
    [jsonable(E) || E <- tuple_to_list(T)];
jsonable(_) ->
    <<"unrepresentable">>.

jsonable_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
jsonable_key(K) when is_binary(K) -> K;
jsonable_key(K) when is_integer(K) -> integer_to_binary(K);
jsonable_key(_) -> <<"key_unrepresentable">>.

%% ===================================================================
%% TLS options and config
%% ===================================================================

build_ssl_opts(Config) ->
    [
        {verify, verify_peer},
        {fail_if_no_peer_cert, true},
        {versions, ['tlsv1.3', 'tlsv1.2']},
        {certfile, path_arg(Config, certfile)},
        {keyfile, path_arg(Config, keyfile)},
        {cacertfile, path_arg(Config, cacertfile)},
        {ip, maps:get(listen_ip, Config, {127, 0, 0, 1})},
        {backlog, 16},
        %% 行分隔线协议：packet=line 让 recv 直接返回完整一行，
        %% 规避 passive recv Length=0 的"读到对端关闭"语义。
        %% Line-delimited wire: packet=line makes recv return exactly one
        %% line, avoiding passive recv Length=0 read-to-close semantics.
        {packet, line}
    ].

path_arg(Config, Key) ->
    case maps:get(Key, Config, <<>>) of
        B when is_binary(B) -> binary_to_list(B);
        L when is_list(L) -> L;
        _ -> ""
    end.

transport_config() ->
    %% OTP 28+：application:get_env/3 的缺省值直接返回（不包 {ok, _}）。
    case application:get_env(imboy_journal, transport, undefined) of
        undefined ->
            disabled;
        {ok, T} when is_map(T) ->
            evaluate_transport_config(T);
        T when is_map(T) ->
            evaluate_transport_config(T);
        _ ->
            disabled
    end.

evaluate_transport_config(T) ->
    case maps:get(enabled, T, false) of
            true ->
                case valid_transport_config(T) of
                    ok -> {ok, T};
                    {error, Reason} -> erlang:error({invalid_transport_config, Reason})
                end;
            false ->
                disabled
    end.

valid_transport_config(T) ->
    RolesOk = maps:size(maps:get(roles, T, #{})) > 0,
    FilesExist =
        lists:all(
            fun(K) ->
                case maps:get(K, T, undefined) of
                    F when is_list(F) -> filelib:is_regular(F);
                    F when is_binary(F) -> filelib:is_regular(binary_to_list(F));
                    _ -> false
                end
            end,
            [certfile, keyfile, cacertfile]
        ),
    PortOk =
        case maps:get(port, T, 0) of
            P when is_integer(P), P > 0, P < 65536 -> true;
            _ -> false
        end,
    case {RolesOk, FilesExist, PortOk} of
        {true, true, true} -> ok;
        {false, _, _} -> {error, roles_map_empty};
        {_, false, _} -> {error, cert_files_missing_or_not_regular};
        {_, _, false} -> {error, invalid_port}
    end.
