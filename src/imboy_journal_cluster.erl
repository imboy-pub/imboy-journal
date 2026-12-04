-module(imboy_journal_cluster).
-behaviour(gen_server).

-export([start_link/0, server_id/0, status/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-type server_id() :: {atom(), node()}.

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    gen_server:call(?MODULE, server_id).

-spec status() -> {ok, map()} | {error, term()}.
status() ->
    gen_server:call(?MODULE, status).

-spec init([]) -> {ok, map()} | {stop, term()}.
init([]) ->
    case start_configured_cluster() of
        {ok, ServerId, SystemName, DataDir} ->
            {ok, #{server_id => ServerId, system_name => SystemName, data_dir => DataDir}};
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(server_id, _From, #{server_id := ServerId} = State) ->
    {reply, {ok, ServerId}, State};
handle_call(status, _From, #{server_id := ServerId, system_name := SystemName,
                             data_dir := DataDir} = State) ->
    Reply =
        try
            case ra:members(ServerId) of
                {ok, Members, Leader} ->
                    {ok, #{system => SystemName, server_id => ServerId,
                           members => Members, leader => Leader, data_dir => DataDir}};
                Other ->
                    {error, {ra_members, Other}}
            end
        catch
            Class:Reason ->
                {error, {ra_members_failed, Class, Reason}}
        end,
    {reply, Reply, State};
handle_call(_Request, _From, State) ->
    {reply, {error, unsupported_call}, State}.

handle_cast(_Request, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    %% Ra owns its own supervised system and durable files. Do not delete or
    %% recreate that system when this adapter process is restarted.
    ok.

code_change(_OldVersion, State, _Extra) ->
    {ok, State}.

start_configured_cluster() ->
    Mode = application:get_env(imboy_journal, mode, single),
    case Mode of
        single ->
            start_single_node();
        cluster ->
            {error, cluster_mode_not_implemented};
        Other ->
            {error, {invalid_mode, Other}}
    end.

start_single_node() ->
    SystemName = application:get_env(imboy_journal, ra_system, imboy_journal),
    ClusterName = application:get_env(imboy_journal, cluster_name, imboy_journal),
    DataDir0 = application:get_env(imboy_journal, data_dir, "data/imboy_journal"),
    MaxEvents = application:get_env(imboy_journal, max_events, 100000),
    MaxPayloadBytes = application:get_env(imboy_journal, max_payload_bytes, 1048576),
    DefaultTimeout = application:get_env(imboy_journal, default_timeout, 5000),
    MaxReadPageSize = application:get_env(imboy_journal, max_read_page_size, 1000),
    case valid_config(SystemName, ClusterName, DataDir0, MaxEvents, MaxPayloadBytes,
                      DefaultTimeout, MaxReadPageSize) of
        ok ->
            DataDir = filename:absname(DataDir0),
            RaDataDir = filename:join(DataDir, "ra"),
            case filelib:ensure_dir(filename:join(RaDataDir, ".keep")) of
                ok ->
                    start_ra_system(SystemName, RaDataDir, ClusterName,
                                    MaxEvents, MaxPayloadBytes, MaxReadPageSize);
                {error, Reason} ->
                    {error, {data_dir_unavailable, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

valid_config(SystemName, ClusterName, DataDir, MaxEvents, MaxPayloadBytes,
             DefaultTimeout, MaxReadPageSize) ->
    case is_atom(SystemName) andalso is_atom(ClusterName) andalso
         is_list(DataDir) andalso DataDir =/= [] andalso
         is_integer(MaxEvents) andalso MaxEvents > 0 andalso
         is_integer(MaxPayloadBytes) andalso MaxPayloadBytes > 0 andalso
         is_integer(DefaultTimeout) andalso DefaultTimeout > 0 andalso
         is_integer(MaxReadPageSize) andalso MaxReadPageSize > 0 of
        true -> ok;
        false -> {error, invalid_configuration}
    end.

start_ra_system(SystemName, RaDataDir, ClusterName, MaxEvents, MaxPayloadBytes,
                MaxReadPageSize) ->
    SystemConfig = #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => RaDataDir,
        wal_data_dir => filename:join(RaDataDir, "wal"),
        wal_sync_method => datasync
    },
    case ensure_ra_system(SystemName, SystemConfig) of
        ok ->
            Machine = {module, imboy_journal_machine,
                       #{name => ClusterName, max_events => MaxEvents,
                         max_payload_bytes => MaxPayloadBytes,
                         max_read_page_size => MaxReadPageSize}},
            ServerId = {ClusterName, node()},
            case ra:start_or_restart_cluster(SystemName, ClusterName, Machine, [ServerId]) of
                {ok, [ServerId], []} ->
                    {ok, ServerId, SystemName, filename:dirname(RaDataDir)};
                {ok, Started, NotStarted} ->
                    {error, {single_node_cluster_incomplete, Started, NotStarted}};
                {error, Reason} ->
                    {error, {ra_cluster_start_failed, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

ensure_ra_system(SystemName, SystemConfig) ->
    case ra_system:fetch(SystemName) of
        undefined ->
            case ra_system:start(SystemConfig) of
                {ok, _Pid} -> ok;
                {error, {already_started, _Pid}} ->
                    verify_ra_system(SystemName, SystemConfig);
                {error, Reason} ->
                    {error, {ra_system_start_failed, Reason}}
            end;
        _Existing ->
            verify_ra_system(SystemName, SystemConfig)
    end.

verify_ra_system(SystemName, #{data_dir := ExpectedDir}) ->
    case ra_system:fetch(SystemName) of
        #{data_dir := ExpectedDir} ->
            ok;
        #{data_dir := ActualDir} ->
            {error, {ra_system_data_dir_mismatch, ExpectedDir, ActualDir}};
        undefined ->
            {error, ra_system_not_available}
    end.
