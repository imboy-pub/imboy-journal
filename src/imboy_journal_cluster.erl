-module(imboy_journal_cluster).
-behaviour(gen_server).

-export([start_link/0, server_id/0, status/0, storage_engine/0, admission_ready/1, sync_identity/2,
         activate_member/2, bootstrap_store_is_new/2, bootstrap_config/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-type server_id() :: {atom(), node()}.

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    gen_server:call(?MODULE, server_id).

-spec storage_engine() -> legacy | wal.
storage_engine() ->
    gen_server:call(?MODULE, storage_engine).

-spec status() -> {ok, map()} | {error, term()}.
status() ->
    gen_server:call(?MODULE, status).

-spec init([]) -> {ok, map()} | {stop, term()}.
init([]) ->
    ClusterName = application:get_env(imboy_journal, cluster_name, imboy_journal),
    persistent_term:put({?MODULE, ready, ClusterName}, false),
    case start_configured_cluster() of
        {ok, ServerId, SystemName, DataDir, Mode, Members, SeedNode} ->
            %% A previously persisted member can recover independently. A fresh
            %% non-seed stays closed until the seed syncs every member identity.
            NewFollower = Mode =:= cluster andalso node() =/= SeedNode andalso
                          bootstrap_store_is_new(SystemName, ClusterName),
            case NewFollower of
                true -> ok;
                false ->
                    ok = sync_identity(SystemName, ClusterName),
                    ok = activate_member(SystemName, ClusterName)
            end,
            {ok, #{
                server_id => ServerId,
                system_name => SystemName,
                data_dir => DataDir,
                mode => Mode,
                members => Members,
                seed_node => SeedNode,
                storage_engine => application:get_env(imboy_journal, storage_engine, legacy)
            }};
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(server_id, _From, #{server_id := {ClusterName, _} = ServerId} = State) ->
    Reply = case admission_ready(ClusterName) of
        true -> {ok, ServerId};
        false -> {error, member_not_ready}
    end,
    {reply, Reply, State};
handle_call(storage_engine, _From, #{storage_engine := Engine} = State) ->
    {reply, Engine, State};
handle_call(status, _From, #{server_id := ServerId, system_name := SystemName,
                             data_dir := DataDir, mode := Mode,
                             members := Members, seed_node := SeedNode,
                             storage_engine := StorageEngine} = State) ->
    Reply =
        try
            case ra:members(ServerId) of
                {ok, RaMembers, Leader} ->
                    {ok, #{
                        system => SystemName,
                        server_id => ServerId,
                        members => RaMembers,
                        leader => Leader,
                        data_dir => DataDir,
                        mode => Mode,
                        configured_members => Members,
                        seed_node => SeedNode,
                        storage_engine => StorageEngine
                    }};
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

terminate(_Reason, #{server_id := {ClusterName, _Node}, system_name := System}) ->
    persistent_term:erase({?MODULE, bootstrap_config, System, ClusterName}),
    %% Ra owns its own supervised system and durable files. Do not delete or
    %% recreate that system when this adapter process is restarted.
    persistent_term:put({?MODULE, ready, ClusterName}, false),
    ok.

code_change(_OldVersion, State, _Extra) ->
    {ok, State}.

start_configured_cluster() ->
    Mode = application:get_env(imboy_journal, mode, single),
    case Mode of
        single ->
            start_single_node();
        cluster ->
            start_cluster_node();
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
            Machine = machine_config(ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize),
            case prepare_ra_system(SystemName, ClusterName, RaDataDir, Machine, [node()]) of
                ok ->
                    start_single_cluster(SystemName, ClusterName, Machine, DataDir);
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

start_single_cluster(SystemName, ClusterName, Machine, DataDir) ->
    ServerId = {ClusterName, node()},
    %% A corrupt/missing recovery file is not permission to recreate a cluster.
    %% ra:start_or_restart_cluster/5 falls back to bootstrap for every error.
    case restart_local_member(SystemName, ServerId) of
        ok ->
            {ok, ServerId, SystemName, DataDir, single, [node()], node()};
        new ->
            case bootstrap_store_is_new(SystemName, ClusterName) of
                false -> {error, existing_store_missing_identity};
                true ->
                    case ra:start_cluster(SystemName, ClusterName, Machine, [ServerId]) of
                        {ok, [ServerId], []} ->
                            {ok, ServerId, SystemName, DataDir, single, [node()], node()};
                        Other -> {error, {single_node_cluster_start_failed, Other}}
                    end
            end;
        {error, Reason} ->
            {error, {member_recovery_failed, Reason}}
    end.

start_cluster_node() ->
    SystemName = application:get_env(imboy_journal, ra_system, imboy_journal),
    ClusterName = application:get_env(imboy_journal, cluster_name, imboy_journal),
    DataDir0 = application:get_env(imboy_journal, data_dir, "data/imboy_journal"),
    Members = application:get_env(imboy_journal, cluster_members, []),
    SeedNode = application:get_env(imboy_journal, cluster_seed_node, undefined),
    MaxEvents = application:get_env(imboy_journal, max_events, 100000),
    MaxPayloadBytes = application:get_env(imboy_journal, max_payload_bytes, 1048576),
    DefaultTimeout = application:get_env(imboy_journal, default_timeout, 5000),
    MaxReadPageSize = application:get_env(imboy_journal, max_read_page_size, 1000),
    BootstrapTimeout = application:get_env(imboy_journal, cluster_bootstrap_timeout, 60000),
    case valid_cluster_config(SystemName, ClusterName, DataDir0, Members, SeedNode,
                              MaxEvents, MaxPayloadBytes, DefaultTimeout, MaxReadPageSize,
                              BootstrapTimeout) of
        ok ->
            DataDir = filename:absname(DataDir0),
            RaDataDir = filename:join(DataDir, "ra"),
            Machine = machine_config(ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize),
            case prepare_ra_system(SystemName, ClusterName, RaDataDir, Machine, Members) of
                ok ->
                    start_cluster_member(SystemName, ClusterName, Machine,
                                         DataDir, Members, SeedNode, BootstrapTimeout);
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

start_cluster_member(SystemName, ClusterName, Machine, DataDir, Members, SeedNode,
                     BootstrapTimeout) ->
    ServerId = {ClusterName, node()},
    ServerIds = [{ClusterName, SeedNode} |
                 [{ClusterName, N} || N <- lists:delete(SeedNode, Members)]],
    case restart_local_member(SystemName, ServerId) of
        ok ->
            %% Each node recovers itself. Recovery never waits for the seed or
            %% for all three members; a surviving majority can elect a leader.
            {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
        {error, Reason} ->
            {error, {member_recovery_failed, Reason}};
        new ->
            Version = case Machine of
                {module, imboy_journal_wal_machine, _} -> imboy_journal_wal_machine:version();
                _ -> 0
            end,
            BootstrapConfig = {SeedNode, lists:sort(Members), Machine, Version},
            case {bootstrap_store_is_new(SystemName, ClusterName),
                  application:get_env(imboy_journal, cluster_allow_bootstrap, false)} of
                {false, _} -> {error, existing_store_missing_identity};
                {true, true} ->
                    persistent_term:put({?MODULE, bootstrap_config, SystemName, ClusterName},
                                        BootstrapConfig),
                    Result = case node() =:= SeedNode of
                        true -> bootstrap_seed(SystemName, ClusterName, Machine, ServerIds,
                                               Members, BootstrapConfig, BootstrapTimeout);
                        false -> ok
                    end,
                    case Result of
                        ok -> {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                        Error ->
                            persistent_term:erase({?MODULE, bootstrap_config, SystemName, ClusterName}),
                            Error
                    end;
                _ -> {error, cluster_bootstrap_not_authorized}
            end
    end.

bootstrap_seed(System, Cluster, Machine, ServerIds, Members, Config, Timeout) ->
    maybe
        ok ?= wait_for_member_systems(System, Cluster, Members, Timeout),
        ok ?= check_bootstrap_members(System, Cluster, Members, Config),
        Configs = new_server_configs(Cluster, Machine, ServerIds),
        case ra:start_cluster(System, Configs, Timeout) of
            {ok, Started, _NotStarted} when length(Started) >= 2 ->
                sync_and_activate(System, Cluster, Started);
            Other -> {error, {cluster_bootstrap_failed, Other}}
        end
    end.

new_server_configs(ClusterName, Machine, ServerIds) ->
    [begin
        Uid = ra:new_uid(atom_to_binary(ClusterName, utf8)),
        #{id => Id, uid => Uid, cluster_name => ClusterName,
          log_init_args => #{uid => Uid}, initial_members => ServerIds,
          machine => Machine}
     end || Id <- ServerIds].

-spec admission_ready(atom()) -> boolean().
admission_ready(ClusterName) ->
    %% Direct Ra test/embedding users without this application own their own
    %% lifecycle. Configured Journal members install false before startup.
    persistent_term:get({?MODULE, ready, ClusterName}, true).

-spec sync_identity(atom(), atom()) -> ok | {error, term()}.
sync_identity(SystemName, ClusterName) ->
    case ra_directory:uid_of(SystemName, ClusterName) of
        Uid when is_binary(Uid) ->
            {ok, Directory} = ra_system:lookup_name(SystemName, directory_rev),
            %% Ra registers names.dets asynchronously. Sync the UID mapping
            %% before exposing durable acceptance, including immediate VM halt.
            case dets:sync(Directory) of
                ok ->
                    Members = case application:get_env(imboy_journal, mode, single) of
                        cluster -> application:get_env(imboy_journal, cluster_members, []);
                        single -> [node()]
                    end,
                    Dir = application:get_env(imboy_journal, data_dir, "data/imboy_journal"),
                    Identity = member_identity(SystemName, ClusterName, Uid, Members),
                    persist_identity(member_identity_path(Dir, ClusterName), Identity);
                Error -> Error
            end;
        undefined -> {error, member_identity_missing}
    end.

-spec activate_member(atom(), atom()) -> ok | {error, term()}.
activate_member(SystemName, ClusterName) ->
    case ra_directory:uid_of(SystemName, ClusterName) of
        Uid when is_binary(Uid) ->
            persistent_term:put({?MODULE, ready, ClusterName}, true),
            ok;
        undefined -> {error, member_identity_missing}
    end.

sync_and_activate(SystemName, ClusterName, Started) ->
    Nodes = [N || {_, N} <- Started],
    Sync = [rpc:call(N, ?MODULE, sync_identity, [SystemName, ClusterName], 5000) || N <- Nodes],
    case lists:all(fun(Result) -> Result =:= ok end, Sync) of
        true ->
            Activated = [rpc:call(N, ?MODULE, activate_member, [SystemName, ClusterName], 5000) || N <- Nodes],
            case lists:all(fun(Result) -> Result =:= ok end, Activated) of
                true -> ok;
                false -> {error, cluster_activation_failed}
            end;
        false -> {error, member_identity_sync_failed}
    end.

restart_local_member(SystemName, ServerId) ->
    case ra:restart_server(SystemName, ServerId) of
        ok -> ok;
        {error, {already_started, Pid}} when is_pid(Pid) -> ok;
        {error, name_not_registered} -> new;
        {error, _} = Error -> Error
    end.

-spec bootstrap_store_is_new(atom(), atom()) -> boolean().
bootstrap_store_is_new(SystemName, ClusterName) ->
    persistent_term:get({?MODULE, new_store, SystemName, ClusterName}, false).

-spec bootstrap_config(atom(), atom()) -> term().
bootstrap_config(SystemName, ClusterName) ->
    persistent_term:get({?MODULE, bootstrap_config, SystemName, ClusterName}, undefined).

record_store_state(SystemName, ClusterName, Dir, Machine, Members) ->
    %% Refuse missing identity BEFORE starting Ra: its WAL recovery skips
    %% records for unregistered UIDs, so a refusal after startup is too late.
    %% Opening existing DETS read-only with repair disabled preserves evidence.
    persistent_term:erase({?MODULE, bootstrap_config, SystemName, ClusterName}),
    persistent_term:put({?MODULE, new_store, SystemName, ClusterName}, false),
    Owner = self(),
    Tag = make_ref(),
    {Pid, Ref} = spawn_monitor(fun() ->
        Result = case file:list_dir(Dir) of
            {error, enoent} -> check_empty_store(SystemName, ClusterName, Dir);
            {ok, []} -> check_empty_store(SystemName, ClusterName, Dir);
            {ok, Files} ->
                case existing_store_identity(SystemName, ClusterName, Dir, Files, Machine, Members) of
                    ok -> {ok, false};
                    Error -> Error
                end;
            {error, Reason} -> {error, {data_dir_unavailable, Reason}}
        end,
        Owner ! {Tag, Result}
    end),
    Result = receive
        {Tag, Value} -> erlang:demonitor(Ref, [flush]), Value;
        {'DOWN', Ref, process, Pid, Reason} ->
            {error, {existing_store_identity_check_failed, Reason}}
    after 1000 ->
        exit(Pid, kill), erlang:demonitor(Ref, [flush]),
        {error, existing_store_identity_check_timeout}
    end,
    case Result of
        {ok, Empty} ->
            persistent_term:put({?MODULE, new_store, SystemName, ClusterName}, Empty),
            ok;
        Error -> Error
    end.

check_empty_store(System, Cluster, RaDir) ->
    Sidecar = member_identity_path(filename:dirname(RaDir), Cluster),
    case {file:read_link_info(Sidecar), ra_system:fetch(System)} of
        {{error, enoent}, undefined} -> {ok, true};
        _ -> {error, existing_store_missing_identity}
    end.

existing_store_identity(SystemName, ClusterName, Dir, Files, Machine, Members) ->
    case existing_uid(SystemName, ClusterName, Dir) of
        {ok, Uid} when is_binary(Uid), byte_size(Uid) > 0 ->
            Identity = member_identity(SystemName, ClusterName, Uid, Members),
            Dirs = [list_to_binary(F) || F <- Files, F =/= "wal",
                    filelib:is_dir(filename:join(Dir, F))],
            Config = case Dirs of
                [Uid] -> ra_log:read_config(filename:join(Dir, binary_to_list(Uid)));
                _ -> {error, ambiguous_member_directory}
            end,
            Server = {ClusterName, node()},
            case Config of
                {ok, #{id := Server, cluster_name := ClusterName, uid := Uid,
                       initial_members := Ids, machine := StoredMachine}} ->
                    Voters = [{ClusterName, N} || N <- Members],
                    case lists:sort(Ids) =:= lists:sort(Voters)
                         andalso compatible_machine(StoredMachine, Machine) of
                        true ->
                            Path = member_identity_path(filename:dirname(Dir), ClusterName),
                            check_identity(Path, Identity);
                        false -> {error, {ra_member_config_mismatch, Server}}
                    end;
                _ -> {error, {ra_member_config_mismatch, Server}}
            end;
        {ok, _} -> {error, existing_store_missing_identity};
        Error -> Error
    end.

%% Legacy budgets belong to the persisted machine. WAL additionally binds its
%% retention policy on restart; Ra negotiates software versions separately.
compatible_machine({module, imboy_journal_machine, _}, {module, imboy_journal_machine, _}) -> true;
compatible_machine({module, imboy_journal_wal_machine, Stored},
                   {module, imboy_journal_wal_machine, Config}) ->
    Keys = [required_consumers, max_pending_payload_bytes, snapshot_interval],
    maps:with(Keys, Stored) =:= maps:with(Keys, Config);
compatible_machine(_, _) -> false.

member_identity(System, Cluster, Uid, Members) ->
    #{schema_version => 1, system => System, cluster => Cluster,
      server_id => {Cluster, node()}, uid => Uid, members => Members}.

member_identity_path(Dir, Cluster) ->
    filename:join([Dir, "identity", atom_to_list(Cluster) ++ ".term"]).

%% Upgrade an older installation without a sidecar only after the UID,
%% persisted machine and exact voter set have been independently verified.
check_identity(Path, Expected) ->
    case file:read_file(Path) of
        {error, enoent} -> ok;
        {ok, Bin} ->
            try binary_to_term(Bin, [safe]) of
                #{members := Members} = Stored when is_list(Members) ->
                    Match = maps:remove(members, Stored) =:= maps:remove(members, Expected)
                        andalso lists:sort(Members) =:= lists:sort(maps:get(members, Expected)),
                    case Match of
                        true -> ok;
                        false -> {error, member_identity_mismatch}
                    end;
                _ -> {error, member_identity_mismatch}
            catch error:badarg -> {error, member_identity_invalid}
            end;
        Error -> Error
    end.

persist_identity(Path, Identity) ->
    ok = filelib:ensure_dir(Path),
    Temp = Path ++ ".tmp-" ++ integer_to_list(erlang:unique_integer([positive])),
    case file:write_file(Temp, term_to_binary(Identity, [compressed]), [exclusive, sync]) of
        ok ->
            try
                case file:rename(Temp, Path) of
                    ok -> ra_lib:sync_dir(filename:dirname(Path));
                    Error -> Error
                end
            after file:delete(Temp) end;
        Error -> Error
    end.

existing_uid(SystemName, ClusterName, Dir) ->
    case ra_system:fetch(SystemName) of
        #{data_dir := Dir} ->
            {ok, ra_directory:uid_of(SystemName, ClusterName)};
        undefined ->
            Name = imboy_journal_identity_probe,
            File = filename:join(Dir, "names.dets"),
            case dets:open_file(Name, [{file, File}, {access, read}, {repair, false}]) of
                {ok, Name} ->
                    try
                        case dets:lookup(Name, ClusterName) of
                            [{ClusterName, Uid}] -> {ok, Uid};
                            [] -> {error, existing_store_missing_identity}
                        end
                    after dets:close(Name)
                    end;
                {error, {file_error, _, enoent}} -> {error, existing_store_missing_identity};
                {error, Reason} -> {error, {existing_store_identity_unavailable, Reason}}
            end;
        #{data_dir := ActualDir} ->
            {error, {ra_system_data_dir_mismatch, Dir, ActualDir}}
    end.

prepare_ra_system(SystemName, ClusterName, RaDataDir, Machine, Members) ->
    Dir = filename:dirname(RaDataDir),
    Marker = filename:join(Dir, ".imboy_journal_storage_engine"),
    Engine = application:get_env(imboy_journal, storage_engine, legacy),
    Expected = atom_to_binary(Engine, utf8),
    maybe
        ok ?= check_storage_engine_marker(Marker, Expected, RaDataDir),
        ok ?= record_store_state(SystemName, ClusterName, RaDataDir, Machine, Members),
        ok ?= filelib:ensure_dir(filename:join(RaDataDir, ".keep")),
        ok ?= write_storage_engine_marker(Marker, Expected),
        ensure_ra_system(SystemName, ra_system_config(SystemName, RaDataDir))
    end.

check_bootstrap_members(_System, _Cluster, [], _Config) -> ok;
check_bootstrap_members(System, Cluster, [Node|Rest], Config) ->
    %% Any RPC error or ambiguous identity closes bootstrap before Ra can write.
    case {rpc:call(Node, ra_directory, uid_of, [System, Cluster], 1000),
          rpc:call(Node, ?MODULE, bootstrap_config, [System, Cluster], 1000)} of
        {undefined, Config} -> check_bootstrap_members(System, Cluster, Rest, Config);
        {undefined, _} -> {error, {cluster_bootstrap_config_mismatch, Node}};
        _ -> {error, existing_cluster_requires_member_recovery}
    end.

wait_for_member_systems(SystemName, ClusterName, Members, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_systems_until(SystemName, ClusterName, Members, Deadline).

wait_for_member_systems_until(SystemName, ClusterName, Members, Deadline) ->
    Ready = lists:all(
        fun(MemberNode) ->
            case rpc:call(MemberNode, ?MODULE, bootstrap_config, [SystemName, ClusterName], 500) of
                {_Seed, _Members, _Machine, _Version} -> true;
                _ -> false
            end
        end,
        Members
    ),
    case Ready of
        true ->
            ensure_cluster_mesh(Members, erlang:max(0, Deadline - erlang:monotonic_time(millisecond)));
        false ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(erlang:min(500, Remaining)),
                    wait_for_member_systems_until(SystemName, ClusterName, Members, Deadline);
                false ->
                    {error, {cluster_members_not_ready, Members}}
            end
    end.

ensure_cluster_mesh(Members, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    ensure_cluster_mesh_until(Members, Deadline).

ensure_cluster_mesh_until(Members, Deadline) ->
    Connected = lists:all(
        fun(NodeA) ->
            lists:all(
                fun(NodeB) ->
                    NodeA =:= NodeB orelse
                    case rpc:call(NodeA, net_kernel, connect_node, [NodeB], 1000) of
                        true -> true;
                        false -> false;
                        _ -> false
                    end
                end,
                Members
            )
        end,
        Members
    ),
    case Connected of
        true ->
            lists:foreach(
                fun(Node) -> _ = rpc:call(Node, global, sync, [], 2000) end,
                Members
            ),
            ok;
        false ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(erlang:min(250, Remaining)),
                    ensure_cluster_mesh_until(Members, Deadline);
                false ->
                    {error, {cluster_distribution_mesh_incomplete, Members}}
            end
    end.

check_storage_engine_marker(Marker, Expected, RaDataDir) ->
    case file:read_file(Marker) of
        {ok, Expected} -> ok;
        {ok, Actual} -> {error, {storage_engine_mismatch, Actual, Expected}};
        {error, enoent} when Expected =:= <<"wal">> ->
            case file:list_dir(RaDataDir) of
                {ok, [_|_]} -> {error, wal_engine_requires_empty_data_dir};
                {error, enoent} -> ok;
                {ok, []} -> ok;
                {error, Reason} -> {error, {ra_data_dir_inspection_failed, Reason}}
            end;
        {error, enoent} -> ok;
        {error, Reason} -> {error, {storage_engine_marker_read_failed, Reason}}
    end.

write_storage_engine_marker(Marker, Expected) ->
    case file:write_file(Marker, Expected, [exclusive, sync]) of
        ok -> ok;
        {error, eexist} ->
            case file:read_file(Marker) of
                {ok, Expected} -> ok;
                {ok, Actual} -> {error, {storage_engine_mismatch, Actual, Expected}};
                {error, Reason} -> {error, {storage_engine_marker_read_failed, Reason}}
            end;
        {error, Reason} -> {error, {storage_engine_marker_write_failed, Reason}}
    end.

machine_config(ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize) ->
    Common = #{name => ClusterName, max_events => MaxEvents,
               max_payload_bytes => MaxPayloadBytes, max_read_page_size => MaxReadPageSize},
    case application:get_env(imboy_journal, storage_engine, legacy) of
        legacy ->
            Extra = maps:from_list([
                {Key, application:get_env(imboy_journal, Key, Default)}
                || {Key, Default} <- [
                    {max_total_payload_bytes, 268435456}, {max_read_bytes, 4194304},
                    {max_dedup_entries, 1000000}, {max_partitions, 100000},
                    {required_consumers, []}, {max_compact_batch, 1000}
                ]
            ]),
            ok = validate_storage_config(Extra, MaxPayloadBytes),
            {module, imboy_journal_machine, maps:merge(Common, Extra)};
        wal ->
            Consumers = application:get_env(imboy_journal, required_consumers, [<<"pg_projector">>]),
            PendingBytes = application:get_env(imboy_journal, max_pending_payload_bytes, 1073741824),
            SnapshotInterval = application:get_env(imboy_journal, snapshot_interval, 1000),
            {module, imboy_journal_wal_machine,
             Common#{required_consumers => Consumers, max_pending_payload_bytes => PendingBytes,
                     snapshot_interval => SnapshotInterval}}
    end.

validate_storage_config(Conf, MaxPayloadBytes) ->
    Positive = [max_total_payload_bytes, max_read_bytes, max_dedup_entries,
                max_partitions, max_compact_batch],
    Consumers = maps:get(required_consumers, Conf),
    Valid = lists:all(fun(Key) ->
        V = maps:get(Key, Conf), is_integer(V) andalso V > 0
    end, Positive) andalso
        maps:get(max_read_bytes, Conf) >= MaxPayloadBytes andalso
        is_list(Consumers) andalso length(Consumers) =< 32 andalso
        length(lists:usort(Consumers)) =:= length(Consumers) andalso
        lists:all(fun(C) -> is_binary(C) andalso byte_size(C) > 0 andalso
                           byte_size(C) =< 256 end, Consumers),
    case Valid of
        true -> ok;
        false -> error(invalid_storage_configuration)
    end.

ra_system_config(SystemName, RaDataDir) ->
    #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => RaDataDir,
        wal_data_dir => filename:join(RaDataDir, "wal"),
        wal_sync_method => datasync
    }.

valid_storage_engine() ->
    case application:get_env(imboy_journal, storage_engine, legacy) of
        legacy ->
            true;
        wal ->
            Consumers = application:get_env(
                imboy_journal, required_consumers, [<<"pg_projector">>]
            ),
            MaxPendingBytes = application:get_env(
                imboy_journal, max_pending_payload_bytes, 1073741824
            ),
            SnapshotInterval = application:get_env(
                imboy_journal, snapshot_interval, 1000
            ),
            is_integer(SnapshotInterval) andalso SnapshotInterval > 0 andalso
            is_list(Consumers) andalso Consumers =/= [] andalso
            lists:all(fun(C) -> is_binary(C) andalso byte_size(C) > 0 end, Consumers) andalso
            length(lists:usort(Consumers)) =:= length(Consumers) andalso
            is_integer(MaxPendingBytes) andalso MaxPendingBytes > 0;
        _ ->
            false
    end.

valid_config(SystemName, ClusterName, DataDir, MaxEvents, MaxPayloadBytes,
             DefaultTimeout, MaxReadPageSize) ->
    case is_atom(SystemName) andalso is_atom(ClusterName) andalso
         is_list(DataDir) andalso DataDir =/= [] andalso
         is_integer(MaxEvents) andalso MaxEvents > 0 andalso
         is_integer(MaxPayloadBytes) andalso MaxPayloadBytes > 0 andalso
         is_integer(DefaultTimeout) andalso DefaultTimeout > 0 andalso
         is_integer(MaxReadPageSize) andalso MaxReadPageSize > 0 andalso valid_storage_engine() of
        true -> ok;
        false -> {error, invalid_configuration}
    end.

valid_cluster_config(SystemName, ClusterName, DataDir, Members, SeedNode,
                     MaxEvents, MaxPayloadBytes, DefaultTimeout, MaxReadPageSize,
                     BootstrapTimeout) ->
    BaseValid =
        is_atom(SystemName) andalso is_atom(ClusterName) andalso
        is_list(DataDir) andalso DataDir =/= [] andalso
        is_integer(MaxEvents) andalso MaxEvents > 0 andalso
        is_integer(MaxPayloadBytes) andalso MaxPayloadBytes > 0 andalso
        is_integer(DefaultTimeout) andalso DefaultTimeout > 0 andalso
        is_integer(MaxReadPageSize) andalso MaxReadPageSize > 0 andalso
        is_integer(BootstrapTimeout) andalso BootstrapTimeout > 0 andalso valid_storage_engine(),
    MembersValid =
        is_list(Members) andalso length(Members) =:= 3 andalso
        lists:all(fun is_atom/1, Members) andalso
        length(lists:usort(Members)) =:= 3 andalso
        lists:member(SeedNode, Members) andalso
        lists:member(node(), Members),
    case BaseValid andalso MembersValid of
        true -> ok;
        false -> {error, invalid_cluster_configuration}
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
