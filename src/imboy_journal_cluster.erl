-module(imboy_journal_cluster).

-include_lib("kernel/include/file.hrl").
-behaviour(gen_server).

-export([start_link/0, server_id/0, status/0, storage_engine/0, write_member_identity/1]).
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

-spec storage_engine() -> legacy | wal.
storage_engine() ->
    gen_server:call(?MODULE, storage_engine).

-spec init([]) -> {ok, map()} | {stop, term()}.
init([]) ->
    case start_configured_cluster() of
        {ok, ServerId, SystemName, DataDir, Mode, Members, SeedNode} ->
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

handle_call(server_id, _From, #{server_id := ServerId} = State) ->
    {reply, {ok, ServerId}, State};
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
            case filelib:ensure_dir(filename:join(RaDataDir, ".keep")) of
                ok ->
                    case ensure_storage_engine_marker(DataDir, RaDataDir) of
                        ok ->
                            Machine = machine_config(
                                ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize
                            ),
                            case ensure_ra_system(
                                SystemName, ra_system_config(SystemName, RaDataDir)
                            ) of
                                ok ->
                                    start_single_cluster(SystemName, ClusterName, Machine, DataDir);
                                {error, _} = Error ->
                                    Error
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                {error, Reason} ->
                    {error, {data_dir_unavailable, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

start_single_cluster(SystemName, ClusterName, Machine, DataDir) ->
    ServerId = {ClusterName, node()},
    case ra:start_or_restart_cluster(SystemName, ClusterName, Machine, [ServerId]) of
        {ok, [ServerId], []} ->
            {ok, ServerId, SystemName, DataDir, single, [node()], node()};
        {ok, Started, NotStarted} ->
            {error, {single_node_cluster_incomplete, Started, NotStarted}};
        {error, Reason} ->
            {error, {ra_cluster_start_failed, Reason}}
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
            case filelib:ensure_dir(filename:join(RaDataDir, ".keep")) of
                ok ->
                    case ensure_storage_engine_marker(DataDir, RaDataDir) of
                        ok ->
                            Machine = machine_config(
                                ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize
                            ),
                            case ensure_ra_system(
                                SystemName, ra_system_config(SystemName, RaDataDir)
                            ) of
                                ok ->
                                    start_cluster_member(
                                        SystemName, ClusterName, Machine, DataDir,
                                        Members, SeedNode, BootstrapTimeout
                                    );
                                {error, _} = Error ->
                                    Error
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                {error, Reason} ->
                    {error, {data_dir_unavailable, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

start_cluster_member(SystemName, ClusterName, Machine, DataDir, Members, SeedNode,
                     BootstrapTimeout) ->
    ServerId = {ClusterName, node()},
    ServerIds = [{ClusterName, SeedNode} |
                 [{ClusterName, N} || N <- lists:delete(SeedNode, Members)]],
    case node() =:= SeedNode of
        false ->
            %% Non-seed nodes start their local Ra system first. On a fresh
            %% node the seed will start all initial members. On a restarted
            %% node, explicitly restart the previously persisted Ra server;
            %% starting the OTP application alone does not recreate it.
            case ra:restart_server(SystemName, ServerId) of
                ok ->
                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                {error, not_found} ->
                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                {error, name_not_registered} ->
                    restore_member_from_identity(
                        SystemName, ClusterName, ServerId, Machine, ServerIds,
                        DataDir, Members, SeedNode
                    );
                {error, Reason} ->
                    {error, {ra_member_restart_failed, ServerId, Reason}}
            end;
        true ->
            case ra:members(ServerId) of
                {ok, _ExistingMembers, _Leader} ->
                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                _ ->
                    case wait_for_member_systems(SystemName, Members, BootstrapTimeout) of
                        ok ->
                            case ensure_cluster_mesh(Members, BootstrapTimeout) of
                                ok ->
                                    case ra:start_or_restart_cluster(SystemName, ClusterName, Machine, ServerIds) of
                                        {ok, Started, _NotStarted} when length(Started) >= 2 ->
                                            case persist_member_identities(SystemName, ClusterName, ServerIds, Members) of
                                                ok ->
                                                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                                                {error, _} = IdentityError ->
                                                    IdentityError
                                            end;
                                        {ok, Started, NotStarted} ->
                                            {error, {cluster_quorum_not_started, Started, NotStarted}};
                                        {error, Reason} ->
                                            {error, {ra_cluster_start_failed, Reason}}
                                    end;
                                {error, _} = Error ->
                                    Error
                            end;
                        {error, _} = Error ->
                            Error
                    end
            end
    end.

restore_member_from_identity(SystemName, ClusterName, ServerId, Machine,
                               ServerIds, DataDir, Members, SeedNode) ->
    IdentityPath = member_identity_path(DataDir, ClusterName),
    case file:read_file(IdentityPath) of
        {ok, Bin} ->
            try binary_to_term(Bin, [safe]) of
                #{system := SystemName, cluster := ClusterName,
                  server_id := ServerId, uid := Uid,
                  members := Members, schema_version := 1} when is_binary(Uid) ->
                    Config = #{
                        id => ServerId,
                        uid => Uid,
                        cluster_name => ClusterName,
                        log_init_args => #{uid => Uid},
                        initial_members => ServerIds,
                        machine => Machine
                    },
                    case ra:start_server(SystemName, Config) of
                        {ok, _Pid} ->
                            {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                        {error, Reason} ->
                            {error, {ra_member_identity_restore_failed, ServerId, Reason}}
                    end;
                _ ->
                    {error, {ra_member_identity_mismatch, ServerId}}
            catch
                error:Reason ->
                    {error, {ra_member_identity_corrupt, IdentityPath, Reason}}
            end;
        {error, enoent} ->
            case has_existing_ra_data(filename:join(DataDir, "ra")) of
                true ->
                    {error, {ra_member_identity_missing_with_existing_data, ServerId}};
                false ->
                    %% Fresh member: the seed creates the initial cluster and
                    %% persists the generated UID for this member.
                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode}
            end;
        {error, Reason} ->
            {error, {ra_member_identity_read_failed, IdentityPath, Reason}}
    end.

persist_member_identities(SystemName, ClusterName, ServerIds, Members) ->
    lists:foldl(
        fun({MemberClusterName, MemberNode}, ok) when MemberClusterName =:= ClusterName ->
            case rpc:call(MemberNode, ra_directory, uid_of, [SystemName, {ClusterName, MemberNode}], 5000) of
                Uid when is_binary(Uid) ->
                    Identity = #{
                        schema_version => 1,
                        system => SystemName,
                        cluster => ClusterName,
                        server_id => {ClusterName, MemberNode},
                        uid => Uid,
                        members => Members
                    },
                    case rpc:call(MemberNode, ?MODULE, write_member_identity,
                                  [Identity], 5000) of
                        ok -> ok;
                        Other -> {error, {member_identity_persist_failed, MemberNode, Other}}
                    end;
                Other ->
                    {error, {member_uid_lookup_failed, MemberNode, Other}}
            end;
           (_Member, Error) ->
            Error
        end,
        ok,
        ServerIds
    ).

write_member_identity(Identity) ->
    DataDir = application:get_env(imboy_journal, data_dir, "data/imboy_journal"),
    ClusterName = application:get_env(imboy_journal, cluster_name, imboy_journal),
    Path = member_identity_path(filename:absname(DataDir), ClusterName),
    ok = filelib:ensure_dir(Path),
    TempPath = Path ++ ".tmp",
    Bin = term_to_binary(Identity, [compressed]),
    case file:write_file(TempPath, Bin, [raw, binary]) of
        ok ->
            case file:open(TempPath, [read, write, raw, binary]) of
                {ok, IoDevice} ->
                    SyncResult = file:sync(IoDevice),
                    _ = file:close(IoDevice),
                    case SyncResult of
                        ok -> file:rename(TempPath, Path);
                        {error, Reason} -> {error, {identity_sync_failed, Reason}}
                    end;
                {error, Reason} ->
                    {error, {identity_open_failed, Reason}}
            end;
        {error, Reason} ->
            {error, {identity_write_failed, Reason}}
    end.

member_identity_path(DataDir, ClusterName) ->
    filename:join([DataDir, "identity", atom_to_list(ClusterName) ++ ".term"]).

has_existing_ra_data(RaDataDir) ->
    %% ra_system:start/1 creates directory scaffolding on a fresh node.
    %% Directory existence alone is not evidence of a persisted Ra member.
    %% Treat only non-empty files under the WAL directory as existing log data.
    WalDir = filename:join(RaDataDir, "wal"),
    has_nonempty_file(WalDir).

has_nonempty_file(Path) ->
    case file:list_dir(Path) of
        {ok, Entries} ->
            lists:any(
                fun(Entry) ->
                    EntryPath = filename:join(Path, Entry),
                    case filelib:is_dir(EntryPath) of
                        true -> has_nonempty_file(EntryPath);
                        false ->
                            case file:read_file_info(EntryPath) of
                                {ok, #file_info{type = regular, size = Size}} -> Size > 0;
                                _ -> false
                            end
                    end
                end,
                Entries
            );
        _ ->
            false
    end.

wait_for_member_systems(SystemName, Members, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_systems_until(SystemName, Members, Deadline).

wait_for_member_systems_until(SystemName, Members, Deadline) ->
    Ready = lists:all(
        fun(MemberNode) ->
            case rpc:call(MemberNode, ra_system, fetch, [SystemName], 500) of
                System when is_map(System) -> member_storage_config_matches(MemberNode);
                _ -> false
            end
        end,
        Members
    ),
    case Ready of
        true ->
            ok;
        false ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining > 0 of
                true ->
                    timer:sleep(erlang:min(500, Remaining)),
                    wait_for_member_systems_until(SystemName, Members, Deadline);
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

member_storage_config_matches(MemberNode) ->
    LocalEngine = application:get_env(imboy_journal, storage_engine, legacy),
    RemoteEngine = rpc:call(
        MemberNode, application, get_env, [imboy_journal, storage_engine, legacy], 500
    ),
    case RemoteEngine =:= LocalEngine of
        false ->
            false;
        true when LocalEngine =:= legacy ->
            true;
        true ->
            LocalConsumers = application:get_env(
                imboy_journal, required_consumers, [<<"pg_projector">>]
            ),
            LocalMaxPending = application:get_env(
                imboy_journal, max_pending_payload_bytes, 1073741824
            ),
            RemoteConsumers = rpc:call(
                MemberNode, application, get_env,
                [imboy_journal, required_consumers, [<<"pg_projector">>]], 500
            ),
            RemoteMaxPending = rpc:call(
                MemberNode, application, get_env,
                [imboy_journal, max_pending_payload_bytes, 1073741824], 500
            ),
            RemoteConsumers =:= LocalConsumers andalso RemoteMaxPending =:= LocalMaxPending
    end.

machine_config(ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize) ->
    Common = #{
        name => ClusterName,
        max_events => MaxEvents,
        max_payload_bytes => MaxPayloadBytes,
        max_read_page_size => MaxReadPageSize
    },
    case application:get_env(imboy_journal, storage_engine, legacy) of
        legacy ->
            {module, imboy_journal_machine, Common};
        wal ->
            RequiredConsumers = application:get_env(
                imboy_journal, required_consumers, [<<"pg_projector">>]
            ),
            MaxPendingBytes = application:get_env(
                imboy_journal, max_pending_payload_bytes, 1073741824
            ),
            SnapshotInterval = application:get_env(
                imboy_journal, snapshot_interval, 1000
            ),
            {module, imboy_journal_wal_machine,
             Common#{
                 required_consumers => RequiredConsumers,
                 max_pending_payload_bytes => MaxPendingBytes,
                 snapshot_interval => SnapshotInterval
             }}
    end.

ra_system_config(SystemName, RaDataDir) ->
    #{
        name => SystemName,
        names => ra_system:derive_names(SystemName),
        data_dir => RaDataDir,
        wal_data_dir => filename:join(RaDataDir, "wal"),
        wal_sync_method => datasync
    }.

valid_config(SystemName, ClusterName, DataDir, MaxEvents, MaxPayloadBytes,
             DefaultTimeout, MaxReadPageSize) ->
    case is_atom(SystemName) andalso is_atom(ClusterName) andalso
         is_list(DataDir) andalso DataDir =/= [] andalso
         is_integer(MaxEvents) andalso MaxEvents > 0 andalso
         is_integer(MaxPayloadBytes) andalso MaxPayloadBytes > 0 andalso
         is_integer(DefaultTimeout) andalso DefaultTimeout > 0 andalso
         is_integer(MaxReadPageSize) andalso MaxReadPageSize > 0 andalso
         valid_storage_engine() of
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
        valid_storage_engine() andalso
        is_integer(BootstrapTimeout) andalso BootstrapTimeout > 0,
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

ensure_storage_engine_marker(DataDir, RaDataDir) ->
    Marker = filename:join(DataDir, ".imboy_journal_storage_engine"),
    Engine = application:get_env(imboy_journal, storage_engine, legacy),
    Expected = atom_to_binary(Engine, utf8),
    case file:read_file(Marker) of
        {ok, Expected} ->
            ok;
        {ok, Actual} ->
            {error, {storage_engine_mismatch, Actual, Expected}};
        {error, enoent} ->
            maybe_create_storage_engine_marker(Marker, RaDataDir, Engine, Expected);
        {error, Reason} ->
            {error, {storage_engine_marker_read_failed, Reason}}
    end.

maybe_create_storage_engine_marker(Marker, _RaDataDir, legacy, Expected) ->
    write_storage_engine_marker(Marker, Expected);
maybe_create_storage_engine_marker(Marker, RaDataDir, wal, Expected) ->
    case file:list_dir(RaDataDir) of
        {ok, []} ->
            write_storage_engine_marker(Marker, Expected);
        {ok, ExistingFiles} ->
            {error, {wal_engine_requires_empty_data_dir, ExistingFiles}};
        {error, enoent} ->
            write_storage_engine_marker(Marker, Expected);
        {error, Reason} ->
            {error, {ra_data_dir_inspection_failed, Reason}}
    end.

write_storage_engine_marker(Marker, Expected) ->
    case file:write_file(Marker, Expected, [exclusive]) of
        ok ->
            ok;
        {error, eexist} ->
            case file:read_file(Marker) of
                {ok, Expected} -> ok;
                {ok, Actual} -> {error, {storage_engine_mismatch, Actual, Expected}};
                {error, Reason} -> {error, {storage_engine_marker_read_failed, Reason}}
            end;
        {error, Reason} ->
            {error, {storage_engine_marker_write_failed, Reason}}
    end.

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
