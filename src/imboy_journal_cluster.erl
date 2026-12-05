-module(imboy_journal_cluster).
-behaviour(gen_server).

-export([start_link/0, server_id/0, status/0, storage_engine/0, admission_ready/1, sync_identity/2,
         activate_member/2, bootstrap_store_is_new/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-type server_id() :: {atom(), node()}.

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec server_id() -> {ok, server_id()} | {error, term()}.
server_id() ->
    gen_server:call(?MODULE, server_id).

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
            case ra_directory:uid_of(SystemName, ClusterName) of
                Uid when is_binary(Uid) ->
                    ok = sync_identity(SystemName, ClusterName),
                    ok = activate_member(SystemName, ClusterName);
                undefined -> ok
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

terminate(_Reason, #{server_id := {ClusterName, _Node}}) ->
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
            case prepare_ra_system(SystemName, ClusterName, RaDataDir) of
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
            case prepare_ra_system(SystemName, ClusterName, RaDataDir) of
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
            case {bootstrap_store_is_new(SystemName, ClusterName),
                  application:get_env(imboy_journal, cluster_allow_bootstrap, false),
                  node() =:= SeedNode} of
                {false, _, _} ->
                    {error, existing_store_missing_identity};
                {true, true, false} ->
                    %% A new non-seed makes its system available to bootstrap.
                    {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                {true, true, true} ->
                    case wait_for_member_systems(SystemName, Members, BootstrapTimeout) of
                        ok ->
                            case members_are_new(SystemName, ClusterName, Members) of
                                true ->
                                    Configs = new_server_configs(ClusterName, Machine, ServerIds),
                                    case ra:start_cluster(SystemName, Configs, BootstrapTimeout) of
                                        {ok, Started, _NotStarted} when length(Started) >= 2 ->
                                            case sync_and_activate(SystemName, ClusterName, Started) of
                                                ok -> {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                                                Error -> Error
                                            end;
                                        Other -> {error, {cluster_bootstrap_failed, Other}}
                                    end;
                                false ->
                                    {error, existing_cluster_requires_member_recovery}
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                _ ->
                    {error, cluster_bootstrap_not_authorized}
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
            dets:sync(Directory);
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

record_store_state(SystemName, ClusterName, Dir) ->
    %% Refuse missing identity BEFORE starting Ra: its WAL recovery skips
    %% records for unregistered UIDs, so a refusal after startup is too late.
    %% Opening existing DETS read-only with repair disabled preserves evidence.
    persistent_term:put({?MODULE, new_store, SystemName, ClusterName}, false),
    Owner = self(),
    Tag = make_ref(),
    {Pid, Ref} = spawn_monitor(fun() ->
        Result = case file:list_dir(Dir) of
            {error, enoent} -> {ok, true};
            {ok, []} -> {ok, true};
            {ok, _Files} ->
                case existing_store_identity(SystemName, ClusterName, Dir) of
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

existing_store_identity(SystemName, ClusterName, Dir) ->
    case ra_system:fetch(SystemName) of
        #{data_dir := Dir} ->
            validate_existing_uid(ra_directory:uid_of(SystemName, ClusterName));
        undefined ->
            Name = imboy_journal_identity_probe,
            File = filename:join(Dir, "names.dets"),
            case dets:open_file(Name, [{file, File}, {access, read}, {repair, false}]) of
                {ok, Name} ->
                    try
                        case dets:lookup(Name, ClusterName) of
                            [{ClusterName, Uid}] -> validate_existing_uid(Uid);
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

validate_existing_uid(Uid) when is_binary(Uid), byte_size(Uid) > 0 -> ok;
validate_existing_uid(_) -> {error, existing_store_missing_identity}.

prepare_ra_system(SystemName, ClusterName, RaDataDir) ->
    case ensure_storage_engine_marker(filename:dirname(RaDataDir), RaDataDir) of
        ok -> prepare_ra_system_after_engine_check(SystemName, ClusterName, RaDataDir);
        Error -> Error
    end.

prepare_ra_system_after_engine_check(SystemName, ClusterName, RaDataDir) ->
    case record_store_state(SystemName, ClusterName, RaDataDir) of
        ok ->
            case filelib:ensure_dir(filename:join(RaDataDir, ".keep")) of
                ok -> ensure_ra_system(SystemName, ra_system_config(SystemName, RaDataDir));
                {error, Reason} -> {error, {data_dir_unavailable, Reason}}
            end;
        Error -> Error
    end.

members_are_new(SystemName, ClusterName, Members) ->
    lists:all(
        fun(MemberNode) ->
            %% A timeout or an existing UID is deliberately not 'new'.
            rpc:call(MemberNode, ra_directory, uid_of,
                     [SystemName, ClusterName], 1000) =:= undefined andalso
            rpc:call(MemberNode, ?MODULE, bootstrap_store_is_new,
                     [SystemName, ClusterName], 1000) =:= true
        end, Members).

wait_for_member_systems(SystemName, Members, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    wait_for_member_systems_until(SystemName, Members, Deadline).

wait_for_member_systems_until(SystemName, Members, Deadline) ->
    Ready = lists:all(
        fun(MemberNode) ->
            case rpc:call(MemberNode, ra_system, fetch, [SystemName], 500) of
                System when is_map(System) -> true;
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

ensure_storage_engine_marker(DataDir, RaDataDir) ->
    ok = filelib:ensure_dir(filename:join(DataDir, ".keep")),
    Marker = filename:join(DataDir, ".imboy_journal_storage_engine"),
    Engine = application:get_env(imboy_journal, storage_engine, legacy),
    Expected = atom_to_binary(Engine, utf8),
    case file:read_file(Marker) of
        {ok, Expected} -> ok;
        {ok, Actual} -> {error, {storage_engine_mismatch, Actual, Expected}};
        {error, enoent} ->
            case {Engine, file:list_dir(RaDataDir)} of
                {wal, {ok, [_|_]}} -> {error, wal_engine_requires_empty_data_dir};
                {wal, {error, enoent}} -> write_storage_engine_marker(Marker, Expected);
                {wal, {ok, []}} -> write_storage_engine_marker(Marker, Expected);
                {legacy, _} -> write_storage_engine_marker(Marker, Expected);
                {_, {error, Reason}} -> {error, {ra_data_dir_inspection_failed, Reason}}
            end;
        {error, Reason} -> {error, {storage_engine_marker_read_failed, Reason}}
    end.

write_storage_engine_marker(Marker, Expected) ->
    case file:write_file(Marker, Expected, [exclusive]) of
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
