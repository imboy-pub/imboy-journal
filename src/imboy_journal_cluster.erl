-module(imboy_journal_cluster).
-behaviour(gen_server).

-export([start_link/0, server_id/0, status/0, admission_ready/1, sync_identity/2,
         activate_member/2, bootstrap_store_is_new/2, bootstrap_config/2,
         ensure_cluster_mesh/2]).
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
                seed_node => SeedNode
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
handle_call(status, _From, #{server_id := ServerId, system_name := SystemName,
                             data_dir := DataDir, mode := Mode,
                             members := Members, seed_node := SeedNode} = State) ->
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
                        seed_node => SeedNode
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

terminate(_Reason, #{server_id := {ClusterName, _Node}, system_name := SystemName}) ->
    %% Ra owns its own supervised system and durable files. Do not delete or
    %% recreate that system when this adapter process is restarted.
    %% A bootstrap offer is only valid while this adapter runs.
    persistent_term:erase({?MODULE, bootstrap_config, SystemName, ClusterName}),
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
            case {bootstrap_store_is_new(SystemName, ClusterName),
                  application:get_env(imboy_journal, cluster_allow_bootstrap, false)} of
                {false, _} ->
                    {error, existing_store_missing_identity};
                {true, true} ->
                    %% Ra persists the seed's configuration on every member, so each
                    %% member publishes the cluster it is willing to become. The seed
                    %% only bootstraps once every member publishes the same one.
                    {module, MachineModule, _} = Machine,
                    BootstrapConfig = {SeedNode, lists:sort(Members), Machine,
                                       MachineModule:version()},
                    persistent_term:put(
                        {?MODULE, bootstrap_config, SystemName, ClusterName},
                        BootstrapConfig
                    ),
                    Result =
                        case node() =:= SeedNode of
                            true ->
                                bootstrap_seed(SystemName, ClusterName, Machine, ServerIds,
                                               Members, BootstrapConfig, BootstrapTimeout);
                            false ->
                                %% A new non-seed makes its system available to bootstrap.
                                ok
                        end,
                    case Result of
                        ok ->
                            {ok, ServerId, SystemName, DataDir, cluster, Members, SeedNode};
                        Error ->
                            persistent_term:erase(
                                {?MODULE, bootstrap_config, SystemName, ClusterName}
                            ),
                            Error
                    end;
                _ ->
                    {error, cluster_bootstrap_not_authorized}
            end
    end.

bootstrap_seed(SystemName, ClusterName, Machine, ServerIds, Members, BootstrapConfig,
               Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    case await_bootstrap_offers(SystemName, ClusterName, Members, BootstrapConfig, Deadline) of
        ok ->
            case ensure_cluster_mesh(Members, remaining(Deadline)) of
                ok ->
                    Configs = new_server_configs(ClusterName, Machine, ServerIds),
                    case ra:start_cluster(SystemName, Configs, Timeout) of
                        {ok, Started, _NotStarted} when length(Started) >= 2 ->
                            sync_and_activate(SystemName, ClusterName, Started);
                        Other ->
                            {error, {cluster_bootstrap_failed, Other}}
                    end;
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

%% Every member must publish the same bootstrap configuration. Ra persists the
%% seed's configuration on all of them, so a member configured differently would
%% hold a store that disagrees with its own configuration forever.
await_bootstrap_offers(SystemName, ClusterName, Members, BootstrapConfig, Deadline) ->
    Offers = [{Node, bootstrap_offer(SystemName, ClusterName, Node, BootstrapConfig)}
              || Node <- Members],
    case [Error || {_, {error, _} = Error} <- Offers] of
        [Error | _] ->
            Error;
        [] ->
            case [Node || {Node, pending} <- Offers] of
                [] ->
                    ok;
                Pending ->
                    Remaining = remaining(Deadline),
                    case Remaining > 0 of
                        true ->
                            timer:sleep(erlang:min(250, Remaining)),
                            await_bootstrap_offers(
                                SystemName, ClusterName, Members, BootstrapConfig, Deadline
                            );
                        false ->
                            {error, {cluster_members_not_ready, Pending}}
                    end
            end
    end.

%% A member that is still starting stays pending. One whose adapter has left
%% after starting its Ra system declined bootstrap or failed on its own. Any RPC
%% failure keeps waiting: a timeout is deliberately not a match.
bootstrap_offer(SystemName, ClusterName, Node, BootstrapConfig) ->
    System = rpc:call(Node, ra_system, fetch, [SystemName], 1000),
    Uid = rpc:call(Node, ra_directory, uid_of, [SystemName, ClusterName], 1000),
    Offer = rpc:call(Node, ?MODULE, bootstrap_config, [SystemName, ClusterName], 1000),
    Adapter = rpc:call(Node, erlang, whereis, [?MODULE], 1000),
    case {Uid, Offer, Adapter, System} of
        {_, BootstrapConfig, _, _} ->
            ok;
        {Persisted, _, _, _} when is_binary(Persisted) ->
            %% A persisted member never bootstraps again.
            {error, existing_cluster_requires_member_recovery};
        {_, {_, _, _, _}, _, _} ->
            %% Another seed, voter set, machine configuration or machine version.
            {error, {cluster_bootstrap_config_mismatch, Node}};
        {_, _, Pid, _} when is_pid(Pid) ->
            pending;
        {_, _, undefined, Running} when is_map(Running) ->
            {error, {cluster_bootstrap_declined, Node}};
        _ ->
            pending
    end.

remaining(Deadline) ->
    erlang:max(0, Deadline - erlang:monotonic_time(millisecond)).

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
            {error, enoent} -> fresh_member(Dir, ClusterName);
            {ok, []} -> fresh_member(Dir, ClusterName);
            {ok, _Files} ->
                %% Ra system scaffolding on a node that never became a member,
                %% for example after an interrupted bootstrap, is still a fresh
                %% store. Only a persisted member directory is existing data.
                case member_directory_present(Dir) of
                    false ->
                        fresh_member(Dir, ClusterName);
                    true ->
                        case existing_store_identity(SystemName, ClusterName, Dir, Machine, Members) of
                            ok -> {ok, false};
                            Error -> Error
                        end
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

%% Ra stores each member's durable state under <Ra data dir>/<uid>/. On a fresh
%% node ra_system:start/1 only creates shared scaffolding (names.dets, meta.dets,
%% wal/), which is not evidence that a member ever existed.
member_directory_present(Dir) ->
    {ok, Entries} = file:list_dir(Dir),
    lists:any(fun(Entry) ->
                 Entry =/= "wal" andalso filelib:is_dir(filename:join(Dir, Entry))
              end, Entries).

existing_store_identity(SystemName, ClusterName, Dir, Machine, Members) ->
    case ra_system:fetch(SystemName) of
        #{data_dir := Dir} ->
            existing_uid(SystemName, ra_directory:uid_of(SystemName, ClusterName), Dir, ClusterName,
                         Machine, Members);
        undefined ->
            Name = imboy_journal_identity_probe,
            File = filename:join(Dir, "names.dets"),
            case dets:open_file(Name, [{file, File}, {access, read}, {repair, false}]) of
                {ok, Name} ->
                    try
                        case dets:lookup(Name, ClusterName) of
                            [{ClusterName, Uid}] ->
                                existing_uid(SystemName, Uid, Dir, ClusterName, Machine, Members);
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

existing_uid(SystemName, Uid, Dir, ClusterName, Machine, Members)
  when is_binary(Uid), byte_size(Uid) > 0 ->
    Expected = member_identity(SystemName, ClusterName, Uid, Members),
    Member = binary_to_list(Uid),
    {ok, Files} = file:list_dir(Dir),
    case [F || F <- Files, F =/= "wal", filelib:is_dir(filename:join(Dir, F))] of
        [Member] ->
            case verify_persisted_member_config(filename:join(Dir, Member), ClusterName,
                                                Uid, Machine, Members) of
                ok -> check_identity(member_identity_path(filename:dirname(Dir), ClusterName), Expected);
                Error -> Error
            end;
        _ -> {error, {ra_member_config_mismatch, {ClusterName, node()}}}
    end;
existing_uid(_SystemName, _Uid, _Dir, _ClusterName, _Machine, _Members) ->
    {error, existing_store_missing_identity}.

%% The persisted Ra member config binds this store to its node, voter set and
%% retention policy. Ra restores state from snapshots, so a changed policy would
%% otherwise be ignored silently on this node alone.
verify_persisted_member_config(MemberDir, ClusterName, Uid,
                               {module, Module, Config}, Members) ->
    ServerId = {ClusterName, node()},
    Voters = lists:sort([{ClusterName, N} || N <- Members]),
    Persisted =
        try ra_log:read_config(MemberDir)
        catch _:Caught -> {error, {unreadable, Caught}}
        end,
    case Persisted of
        {ok, #{id := ServerId, cluster_name := ClusterName, uid := Uid,
               initial_members := Ids,
               machine := {module, Module, Stored}}} ->
            case lists:sort(Ids) =:= Voters andalso
                 retention_policy(Stored) =:= retention_policy(Config) andalso
                 maps:find(projection_deadline, Stored) =:= maps:find(projection_deadline, Config) andalso
                 maps:find(projection_authority, Stored) =:= maps:find(projection_authority, Config) of
                true -> ok;
                false -> {error, {ra_member_config_mismatch, ServerId}}
            end;
        {error, Reason} ->
            {error, {ra_member_config_unreadable, ServerId, Reason}};
        _ ->
            {error, {ra_member_config_mismatch, ServerId}}
    end.

-define(RETENTION_KEYS, [required_consumers, max_pending_payload_bytes, snapshot_interval]).

retention_policy(Config) ->
    Policy = maps:with(?RETENTION_KEYS, Config),
    Consumers = maps:get(required_consumers, Policy, []),
    %% Consumer order has no meaning; the set does.
    Policy#{required_consumers => lists:usort(Consumers)}.

fresh_member(Dir, ClusterName) ->
    case file:read_link_info(member_identity_path(filename:dirname(Dir), ClusterName)) of
        {error, enoent} -> {ok, true};
        _ -> {error, existing_store_missing_identity}
    end.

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

prepare_ra_system(SystemName, ClusterName, RaDataDir, Machine, Members) ->
    case ensure_storage_format_marker(filename:dirname(RaDataDir), RaDataDir) of
        ok ->
            prepare_ra_system_after_format_check(
                SystemName, ClusterName, RaDataDir, Machine, Members
            );
        Error -> Error
    end.

prepare_ra_system_after_format_check(SystemName, ClusterName, RaDataDir, Machine, Members) ->
    case record_store_state(SystemName, ClusterName, RaDataDir, Machine, Members) of
        ok ->
            case filelib:ensure_dir(filename:join(RaDataDir, ".keep")) of
                ok -> ensure_ra_system(SystemName, ra_system_config(SystemName, RaDataDir));
                {error, Reason} -> {error, {data_dir_unavailable, Reason}}
            end;
        Error -> Error
    end.

%% Ra needs every member to reach every other member directly. Automatic
%% connections link the seed to each member but not the members to each other,
%% and global disconnects such a topology as overlapping partitions.
-spec ensure_cluster_mesh([node()], non_neg_integer()) -> ok | {error, term()}.
ensure_cluster_mesh(Members, Timeout) ->
    ensure_cluster_mesh_until(Members, erlang:monotonic_time(millisecond) + Timeout).

ensure_cluster_mesh_until(Members, Deadline) ->
    Connected =
        lists:all(
            fun(NodeA) ->
                lists:all(
                    fun(NodeB) ->
                        NodeA =:= NodeB orelse
                            rpc:call(NodeA, net_kernel, connect_node, [NodeB], 1000) =:= true
                    end,
                    Members
                )
            end,
            Members
        ),
    case Connected of
        true ->
            %% Settle global names on every member before Ra forms the cluster.
            lists:foreach(
                fun(Node) -> _ = rpc:call(Node, global, sync, [], 2000) end,
                Members
            ),
            ok;
        false ->
            Remaining = remaining(Deadline),
            case Remaining > 0 of
                true ->
                    timer:sleep(erlang:min(250, Remaining)),
                    ensure_cluster_mesh_until(Members, Deadline);
                false ->
                    {error, {cluster_distribution_mesh_incomplete, Members}}
            end
    end.

ensure_storage_format_marker(DataDir, RaDataDir) ->
    ok = filelib:ensure_dir(filename:join(DataDir, ".keep")),
    Marker = filename:join(DataDir, ".imboy_journal_storage_format"),
    Expected = <<"wal-v1">>,
    OldMarker = filename:join(DataDir, ".imboy_journal_storage_engine"),
    case file:read_file(Marker) of
        {ok, Expected} -> ok;
        {ok, Actual} -> {error, {storage_format_mismatch, Actual, Expected}};
        {error, enoent} ->
            case file:read_file(OldMarker) of
                {ok, <<"wal">>} -> write_storage_format_marker(Marker, Expected);
                {ok, OtherEngine} -> {error, {unsupported_previous_storage_engine, OtherEngine}};
                {error, enoent} ->
                    case file:list_dir(RaDataDir) of
                        {ok, []} -> write_storage_format_marker(Marker, Expected);
                        {error, enoent} -> write_storage_format_marker(Marker, Expected);
                        {ok, [_ | _]} -> {error, unmarked_existing_store_requires_migration};
                        {error, Reason} -> {error, {ra_data_dir_inspection_failed, Reason}}
                    end;
                {error, Reason} -> {error, {previous_storage_marker_read_failed, Reason}}
            end;
        {error, Reason} -> {error, {storage_format_marker_read_failed, Reason}}
    end.

write_storage_format_marker(Marker, Expected) ->
    case file:write_file(Marker, Expected, [exclusive]) of
        ok -> ok;
        {error, eexist} ->
            case file:read_file(Marker) of
                {ok, Expected} -> ok;
                {ok, Actual} -> {error, {storage_format_mismatch, Actual, Expected}};
                {error, Reason} -> {error, {storage_format_marker_read_failed, Reason}}
            end;
        {error, Reason} -> {error, {storage_format_marker_write_failed, Reason}}
    end.

machine_config(ClusterName, MaxEvents, MaxPayloadBytes, MaxReadPageSize) ->
    Consumers = application:get_env(imboy_journal, required_consumers, [<<"pg_projector">>]),
    PendingBytes = application:get_env(imboy_journal, max_pending_payload_bytes, 1073741824),
    SnapshotInterval = application:get_env(imboy_journal, snapshot_interval, 1000),
    MaxDedupEntries = application:get_env(imboy_journal, max_dedup_entries, 1000000),
    MaxPartitions = application:get_env(imboy_journal, max_partitions, 100000),
    ValidConsumers = is_list(Consumers) andalso Consumers =/= [] andalso
        length(Consumers) =< 32 andalso
        length(lists:usort(Consumers)) =:= length(Consumers) andalso
        lists:all(fun(C) -> is_binary(C) andalso byte_size(C) > 0 andalso
                           byte_size(C) =< 256 end, Consumers),
    ValidLimits = is_integer(PendingBytes) andalso PendingBytes > 0 andalso
        is_integer(SnapshotInterval) andalso SnapshotInterval > 0 andalso
        is_integer(MaxDedupEntries) andalso MaxDedupEntries > 0 andalso
        is_integer(MaxPartitions) andalso MaxPartitions > 0,
    case ValidConsumers andalso ValidLimits of
        true ->
            Config = #{name => ClusterName, max_events => MaxEvents,
               max_payload_bytes => MaxPayloadBytes, max_read_page_size => MaxReadPageSize,
               required_consumers => Consumers,
               max_pending_payload_bytes => PendingBytes,
               snapshot_interval => SnapshotInterval,
               max_dedup_entries => MaxDedupEntries,
               max_partitions => MaxPartitions},
            projection_machine(application:get_env(imboy_journal, projection_authority), Config);
        false ->
            error(invalid_wal_configuration)
    end.

%% The public trust root selects a distinct Ra module for fresh R2 stores.
%% Persisted module and authority are checked before any member can restart.
projection_machine(undefined, Config) ->
    case application:get_env(imboy_journal, projection_deadline) of
        undefined -> {module, imboy_journal_wal_machine, Config};
        _ -> error(missing_projection_authority)
    end;
projection_machine({ok, {{D,T,L},Public}=Root}, Config)
  when is_binary(Public), byte_size(Public) =:= 32 ->
    case lists:all(fun(B) -> is_binary(B) andalso byte_size(B)>0 andalso
                             byte_size(B)=<128 end, [D,T,L]) of
        true ->
            Bound = Config#{projection_authority => Root},
            case application:get_env(imboy_journal, projection_deadline) of
                undefined -> {module, imboy_journal_decision_machine, Bound};
                {ok,true} -> {module, imboy_journal_decision_machine, Bound#{projection_deadline => true}};
                _ -> error(invalid_projection_deadline)
            end;
        false -> error(invalid_projection_authority)
    end;
projection_machine(_, _) ->
    error(invalid_projection_authority).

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
