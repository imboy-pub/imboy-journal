-module(imboy_journal_c2c_action).

-moduledoc """
C2C 动作通道（read/ack 与 revoke/edit）的窄传输事件派生。

窄传输的 `append_c2c_action` / `append_c2c_revoke_edit` 不携带完整事件：wire 只给
会话 proof 与标量，分区（`act:{uid}:{peer}`）、确定性事件 id
（`act:{uid}:{peer}:{action}:{target}`）、事件类型、生产者与 schema 版本全部由
本模块按 proof 身份在服务端重建；payload 里的 uid/did 必须与 proof 身份一致。
通用 `append/2` 不上 wire，因此没有其它路径能伪造 `act:` 事件。

C2C action channel (read/ack and revoke/edit) event derivation for the narrow
transport.

The transport ops `append_c2c_action` / `append_c2c_revoke_edit` do not carry a
complete event: the wire supplies only the session proof and scalars. The
partition (`act:{uid}:{peer}`), the deterministic event id
(`act:{uid}:{peer}:{action}:{target}`), the event type, producer and schema
version are all rebuilt server-side from the proof identity; the payload's
uid/did must agree with that identity. The generic `append/2` is never exposed
on the wire, so no other path can forge an `act:` event.
""".

-export([event/2]).

-define(EVENT_TYPE, <<"message.c2c.action.v1">>).
-define(SCHEMA_VERSION, 1).
-define(PRODUCER_READ_ACK, <<"c2c_action_service">>).
-define(PRODUCER_REVOKE_EDIT, <<"c2c_action_revoke_edit_service">>).
-define(DEFAULT_ENV, <<"pro">>).
-define(PROTOCOL_VERSION, 1).
%% 与后端 msg_journal_c2c_action 的批上限一致（一请求 = 一事件 = 一 CONFIRM）。
%% Mirrors the backend msg_journal_c2c_action batch cap (one request = one event).
-define(MAX_TARGETS, 200).
-define(MAX_CONTENT_BYTES, 1048576).

-spec event(map(), map()) -> {ok, map()} | {error, atom()}.
event(Proof, #{channel := read_ack} = Request) ->
    read_ack_event(Proof, Request);
event(Proof, #{channel := revoke_edit} = Request) ->
    revoke_edit_event(Proof, Request);
event(_, _) ->
    {error, invalid_c2c_action_event}.

%% ===================================================================
%% read/ack 通道（msg_journal_c2c_action）
%% ===================================================================

read_ack_event(Proof, Request) ->
    case session_identity(Proof, Request) of
        {ok, Uid, Did} ->
            Peer = maps:get(peer, Request, undefined),
            Action = maps:get(action, Request, undefined),
            Targets0 = maps:get(msg_ids, Request, undefined),
            ReadAt = maps:get(read_at, Request, undefined),
            JudgedAt = maps:get(judged_at, Request, undefined),
            Correlation = maps:get(correlation, Request, undefined),
            Env = maps:get(env, Request, undefined),
            case
                valid_peer(Peer, Uid) andalso
                    (Action =:= <<"read">> orelse Action =:= <<"ack">>) andalso
                    valid_targets(Targets0) andalso
                    valid_non_neg(ReadAt) andalso
                    valid_non_neg(JudgedAt) andalso
                    valid_bounded_binary(Correlation, 256) andalso
                    valid_identifier(Env, 64)
            of
                true ->
                    Targets = lists:usort(Targets0),
                    Partition = partition_key(Uid, Peer),
                    EventId = read_ack_event_id(Uid, Peer, Action, Targets),
                    Payload = encode_payload(#{
                        <<"env">> => Env,
                        <<"uid">> => Uid,
                        <<"did">> => Did,
                        <<"peer">> => Peer,
                        <<"action">> => Action,
                        <<"partition_key">> => Partition,
                        <<"msg_ids">> => Targets,
                        <<"read_at">> => ReadAt,
                        <<"judged_at">> => JudgedAt,
                        <<"correlation">> => Correlation
                    }),
                    {ok, event_map(EventId, Partition, ?PRODUCER_READ_ACK, Payload)};
                false ->
                    {error, invalid_c2c_action_event}
            end;
        error ->
            {error, invalid_c2c_action_event}
    end.

read_ack_event_id(Uid, Peer, Action, Targets) ->
    iolist_to_binary([
        <<"act:">>,
        integer_to_binary(Uid),
        <<":">>,
        integer_to_binary(Peer),
        <<":">>,
        Action,
        <<":">>,
        target_key(Targets)
    ]).

%% 单目标直接落 msg id；多目标取排序集合的 sha256（与后端 target_key/1 同式）。
%% A single target is the plain msg id; multiple targets hash the sorted set
%% (same formula as the backend target_key/1).
target_key([Single]) when is_binary(Single) ->
    Single;
target_key(Targets) ->
    Joined = lists:join(<<",">>, lists:sort(Targets)),
    <<"batch:", (binary:encode_hex(crypto:hash(sha256, Joined), lowercase))/binary>>.

%% ===================================================================
%% revoke/edit 通道（msg_journal_c2c_action_revoke_edit）
%% ===================================================================

revoke_edit_event(Proof, Request) ->
    case session_identity(Proof, Request) of
        {ok, Uid, Did} ->
            Peer = maps:get(peer, Request, undefined),
            Action = maps:get(action, Request, undefined),
            Target = maps:get(target_msg_id, Request, undefined),
            RequestMsgId = maps:get(request_msg_id, Request, undefined),
            Claimed = maps:get(target_created_at, Request, undefined),
            BirthMs = maps:get(birth_ms, Request, undefined),
            JudgedAt = maps:get(judged_at, Request, undefined),
            Content = maps:get(content, Request, undefined),
            case
                valid_peer(Peer, Uid) andalso
                    (Action =:= <<"revoke">> orelse Action =:= <<"edit">>) andalso
                    valid_identifier(Target, 64) andalso
                    valid_identifier(RequestMsgId, 50) andalso
                    valid_positive(Claimed) andalso
                    valid_positive(BirthMs) andalso
                    valid_positive(JudgedAt) andalso
                    valid_content(Action, Content)
            of
                true ->
                    Partition = partition_key(Uid, Peer),
                    EventId = revoke_edit_event_id(Uid, Peer, Action, Target),
                    Payload = encode_payload(#{
                        <<"env">> => ?DEFAULT_ENV,
                        <<"uid">> => Uid,
                        <<"did">> => Did,
                        <<"peer">> => Peer,
                        <<"action">> => Action,
                        <<"target_msg_id">> => Target,
                        <<"request_msg_id">> => RequestMsgId,
                        <<"target_created_at">> => Claimed,
                        <<"birth_source">> => <<"journal">>,
                        <<"birth_ms">> => BirthMs,
                        <<"content">> => Content,
                        <<"judged_at">> => JudgedAt,
                        <<"protocol_version">> => ?PROTOCOL_VERSION
                    }),
                    {ok, event_map(EventId, Partition, ?PRODUCER_REVOKE_EDIT, Payload)};
                false ->
                    {error, invalid_c2c_action_event}
            end;
        error ->
            {error, invalid_c2c_action_event}
    end.

revoke_edit_event_id(Uid, Peer, Action, Target) ->
    iolist_to_binary([
        <<"act:">>,
        integer_to_binary(Uid),
        <<":">>,
        integer_to_binary(Peer),
        <<":">>,
        Action,
        <<":">>,
        Target
    ]).

%% ===================================================================
%% 身份与事件骨架
%% ===================================================================

%% 身份只取自 proof：wire 上的 uid/did 必须与 proof 身份一致（缺省/不等即拒）。
%% Identity comes only from the proof: wire uid/did must agree with the proof
%% identity (missing or different is refused).
session_identity(#{aud := session, actor := Uid, device := Did} = Proof, Request) when
    is_integer(Uid), Uid > 0, is_binary(Did), byte_size(Did) > 0, byte_size(Did) =< 256
->
    case
        imboy_journal_lease:valid_proof(session, Proof) andalso
            maps:get(wire_uid, Request, undefined) =:= Uid andalso
            maps:get(wire_did, Request, undefined) =:= Did
    of
        true -> {ok, Uid, Did};
        false -> error
    end;
session_identity(_, _) ->
    error.

partition_key(Uid, Peer) ->
    <<"act:", (integer_to_binary(Uid))/binary, ":", (integer_to_binary(Peer))/binary>>.

event_map(EventId, Partition, Producer, Payload) ->
    #{
        event_id => EventId,
        idempotency_key => EventId,
        partition_key => Partition,
        schema_version => ?SCHEMA_VERSION,
        event_type => ?EVENT_TYPE,
        producer_id => Producer,
        payload => Payload
    }.

%% 与后端 jsone:encode(PayloadMap, [native_utf8]) 逐字节一致（OTP json 原生
%% UTF-8、map 键序同 term 序），本地与 remote 落 WAL 的事件因此完全同形。
%% Byte-identical to the backend's jsone:encode(PayloadMap, [native_utf8])
%% (OTP json emits raw UTF-8 and map key order matches term order), so local
%% and remote WAL events are the same shape.
encode_payload(Map) ->
    iolist_to_binary(json:encode(Map)).

%% ===================================================================
%% 标量校验
%% ===================================================================

valid_peer(Peer, Uid) ->
    is_integer(Peer) andalso Peer > 0 andalso Peer < (1 bsl 63) andalso Peer =/= Uid.

valid_targets(Targets) when is_list(Targets), Targets =/= [] ->
    length(Targets) =< ?MAX_TARGETS andalso
        lists:all(
            fun(Id) -> is_binary(Id) andalso byte_size(Id) > 0 andalso byte_size(Id) =< 64 end,
            Targets
        );
valid_targets(_) ->
    false.

valid_content(<<"edit">>, Content) when is_binary(Content) ->
    byte_size(Content) > 0 andalso byte_size(Content) =< ?MAX_CONTENT_BYTES;
valid_content(<<"revoke">>, Content) ->
    Content =:= <<>>;
valid_content(_, _) ->
    false.

valid_non_neg(N) ->
    is_integer(N) andalso N >= 0 andalso N < (1 bsl 63).

valid_positive(N) ->
    is_integer(N) andalso N > 0 andalso N < (1 bsl 63).

valid_bounded_binary(B, Max) ->
    is_binary(B) andalso byte_size(B) =< Max.

valid_identifier(B, Max) ->
    is_binary(B) andalso byte_size(B) > 0 andalso byte_size(B) =< Max.
