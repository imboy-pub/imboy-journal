-module(imboy_journal_fenced_append).
-moduledoc "Append opaque Backend events with an atomic lease, revision and partition-head precondition.".
-export([event/2, partition/2, authorize/5, matches/3, check_head/3, reserved/1, verify/6, receipt/5, valid_receipt/1, authorize_cs_replay/4, authorize_cs_response/4, cs_event/2, cs_identity/3, valid_cs_scope/1, cs_receipt/5, cs_existing/3, cs_widget_existing/4, enterprise_channel/4, channel_audience/3, invalidate_audience/4]).

-define(TYPE, <<"event.fenced.v1">>).
-define(MAX_INT, 16#7fffffffffffffff).

%% ADR-0006 1.7: an optional `request_time_ms` in the request travels into the
%% event, so it takes part in the fingerprint and a retry has to repeat it.
event(#{scope := Scope, request_id := Request, payload := Payload} = RequestMap,
      #{tenant := Tenant, actor := Actor})
    when is_binary(Scope), byte_size(Scope) > 0, byte_size(Scope) =< 128,
         is_integer(Actor), Actor > 0, Actor =< ?MAX_INT,
         is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_binary(Request), byte_size(Request) > 0, byte_size(Request) =< 40,
         is_binary(Payload), byte_size(Payload) > 0 ->
    Id = <<"fenced-event:", (digest({Tenant, Scope, Actor, Request}))/binary>>,
    Partition = partition(Tenant, Scope),
    {ok, maps:merge(#{event_id => Id, idempotency_key => Id, partition_key => Partition,
        event_type => ?TYPE, schema_version => 1, producer_id => integer_to_binary(Actor),
        payload => Payload}, imboy_journal_retention:request_time_field(RequestMap))};
event(_, _) -> {error, invalid_fenced_event_request}.

%% The conversation owns the idempotency namespace. The event still carries
%% the actual producer, which is independently bound to the session proof.
cs_event(#{idempotency_profile := cs_conversation_v1,
           scope := <<"cs-conversation:", Suffix/binary>> = Scope, request_id := RequestId} = Request,
         #{tenant := Tenant} = Proof) ->
    case {event(Request, Proof), valid_cs_suffix(Suffix)} of
        {{ok, Event}, true} ->
            Id = cs_identity(Tenant, Scope, RequestId),
            {ok, Event#{event_id := Id, idempotency_key := Id}};
        _ -> {error, invalid_fenced_event_request}
    end;
cs_event(_, _) -> {error, invalid_fenced_event_request}.

cs_identity(Tenant, Scope, RequestId) ->
    <<"fenced-event:", (digest({cs_conversation_v1, Tenant, Scope, RequestId}))/binary>>.

valid_cs_scope(<<"cs-conversation:", Suffix/binary>>) when byte_size(Suffix) =< 59 ->
    valid_cs_suffix(Suffix);
valid_cs_scope(_) ->
    false.

valid_cs_suffix(Suffix) ->
    case binary:split(Suffix, <<":">>, [global]) of
        [Org, Workspace, Conversation] ->
            positive_decimal(Org) andalso positive_decimal(Workspace) andalso positive_decimal(Conversation);
        _ -> false
    end.

positive_decimal(Bin) when byte_size(Bin) > 0, byte_size(Bin) =< 19 ->
    try binary_to_integer(Bin) of
        N when N > 0, N =< ?MAX_INT -> integer_to_binary(N) =:= Bin;
        _ -> false
    catch error:badarg -> false end;
positive_decimal(_) -> false.

-spec partition(binary(), binary()) -> binary().
partition(Tenant, Scope) when is_binary(Tenant), is_binary(Scope) ->
    <<"fenced:", (digest({Tenant, Scope}))/binary>>.

digest(Term) ->
    binary:encode_hex(crypto:hash(sha256, term_to_binary(Term, [deterministic, {minor_version, 2}]))).

reserved(#{event_type := ?TYPE}) -> true;
reserved(#{event_id := <<"fenced-event:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"fenced-event:", _/binary>>}) -> true;
reserved(#{partition_key := <<"fenced:", _/binary>>}) -> true;
reserved(_) -> false.

authorize(#{idempotency_profile := cs_conversation_v1, expected_head := Head} = Request,
          Proof, #{machine_version := Version} = Meta, Event, State)
    when Version >= 56, is_integer(Head), Head >= 0, Head =< ?MAX_INT ->
    case authorize_cs_response(Request, Proof, Meta, State) of
        ok -> check_head(Head, Event, State);
        Error -> Error
    end;
authorize(#{expected_head := Head} = Request, Proof, Meta, Event, State)
    when is_integer(Head), Head >= 0, Head =< ?MAX_INT ->
    case authorize_revisions(Request, Proof, Meta, State) of
        ok -> check_head(Head, Event, State);
        Error -> Error
    end;
authorize(_, _, _, _, _) -> {error, invalid_fenced_precondition}.

authorize_cs_replay(#{scope := Scope, expected_revisions := Revisions} = Request,
                    #{actor := Actor} = Proof, Meta, State)
    when is_list(Revisions), length(Revisions) =< 16 ->
    case valid_cs_scope(Scope) of
        true ->
            case cs_assignment(Scope, Actor, Revisions) of
                {ok, Identity} ->
                    case cs_replay_parent_fences(Scope, Actor, Identity, Revisions) of
                        true -> authorize_revisions(Request#{idempotency_profile => cs_conversation_v1}, Proof, Meta, State);
                        false -> {error, invalid_cs_replay_fences}
                    end;
                Error -> Error
            end;
        false -> {error, invalid_fenced_event_request}
    end;
authorize_cs_replay(_, _, _, _) ->
    {error, invalid_fenced_event_request}.

authorize_cs_response(#{scope := Scope, session_id := Session, expected_revisions := Revisions} = Request,
                      Proof, Meta, State)
    when is_integer(Session), Session > 0, Session =< ?MAX_INT ->
    case authorize_cs_replay(Request, Proof, Meta, State) of
        ok ->
            case imboy_journal_cs_response:admission_matches(Scope, Session, Revisions) of
                true -> ok;
                false -> {error, invalid_cs_response_admission}
            end;
        Error -> Error
    end;
authorize_cs_response(_, _, _, _) ->
    {error, invalid_cs_response_admission}.

cs_replay_parent_fences(<<"cs-conversation:", Suffix/binary>>, Actor, Identity, Revisions) ->
    [Org, Workspace, _] = binary:split(Suffix, <<":">>, [global]),
    WorkspaceKey = <<"cs-workspace:", Org/binary, $:, Workspace/binary>>,
    SeatKey = <<"cs-seat:", Org/binary, $:, (integer_to_binary(Identity))/binary>>,
    contains_fence_value(WorkspaceKey, <<"active">>, Revisions)
        andalso contains_fence_value(SeatKey, <<1, 1, Actor:64>>, Revisions).

contains_fence_value(Key, Value, Revisions) ->
    case lists:keyfind(Key, 1, Revisions) of
        {Key, Revision, Value} when is_integer(Revision), Revision > 0, Revision =< ?MAX_INT -> true;
        _ -> false
    end.

cs_assignment(Scope, Actor, Revisions) ->
    case lists:keyfind(Scope, 1, Revisions) of
        {Scope, Revision, <<1, 1, Actor:64, Identity:64>>}
            when is_integer(Revision), Revision > 0, Revision =< ?MAX_INT,
                 Actor > 0, Actor =< ?MAX_INT, Identity > 0, Identity =< ?MAX_INT ->
            {ok, Identity};
        _ -> {error, invalid_cs_conversation_fence}
    end.

authorize_revisions(#{idempotency_profile := cs_conversation_v1, scope := Scope,
                      expected_revisions := Revisions} = Request, #{actor := Actor} = Proof,
                    #{machine_version := Version} = Meta, State)
    when Version >= 53, is_list(Revisions), length(Revisions) =< 16 ->
    case cs_assignment(Scope, Actor, Revisions) of
        {ok, _} ->
            case authorize_revisions(maps:remove(idempotency_profile, Request), Proof, Meta, State) of
                ok -> imboy_journal_cs_legacy:authorize(Version, Proof, Scope, State);
                Error -> Error
            end;
        Error -> Error
    end;
authorize_revisions(#{idempotency_profile := cs_conversation_v1}, _, #{machine_version := Version}, _)
    when Version >= 53 ->
    {error, invalid_cs_conversation_fence};
authorize_revisions(#{expected_revisions := Revisions}, #{tenant := Tenant} = Proof, Meta, State)
    when is_list(Revisions), Revisions =/= [], length(Revisions) =< 16 ->
    case imboy_journal_lease:check(session, Proof, Meta, State) of
        ok ->
            Fences = maps:get(revision_fences, State, #{}),
            case lists:all(fun(Revision) -> matches(Tenant, Revision, Fences) end, Revisions) of
                true -> ok;
                false -> {error, revision_precondition_failed}
            end;
        Error -> Error
    end;
authorize_revisions(_, _, _, _) -> {error, invalid_fenced_precondition}.

matches(Tenant, {Key, Revision, Value}, Fences)
    when is_binary(Key), byte_size(Key) > 0, byte_size(Key) =< 256,
         is_integer(Revision), Revision > 0, Revision =< ?MAX_INT,
         is_binary(Value), byte_size(Value) =< 256 ->
    maps:get({Tenant, Key}, Fences, missing) =:= {resolved, Revision, Value};
matches(_, _, _) -> false.

check_head(Head, #{event_id := Id, partition_key := Partition}, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_fenced_append_v44, _, _}, Partition, _} -> ok;
        {Id, {fenced_receipt_v52, _, _}, Partition, _} -> ok;
        {Id, {cs_receipt_v53, _, _, _}, Partition, _} -> ok;
        {Id, {cs_seat_receipt_v58, _, _, _, _}, Partition, _} -> ok;
        {Id, {cs_widget_receipt_v57, _, _, _, _}, Partition, _} -> ok;
        {Id, {cs_legacy_v54, _}, Partition, 0} -> {error, legacy_idempotency_conflict};
        {Id, {enterprise_source_v51, {guarded_fenced_append_v44, _, _}}, Partition, _} -> ok;
        missing ->
            case maps:get(Partition, maps:get(partition_seq, State), 0) of
                Head -> ok;
                _ -> {error, partition_sequence_mismatch}
            end;
        _ -> {error, fenced_event_identity_conflict}
    end.

verify(Id, Partition, Seq, Accepted, Hash, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {guarded_fenced_append_v44, Hash, Accepted}, Partition, Seq} -> ok;
        {Id, {fenced_receipt_v52, {guarded_fenced_append_v44, Hash, Accepted}, _}, Partition, Seq} -> ok;
        {Id, {enterprise_source_v51, {guarded_fenced_append_v44, Hash, Accepted}}, Partition, Seq} -> ok;
        {Id, {cs_receipt_v53, {guarded_fenced_append_v44, Hash, Accepted}, _, _}, Partition, Seq} -> ok;
        {Id, {cs_seat_receipt_v58, {guarded_fenced_append_v44, Hash, Accepted}, _, _, _}, Partition, Seq} -> ok;
        {Id, {cs_widget_receipt_v57, {guarded_fenced_append_v44, Hash, Accepted}, _, _, _}, Partition, Seq} -> ok;
        _ -> {error, untrusted_fenced_event}
    end.


valid_receipt(#{request_sha256 := <<_:256>>, value := Value} = Receipt) ->
    map_size(Receipt) =:= 2 andalso is_binary(Value) andalso byte_size(Value) > 0
        andalso byte_size(Value) =< 1024;
valid_receipt(_) -> false.

receipt(Request, Proof, Meta, #{event_id := Id, partition_key := Partition}, State) ->
    case authorize_revisions(Request, Proof, Meta, State) of
        ok ->
            case maps:get(Id, maps:get(idempotency, State), missing) of
                {Id, {fenced_receipt_v52, {guarded_fenced_append_v44, _, Accepted}, Receipt}, Partition, Seq} ->
                    {ok, Receipt#{event_id => Id, partition_key => Partition, partition_seq => Seq,
                                  accepted_at_ms => Accepted}};
                missing -> missing;
                _ -> {error, receipt_unavailable}
            end;
        Error -> Error
    end.


cs_receipt(#{request_sha256 := <<_:256>>} = Request, Proof,
           #{machine_version := Version} = Meta, Event, State) when Version >= 56 ->
    case authorize_cs_response(Request, Proof, Meta, State) of
        ok -> cs_existing(Request, Event, State);
        Error -> Error
    end;
cs_receipt(_, _, #{machine_version := Version}, _, _) when Version >= 56 ->
    {error, invalid_cs_response_admission};
cs_receipt(#{request_sha256 := <<_:256>>} = Request, Proof, Meta, Event, State) ->
    case authorize_revisions(Request, Proof, Meta, State) of
        ok -> cs_existing(Request, Event, State);
        Error -> Error
    end;
cs_receipt(_, _, _, _, _) ->
    {error, invalid_fenced_receipt}.

cs_existing(#{request_sha256 := Digest} = Request,
            #{event_id := Id, partition_key := Partition, producer_id := Producer}, State) ->
    Session = maps:get(session_id, Request, undefined),
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {cs_seat_receipt_v58, {guarded_fenced_append_v44, _, Accepted}, Producer, Session,
              #{request_sha256 := Digest} = Receipt}, Partition, Seq} ->
            {ok, Receipt#{event_id => Id, partition_key => Partition, partition_seq => Seq,
                          accepted_at_ms => Accepted}};
        {Id, {cs_receipt_v53, {guarded_fenced_append_v44, _, Accepted}, Producer,
              #{request_sha256 := Digest} = Receipt}, Partition, Seq} ->
            {ok, Receipt#{event_id => Id, partition_key => Partition, partition_seq => Seq,
                          accepted_at_ms => Accepted}};
        {Id, {cs_legacy_v54, _}, Partition, 0} ->
            {error, legacy_idempotency_conflict};
        missing -> missing;
        _ -> {error, idempotency_conflict}
    end.


cs_widget_existing(#{request_sha256 := Digest},
                   #{event_id := Id, partition_key := Partition, producer_id := Producer}, Session, State) ->
    case maps:get(Id, maps:get(idempotency, State), missing) of
        {Id, {cs_widget_receipt_v57, {guarded_fenced_append_v44, _, Accepted}, Producer, Session,
              #{request_sha256 := Digest} = Receipt}, Partition, Seq} ->
            {ok, Receipt#{event_id => Id, partition_key => Partition, partition_seq => Seq, accepted_at_ms => Accepted}};
        {Id, {cs_legacy_v54, _}, Partition, 0} ->
            {error, legacy_idempotency_conflict};
        missing -> missing;
        _ -> {error, idempotency_conflict}
    end.


enterprise_channel(#{scope := Scope, request_id := MsgId, payload := Payload, expected_revisions := Revisions}, Actor, Now,
        #{organization_id := Org, credential_domain := Domain, authority_revisions := AuthorityRules,
            receipt := #{response := #{resource_id := Row}}})
    when is_binary(Payload), is_list(Revisions), is_integer(Org), Org > 0,
         is_integer(Row), Row > 0, is_integer(Actor), Actor > 0 ->
    SourceKind = atom_to_binary(Domain, utf8),
    try json:decode(Payload) of
        #{<<"domain">> := <<"channel_feed">>, <<"kind">> := <<"publish">>, <<"channel_id">> := Channel,
            <<"actor_id">> := Actor, <<"message_id">> := Row, <<"msg_type">> := <<"text">>,
            <<"content">> := Content, <<"recipients">> := Recipients, <<"message_payload">> := MessagePayload,
            <<"author_name">> := AuthorName, <<"author_avatar">> := AuthorAvatar,
            <<"enterprise_attribution">> := #{<<"organization_id">> := Org, <<"source_kind">> := SourceKind,
                <<"source_id">> := Source, <<"sender_kind">> := <<"human">>, <<"msg_id">> := MsgId}}
            when is_integer(Channel), Channel > 0, is_integer(Source), Source > 0,
                 is_binary(Content), byte_size(Content) > 0, byte_size(Content) =< 4000, is_list(Recipients),
                 is_map(MessagePayload), is_binary(AuthorName), is_binary(AuthorAvatar) ->
            ChannelBin = integer_to_binary(Channel),
            SourceKey = <<"enterprise-source-authority:", SourceKind/binary, ":", (integer_to_binary(Source))/binary>>,
            case Scope =:= <<"channel:", ChannelBin/binary>> andalso
                 lists:any(fun({Key, _, <<1>>}) -> Key =:= SourceKey; (_) -> false end, AuthorityRules) andalso
                 channel_revisions(ChannelBin, Org, Actor, Now, Recipients, Revisions) of
                true -> {ok, Channel};
                false -> {error, invalid_enterprise_channel_authority}
            end;
        _ -> {error, invalid_enterprise_source}
    catch error:_ -> {error, invalid_enterprise_source} end;
enterprise_channel(_, _, _, _) ->
    {error, invalid_enterprise_source}.

channel_revisions(Channel, Org, Actor, Now, Recipients, Revisions) ->
    OwnerKey = <<"channel-feed-owner:", Channel/binary>>,
    StatusKey = <<"channel-feed-status:", Channel/binary>>,
    AudienceKey = <<"channel-feed-audience:", Channel/binary>>,
    case {lists:keyfind(OwnerKey, 1, Revisions), lists:keyfind(StatusKey, 1, Revisions),
          lists:keyfind(AudienceKey, 1, Revisions)} of
        {{OwnerKey, _, <<"owned">>}, {StatusKey, _, <<"active:workspace:organization:", Org:64, Workspace:64>>},
         {AudienceKey, _, <<_:256>> = Digest}} when Workspace > 0 ->
            case audience_entries(Recipients) of
                {ok, Entries, Digest} -> active_channel_actor(Actor, Now, Entries);
                _ -> false
            end;
        _ -> false
    end.

audience_entries(Rows) when is_list(Rows), length(Rows) =< 5000 ->
    Entries = [{Uid, Generation, Until} || #{<<"user_id">> := Uid, <<"activation_version">> := Generation,
        <<"valid_until_ms">> := Until} = Item <- Rows, map_size(Item) =:= 3,
        is_integer(Uid), Uid > 0, Uid =< ?MAX_INT,
        is_integer(Generation), Generation >= 0, Generation =< ?MAX_INT,
        Until =:= null orelse (is_integer(Until) andalso Until >= 0 andalso Until =< ?MAX_INT)],
    Unique = lists:ukeysort(1, Entries),
    case length(Unique) =:= length(Rows) of
        true -> {ok, Unique, crypto:hash(sha256, term_to_binary(Unique, [deterministic, {minor_version, 2}]))};
        false -> {error, invalid_channel_audience}
    end;
audience_entries(_) ->
    {error, invalid_channel_audience}.

channel_audience(Tenant, {read, Channel}, State)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128, is_integer(Channel), Channel > 0 ->
    Key = channel_audience_key(Channel),
    case maps:get({Tenant, Key}, maps:get(channel_audience_snapshots, State, #{}), undefined) of
        {Channel, Revision, Digest, Rows} ->
            case current_audience(Tenant, Channel, Key, Revision, Digest, State) of
                true -> {State, {ok, {Key, Revision, Digest}, Rows}};
                false -> {State, missing}
            end;
        undefined -> {State, missing}
    end;
channel_audience(Tenant, {put, Channel, Revision, Rows}, State)
    when is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         is_integer(Channel), Channel > 0, is_integer(Revision), Revision > 0 ->
    Key = channel_audience_key(Channel),
    case audience_entries(Rows) of
        {ok, _, Digest} ->
            case current_audience(Tenant, Channel, Key, Revision, Digest, State) of
                true -> save_audience({Tenant, Key}, {Channel, Revision, Digest, Rows}, State);
                false -> {State, {error, revision_precondition_failed}}
            end;
        Error -> {State, Error}
    end;
channel_audience(_, _, State) ->
    {State, {error, invalid_channel_audience}}.

save_audience(Key, {_, _, _, Rows} = Entry, State) ->
    Snapshots = maps:get(channel_audience_snapshots, State, #{}),
    Count = maps:get(channel_audience_snapshot_rows, State, 0),
    Replaced = case maps:get(Key, Snapshots, undefined) of
        {_, _, _, Previous} -> length(Previous);
        undefined -> 0
    end,
    NextCount = Count - Replaced + length(Rows),
    case NextCount =< 1000000 andalso (maps:is_key(Key, Snapshots) orelse map_size(Snapshots) < 10000) of
        true -> {State#{channel_audience_snapshots => Snapshots#{Key => Entry},
                       channel_audience_snapshot_rows => NextCount}, ok};
        false -> {State, {error, channel_audience_capacity}}
    end.

invalidate_audience(Tenant, {prepare, <<"channel-feed-audience:", _/binary>> = Key, _, _}, Previous, {Next, ok})
    when Previous =/= Next ->
    remove_audience(Tenant, Key, Next);
invalidate_audience(Tenant, {prepare, <<"channel-feed-owner:", Channel/binary>>, _, _}, Previous, {Next, ok})
    when Previous =/= Next ->
    remove_audience(Tenant, <<"channel-feed-audience:", Channel/binary>>, Next);
invalidate_audience(_, _, _, Result) ->
    Result.

remove_audience(Tenant, Key, State) ->
    case maps:take({Tenant, Key}, maps:get(channel_audience_snapshots, State, #{})) of
        {{_, _, _, Rows}, Rest} ->
            {State#{channel_audience_snapshots := Rest,
                    channel_audience_snapshot_rows := maps:get(channel_audience_snapshot_rows, State) - length(Rows)}, ok};
        error -> {State, ok}
    end.

channel_audience_key(Channel) ->
    <<"channel-feed-audience:", (integer_to_binary(Channel))/binary>>.

current_audience(Tenant, Channel, Key, Revision, Digest, State) ->
    Fences = maps:get(revision_fences, State, #{}),
    Owner = <<"channel-feed-owner:", (integer_to_binary(Channel))/binary>>,
    case {maps:get({Tenant, Owner}, Fences, missing), maps:get({Tenant, Key}, Fences, missing)} of
        {{resolved, _, <<"owned">>}, {resolved, Revision, Digest}} -> true;
        _ -> false
    end.

active_channel_actor(Actor, Now, Entries) ->
    case lists:keyfind(Actor, 1, Entries) of
        {Actor, _, null} -> true;
        {Actor, _, Until} -> Until > Now;
        false -> false
    end.
