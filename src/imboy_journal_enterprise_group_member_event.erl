-module(imboy_journal_enterprise_group_member_event).
-moduledoc "Canonical typed enterprise member batch receipt and per-changed-item control coordinates.".

%% Pure codec only: never grants authority or mutates state. The V68 command
%% must derive the identity after authenticated principal + parent hold checks,
%% call the pure batch planner, then atomically append every returned event and
%% record receipt. Generic event append MUST refuse this reserved prefix/type.
%% Backend projector applies first receipt as one PG transaction. Later events
%% are verified against that same durably projected receipt and are no-ops.
-export([build/4, decode_first/3, verify_followup/4, reserved/1, valid_identity/1]).

-define(MAX_INT, 16#7fffffffffffffff).
-define(MAX_BATCH, 200).
-define(MAX_PAYLOAD, 1048576).
-define(PREFIX, <<"enterprise-group-member-system:">>).
-define(FIRST, <<"group.member.system.batch.v1">>).
-define(ITEM, <<"group.member.system.item.v1">>).

-spec build(map(), [map()], pos_integer(), non_neg_integer()) -> {ok, map(), [{pos_integer(), map()}]} | {error, atom()}.
build(Identity, Effects, FirstSeq, GroupPosition)
    when is_map(Identity), is_list(Effects), length(Effects) > 0,
         length(Effects) =< ?MAX_BATCH, is_integer(FirstSeq), FirstSeq > 0,
         FirstSeq =< ?MAX_INT, is_integer(GroupPosition), GroupPosition>=0,
         GroupPosition=< ?MAX_INT ->
    case valid_identity(Identity) andalso
        valid_effects(Effects, 1, maps:get(operation, Identity, undefined), #{}) of
        false -> {error, invalid_system_member_batch_event};
        true ->
            Changed = [E || #{changed := true} = E <- Effects],
            case FirstSeq + length(Changed) - 1 =< ?MAX_INT of
                false -> {error, invalid_system_member_batch_event};
                true ->
                    Coordinates = coordinates(Identity, Changed, FirstSeq),
                    Receipt0 = #{identity => Identity, effects => Effects,
                        coordinates => Coordinates, first_seq => FirstSeq, group_position => GroupPosition},
                    Receipt = Receipt0#{receipt_digest => digest(Receipt0)},
                    build_events(Receipt, Changed, Coordinates)
            end
    end;
build(_, _, _, _) -> {error, invalid_system_member_batch_event}.

valid_identity(#{tenant := Tenant, organization_id := Org, source_id := Source,
        group_id := Group, epoch := Epoch, operation_id := Op,
        request_digest := Digest, parent_revision := Revision,
        parent_token_digest := TokenDigest, operation := Kind,
        credential_epoch := CredentialEpoch, credential_id := Credential,
        binding_revision_key := Binding, workspace_id := Workspace,
        entitlement_digest := Entitlement} = I) ->
    map_size(I) =:= 15 andalso is_binary(Tenant) andalso byte_size(Tenant) > 0
        andalso byte_size(Tenant) =< 128 andalso positive(Org)
        andalso positive(Source) andalso positive(Group) andalso positive(Epoch)
        andalso positive(Revision) andalso positive(CredentialEpoch)
        andalso positive(Credential) andalso positive(Workspace)
        andalso is_binary(Binding) andalso byte_size(Binding)>0 andalso byte_size(Binding)=<256
        andalso is_binary(Entitlement) andalso byte_size(Entitlement) =:= 32
        andalso is_binary(Op) andalso byte_size(Op) =:= 16
        andalso is_binary(Digest) andalso byte_size(Digest) =:= 32
        andalso is_binary(TokenDigest) andalso byte_size(TokenDigest) =:= 32
        andalso (Kind =:= add orelse Kind =:= remove orelse Kind =:= roles);
valid_identity(_) -> false.

valid_effects([], _, _, _) -> true;
valid_effects([#{uid := Uid, ordinal := Ordinal, kind := Kind, before := Before,
        'after' := After, changed := Changed} = Effect | Rest], Ordinal, Op, Previous) ->
    map_size(Effect) =:= 6 andalso positive(Uid) andalso is_boolean(Changed)
        andalso Changed =:= (Before =/= After) andalso allowed_kind(Op, Kind)
        andalso valid_effect(Kind, Before, After)
        andalso maps:get(Uid, Previous, Before) =:= Before
        andalso valid_effects(Rest, Ordinal + 1, Op, Previous#{Uid => After});
valid_effects(_, _, _, _) -> false.

allowed_kind(add, Kind) -> lists:member(Kind, [admit, rejoin, already_member]);
allowed_kind(remove, Kind) -> lists:member(Kind, [revoke, already_absent]);
allowed_kind(roles, Kind) -> lists:member(Kind, [role_changed, role_unchanged]);
allowed_kind(_, _) -> false.

valid_effect(admit, absent, {active, 1, 1}) -> true;
valid_effect(rejoin, {revoked, V}, {active, Next, 1}) ->
    positive(V) andalso V < ?MAX_INT andalso Next =:= V + 1;
valid_effect(revoke, {active, V, Rank}, {revoked, Next}) ->
    positive(V) andalso V < ?MAX_INT andalso valid_rank(Rank) andalso Rank < 5
        andalso Next =:= V + 1;
valid_effect(already_member, {active, V, Rank}, {active, V, Rank}) ->
    positive(V) andalso valid_rank(Rank);
valid_effect(already_absent, absent, absent) -> true;
valid_effect(already_absent, {revoked, V}, {revoked, V}) -> positive(V);
valid_effect(role_changed, {active, V, Old}, {active, V, New}) ->
    positive(V) andalso valid_rank(Old) andalso valid_rank(New)
        andalso Old < 5 andalso New < 5 andalso Old =/= New;
valid_effect(role_unchanged, {active, V, Rank}, {active, V, Rank}) ->
    positive(V) andalso valid_rank(Rank) andalso Rank < 5;
valid_effect(_, _, _) -> false.

valid_rank(Rank) -> is_integer(Rank) andalso Rank >= 1 andalso Rank =< 5.

coordinates(Identity, Effects, First) ->
    coordinates(Identity, Effects, First, []).
coordinates(_, [], _, Acc) -> lists:reverse(Acc);
coordinates(Identity, [#{ordinal := Ordinal} | Rest], Seq, Acc) ->
    Coord = #{ordinal => Ordinal, seq => Seq, event_id => event_id(Identity, Ordinal)},
    coordinates(Identity, Rest, Seq + 1, [Coord | Acc]).

event_id(#{tenant := Tenant, organization_id := Org, source_id := Source,
        group_id := Group, epoch := Epoch, operation_id := Op}, Ordinal) ->
    <<?PREFIX/binary, (binary:encode_hex(digest({Tenant, Org, Source, Group, Epoch, Op, Ordinal})))/binary>>.

event(Identity, #{event_id := Id}, Type, Term) ->
    #{event_id => Id, idempotency_key => Id, partition_key => partition(Identity),
        event_type => Type, schema_version => 1,
        producer_id => <<"integration-system:", (integer_to_binary(maps:get(source_id, Identity)))/binary>>,
        payload => term_to_binary(Term, [deterministic, {minor_version, 2}])}.

partition(#{group_id := Group}) -> <<"c2gctl:", (integer_to_binary(Group))/binary>>.

build_events(Receipt, [], []) -> {ok, Receipt, []};
build_events(#{identity := Identity, receipt_digest := Digest} = Receipt,
        [_ | Rest], [First | Coords]) ->
    Header = event(Identity, First, ?FIRST, Receipt),
    Items = lists:zipwith(fun(Effect, Coord) ->
        event(Identity, Coord, ?ITEM, {Identity, Digest, Coord, Effect})
    end, Rest, Coords),
    Events = [Header | Items],
    case lists:all(fun(#{payload := P}) -> byte_size(P) =< ?MAX_PAYLOAD end, Events) of
        true ->
            {ok, Receipt, lists:zip([maps:get(seq, C) || C <- [First | Coords]], Events)};
        false -> {error, system_member_batch_payload_too_large}
    end.

%% Only first event carries whole receipt. Reconstruct canonical exact payload
%% from receipt, reject any altered fields, order or sequence; PG txn binds to
%% persisted intent and authoritative typed receipt before applying all rows.
-spec decode_first(binary(), pos_integer(), map()) -> {ok, map()} | {error, atom()}.
decode_first(Partition, Seq, #{event_type := ?FIRST, payload := Payload} = Event)
    when is_binary(Payload), byte_size(Payload) =< ?MAX_PAYLOAD ->
    try
        <<131, Tag, _/binary>> = Payload,
        true = Tag =/= 80,
        #{identity := Identity, effects := Effects, first_seq := Seq, group_position := Position} = Receipt =
            binary_to_term(Payload, [safe]),
        {ok, Receipt, [{Seq, Expected} | _]} = build(Identity, Effects, Seq, Position),
        true = Partition =:= partition(Identity),
        true = map_without_seq(Event, Seq) =:= Expected,
        {ok, Receipt}
    catch error:_ -> {error, invalid_system_member_batch_event} end;
decode_first(_, _, _) -> {error, invalid_system_member_batch_event}.

%% Caller obtains Receipt from durable verified PG projection, NOT a
%% caller-supplied arbitrary payload. Rebuild entire vector and compare exactly
%% the coordinate/event at Seq, no separate member mutation.
-spec verify_followup(binary(), pos_integer(), map(), map()) -> ok | {error, atom()}.
verify_followup(Partition, Seq, #{event_type := ?ITEM} = Event,
        #{identity := Identity, effects := Effects, first_seq := First, group_position := Position} = Receipt) ->
    try
        {ok, Receipt, [_ | Rest]} = build(Identity, Effects, First, Position),
        {Seq, Expected} = lists:keyfind(Seq, 1, Rest),
        true = Partition =:= partition(Identity),
        true = map_without_seq(Event, Seq) =:= Expected,
        ok
    catch error:_ -> {error, invalid_system_member_batch_event} end;
verify_followup(_, _, _, _) -> {error, invalid_system_member_batch_event}.

map_without_seq(Event, Seq) ->
    case maps:find(partition_seq, Event) of
        {ok, Seq} -> maps:remove(partition_seq, Event);
        error -> Event;
        _ -> invalid
    end.

%% Must be checked even if an attacker supplies valid-looking payload via
%% generic append, with any one of the reserved IDs or type.
-spec reserved(map()) -> boolean().
reserved(#{event_id := <<"enterprise-group-member-system:", _/binary>>}) -> true;
reserved(#{idempotency_key := <<"enterprise-group-member-system:", _/binary>>}) -> true;
reserved(#{event_type := ?FIRST}) -> true;
reserved(#{event_type := ?ITEM}) -> true;
reserved(_) -> false.

digest(Term) -> crypto:hash(sha256, term_to_binary(Term, [deterministic, {minor_version, 2}])).
positive(V) -> is_integer(V) andalso V > 0 andalso V =< ?MAX_INT.
