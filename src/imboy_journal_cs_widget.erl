-module(imboy_journal_cs_widget).
-moduledoc "Authorize Widget visitor commands against exact Ra credential fences.".
-export([valid_proof/1, authorize/5, event/3, response_fact/4, validate_replay/3]).

-define(MAX_ID, 16#7fffffffffffffff).
-define(ID(N), (is_integer(N) andalso N > 0 andalso N =< ?MAX_ID)).

valid_proof(#{tenant := Tenant, installation_id := Installation, session_id := Session,
              token_sha256 := <<_:256>>} = Proof)
    when map_size(Proof) =:= 4, is_binary(Tenant), byte_size(Tenant) > 0, byte_size(Tenant) =< 128,
         ?ID(Installation), ?ID(Session) -> true;
valid_proof(_) -> false.

authorize(Op, #{scope := Scope, session_id := Session, expected_revisions := Revisions},
          #{tenant := Tenant, session_id := Session} = Proof, #{machine_version := Version, system_time := Now}, State)
    when is_list(Revisions), length(Revisions) =< 16 ->
    case valid_proof(Proof) andalso imboy_journal_fenced_append:valid_cs_scope(Scope) of
        true ->
            Fences = maps:get(revision_fences, State, #{}),
            case lists:all(fun(Revision) -> imboy_journal_fenced_append:matches(Tenant, Revision, Fences) end,
                           Revisions) of
                true -> authorize_current(Op, Scope, Session, Revisions, Proof, Version, Now, State);
                false -> {error, revision_precondition_failed}
            end;
        false -> {error, invalid_widget_proof}
    end;
authorize(_, _, _, _, _) ->
    {error, invalid_widget_proof}.

authorize_current(Op, <<"cs-conversation:", Suffix/binary>> = Scope, Session,
                  Revisions, #{installation_id := Installation, token_sha256 := TokenDigest} = Proof,
                  Version, Now, State) ->
    [OrgBin, WorkspaceBin, ConversationBin] = binary:split(Suffix, <<":">>, [global]),
    [Org, Workspace, Conversation] = [binary_to_integer(Bin) || Bin <- [OrgBin, WorkspaceBin, ConversationBin]],
    Keys = keys(OrgBin, WorkspaceBin, Installation, Session, TokenDigest),
    case check_facts(Op, {Org, Workspace, Conversation}, Revisions, Keys, Now) of
        {ok, Contact} ->
            case imboy_journal_cs_response:admission_matches(Scope, Session, Revisions) of
                true ->
                    case imboy_journal_cs_legacy:authorize(Version, Proof, Scope, State) of
                        ok -> {ok, Contact};
                        Error -> Error
                    end;
                false -> {error, invalid_cs_response_admission}
            end;
        Error -> Error
    end.

keys(Org, Workspace, Installation, Session, Digest) ->
    InstallBin = integer_to_binary(Installation),
    {<<"cs-widget-installation:", InstallBin/binary>>,
     <<"cs-widget-token:", InstallBin/binary, $:, (binary:encode_hex(Digest))/binary>>,
     <<"cs-widget-session:", (integer_to_binary(Session))/binary>>,
     <<"cs-widget-default-workspace:", Org/binary>>,
     <<"cs-workspace:", Org/binary, $:, Workspace/binary>>,
     <<"organization-lifecycle:", Org/binary>>}.

check_facts(Op, {Org, Workspace, Conversation}, Revisions, {Install, Token, Session, Default, Work, Life}, Now) ->
    case {fence_value(Install, Revisions), fence_value(Token, Revisions), fence_value(Session, Revisions),
          fence_value(Default, Revisions), fence_value(Work, Revisions), fence_value(Life, Revisions)} of
        {<<1, Org:64, Workspace:64>>, <<1, Org:64, TokenId:64, Contact:64, Expiry:64>>,
         <<1, Org:64, Workspace:64, Conversation:64, Contact:64, Status>>,
         <<1, 1, Workspace:64>>, <<"active">>, <<"active">>}
            when ?ID(TokenId), ?ID(Contact), ?ID(Expiry) ->
            check_allowed(Op, Status, Expiry, Now, Contact);
        _ -> {error, invalid_widget_authority}
    end.

fence_value(Key, Revisions) ->
    case lists:keyfind(Key, 1, Revisions) of
        {Key, _, Value} -> Value;
        _ -> missing
    end.

check_allowed(_, _, Expiry, Now, _) when Now >= Expiry -> {error, token_expired};
check_allowed(send, 3, _, _, _) -> {error, session_already_closed};
check_allowed(_, Status, _, _, Contact) when Status >= 1, Status =< 3 -> {ok, Contact};
check_allowed(_, _, _, _, _) -> {error, invalid_widget_authority}.

event(Request, #{tenant := Tenant}, Contact) ->
    Identity = #{tenant => Tenant, actor => Contact},
    case imboy_journal_fenced_append:cs_event(Request#{idempotency_profile => cs_conversation_v1}, Identity) of
        {ok, Event} -> {ok, Event#{producer_id := <<"cs-contact:", (integer_to_binary(Contact))/binary>>}};
        Error -> Error
    end.

response_fact(#{scope := Scope, session_id := Session, request_id := RequestId},
              #{payload := <<"imboy-cs-accepted:", 3, Org:64, Workspace:64, Conversation:64, Session:64,
                             Message:64, Contact:64, _:64, _:64, _:64, _:32, _:32, _:32, _:128/binary,
                             Tag, N:16, CipherLen:32, Client:N/binary, _Cipher:CipherLen/binary>>},
              #{value := <<1, Message:64>>}, Contact)
    when ?ID(Org), ?ID(Workspace), ?ID(Conversation), ?ID(Message), (Tag =:= 0 orelse Tag =:= 1),
         N > 0, N =< 256, CipherLen > 0, CipherLen =< 131072 ->
    ExpectedScope = <<"cs-conversation:", (integer_to_binary(Org))/binary, $:,
                      (integer_to_binary(Workspace))/binary, $:, (integer_to_binary(Conversation))/binary>>,
    ExpectedKey = <<"cs-msg:", (crypto:hash(sha256, Client))/binary>>,
    case Scope =:= ExpectedScope andalso RequestId =:= ExpectedKey of
        true -> {ok, Message, Tag};
        false -> {error, invalid_cs_widget_payload}
    end;
response_fact(_, _, _, _) ->
    {error, invalid_cs_widget_payload}.

%% Normally ownership fixes one session per partition. Reject a contaminated
%% page rather than returning another session or a different visitor's data.
validate_replay([], _, _) ->
    ok;
validate_replay([#{payload := <<"imboy-cs-accepted:", 1, _:192, Session:64, _/binary>>} | Rest], Session, Contact) ->
    validate_replay(Rest, Session, Contact);
validate_replay([#{payload := <<"imboy-cs-accepted:", 3, _:192, Session:64, _:64, Contact:64, _/binary>>} | Rest],
                Session, Contact) ->
    validate_replay(Rest, Session, Contact);
validate_replay([#{partition_seq := Seq} | _], _, _) ->
    {error, {untrusted_cs_widget_replay_event, Seq}}.
