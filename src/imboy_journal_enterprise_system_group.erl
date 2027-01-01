-module(imboy_journal_enterprise_system_group).
-moduledoc "Exact system-announcement target and source identity binding. No append authority by itself.".
-export([target_key/3, target_value/2, identity_bound/6]).

-define(MAX_ID, 16#7fffffffffffffff).

%% This namespace is exclusively for explicit enterprise integration system group grants.
-spec target_key(pos_integer(), pos_integer(), pos_integer()) -> binary().
target_key(Org, Source, Group) when is_integer(Org), Org > 0, Org =< ?MAX_ID,
        is_integer(Source), Source > 0, Source =< ?MAX_ID,
        is_integer(Group), Group > 0, Group =< ?MAX_ID ->
    <<"enterprise-announcement-target:v1:", (integer_to_binary(Org))/binary, ":",
        (integer_to_binary(Source))/binary, ":group:", (integer_to_binary(Group))/binary>>.

%% Active target value includes server-derived shadow and display snapshot,
%% so changing either must fence all affected group targets before PG commit.
%% Revoked value is a separate <<0>> and cannot be admitted here.
-spec target_value(pos_integer(), binary()) -> binary().
target_value(Shadow, Display) when is_integer(Shadow), Shadow > 0, Shadow =< ?MAX_ID,
        is_binary(Display), byte_size(Display) > 0, byte_size(Display) =< 1024 ->
    <<"system-v1:", Shadow:64/unsigned-big, (crypto:hash(sha256, Display))/binary>>.

%% Mandatory exact rules; caller still invokes enterprise_apply to verify
%% their current committed revision and exact event/receipt resource digest.
-spec identity_bound(pos_integer(), pos_integer(), pos_integer(), pos_integer(), binary(), map()) -> boolean().
identity_bound(Org, Source, Group, Shadow, Display,
        #{organization_id := Org, credential_domain := integration_system,
          authority_revisions := Authority, resource_revisions := Resource})
    when is_integer(Org), Org > 0, Org =< ?MAX_ID,
        is_integer(Source), Source > 0, Source =< ?MAX_ID,
        is_integer(Group), Group > 0, Group =< ?MAX_ID,
        is_integer(Shadow), Shadow > 0, Shadow =< ?MAX_ID,
        is_binary(Display), byte_size(Display) > 0, byte_size(Display) =< 1024,
        is_list(Authority), length(Authority) =< 16,
        is_list(Resource), length(Resource) =< 16 ->
    SourceKey = <<"enterprise-source-authority:integration_system:", (integer_to_binary(Source))/binary>>,
    AccountKey = <<"enterprise-account:", (integer_to_binary(Shadow))/binary>>,
    exact_rule(SourceKey, <<1>>, Authority) andalso only_source(SourceKey, Authority) andalso
        exact_rule(AccountKey, <<"active:3">>, Resource) andalso
        exact_rule(target_key(Org, Source, Group), target_value(Shadow, Display), Resource);
identity_bound(_, _, _, _, _, _) -> false.

%% Domain binding validation in the existing machine is existential over
%% the source rules; insist on exactly one source so a different source's
%% binding cannot satisfy the exact target principal.
only_source(Expected, Rules) ->
    [Key || {<<"enterprise-source-authority:", _/binary>> = Key, _, _} <- Rules] =:= [Expected].

%% Refuse duplicate keys instead of deriving authority from one of two
%% contradictory rules. Revision number and currentness are checked above.
exact_rule(Key, Expected, Rules) ->
    case [Rule || {K, _, _} = Rule <- Rules, K =:= Key] of
        [{Key, Revision, Expected}] when is_integer(Revision), Revision > 0 -> true;
        _ -> false
    end.
