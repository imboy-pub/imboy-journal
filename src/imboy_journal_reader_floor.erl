-module(imboy_journal_reader_floor).
-moduledoc """
Replicated reader admission state for typed C2G events. A floor is irreversible:
once schema 4 can be written, lower versions cannot be eligible again.
The controller supplies a receipt digest and exact authorized certificate cohort;
this module does not accept a client-supplied statement of code compatibility.
""".

-export([install/4, install/5, install_system/5, status/1, admitted/3, admitted_system/3, valid_cohort/1, valid_retired/1]).

-type fingerprint() :: binary().
-type floor() :: #{epoch := pos_integer(), schema := 4 | 5, cohort := [fingerprint()], receipt := binary(), retired := [fingerprint()]}.

-spec status(map()) -> legacy | floor() | unknown.
status(State) ->
    case maps:get(c2g_reader_floor, State, legacy) of
        legacy -> legacy;
        #{epoch := Epoch, schema := Schema, cohort := Cohort, receipt := Receipt, retired := Retired} = Floor
          when map_size(Floor) =:= 5, (Schema =:= 4 orelse Schema =:= 5) ->
            case valid(Epoch, Cohort, Receipt) andalso valid_retired(Retired) andalso
                intersection_empty(Cohort,Retired) of
                true -> Floor;
                false -> unknown
            end;
        _ -> unknown
    end.

%% Administrative deployment control only; never register this command in the
%% normal backend/read_only transport op allowlists.
-spec install(term(), term(), term(), map()) -> {map(), ok | {error, atom()}}.
install(Epoch, Cohort, Receipt, State) ->
    install(Epoch,Cohort,[],Receipt,State).

-spec install(term(), term(), term(), term(), map()) -> {map(), ok | {error, atom()}}.
install(Epoch, Cohort, Retiring, Receipt, State) ->
    case valid(Epoch, Cohort, Receipt) andalso valid_retired(Retiring) of
        false -> {State, {error, invalid_reader_floor}};
        true ->
            case status(State) of
                #{schema := 5} -> {State, {error, stale_reader_floor}};
                legacy when Epoch =:= 1 ->
                    store(Epoch,Cohort,Retiring,Receipt,State);
                #{epoch:=Epoch,cohort:=Cohort,receipt:=Receipt,retired:=Known} ->
                    case lists:all(fun(Fp)->lists:member(Fp,Known) end,Retiring) of
                        true -> {State,ok};
                        false -> {State,{error,stale_reader_floor}}
                    end;
                #{epoch := Prior, cohort:=Old, retired:=Retired} when Epoch =:= Prior + 1 ->
                    store(Epoch,Cohort,lists:usort(Retiring ++ Retired ++ (Old -- Cohort)),Receipt,State);
                _ -> {State, {error, stale_reader_floor}}
            end
    end.

%% New cohort attests both schema 4 and system-origin schema 5. A v4
%% peer identity cannot be reused for this incompatible transition.
%% Only the existing local trusted deployment controller may invoke it.
install_system(Epoch, Cohort, Retiring, Receipt, State) ->
    case valid(Epoch, Cohort, Receipt) andalso valid_retired(Retiring) of
        false -> {State, {error, invalid_reader_floor}};
        true ->
            case status(State) of
                legacy when Epoch =:= 1 ->
                    store_system(Epoch,Cohort,Retiring,Receipt,State);
                #{schema := 4, epoch := Prior, cohort := Old, retired := Retired}
                    when Epoch =:= Prior + 1 ->
                    store_system(Epoch,Cohort,lists:usort(Retiring ++ Retired ++ Old),Receipt,State);
                #{schema := 5, epoch := Epoch, cohort := Cohort, receipt := Receipt, retired := Known} ->
                    case lists:all(fun(Fp)->lists:member(Fp,Known) end,Retiring) of
                        true -> {State,ok};
                        false -> {State,{error,stale_reader_floor}}
                    end;
                #{schema := 5, epoch := Prior, cohort := Old, retired := Retired}
                    when Epoch =:= Prior + 1 ->
                    store_system(Epoch,Cohort,lists:usort(Retiring ++ Retired ++ (Old -- Cohort)),Receipt,State);
                _ -> {State,{error,stale_reader_floor}}
            end
    end.

store_system(Epoch,Cohort,Retired,Receipt,State) ->
    case valid_retired(Retired) andalso intersection_empty(Cohort,Retired) of
        true ->
            Floor=#{epoch=>Epoch,schema=>5,cohort=>Cohort,receipt=>Receipt,retired=>Retired},
            {State#{c2g_reader_floor=>Floor},ok};
        false -> {State,{error,retired_reader_identity}}
    end.

store(Epoch,Cohort,Retired,Receipt,State) ->
    case valid_retired(Retired) andalso intersection_empty(Cohort,Retired) of
        true ->
            Floor=#{epoch=>Epoch,schema=>4,cohort=>Cohort,receipt=>Receipt,retired=>Retired},
            {State#{c2g_reader_floor=>Floor},ok};
        false -> {State,{error,retired_reader_identity}}
    end.

intersection_empty(A,B) -> not lists:any(fun(Fp)->lists:member(Fp,B) end,A).

-spec admitted(term(), term(), map()) -> boolean().
admitted(Fingerprint, Epoch, State) ->
    case status(State) of
        #{epoch := Epoch, cohort := Cohort} -> lists:member(Fingerprint, Cohort);
        _ -> false
    end.

-spec admitted_system(term(), term(), map()) -> boolean().
admitted_system(Fingerprint, Epoch, State) ->
    case status(State) of
        #{schema := 5, epoch := Epoch, cohort := Cohort} -> lists:member(Fingerprint, Cohort);
        _ -> false
    end.

-spec valid_cohort(term()) -> boolean().
valid_cohort(Cohort) when is_list(Cohort), length(Cohort) > 0, length(Cohort) =< 32 ->
    Cohort =:= lists:usort(Cohort) andalso lists:all(fun valid_fingerprint/1, Cohort);
valid_cohort(_) -> false.

%% Never silently recycle an old reader credential. Exhaustion requires an
%% explicitly designed new namespace/migration rather than forgetting history.
-spec valid_retired(term()) -> boolean().
valid_retired(Retired) when is_list(Retired), length(Retired) =< 4096 ->
    Retired =:= lists:usort(Retired) andalso lists:all(fun valid_fingerprint/1,Retired);
valid_retired(_) -> false.

valid_fingerprint(Fingerprint) when is_binary(Fingerprint), byte_size(Fingerprint) =:= 64 ->
    lists:all(fun(C) ->
        (C >= $0 andalso C =< $9) orelse (C >= $a andalso C =< $f)
    end, binary_to_list(Fingerprint));
valid_fingerprint(_) -> false.

valid(Epoch, Cohort, Receipt) ->
    is_integer(Epoch) andalso Epoch > 0 andalso Epoch < 1 bsl 63 andalso
        valid_cohort(Cohort) andalso is_binary(Receipt) andalso byte_size(Receipt) =:= 32.
