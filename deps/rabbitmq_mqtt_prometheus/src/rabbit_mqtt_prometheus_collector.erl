%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(rabbit_mqtt_prometheus_collector).
-behaviour(prometheus_collector).

-export([register/0, unregister/0, deregister_cleanup/1, collect_mf/2]).

-define(REGISTRIES, [default, 'per-object', detailed]).
-define(METRICS, [
    {replays_total, counter, "Finished retained replays per subscription filter, including empty results."},
    {replay_duration_seconds, histogram, "Server-side duration of completed or capped retained replays, excluding cleanup."},
    {replay_messages_total, counter, "Retained messages handed to subscription delivery, excluding expired messages."},
    {writes_total, counter, "First retained write outcomes reported by the retainer, excluding internal expiry."},
    {writes_pending, gauge, "Retained writes tracked by the retainer, excluding internal expiry."},
    {store_messages, gauge, "Locally applied retained entries, including entries not yet expired from storage."},
    {store_messages_limit, gauge, "Configured retained entry limit per virtual host."},
    {store_bytes, gauge, "Retained storage usage in bytes for quota checks."},
    {store_bytes_limit, gauge, "Configured retained byte limit per virtual host."},
    {available, gauge, "Local retained component availability, not a guarantee of cluster write quorum."}
]).

register() ->
    lists:foreach(fun(R) -> prometheus_registry:register_collector(R, ?MODULE) end, ?REGISTRIES).

unregister() ->
    lists:foreach(fun(R) -> prometheus_registry:deregister_collector(R, ?MODULE) end, ?REGISTRIES).

deregister_cleanup(_) -> ok.

collect_mf(Registry, Callback) ->
    case selected(Registry) of
        false -> ok;
        true ->
            Rows = rabbit_mqtt_retained_metrics:snapshot(),
            VHosts = [V || {{vhost, V}} <- Rows, selected_vhost(V)],
            Groups = lists:foldl(fun(Row, Acc) ->
                V = element(2, element(1, Row)),
                maps:update_with(V, fun(Rs) -> [Row | Rs] end, [Row], Acc)
            end, #{}, Rows),
            Data = lists:foldl(fun(V, Acc) ->
                VRows = maps:get(V, Groups),
                Counters = lists:foldl(fun row/2, Acc, VRows),
                vhost(V, VRows, Counters)
            end, #{}, VHosts),
            _ = [Callback(prometheus_model_helpers:create_mf(
                        "rabbitmq_mqtt_retained_" ++ atom_to_list(Name), Help, Type, Values)) ||
                {Name, Type, Help} <- ?METRICS,
                Values <- [maps:get(Name, Data, [])], Values =/= []],
            _ = [Callback(prometheus_model_helpers:create_mf(
                        "rabbitmq_mqtt_retained_" ++ atom_to_list(Name), Help, Type, Values)) ||
                {Name, Type, Help, Values} <- store_metrics(), Values =/= []],
            ok
    end.

store_metrics() ->
    try rabbit_mqtt_retained_msg_store:store_metrics()
    catch _:_ -> []
    end.

selected(detailed) ->
    case get(prometheus_mf_filter) of
        undefined -> false;
        Families -> lists:member(mqtt_retained, Families)
    end;
selected(_) -> true.

selected_vhost(VHost) ->
    case get(prometheus_vhost_filter) of
        undefined -> true;
        VHosts -> lists:member(VHost, VHosts)
    end.

row({{counter, VHost, Name, Label}, Value}, Acc) ->
    Labels = case Label of none -> []; _ -> [{outcome, Label}] end,
    add(Name, [{vhost, VHost} | Labels], Value, Acc);
row(Row, Acc) when element(1, element(1, Row)) =:= histogram ->
    [{histogram, VHost, Name}, Count, Sum | Counts] = tuple_to_list(Row),
    Bounds = [B / 1000000 || B <- rabbit_mqtt_retained_metrics:buckets()] ++ [infinity],
    {Buckets, _} = lists:mapfoldl(fun({B, N}, Total) -> {{B, Total + N}, Total + N} end,
                                0, lists:zip(Bounds, Counts)),
    append(Name, {[{vhost, VHost}], Buckets, Count, Sum / 1000000}, Acc);
row(_, Acc) -> Acc.

vhost(VHost, Rows, Acc) ->
    Labels = [{vhost, VHost}],
    case [{Pid, Reader, Limits} || {{store, V}, Pid, Reader, Limits} <- Rows, V =:= VHost, is_process_alive(Pid)] of
        [] -> add(available, Labels ++ [{component, store}], 0, Acc);
        [{Pid, Reader, #{count := MaxCount, size_bytes := MaxBytes}}] ->
            Limits = add(store_messages_limit, Labels, limit_value(MaxCount),
                         add(store_bytes_limit, Labels, limit_value(MaxBytes), Acc)),
            Acc1 = lists:foldl(fun({{writes, V, P}, Waiting, Submitted, Uncertain}, A0)
                                    when V =:= VHost, P =:= Pid ->
                                   lists:foldl(fun({State, N}, A1) ->
                                       add(writes_pending, Labels ++ [{state, State}], N, A1)
                                   end, A0, [{waiting, Waiting}, {submitted, Submitted},
                                             {uncertain, Uncertain}]);
                                 (_, A0) -> A0
                              end, Limits, Rows),
            usage(Reader, Labels, Acc1)
    end.

usage(undefined, Labels, Acc) ->
    add(available, Labels ++ [{component, store}], 1, Acc);
usage({Mod, Fun, Args}, Labels, Acc) ->
    Result = try apply(Mod, Fun, Args) catch _:_ -> {error, unavailable} end,
    case Result of
        #{count := Count, size_bytes := Bytes} when is_integer(Count), is_integer(Bytes) ->
            add(available, Labels ++ [{component, store}], 1,
                add(store_messages, Labels, Count, add(store_bytes, Labels, Bytes, Acc)));
        _ -> add(available, Labels ++ [{component, store}], 0, Acc)
    end.

limit_value(infinity) -> -1;
limit_value(Value) -> Value.

add(Name, Labels, Value, Acc) -> append(Name, {Labels, Value}, Acc).
append(Name, Value, Acc) -> maps:update_with(Name, fun(Vs) -> [Value | Vs] end, [Value], Acc).
