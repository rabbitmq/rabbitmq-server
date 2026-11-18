%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(mqtt_prometheus_collector_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").
-include_lib("prometheus/include/prometheus_model.hrl").
-include_lib("rabbitmq_mqtt/include/rabbit_mqtt_packet.hrl").

all() ->
    [histograms_and_filters,
     live_legacy_usage,
     unavailable_usage,
     dead_owners_and_vhost_deletion,
     registration,
     effective_limits,
     replaced_owner_cannot_change_gauges,
     backend_metrics].
suite() -> [{timetrap, {seconds, 30}}].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(prometheus),
    Config.

end_per_suite(Config) ->
    application:stop(prometheus),
    Config.

init_per_testcase(_, Config) ->
    rabbit_mqtt_retained_metrics:init(),
    rabbit_mqtt_retained_metrics:init_vhost(<<"a">>),
    Config.

end_per_testcase(_, Config) ->
    erase(prometheus_mf_filter),
    erase(prometheus_vhost_filter),
    rabbit_mqtt_prometheus_collector:unregister(),
    Config.

histograms_and_filters(_) ->
    rabbit_mqtt_retained_metrics:init_vhost(<<"b">>),
    Now = erlang:monotonic_time(microsecond),
    rabbit_mqtt_retained_metrics:observe(<<"a">>, replay_duration_seconds, Now - 5100000),
    rabbit_mqtt_retained_metrics:observe(<<"a">>, replay_duration_seconds, Now - 60000000),
    rabbit_mqtt_retained_metrics:increment(<<"a">>, replays_total, completed, 2),
    Families = collect(default),
    #'Histogram'{sample_count = 2, sample_sum = Sum, bucket = Buckets} =
        (metric(replay_duration_seconds, [{vhost, <<"a">>}], Families))#'Metric'.histogram,
    ?assert(Sum >= 65.1),
    ?assertEqual(0, bucket(5.0, Buckets)),
    ?assertEqual(1, bucket(10.0, Buckets)),
    ?assertEqual(2, bucket(infinity, Buckets)),
    ?assertEqual([], collect(detailed)),
    put(prometheus_mf_filter, [mqtt_retained]),
    put(prometheus_vhost_filter, [<<"a">>]),
    Detailed = collect(detailed),
    ?assertEqual(2, counter(replays_total, [{vhost, <<"a">>}, {outcome, completed}], Detailed)),
    ?assertEqual([], [M || #'MetricFamily'{metric = Ms} <- Detailed, M <- Ms,
                          lists:member(#'LabelPair'{name = <<"vhost">>, value = <<"b">>}, M#'Metric'.label)]).

live_legacy_usage(Config) ->
    Dir = proplists:get_value(priv_dir, Config),
    [begin
        VHost = atom_to_binary(Mod),
        Store = Mod:new(Dir, VHost),
        Reader = Mod:metrics_reader(Store),
        try
            store(VHost, Reader),
            ?assertEqual(0, gauge(store_messages, [{vhost, VHost}], collect(default))),
            Msg = #mqtt_msg{topic = <<"a">>, payload = <<"value">>, props = #{}},
            Write = #{ref => make_ref(), topic => <<"a">>, message => Msg, confirm => false},
            {Store, [{_, ok}]} = Mod:store_batch([Write], Store),
            ?assertEqual(1, gauge(store_messages, [{vhost, VHost}], collect(default))),
            ?assert(gauge(store_bytes, [{vhost, VHost}], collect(default)) > 0),
            Delete = Write#{ref := make_ref(), message := undefined},
            {Store, [{_, ok}]} = Mod:store_batch([Delete], Store),
            ?assertEqual(0, gauge(store_messages, [{vhost, VHost}], collect(default)))
        after Mod:terminate(Store) end
    end || Mod <- [rabbit_mqtt_retained_msg_store_ets, rabbit_mqtt_retained_msg_store_dets]].

unavailable_usage(_) ->
    store(<<"a">>, {?MODULE, test_usage, [{error, unavailable}]}),
    Families = collect(default),
    ?assertEqual(0, gauge(available, [{vhost, <<"a">>}, {component, store}], Families)),
    ?assertEqual([], family(store_messages, Families)),
    store(<<"a">>, undefined),
    ?assertEqual(1, gauge(available, [{vhost, <<"a">>}, {component, store}], collect(default))),
    ?assertEqual([], family(store_messages, collect(default))).

dead_owners_and_vhost_deletion(_) ->
    Parent = self(),
    {Pid, Mon} = spawn_monitor(fun() ->
        store(<<"a">>, {?MODULE, test_usage, [#{count => 2, size_bytes => 3}]}),
        rabbit_mqtt_retained_metrics:write_deltas(<<"a">>, #{submitted => 1}),
        Parent ! ready,
        receive stop -> ok end
    end),
    receive ready -> ok end,
    ?assertEqual(1, gauge(writes_pending, [{vhost, <<"a">>}, {state, submitted}], collect(default))),
    Pid ! stop,
    receive {'DOWN', Mon, process, Pid, _} -> ok end,
    ?assertEqual([], family(writes_pending, collect(default))),
    ?assertEqual(0, gauge(available, [{vhost, <<"a">>}, {component, store}], collect(default))),
    rabbit_mqtt_retained_metrics:delete_vhost(<<"a">>),
    rabbit_mqtt_retained_metrics:increment(<<"a">>, writes_total, ok, 1),
    ?assertEqual([], family(writes_total, collect(default))),
    rabbit_mqtt_retained_metrics:init_vhost(<<"a">>),
    ?assertEqual(0, counter(writes_total, [{vhost, <<"a">>}, {outcome, ok}], collect(default))).

registration(_) ->
    ok = rabbit_mqtt_prometheus_collector:register(),
    ok = rabbit_mqtt_prometheus_collector:register(),
    [begin
        ?assertEqual(1, length([C || C <- prometheus_registry:collectors(R), C =:= rabbit_mqtt_prometheus_collector]))
    end || R <- [default, 'per-object', detailed]],
    prometheus_registry:register_collector(mqtt_test, rabbit_mqtt_prometheus_collector),
    store(<<"a">>, undefined),
    Text = prometheus_text_format:format(mqtt_test),
    ?assertNotEqual(nomatch, binary:match(Text, <<"rabbitmq_mqtt_retained_store_messages_limit{vhost=\"a\"} -1">>)),
    prometheus_registry:deregister_collector(mqtt_test, rabbit_mqtt_prometheus_collector),
    ok = rabbit_mqtt_prometheus_collector:unregister(),
    ?assertNot(lists:member(rabbit_mqtt_prometheus_collector, prometheus_registry:collectors(default))).

collect(Registry) ->
    put(metric_families, []),
    ok = rabbit_mqtt_prometheus_collector:collect_mf(Registry, fun(F) -> put(metric_families, [F | get(metric_families)]) end),
    erase(metric_families).

family(Name, Families) ->
    Full = list_to_binary("rabbitmq_mqtt_retained_" ++ atom_to_list(Name)),
    [F || F = #'MetricFamily'{name = N} <- Families, iolist_to_binary(N) =:= Full].

metric(Name, Labels, Families) ->
    [#'MetricFamily'{metric = Metrics}] = family(Name, Families),
    Expected = lists:sort(prometheus_model_helpers:label_pairs(Labels)),
    [M] = [M || M <- Metrics, lists:sort(M#'Metric'.label) =:= Expected],
    M.

gauge(Name, Labels, Families) -> ((metric(Name, Labels, Families))#'Metric'.gauge)#'Gauge'.value.
counter(Name, Labels, Families) -> ((metric(Name, Labels, Families))#'Metric'.counter)#'Counter'.value.
bucket(Bound, Buckets) ->
    [Count] = [C || #'Bucket'{upper_bound = B, cumulative_count = C} <- Buckets, B =:= Bound],
    Count.

test_usage(Result) -> Result.

effective_limits(_) ->
    rabbit_mqtt_retained_metrics:store(<<"a">>, undefined, #{count => 42, size_bytes => 1024}),
    ?assertEqual(42, gauge(store_messages_limit, [{vhost, <<"a">>}], collect(default))),
    ?assertEqual(1024, gauge(store_bytes_limit, [{vhost, <<"a">>}], collect(default))).

replaced_owner_cannot_change_gauges(_) ->
    Parent = self(),
    {Owner, Mon} = spawn_monitor(fun() ->
        store(<<"a">>, undefined),
        rabbit_mqtt_retained_metrics:write_deltas(<<"a">>, #{submitted => 1}),
        Parent ! {self(), ready},
        receive finish -> rabbit_mqtt_retained_metrics:write_deltas(<<"a">>, #{submitted => -1}) end
    end),
    receive {Owner, ready} -> ok end,
    store(<<"a">>, undefined),
    rabbit_mqtt_retained_metrics:write_deltas(<<"a">>, #{submitted => 1}),
    Owner ! finish,
    receive {'DOWN', Mon, process, Owner, normal} -> ok end,
    ?assertEqual(1, gauge(writes_pending, [{vhost, <<"a">>}, {state, submitted}], collect(default))).

store(VHost, Reader) ->
    rabbit_mqtt_retained_metrics:store(VHost, Reader, #{count => infinity, size_bytes => infinity}).

backend_metrics(_) ->
    Previous = application:get_env(rabbitmq_mqtt, retained_message_store),
    try
        application:set_env(rabbitmq_mqtt, retained_message_store, ?MODULE),
        Families = collect(default),
        ?assertEqual(7, gauge(test_backend_entries, [], Families)),
        ?assertEqual(3, gauge(test_backend_entries, [{kind, other}], Families)),
        application:set_env(rabbitmq_mqtt, retained_message_store, rabbit_mqtt_retained_msg_store_ets),
        ?assertEqual([], family(test_backend_entries, collect(default))),
        application:set_env(rabbitmq_mqtt, retained_message_store, undefined_module),
        ?assertEqual([], family(test_backend_entries, collect(default)))
    after
        case Previous of
            {ok, Mod} -> application:set_env(rabbitmq_mqtt, retained_message_store, Mod);
            undefined -> application:unset_env(rabbitmq_mqtt, retained_message_store)
        end
    end.

store_metrics() ->
    [{test_backend_entries, gauge, "Test backend entries.", [{[], 7}, {[{kind, other}], 3}]}].
