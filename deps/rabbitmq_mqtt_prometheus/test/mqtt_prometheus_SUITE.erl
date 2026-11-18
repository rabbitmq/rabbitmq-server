%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.
%%
-module(mqtt_prometheus_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").

all() -> [metrics_follow_plugin_lifecycle].

suite() -> [{timetrap, {minutes, 5}}].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(inets),
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(Config, [{rmq_nodename_suffix, ?MODULE}]),
    rabbit_ct_helpers:run_setup_steps(
      Config1,
      rabbit_ct_broker_helpers:setup_steps() ++ rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++ rabbit_ct_broker_helpers:teardown_steps()).

metrics_follow_plugin_lifecycle(Config) ->
    Paths = ["/metrics", "/metrics/per-object", "/metrics/detailed?family=mqtt_retained&vhost=%2F"],
    [assert_retained_metrics(Config, Path, true) || Path <- Paths],
    ok = rabbit_ct_broker_helpers:disable_plugin(Config, 0, rabbitmq_mqtt_prometheus),
    [assert_retained_metrics(Config, Path, false) || Path <- Paths],
    ok = rabbit_ct_broker_helpers:enable_plugin(Config, 0, rabbitmq_mqtt_prometheus),
    [assert_retained_metrics(Config, Path, true) || Path <- Paths].

assert_retained_metrics(Config, Path, Expected) ->
    Port = rabbit_ct_broker_helpers:get_node_config(Config, 0, tcp_port_prometheus),
    URL = "http://localhost:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_, 200, _}, _, Body}} = httpc:request(get, {URL, []}, [{timeout, 5000}], [{body_format, binary}]),
    Lines = [L || L <- binary:split(Body, <<"\n">>, [global]),
                  binary:match(L, <<"rabbitmq_mqtt_retained_store_messages{">>) =/= nomatch],
    ?assertEqual(Expected, lists:any(fun(L) -> binary:match(L, <<"vhost=\"/\"">>) =/= nomatch end, Lines),
                 #{path => Path, lines => Lines}).
