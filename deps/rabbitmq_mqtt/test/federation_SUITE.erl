%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term “Broadcom” refers to Broadcom Inc. and/or its subsidiaries. All rights reserved.

-module(federation_SUITE).
-compile([export_all,
          nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_mqtt/include/rabbit_mqtt_packet.hrl").

-import(rabbit_ct_helpers,
        [eventually/3]).
-import(rabbit_ct_broker_helpers,
        [rpc/5]).

-define(UPSTREAM, 0).
-define(DOWNSTREAM, 1).
-define(POLICY, <<"my policy">>).

all() ->
    [exchange_federation,
     qos0_policy_before_subscribe,
     qos0_policy_after_subscribe,
     federated_exchange_bound_to_mqtt_exchange].

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    Config1 = rabbit_ct_helpers:set_config(
                Config,
                [{rmq_nodename_suffix, ?MODULE},
                 {rmq_nodes_count, 2},
                 {rmq_nodes_clustered, false},
                 {start_rmq_with_plugins_disabled, true}
                ]),
    Config2 = rabbit_ct_helpers:run_setup_steps(
                Config1,
                rabbit_ct_broker_helpers:setup_steps() ++
                    rabbit_ct_client_helpers:setup_steps()),
    util:enable_plugin(Config2, rabbitmq_mqtt),
    util:enable_plugin(Config2, rabbitmq_federation),
    Config2.

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(
      Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config)
  when Testcase =:= qos0_policy_after_subscribe orelse
       Testcase =:= federated_exchange_bound_to_mqtt_exchange ->
    case rpc(Config, ?DOWNSTREAM, rabbit_feature_flags, is_enabled, ['rabbitmq_5.0.0']) of
        true -> init_per_testcase0(Testcase, Config);
        false -> {skip, "QoS 0 subscriptions of the downstream are stored as bindings"}
    end;
init_per_testcase(Testcase, Config) ->
    init_per_testcase0(Testcase, Config).

init_per_testcase0(Testcase, Config) ->
    ok = rabbit_ct_broker_helpers:set_parameter(
           Config, ?DOWNSTREAM, <<"federation-upstream">>, <<"origin">>,
           [
            {<<"uri">>, rabbit_ct_broker_helpers:node_uri(Config, ?UPSTREAM)}
           ]),
    rabbit_ct_helpers:testcase_started(Config, Testcase).

end_per_testcase(Testcase, Config) ->
    ok = rabbit_ct_broker_helpers:clear_policy(Config, ?DOWNSTREAM, ?POLICY),
    ok = rabbit_ct_broker_helpers:clear_parameter(
           Config, ?DOWNSTREAM, <<"federation-upstream">>, <<"origin">>),
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% Test that exchange federation works for MQTT clients.
%% https://github.com/rabbitmq/rabbitmq-server/issues/13040
exchange_federation(Config) ->
    ok = set_policy(Config, <<"^amq\.topic$">>),

    %% Subscribe on the downstream.
    SubV4 = util:connect(<<"v4 client">>, Config, ?DOWNSTREAM, [{proto_ver, v4}]),
    SubV5 = util:connect(<<"v5 client">>, Config, ?DOWNSTREAM, [{proto_ver, v5}]),
    {ok, _, [1]} = emqtt:subscribe(SubV4, <<"vsn/4">>, qos1),
    {ok, _, [1]} = emqtt:subscribe(SubV5, #{'Subscription-Identifier' => 500}, <<"vsn/5">>, qos1),

    %% "The bindings are replicated with the upstream asynchronously so the effect of
    %% adding or removing a binding is only guaranteed to be seen eventually."
    %% https://www.rabbitmq.com/docs/federated-exchanges#details
    eventually(
      ?_assertMatch(
         [_V4, _V5],
         rpc(Config, ?UPSTREAM, rabbit_binding, list_for_source,
             [rabbit_misc:r(<<"/">>, exchange, <<"amq.topic">>)])),
      1000, 10),

    %% Publish on the upstream.
    Pub = util:connect(<<"v3 client">>, Config, ?UPSTREAM, [{proto_ver, v3}]),
    {ok, #{reason_code_name := success}} = emqtt:publish(Pub, <<"vsn/4">>, <<"m1">>, qos1),
    {ok, #{reason_code_name := success}} = emqtt:publish(Pub, <<"vsn/5">>, <<"m2">>, qos1),

    receive {publish, #{client_pid := SubV4,
                        qos := 1,
                        topic := <<"vsn/4">>,
                        payload := <<"m1">>}} -> ok
    after 10_000 -> ct:fail({missing_publish, ?LINE})
    end,
    receive {publish, #{client_pid := SubV5,
                        qos := 1,
                        topic := <<"vsn/5">>,
                        payload := <<"m2">>,
                        properties := #{'Subscription-Identifier' := 500}}} -> ok
    after 10_000 -> ct:fail({missing_publish, ?LINE})
    end,

    ok = emqtt:disconnect(SubV4),
    ok = emqtt:disconnect(SubV5),
    ok = emqtt:disconnect(Pub).

%% QoS 0 subscriptions to a federated exchange are stored as bindings, so that
%% federation binds their topic filters on the upstream.
qos0_policy_before_subscribe(Config) ->
    ok = set_policy(Config, <<"^amq\.topic$">>),
    Sub = util:connect(<<"sub before">>, Config, ?DOWNSTREAM, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"before/1">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    await_upstream_binding(Config, <<"amq.topic">>, <<"before.1">>),
    ok = publish_upstream(Config, <<"amq.topic">>, <<"before.1">>, <<"m1">>),
    ok = util:expect_publishes(Sub, <<"before/1">>, [<<"m1">>]),
    ok = emqtt:disconnect(Sub).

%% A federation policy applied after a client subscribed closes the
%% connection. When the client reconnects, its subscription is stored as a
%% binding.
qos0_policy_after_subscribe(Config) ->
    process_flag(trap_exit, true),
    ClientId = <<"sub after">>,
    Sub = util:connect(ClientId, Config, ?DOWNSTREAM, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"after/1">>, qos0),
    ?assertEqual([], qos0_queues(Config)),
    ok = set_policy(Config, <<"^amq\.topic$">>),
    ok = rpc(Config, ?DOWNSTREAM, rabbit_mqtt_qos0_registry, check_exchanges, []),
    receive {disconnected, ?RC_ADMINISTRATIVE_ACTION, _} -> ok
    after 30_000 -> ct:fail(missing_disconnect)
    end,
    util:await_exit(Sub),

    Sub2 = util:connect(ClientId, Config, ?DOWNSTREAM, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub2, <<"after/1">>, qos0),
    ?assertMatch([_], qos0_queues(Config)),
    await_upstream_binding(Config, <<"amq.topic">>, <<"after.1">>),
    ok = publish_upstream(Config, <<"amq.topic">>, <<"after.1">>, <<"m1">>),
    ok = util:expect_publishes(Sub2, <<"after/1">>, [<<"m1">>]),
    ok = emqtt:disconnect(Sub2).

%% The MQTT exchange keeps the registry when a federated exchange is bound to
%% it, because federation only needs the binding between the two exchanges.
federated_exchange_bound_to_mqtt_exchange(Config) ->
    FedX = <<"exch.federate">>,
    [begin
         Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
         #'exchange.declare_ok'{} = amqp_channel:call(
                                      Ch, #'exchange.declare'{exchange = FedX,
                                                              type = <<"topic">>}),
         ok = rabbit_ct_client_helpers:close_channel(Ch)
     end || Node <- [?UPSTREAM, ?DOWNSTREAM]],
    Ch = rabbit_ct_client_helpers:open_channel(Config, ?DOWNSTREAM),
    #'exchange.bind_ok'{} = amqp_channel:call(
                              Ch, #'exchange.bind'{source = FedX,
                                                   destination = <<"amq.topic">>,
                                                   routing_key = <<"#">>}),
    ok = set_policy(Config, <<"^exch\.federate$">>),

    Sub = util:connect(<<"sub bound">>, Config, ?DOWNSTREAM, [{proto_ver, v5}]),
    {ok, _, [0]} = emqtt:subscribe(Sub, <<"bound/1">>, qos0),
    ?assertEqual([], qos0_queues(Config)),
    await_upstream_binding(Config, FedX, <<"#">>),
    ok = publish_upstream(Config, FedX, <<"bound.1">>, <<"m1">>),
    ok = util:expect_publishes(Sub, <<"bound/1">>, [<<"m1">>]),
    ok = emqtt:disconnect(Sub),

    #'exchange.delete_ok'{} = amqp_channel:call(Ch, #'exchange.delete'{exchange = FedX}),
    ok = rabbit_ct_client_helpers:close_channel(Ch),
    Ch2 = rabbit_ct_client_helpers:open_channel(Config, ?UPSTREAM),
    #'exchange.delete_ok'{} = amqp_channel:call(Ch2, #'exchange.delete'{exchange = FedX}),
    ok = rabbit_ct_client_helpers:close_channel(Ch2).

set_policy(Config, Pattern) ->
    rabbit_ct_broker_helpers:set_policy(
      Config, ?DOWNSTREAM, ?POLICY, Pattern, <<"exchanges">>,
      [
       {<<"federation-upstream-set">>, <<"all">>}
      ]).

qos0_queues(Config) ->
    [Q || Q <- rpc(Config, ?DOWNSTREAM, rabbit_amqqueue, list, []),
          amqqueue:get_type(Q) =:= rabbit_mqtt_qos0_queue].

await_upstream_binding(Config, XNameBin, Key) ->
    XName = rabbit_misc:r(<<"/">>, exchange, XNameBin),
    rabbit_ct_helpers:await_condition(
      fun() ->
              Bindings = rpc(Config, ?UPSTREAM, rabbit_binding, list_for_source, [XName]),
              lists:keymember(Key, #binding.key, Bindings)
      end).

publish_upstream(Config, XNameBin, RoutingKey, Payload) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, ?UPSTREAM),
    amqp_channel:call(Ch, #'basic.publish'{exchange = XNameBin,
                                           routing_key = RoutingKey},
                      #amqp_msg{payload = Payload}),
    rabbit_ct_client_helpers:close_channel(Ch).
